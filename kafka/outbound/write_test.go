package outbound

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/test/testenv"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.temporal.io/sdk/temporal"
)

// writeValue writes value through w with a ctx of the given timeout, and returns how long it took
// and the error.
func writeValue(t *testing.T, w *topicWriter, requestID, value string, timeout time.Duration) (time.Duration, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	_, err := w.write(ctx, requestID, kafkaapi.WriteInput{Topic: testenv.Topic, Value: []byte(value)})
	return time.Since(start), err
}

// The message's dedupe-id is kafka-write-<request ID>: the same on every attempt of one operation,
// different for another. The message has no key and no other header.
func TestWrite_DedupeID(t *testing.T) {
	cfg := testenv.Kafka(t)
	writer, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	w := newTopicWriter(writer, []string{testenv.Topic})

	for _, v := range []string{"a", "b", "c"} {
		requestID := "req-1" // a and b: two attempts of one operation
		if v == "c" {
			requestID = "req-2"
		}
		_, err := writeValue(t, w, requestID, v, 10*time.Second)
		require.NoError(t, err)
	}

	recs := consume(t, cfg, 3)
	require.Len(t, recs, 3)
	dedupe := map[string]string{}
	for _, r := range recs {
		v := string(r.Value)
		require.Nil(t, r.Key, "message %s", v)
		require.Equal(t, []kgo.RecordHeader{{Key: DedupeHeader, Value: r.Headers[0].Value}}, r.Headers)
		dedupe[v] = string(r.Headers[0].Value)
	}
	require.Equal(t, map[string]string{"a": "kafka-write-req-1", "b": "kafka-write-req-1", "c": "kafka-write-req-2"}, dedupe)
}

// refusingFirst is a Kafka that refuses its first n writes with UNKNOWN_SERVER_ERROR, which kgo
// marks final but writeOnce tries again, and a topicWriter for it.
func refusingFirst(t *testing.T, n int32) (*topicWriter, kafka.Config, *atomic.Int32) {
	t.Helper()
	var refused atomic.Int32
	cfg, _ := testenv.Refusing(t, func(int32) bool { return refused.Add(1) <= n }, kerr.UnknownServerError)
	writer, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	return newTopicWriter(writer, []string{testenv.Topic}), cfg, &refused
}

// requireWritten checks the topic holds exactly the given values, each once.
func requireWritten(t *testing.T, cfg kafka.Config, want ...string) {
	t.Helper()
	if len(want) > 0 {
		require.ElementsMatch(t, want, values(consume(t, cfg, len(want))), "each once")
	}
	// And nothing more: the topic's partitions end after exactly that many records.
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	require.NoError(t, err)
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(context.Background(), testenv.Topic)
	require.NoError(t, err)
	var total int64
	ends.Each(func(o kadm.ListedOffset) { total += o.Offset })
	require.Equal(t, int64(len(want)), total, "no message written twice")
}

// A failure a moment later can get past is tried again at once, and the message is written once.
func TestWriteOnce_RetriesAtOnce(t *testing.T) {
	w, cfg, refused := refusingFirst(t, 1)
	took, err := writeValue(t, w, "req", "m", 8*time.Second)
	require.NoError(t, err)
	require.Less(t, took, 2*time.Second, "the second try is at once")
	require.Equal(t, int32(2), refused.Load(), "two tries")
	requireWritten(t, cfg, "m")
}

// If the second try fails too, the third waits until halfway to the deadline.
func TestWriteOnce_ThirdTryAtHalfway(t *testing.T) {
	w, cfg, refused := refusingFirst(t, 2)
	took, err := writeValue(t, w, "req", "m", 4*time.Second)
	require.NoError(t, err)
	require.InDelta(t, 2*time.Second, took, float64(500*time.Millisecond), "halfway to the 4s deadline")
	require.Equal(t, int32(3), refused.Load(), "three tries")
	requireWritten(t, cfg, "m")
}

// After three tries the failure is final, with Kafka's error, and nothing was written.
func TestWriteOnce_FinalAfterThreeTries(t *testing.T) {
	w, cfg, refused := refusingFirst(t, 1000)
	took, err := writeValue(t, w, "req", "m", 4*time.Second)
	require.ErrorIs(t, err, kafka.ErrRejected)
	require.ErrorIs(t, err, kerr.UnknownServerError)
	require.Equal(t, int32(3), refused.Load(), "three tries")
	require.Less(t, took, 3*time.Second)
	requireWritten(t, cfg)

	var he *nexus.HandlerError
	require.ErrorAs(t, handlerError(testTopic, err), &he)
	require.False(t, he.Retryable())
	requireWriteError(t, he, true, kafkaapi.WriteError{Topic: testTopic, KafkaError: "UNKNOWN_SERVER_ERROR"})
}

// testTopic is the topic the handler error tests name.
const testTopic = "orders"

// requireWriteError checks that err's cause is an ApplicationError with no type of the
// connector's own, the given retryability, and want as its one detail.
func requireWriteError(t *testing.T, err error, nonRetryable bool, want kafkaapi.WriteError) {
	t.Helper()
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Empty(t, appErr.Type(), "no error type of the connector's own")
	require.Equal(t, nonRetryable, appErr.NonRetryable())
	var got kafkaapi.WriteError
	require.NoError(t, appErr.Details(&got))
	require.Equal(t, want, got)
}

// Every handler error is one of Temporal's own types, with an untyped ApplicationError cause that
// always has a WriteError detail: a refused write is a final INTERNAL one; anything else is a
// retryable UNAVAILABLE one, which the caller's server retries, with no Go error types leaking
// into its cause.
func TestHandlerError(t *testing.T) {
	rejected := fmt.Errorf("%w: %w", kafka.ErrRejected, kerr.MessageTooLarge)
	var he *nexus.HandlerError
	require.ErrorAs(t, handlerError(testTopic, rejected), &he)
	require.Equal(t, nexus.HandlerErrorTypeInternal, he.Type)
	require.False(t, he.Retryable())
	require.Contains(t, he.Message, "MESSAGE_TOO_LARGE")
	requireWriteError(t, he, true, kafkaapi.WriteError{Topic: testTopic, KafkaError: "MESSAGE_TOO_LARGE"})

	transient := fmt.Errorf("write: %w", errors.New("REQUEST_TIMED_OUT"))
	require.ErrorAs(t, handlerError(testTopic, transient), &he)
	require.True(t, he.Retryable())
	require.Equal(t, nexus.HandlerErrorTypeUnavailable, he.Type)
	require.Equal(t, "write: REQUEST_TIMED_OUT", he.Message)
	requireWriteError(t, he, false, kafkaapi.WriteError{Topic: testTopic})
	require.NotErrorIs(t, he, transient, "the Go error isn't carried as a cause")

	retriable := fmt.Errorf("write: %w", kerr.NotLeaderForPartition)
	require.ErrorAs(t, handlerError(testTopic, retriable), &he)
	require.True(t, he.Retryable())
	requireWriteError(t, he, false, kafkaapi.WriteError{Topic: testTopic, KafkaError: "NOT_LEADER_FOR_PARTITION"})
}

// A write to a topic not on the list is a bad request, refused before anything is sent to Kafka, and its message
// never shows the topics that are allowed.
func TestWrite_TopicNotAllowed(t *testing.T) {
	writer, err := kafka.NewWriter(kafka.Config{Brokers: []string{"127.0.0.1:1"}}) // never reached
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	w := newTopicWriter(writer, []string{"orders", "billing"})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = w.write(ctx, "req", kafkaapi.WriteInput{Topic: "payroll", Value: []byte("a")})
	require.Error(t, err)

	var he *nexus.HandlerError
	require.ErrorAs(t, handlerError("payroll", err), &he)
	require.Equal(t, nexus.HandlerErrorTypeBadRequest, he.Type)
	require.False(t, he.Retryable())
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, he, &appErr)
	require.Equal(t, `topic "payroll" isn't one this Outbound Connector writes to`, appErr.Message())
	require.NotContains(t, he.Message, "orders")
	require.NotContains(t, he.Message, "billing")
	requireWriteError(t, he, true, kafkaapi.WriteError{Topic: "payroll"})
}
