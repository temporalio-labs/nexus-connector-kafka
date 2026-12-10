package outbound

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
	"github.com/temporalio/nexus-connector-kafka/test/testenv"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
)

// writeValue writes value through w with a ctx of the given timeout, and returns how long it took
// and the error.
func writeValue(t *testing.T, w *topicWriter, requestID, value string, timeout time.Duration) (time.Duration, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	start := time.Now()
	_, err := w.write(ctx, requestID, kafkaapi.WriteInput{Topic: testenv.Topic, Value: &value})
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

// A write's value reaches Kafka as exactly its text's UTF-8 bytes, and an empty string as an empty
// value.
func TestWrite_ValueIsTheTextsUTF8Bytes(t *testing.T) {
	cfg := testenv.Kafka(t)
	writer, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	w := newTopicWriter(writer, []string{testenv.Topic})

	want := [][]byte{{'a', 's', 'c', 'i', 'i'}, {'Z', 'o', 0xc3, 0xab}, {0xe2, 0x9c, 0x93}, {}}
	for _, v := range want {
		_, err := writeValue(t, w, "req", string(v), 10*time.Second)
		require.NoError(t, err)
	}

	var got [][]byte
	for _, r := range consume(t, cfg, len(want)) {
		got = append(got, r.Value)
	}
	require.ElementsMatch(t, want, got)
}

// A write's valueBytes reaches Kafka as exactly its bytes, whether or not they are valid UTF-8, and
// empty bytes as an empty value, not a null one (a tombstone).
func TestWrite_ValueBytesIsTheBytes(t *testing.T) {
	cfg := testenv.Kafka(t)
	writer, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	w := newTopicWriter(writer, []string{testenv.Topic})

	for _, encoded := range []string{"/wD+YQ==", ""} { // 0xff 0x00 0xfe 'a', and nothing
		in, err := decodeInput(rawJSON(`{"topic":"` + testenv.Topic + `","valueBytes":"` + encoded + `"}`))
		require.NoError(t, err)
		_, err = w.write(context.Background(), "req", in)
		require.NoError(t, err)
	}

	var got [][]byte
	for _, r := range consume(t, cfg, 2) {
		got = append(got, r.Value)
	}
	require.ElementsMatch(t, [][]byte{{0xff, 0x00, 0xfe, 'a'}, {}}, got)
	for _, v := range got {
		require.NotNil(t, v, "not a tombstone")
	}
}

// refusing is a Kafka that refuses every write with kafkaErr, and a topicWriter for it.
func refusing(t *testing.T, kafkaErr *kerr.Error) (*topicWriter, kafka.Config, func() int) {
	t.Helper()
	cfg, refused := testenv.Refusing(t, func(int32) bool { return true }, kafkaErr)
	writer, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	return newTopicWriter(writer, []string{testenv.Topic}), cfg, refused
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

// UNKNOWN_SERVER_ERROR, which kgo marks final but a later attempt can get past, is sent once, not
// tried again within the attempt, and is a retryable UNAVAILABLE handler error naming it, so the
// caller's server retries with its backoff.
func TestWrite_UnknownServerErrorIsRetryable(t *testing.T) {
	w, cfg, refused := refusing(t, kerr.UnknownServerError)
	_, err := writeValue(t, w, "req", "m", 8*time.Second)
	require.ErrorIs(t, err, kerr.UnknownServerError)
	require.Equal(t, 1, refused(), "one try per attempt")
	requireWritten(t, cfg)

	he := handlerError(testTopic, err)
	require.Equal(t, nexus.HandlerErrorTypeUnavailable, he.Type)
	require.True(t, he.Retryable())
	requireWriteError(t, he, kafkacaller.ErrorTypeKafkaUnavailable, false, kafkaapi.WriteError{Topic: testTopic, KafkaError: "UNKNOWN_SERVER_ERROR"})
}

// A retriable error Kafka keeps giving, NOT_ENOUGH_REPLICAS, is named to the caller, in the
// message and the WriteError, before the attempt's deadline, rather than "context deadline
// exceeded" with no Kafka error.
func TestWrite_PersistentRetriableErrorIsNamed(t *testing.T) {
	w, _, _ := refusing(t, kerr.NotEnoughReplicas)
	took, err := writeValue(t, w, "req", "m", 9*time.Second)
	require.Less(t, took, 9*time.Second)
	he := handlerError(testTopic, err)
	require.True(t, he.Retryable())
	require.Contains(t, he.Message, "NOT_ENOUGH_REPLICAS")
	requireWriteError(t, he, kafkacaller.ErrorTypeKafkaUnavailable, false, kafkaapi.WriteError{Topic: testTopic, KafkaError: "NOT_ENOUGH_REPLICAS"})
}

// testTopic is the topic the handler error tests name.
const testTopic = "orders"

// requireWriteError checks that err's cause is an ApplicationError with no type of the
// connector's own, the given retryability, and want as its one detail.
func requireWriteError(t *testing.T, err error, errType string, nonRetryable bool, want kafkaapi.WriteError) {
	t.Helper()
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, err, &appErr)
	require.Equal(t, errType, appErr.Type())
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
	requireWriteError(t, he, kafkacaller.ErrorTypeKafkaRejected, true, kafkaapi.WriteError{Topic: testTopic, KafkaError: "MESSAGE_TOO_LARGE"})

	transient := fmt.Errorf("write: %w", errors.New("REQUEST_TIMED_OUT"))
	require.ErrorAs(t, handlerError(testTopic, transient), &he)
	require.True(t, he.Retryable())
	require.Equal(t, nexus.HandlerErrorTypeUnavailable, he.Type)
	require.Equal(t, "write: REQUEST_TIMED_OUT", he.Message)
	requireWriteError(t, he, kafkacaller.ErrorTypeKafkaUnavailable, false, kafkaapi.WriteError{Topic: testTopic})
	require.NotErrorIs(t, he, transient, "the Go error isn't carried as a cause")

	retriable := fmt.Errorf("write: %w", kerr.NotLeaderForPartition)
	require.ErrorAs(t, handlerError(testTopic, retriable), &he)
	require.True(t, he.Retryable())
	requireWriteError(t, he, kafkacaller.ErrorTypeKafkaUnavailable, false, kafkaapi.WriteError{Topic: testTopic, KafkaError: "NOT_LEADER_FOR_PARTITION"})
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
	_, err = w.write(ctx, "req", kafkaapi.WriteInput{Topic: "payroll", Value: new("a")})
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
	requireWriteError(t, he, kafkacaller.ErrorTypeTopicNotAllowed, true, kafkaapi.WriteError{Topic: "payroll"})
}

// A write naming a huge topic that isn't allowed gets the topic back clipped, in the error's
// message, its WriteError and the log line, never the whole name the caller sent.
func TestWrite_TopicNotAllowedIsClipped(t *testing.T) {
	writer, err := kafka.NewWriter(kafka.Config{Brokers: []string{"127.0.0.1:1"}}) // never reached
	require.NoError(t, err)
	t.Cleanup(writer.Close)
	w := newTopicWriter(writer, []string{"orders"})
	huge := strings.Repeat("A", 1<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = w.write(ctx, "req", kafkaapi.WriteInput{Topic: huge, Value: new("a")})
	require.Error(t, err)

	he := handlerError(huge, err)
	var buf strings.Builder
	newFailureReport(slog.New(slog.NewTextHandler(&buf, nil))).failed(huge, err, he)

	require.Less(t, len(he.Message), 2*maxReasonLen)
	var details kafkaapi.WriteError
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, he, &appErr)
	require.NoError(t, appErr.Details(&details))
	require.Equal(t, truncate(huge), details.Topic)
	require.Less(t, buf.Len(), 4*maxReasonLen)
}

// Input that isn't a valid WriteInput is a BAD_REQUEST that says what was wrong, with a WriteError
// naming the topic if it was read, instead of the SDK's bare "cannot deserialize operation input".
func TestDecodeInput(t *testing.T) {
	for _, tc := range []struct {
		name, json, topic string
		want              []string
	}{
		{"no topic", `{"value":"a"}`, "", []string{"topic: required"}},
		{"empty topic", `{"topic":"","value":"a"}`, "", []string{"topic: must have length >= 1"}},
		{"no value", `{"topic":"orders"}`, "orders", []string{"value or valueBytes: required"}},
		{"value and valueBytes", `{"topic":"orders","value":"a","valueBytes":"YQ=="}`, "orders", []string{"value and valueBytes: set only one"}},
		{"empty value and valueBytes", `{"topic":"orders","value":"","valueBytes":""}`, "orders", []string{"value and valueBytes: set only one"}},
		{"value not a string", `{"topic":"orders","value":[1]}`, "orders", []string{"value: expected string"}},
		{"valueBytes not base64", `{"topic":"orders","valueBytes":"not base64!"}`, "orders", []string{"valueBytes: must be base64-encoded"}},
		{"valueBytes null", `{"topic":"orders","valueBytes":null}`, "orders", []string{"valueBytes: explicit null not allowed"}},
		{"topic twice", `{"topic":"other","topic":"orders","value":"a"}`, "orders", []string{"topic is set twice"}},
		{"value twice", `{"topic":"orders","value":"a","value":"b"}`, "orders", []string{"value is set twice"}},
		{"valueBytes twice", `{"topic":"orders","valueBytes":"YQ==","valueBytes":"Yg=="}`, "orders", []string{"valueBytes is set twice"}},
		{"invalid UTF-8 byte", "{\"topic\":\"orders\",\"value\":\"a\xffb\"}", "", []string{"not valid UTF-8"}},
		{"unpaired high surrogate", `{"topic":"orders","value":"a\ud800b"}`, "", []string{"not valid UTF-8"}},
		{"high surrogate at the end", `{"topic":"orders","value":"\ud800"}`, "", []string{"not valid UTF-8"}},
		{"high surrogate then not a low one", `{"topic":"orders","value":"\ud800\u0041"}`, "", []string{"not valid UTF-8"}},
		{"unpaired low surrogate", `{"topic":"orders","value":"\udc00"}`, "", []string{"not valid UTF-8"}},
		{"unknown field", `{"topic":"orders","value":"a","key":"k"}`, "orders", []string{"key: unknown field"}},
		{"two problems", `{"value":1}`, "", []string{"topic: required", "value: expected string"}},
		{"not JSON", `{"topic":`, "", []string{"not a JSON object"}},
		{"not an object", `["orders"]`, "", []string{"not a JSON object"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in, err := decodeInput(rawJSON(tc.json))
			require.Error(t, err)
			require.Equal(t, tc.topic, in.Topic)
			he := handlerError(in.Topic, err)
			require.Equal(t, nexus.HandlerErrorTypeBadRequest, he.Type)
			require.False(t, he.Retryable())
			for _, w := range tc.want {
				require.Contains(t, he.Message, w)
			}
			requireWriteError(t, he, kafkacaller.ErrorTypeInvalidInput, true, kafkaapi.WriteError{Topic: tc.topic})
		})
	}

	// A huge unknown field's name isn't quoted whole in the error.
	_, err := decodeInput(rawJSON(`{"topic":"orders","value":"a","` + strings.Repeat("k", 1<<20) + `":1}`))
	require.Less(t, len(err.Error()), 1000)

	// A surrogate pair, and an escaped backslash before a u, are text.
	in, err := decodeInput(rawJSON(`{"topic":"orders","value":"\ud83d\ude00 \\ud800 \\\ud83d\ude00"}`))
	require.NoError(t, err)
	require.Equal(t, "\U0001F600 \\ud800 \\\U0001F600", *in.Value)

	for _, want := range []kafkaapi.WriteInput{
		{Topic: "orders", Value: new("a")},
		{Topic: "orders", Value: new("")}, // an empty value is a value
		{Topic: "orders", ValueBytes: []byte{0xff, 0x00}},
		{Topic: "orders", ValueBytes: []byte{}}, // and so are empty bytes
	} {
		payload, err := converter.GetDefaultDataConverter().ToPayload(want)
		require.NoError(t, err)
		in, err := decodeInput(converter.NewRawValue(payload))
		require.NoError(t, err)
		require.Equal(t, want, in)
	}
}

// rawJSON is s as a JSON payload, as the operation receives it, without checking it is JSON.
func rawJSON(s string) converter.RawValue {
	return converter.NewRawValue(&commonpb.Payload{
		Metadata: map[string][]byte{converter.MetadataEncoding: []byte(converter.MetadataEncodingJSON)},
		Data:     []byte(s),
	})
}

// A write that failed for good is logged at once, at ERROR. Retryable failures are summarized per
// topic at most once a minute: the first at once, the rest counted until the minute has passed,
// with the last error, and nothing once writes stop failing.
func TestFailureReport(t *testing.T) {
	var buf strings.Builder
	report := newFailureReport(slog.New(slog.NewTextHandler(&buf, nil)))
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	now := t0
	report.now = func() time.Time { return now }
	lines := func() []string {
		out := strings.Split(strings.TrimSpace(buf.String()), "\n")
		buf.Reset()
		if out[0] == "" {
			return nil
		}
		return out
	}
	retryable := func(kafkaErr error) {
		err := fmt.Errorf("write: %w", kafkaErr)
		report.failed(testTopic, err, handlerError(testTopic, err))
	}

	retryable(kerr.NotEnoughReplicas)
	got := lines()
	require.Len(t, got, 1, "the first failure is logged at once")
	require.Contains(t, got[0], `level=WARN msg="1 write to topic \"orders\" failed in the last minute; last error: write: NOT_ENOUGH_REPLICAS`)
	require.Contains(t, got[0], "Nexus circuit breaker")
	require.Contains(t, got[0], "topic=orders failed=1 kafkaError=NOT_ENOUGH_REPLICAS retryable=true")

	for i := range 13 {
		now = t0.Add(time.Duration(i+1) * 4 * time.Second)
		retryable(kerr.NotEnoughReplicas)
	}
	now = t0.Add(50 * time.Second)
	retryable(kerr.UnknownServerError)
	now = t0.Add(59 * time.Second)
	report.flush(false)
	require.Empty(t, lines(), "within the minute, nothing more")

	// A write refused for good is logged at once, and not counted.
	rejected := fmt.Errorf("%w: %w", kafka.ErrRejected, kerr.MessageTooLarge)
	report.failed(testTopic, rejected, handlerError(testTopic, rejected))
	got = lines()
	require.Len(t, got, 1)
	require.Contains(t, got[0], `level=ERROR msg="Write failed for good; it won't be retried" topic=orders kafkaError=MESSAGE_TOO_LARGE retryable=false handlerError=INTERNAL`)

	// Another topic has its own minute.
	other := fmt.Errorf("write: %w", kerr.NotEnoughReplicas)
	report.failed("billing", other, handlerError("billing", other))
	require.Len(t, lines(), 1)

	now = t0.Add(time.Minute)
	report.flush(false)
	got = lines()
	require.Len(t, got, 1)
	require.Contains(t, got[0], `msg="14 writes to topic \"orders\" failed in the last minute; last error: write: UNKNOWN_SERVER_ERROR`)
	require.Contains(t, got[0], "topic=orders failed=14 kafkaError=UNKNOWN_SERVER_ERROR retryable=true")

	now = t0.Add(10 * time.Minute)
	report.flush(false)
	require.Empty(t, lines(), "no failures, nothing logged")
}

// When the report stops, at shutdown, it logs the failures it still held back, though their minute
// hasn't passed.
func TestFailureReport_FlushesAtStop(t *testing.T) {
	var buf lockedBuffer
	report := newFailureReport(slog.New(slog.NewTextHandler(&buf, nil)))
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	report.now = func() time.Time { return t0 }
	err := fmt.Errorf("write: %w", kerr.NotEnoughReplicas)
	for range 3 {
		report.failed(testTopic, err, handlerError(testTopic, err))
	}
	require.Equal(t, 1, strings.Count(buf.String(), "level=WARN"), "the first at once, two held back")

	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		report.run(ctx)
		close(done)
	}()
	stop()
	<-done
	require.Equal(t, 2, strings.Count(buf.String(), "level=WARN"), buf.String())
	require.Contains(t, buf.String(), `2 writes to topic \"orders\" failed in the last minute`)
}

// A reason over maxReasonLen bytes is cut at the start of a character, never inside one.
func TestTruncate(t *testing.T) {
	s := strings.Repeat("a", maxReasonLen-1) + strings.Repeat("é", 10) // é is 2 bytes: one spans maxReasonLen
	got := truncate(s)
	require.True(t, utf8.ValidString(got), "%q", got)
	require.Equal(t, strings.Repeat("a", maxReasonLen-1)+"...", got)
	require.Equal(t, "short", truncate("short"))
}
