package kafka_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/test/testenv"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A write Kafka rejects wraps ErrRejected and isn't in the topic. A write Kafka accepts gets the
// partition and offset Kafka gave it, and is in the topic there.
func TestWriter_RejectedAndWritten(t *testing.T) {
	cfg, _ := testenv.Refusing(t, func(p int32) bool { return p == 1 }, kerr.MessageTooLarge)
	w, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(w.Close)

	const n = 30
	written := map[string]*kgo.Record{}
	rejected := 0
	for i := range n {
		// Keys spread the records over the partitions.
		rec := &kgo.Record{Topic: testenv.Topic, Key: fmt.Appendf(nil, "key-%d", i), Value: fmt.Appendf(nil, "%d", i)}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		err := w.Write(ctx, rec)
		cancel()
		if err != nil {
			require.ErrorIs(t, err, kafka.ErrRejected, "message %d", i)
			require.ErrorIs(t, err, kerr.MessageTooLarge)
			require.False(t, kafka.RetrySoon(err))
			require.Equal(t, int32(1), rec.Partition, "only partition 1 refuses")
			rejected++
			continue
		}
		require.NotEqual(t, int32(1), rec.Partition, "partition 1 refuses every write")
		written[string(rec.Value)] = rec
	}
	require.Positive(t, rejected)
	require.NotEmpty(t, written)

	// Every record written is in the topic, at the partition and offset its write was given.
	got := consume(t, cfg, len(written))
	require.Len(t, got, len(written), "no rejected record is in the topic")
	for _, r := range got {
		want, ok := written[string(r.Value)]
		require.True(t, ok, "message %s was rejected but is in the topic", r.Value)
		require.Equal(t, want.Partition, r.Partition, "message %s", r.Value)
		require.Equal(t, want.Offset, r.Offset, "message %s", r.Value)
	}
}

// A write that fails only with errors retrying could fix isn't Rejected.
func TestWriter_RetryableIsNotRejected(t *testing.T) {
	w, err := kafka.NewWriter(kafka.Config{Brokers: []string{"127.0.0.1:1"}})
	require.NoError(t, err)
	t.Cleanup(w.Close)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = w.Write(ctx, &kgo.Record{Topic: "t", Value: []byte("a")})
	require.Error(t, err)
	require.NotErrorIs(t, err, kafka.ErrRejected)
	require.False(t, kafka.RetrySoon(err))
}

// Errors kgo marks not retriable but a later attempt can get past, such as a broker's
// UNKNOWN_SERVER_ERROR, aren't Rejected but RetrySoon, so the write is tried again.
func TestWriter_UnknownServerErrorIsNotRejected(t *testing.T) {
	cfg, refused := testenv.Refusing(t, func(int32) bool { return true }, kerr.UnknownServerError)
	w, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(w.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = w.Write(ctx, &kgo.Record{Topic: testenv.Topic, Value: []byte("a")})
	require.NotErrorIs(t, err, kafka.ErrRejected)
	require.ErrorIs(t, err, kerr.UnknownServerError, "Kafka refused it")
	require.True(t, kafka.RetrySoon(err))
	require.Positive(t, refused())
}

func TestRetrySoon(t *testing.T) {
	for _, err := range []error{kerr.UnknownServerError, kerr.OutOfOrderSequenceNumber, kerr.DuplicateSequenceNumber,
		kerr.InvalidProducerEpoch, fmt.Errorf("wrapped: %w", kerr.UnknownServerError)} {
		require.True(t, kafka.RetrySoon(err), err.Error())
	}
	for _, err := range []error{kerr.MessageTooLarge, kerr.NotLeaderForPartition, context.DeadlineExceeded, nil} {
		require.False(t, kafka.RetrySoon(err), "%v", err)
	}
}

// consume reads n records from cfg's topic, from every partition, without a consumer group.
func consume(t *testing.T, cfg kafka.Config, n int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumeTopics(testenv.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var out []*kgo.Record
	for len(out) < n {
		f := cl.PollFetches(ctx)
		require.NoError(t, ctx.Err(), "read %d of %d", len(out), n)
		out = append(out, f.Records()...)
	}
	return out
}

// The dead-letter writer allows a record as large as its topic's max.message.bytes, so a dead letter
// for a record Kafka accepted, larger than kgo's default batch limit (about 1 MB), is written. The
// ordinary writer, with kgo's default, refuses it.
func TestDeadLetterWriter_TopicsOwnLimit(t *testing.T) {
	cfg := testenv.Kafka(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	require.NoError(t, err)
	defer admin.Close()
	limit := "4194304"
	resp, err := kadm.NewClient(admin).AlterTopicConfigs(ctx, []kadm.AlterConfig{{Name: "max.message.bytes", Value: &limit}}, testenv.DeadLetterTopic)
	require.NoError(t, err)
	for _, r := range resp {
		require.NoError(t, r.Err)
	}
	big := func() *kgo.Record {
		return &kgo.Record{Topic: testenv.DeadLetterTopic, Value: make([]byte, 2<<20)}
	}

	w, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	defer w.Close()
	require.ErrorIs(t, w.Write(ctx, big()), kerr.MessageTooLarge)

	dl, err := kafka.NewDeadLetterWriter(ctx, cfg, []string{testenv.DeadLetterTopic})
	require.NoError(t, err)
	defer dl.Close()
	require.NoError(t, dl.Write(ctx, big()))
}
