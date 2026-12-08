package kafka_test

import (
	"context"
	"crypto/rand"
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
}

// A broker's UNKNOWN_SERVER_ERROR, which kgo marks not retriable but a later attempt can get past,
// isn't Rejected, so the caller's server retries the write. The error is Kafka's.
func TestWriter_UnknownServerErrorIsNotRejected(t *testing.T) {
	cfg, refused := testenv.Refusing(t, func(int32) bool { return true }, kerr.UnknownServerError)
	w, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(w.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	err = w.Write(ctx, &kgo.Record{Topic: testenv.Topic, Value: []byte("a")})
	require.NotErrorIs(t, err, kafka.ErrRejected)
	require.ErrorIs(t, err, kerr.UnknownServerError, "Kafka refused it")
	require.Equal(t, 1, refused(), "kgo doesn't retry it: the caller's server does")
}

// A retriable error Kafka keeps giving, such as NOT_ENOUGH_REPLICAS, comes back as Kafka's own
// error before the context ends, not as "context deadline exceeded", so the caller and the log can
// name it.
func TestWriter_PersistentRetriableErrorIsNamed(t *testing.T) {
	cfg, refused := testenv.Refusing(t, func(int32) bool { return true }, kerr.NotEnoughReplicas)
	w, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(w.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	defer cancel()
	err = w.Write(ctx, &kgo.Record{Topic: testenv.Topic, Value: []byte("a")})
	require.ErrorIs(t, err, kerr.NotEnoughReplicas, "%v", err)
	require.NotErrorIs(t, err, kafka.ErrRejected, "retrying can fix it")
	require.NoError(t, ctx.Err(), "returned before the deadline")
	require.Greater(t, refused(), 1, "kgo retried it first")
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

// The broker, not the client, decides whether a record is too large: a write over kgo's default
// batch limit (about 1 MB) that the topic's max.message.bytes allows is written, by the writer and
// the dead-letter writer, and one over the topic's limit is refused by Kafka for good.
func TestWriter_BrokerDecidesSize(t *testing.T) {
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
	// Random, so compression can't shrink it under a limit.
	record := func(size int) *kgo.Record {
		v := make([]byte, size)
		_, _ = rand.Read(v)
		return &kgo.Record{Topic: testenv.DeadLetterTopic, Value: v}
	}

	w, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	defer w.Close()
	require.NoError(t, w.Write(ctx, record(2<<20)))
	err = w.Write(ctx, record(5<<20))
	require.ErrorIs(t, err, kafka.ErrRejected)
	require.ErrorIs(t, err, kerr.MessageTooLarge)
}

// Writes with no key, sent one at a time, are spread over every partition in turn, not all put on
// one. Writes with a key still go to the partition the key hashes to.
func TestWriter_KeylessWritesSpread(t *testing.T) {
	cfg := testenv.Kafka(t) // Topic has three partitions
	w, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	t.Cleanup(w.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	perPartition := map[int32]int{}
	for i := range 6 {
		rec := &kgo.Record{Topic: testenv.Topic, Value: fmt.Appendf(nil, "%d", i)}
		require.NoError(t, w.Write(ctx, rec))
		perPartition[rec.Partition]++
	}
	require.Equal(t, map[int32]int{0: 2, 1: 2, 2: 2}, perPartition)

	keyed := map[int32]bool{}
	for range 3 {
		rec := &kgo.Record{Topic: testenv.Topic, Key: []byte("k"), Value: []byte("v")}
		require.NoError(t, w.Write(ctx, rec))
		keyed[rec.Partition] = true
	}
	require.Len(t, keyed, 1, "one key, one partition")
}
