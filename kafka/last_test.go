package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func readLast(t *testing.T, cfg Config) (string, int64, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec, ok, err := ReadLast(ctx, cfg, testTopic)
	require.NoError(t, err)
	return string(rec.Value), rec.Partition, ok
}

func TestReadLast_EmptyTopic(t *testing.T) {
	cfg := newCluster(t)
	_, _, ok := readLast(t, cfg)
	require.False(t, ok)
}

func TestReadLast_ReturnsTheNewestMessageEveryTime(t *testing.T) {
	cfg := newCluster(t)
	start := time.Now()
	produceAt(t, cfg, 0, start, "p0 first", "p0 second")
	produceAt(t, cfg, 2, start.Add(time.Second), "p2 only")
	produceAt(t, cfg, 1, start.Add(2*time.Second), "p1 first", "p1 newest")

	for range 3 {
		value, partition, ok := readLast(t, cfg)
		require.True(t, ok)
		require.Equal(t, "p1 newest", value)
		require.EqualValues(t, 1, partition)
	}

	// A newer message on another partition replaces it.
	produceAt(t, cfg, 0, start.Add(3*time.Second), "p0 newest")
	value, _, _ := readLast(t, cfg)
	require.Equal(t, "p0 newest", value)
}

func TestReadLast_UnknownTopic(t *testing.T) {
	cfg := newCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _, err := ReadLast(ctx, cfg, "missing")
	require.ErrorContains(t, err, "UNKNOWN_TOPIC_OR_PARTITION")
}

// A topic whose partitions end in transaction markers, as every transactional producer's do, has
// no message at its end to return. ReadLast connected and read without error, so it reports
// ErrNoneAtEnd, not a failure, once ctx ends.
func TestReadLast_EndsInTransactionMarker(t *testing.T) {
	cfg := newCluster(t)
	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.TransactionalID("readlast-test"),
		kgo.DefaultProduceTopic(testTopic), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	defer producer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	require.NoError(t, producer.BeginTransaction())
	require.NoError(t, producer.ProduceSync(ctx, &kgo.Record{Partition: 0, Value: []byte("committed")}).FirstErr())
	require.NoError(t, producer.EndTransaction(ctx, kgo.TryCommit))

	readCtx, readCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer readCancel()
	_, ok, err := ReadLast(readCtx, cfg, testTopic)
	require.ErrorIs(t, err, ErrNoneAtEnd)
	require.False(t, ok)
}
