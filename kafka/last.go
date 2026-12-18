package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ErrNoneAtEnd means ReadLast connected to the topic and read it without error, but found no
// message at the end of any partition: each ends in a transaction marker (as a transactional
// producer's do) or an aborted transaction's records. The topic is readable.
var ErrNoneAtEnd = errors.New("the topic is readable, but no message was found at its end (its last entries are transaction markers)")

// ReadLast returns the newest message in topic: of each partition's last message, the
// one with the latest timestamp (the higher partition on a tie). ok is false if the topic has no
// messages. It reads without a consumer group and commits nothing, so it returns the same message
// each time until a newer one is written. It is for checking settings, not for processing.
//
// A partition whose last offset is a transaction marker, which holds no message, has nothing to
// return from there; ReadLast then waits until ctx's deadline for it and uses the other partitions.
// If none had a message to return, it returns ErrNoneAtEnd: it connected and read without error,
// so the topic is readable, as for a transactional producer's topic.
func ReadLast(ctx context.Context, cfg Config, topic string) (rec Record, ok bool, err error) {
	admin, err := kgo.NewClient(cfg.clientOpts()...)
	if err != nil {
		return Record{}, false, fmt.Errorf("create Kafka client: %w", err)
	}
	defer admin.Close()
	starts, ends, err := listBounds(ctx, kadm.NewClient(admin), topic)
	if err != nil {
		return Record{}, false, err
	}

	// Read each non-empty partition from its last offset.
	assign := map[int32]kgo.Offset{}
	ends.Each(func(end kadm.ListedOffset) {
		start, _ := starts.Lookup(topic, end.Partition)
		if end.Offset > start.Offset {
			assign[end.Partition] = kgo.NewOffset().At(end.Offset - 1)
		}
	})
	if len(assign) == 0 {
		return Record{}, false, nil
	}
	cl, err := kgo.NewClient(cfg.readOpts(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: assign}))...)
	if err != nil {
		return Record{}, false, fmt.Errorf("create Kafka consumer: %w", err)
	}
	defer cl.Close()

	last := map[int32]*kgo.Record{}
	for len(last) < len(assign) {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		for _, fe := range fetches.Errors() {
			return Record{}, false, fmt.Errorf("read partition %d of %q: %w", fe.Partition, topic, fe.Err)
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if _, wanted := assign[r.Partition]; wanted {
				last[r.Partition] = r
			}
		})
	}
	if len(last) == 0 {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return Record{}, false, ErrNoneAtEnd
		}
		return Record{}, false, fmt.Errorf("read the last message of %q: %w", topic, ctx.Err())
	}

	var newest *kgo.Record
	for _, r := range last {
		if newest == nil || r.Timestamp.After(newest.Timestamp) ||
			(r.Timestamp.Equal(newest.Timestamp) && r.Partition > newest.Partition) {
			newest = r
		}
	}
	return toRecord(newest), true, nil
}

// listBounds lists each partition's oldest offset and its end: the last stable offset, the end of
// the committed records, which is all a read-committed client can read.
func listBounds(ctx context.Context, admin *kadm.Client, topic string) (starts, ends kadm.ListedOffsets, err error) {
	starts, err = admin.ListStartOffsets(ctx, topic)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("list start offsets of %q: %w", topic, err)
	}
	ends, err = admin.ListCommittedOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("list end offsets of %q: %w", topic, err)
	}
	return starts, ends, nil
}
