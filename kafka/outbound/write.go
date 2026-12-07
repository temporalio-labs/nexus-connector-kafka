package outbound

import (
	"context"
	"fmt"
	"time"

	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

// DedupeHeader is the header each written message gets. Its value is the same on every attempt
// of one write, so a consumer can drop the copies a retried write leaves.
const DedupeHeader = "dedupe-id"

// topicWriter writes to the topics the Outbound Connector allows.
type topicWriter struct {
	writer  *kafka.Writer
	allowed map[string]bool // KAFKA_TOPICS
}

func newTopicWriter(writer *kafka.Writer, topics []string) *topicWriter {
	allowed := make(map[string]bool, len(topics))
	for _, t := range topics {
		allowed[t] = true
	}
	return &topicWriter{writer: writer, allowed: allowed}
}

// topicNotAllowed is a write to a topic KAFKA_TOPICS doesn't list. Nothing is written. Its message
// never lists the allowed topics: callers needn't learn them.
type topicNotAllowed struct {
	topic string
}

func (e *topicNotAllowed) Error() string {
	return fmt.Sprintf("topic %q isn't one this Outbound Connector writes to", e.topic)
}

// write writes in.Value to in.Topic, in one attempt (see writeOnce), if the topic is allowed, and
// returns the record as written, with where Kafka put it, for the log. The message has no key and
// one header, dedupe-id: kafka-write-<requestID>, built from the Nexus request ID, which is the
// same on every attempt of one operation.
func (w *topicWriter) write(ctx context.Context, requestID string, in kafkaapi.WriteInput) (*kgo.Record, error) {
	if !w.allowed[in.Topic] {
		return nil, &topicNotAllowed{topic: in.Topic}
	}
	dedupe := kgo.RecordHeader{Key: DedupeHeader, Value: []byte("kafka-write-" + requestID)}
	rec := kafka.ToKafkaRecord(in.Topic, nil, in.Value, nil, dedupe)
	if err := w.writeOnce(ctx, rec); err != nil {
		return nil, err
	}
	return rec, nil
}

// defaultHalfway is when the third try starts if ctx has no deadline.
const defaultHalfway = 5 * time.Second

// writeOnce writes rec, trying again within this attempt if it failed with an error kgo marks
// final but a moment later can get past (kafka.RetrySoon): once at once, then, if that is before
// halfway to ctx's deadline, once more at halfway, giving Kafka a few seconds to recover. A
// RetrySoon failure left after the last try is final: the error wraps kafka.ErrRejected.
func (w *topicWriter) writeOnce(ctx context.Context, rec *kgo.Record) error {
	start := time.Now()
	halfway := start.Add(defaultHalfway)
	if d, ok := ctx.Deadline(); ok {
		halfway = start.Add(d.Sub(start) / 2)
	}
	err := w.writer.Write(ctx, rec)
	for try := 2; try <= 3 && kafka.RetrySoon(err); try++ {
		if try == 3 && !waitUntil(ctx, halfway) {
			break
		}
		err = w.writer.Write(ctx, rec)
	}
	if kafka.RetrySoon(err) {
		return fmt.Errorf("%w: %w", kafka.ErrRejected, err)
	}
	return err
}

// waitUntil waits until t, if it is still ahead, and reports whether a try may start then: false
// if t has passed already or ctx ended first.
func waitUntil(ctx context.Context, t time.Time) bool {
	wait := time.Until(t)
	if wait <= 0 {
		return false
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
