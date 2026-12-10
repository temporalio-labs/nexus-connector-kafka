package outbound

import (
	"context"
	"fmt"

	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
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
// never lists the allowed topics: callers needn't learn them. The topic is the caller's, of any
// length, so the message clips it (truncate).
type topicNotAllowed struct {
	topic string
}

func (e *topicNotAllowed) Error() string {
	return fmt.Sprintf("topic %q isn't one this Outbound Connector writes to", truncate(e.topic))
}

// write writes in.Value, as its UTF-8 bytes, or in.ValueBytes's bytes (decodeInput allows only
// one of them) to in.Topic, once, if the topic is allowed, and
// returns the record as written, with where Kafka put it, for the log. The message has no key, so
// the writer spreads writes over the topic's partitions in turn, and one header,
// dedupe-id: kafka-write-<requestID>, built from the Nexus request ID, which is the same on every
// attempt of one operation.
func (w *topicWriter) write(ctx context.Context, requestID string, in kafkaapi.WriteInput) (*kgo.Record, error) {
	if !w.allowed[in.Topic] {
		return nil, &topicNotAllowed{topic: in.Topic}
	}
	dedupe := kgo.RecordHeader{Key: DedupeHeader, Value: []byte("kafka-write-" + requestID)}
	value := in.ValueBytes
	if in.Value != nil {
		value = []byte(*in.Value)
	}
	rec := kafka.ToKafkaRecord(in.Topic, nil, value, nil, dedupe)
	if err := w.writer.Write(ctx, rec); err != nil {
		return nil, err
	}
	return rec, nil
}
