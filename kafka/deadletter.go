package kafka

import (
	"fmt"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Headers a dead letter gets, after the original message's own.
const (
	// DeadLetterReasonHeader says why the message couldn't be delivered.
	DeadLetterReasonHeader = "dead-letter-reason"
	// DeadLetterSourceHeader is where the message was: topic/partition/offset.
	DeadLetterSourceHeader = "dead-letter-source"
	// DeadLetterGroupHeader is the consumer group that couldn't deliver it.
	DeadLetterGroupHeader = "dead-letter-group"
	// DeadLetterValueSizeHeader is the original value's size in bytes, on a dead letter without it
	// (DeadLetterWithoutValue).
	DeadLetterValueSizeHeader = "dead-letter-value-size"
)

// DeadLetter is rec as a record for the dead-letter topic: the same key, value, and headers, plus
// headers saying where it came from and why it couldn't be delivered. A tombstone stays one.
func DeadLetter(deadLetterTopic string, rec Record, group string, reason error) *kgo.Record {
	dl := ToKafkaRecord(deadLetterTopic, rec.Key, rec.Value, rec.Headers,
		kgo.RecordHeader{Key: DeadLetterReasonHeader, Value: []byte(reason.Error())},
		kgo.RecordHeader{Key: DeadLetterSourceHeader, Value: fmt.Appendf(nil, "%s/%d/%d", rec.Topic, rec.Partition, rec.Offset)},
		kgo.RecordHeader{Key: DeadLetterGroupHeader, Value: []byte(group)},
	)
	if rec.Tombstone {
		dl.Value = nil
	}
	return dl
}

// DeadLetterWithoutValue is a dead letter for rec when Kafka refused the whole one for good, such as
// one too large for the dead-letter topic: no key, value or headers of the original, only where it
// was (DeadLetterSourceHeader), its value's size, the group, and why, so the dead-letter topic still
// records that the message wasn't delivered. The original stays in its topic until retention
// removes it.
func DeadLetterWithoutValue(deadLetterTopic string, rec Record, group string, reason error) *kgo.Record {
	return ToKafkaRecord(deadLetterTopic, nil, []byte{}, nil, // empty, not null: a null value is a tombstone
		kgo.RecordHeader{Key: DeadLetterReasonHeader, Value: []byte(reason.Error())},
		kgo.RecordHeader{Key: DeadLetterSourceHeader, Value: fmt.Appendf(nil, "%s/%d/%d", rec.Topic, rec.Partition, rec.Offset)},
		kgo.RecordHeader{Key: DeadLetterGroupHeader, Value: []byte(group)},
		kgo.RecordHeader{Key: DeadLetterValueSizeHeader, Value: strconv.AppendInt(nil, int64(len(rec.Value)), 10)},
	)
}
