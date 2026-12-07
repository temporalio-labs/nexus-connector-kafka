package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ErrRejected means Kafka refused a write for a reason that retrying won't change, such as a
// record larger than the broker allows.
var ErrRejected = errors.New("kafka rejected the write")

// Writer writes records and waits for the brokers to acknowledge them.
type Writer struct {
	client *kgo.Client
}

// writerMetadataMinAge is how soon the writer may refresh metadata again. After a retryable
// produce error (a leader moving, too few in-sync replicas), kgo refreshes metadata before
// retrying and checks the context only then; at kgo's default of 5 seconds, a write runs up to
// 5 seconds past its context's deadline, past the Nexus request it answers.
const writerMetadataMinAge = 250 * time.Millisecond

// NewWriter connects to the brokers in cfg.
func NewWriter(cfg Config) (*Writer, error) {
	client, err := kgo.NewClient(cfg.clientOpts(kgo.MetadataMinAge(writerMetadataMinAge))...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Writer{client: client}, nil
}

// defaultMaxMessageBytes is kgo's default limit on a record batch, and Kafka's on a message.
const defaultMaxMessageBytes = 1_000_012

// NewDeadLetterWriter connects to the brokers in cfg, as NewWriter does, allowing a record in each
// of topics as large as that topic's max.message.bytes: a dead letter is the record read, which
// Kafka accepted, plus headers, so kgo's default limit (about 1 MB) would refuse a larger one that
// its topic allows. It reads the topics' settings from Kafka, so call it once they exist. If it
// can't (such as without permission to describe their configs), it logs a warning and uses kgo's
// default.
func NewDeadLetterWriter(ctx context.Context, cfg Config, topics []string) (*Writer, error) {
	limits, err := maxMessageBytes(ctx, cfg, topics)
	if err != nil {
		slog.Warn("Can't read the dead-letter topics' max.message.bytes, so dead letters over about 1 MB will be refused",
			"topics", strings.Join(topics, ","), "error", err)
	}
	limit := func(topic string) int32 {
		if v, ok := limits[topic]; ok {
			return v
		}
		return defaultMaxMessageBytes
	}
	client, err := kgo.NewClient(cfg.clientOpts(kgo.MetadataMinAge(writerMetadataMinAge), kgo.ProducerBatchMaxBytesFn(limit))...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Writer{client: client}, nil
}

// maxMessageBytes is each topic's max.message.bytes, as Kafka reports it (the broker's default
// when the topic sets none), within the range kgo accepts.
func maxMessageBytes(ctx context.Context, cfg Config, topics []string) (map[string]int32, error) {
	admin, err := kgo.NewClient(cfg.clientOpts()...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka client: %w", err)
	}
	defer admin.Close()
	configs, err := kadm.NewClient(admin).DescribeTopicConfigs(ctx, topics...)
	if err != nil {
		return nil, fmt.Errorf("read the settings of topics %v: %w", topics, err)
	}
	limits := make(map[string]int32, len(topics))
	for _, rc := range configs {
		if rc.Err != nil {
			return nil, fmt.Errorf("read the settings of topic %q: %w", rc.Name, rc.Err)
		}
		for _, c := range rc.Configs {
			if c.Key != "max.message.bytes" || c.Value == nil {
				continue
			}
			v, err := strconv.ParseInt(*c.Value, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("topic %q's max.message.bytes, %q, isn't a number", rc.Name, *c.Value)
			}
			limits[rc.Name] = int32(min(max(v, 512), 1<<30))
		}
	}
	return limits, nil
}

// Write writes rec and waits for Kafka to acknowledge it. On success Kafka has set rec's partition
// and offset. The error wraps ErrRejected if retrying won't change it (see Rejected); RetrySoon
// says whether an attempt a moment later is worth making.
func (w *Writer) Write(ctx context.Context, rec *kgo.Record) error {
	err := w.client.ProduceSync(ctx, rec).FirstErr()
	if err != nil && final(err) && !RetrySoon(err) {
		return fmt.Errorf("%w: %w", ErrRejected, err)
	}
	return err
}

// retriedSoon are errors kgo marks not retriable that an attempt a moment later can still get
// past: a broker's unexpected internal error, which a broker restart or a leader move can cause,
// and the idempotent producer's sequence and epoch bookkeeping, which kgo resets.
var retriedSoon = []*kerr.Error{
	kerr.UnknownServerError,
	kerr.OutOfOrderSequenceNumber,
	kerr.DuplicateSequenceNumber,
	kerr.InvalidProducerEpoch,
}

// final reports whether err is a Kafka error kgo marks not retriable.
func final(err error) bool {
	var ke *kerr.Error
	return errors.As(err, &ke) && !ke.Retriable
}

// RetrySoon reports whether err is one of retriedSoon: an error kgo marks final that an attempt a
// moment later can still get past. Such a failure is worth retrying now, a few times at most, and
// is final if it persists.
func RetrySoon(err error) bool {
	var ke *kerr.Error
	return errors.As(err, &ke) && slices.Contains(retriedSoon, ke)
}

// Close closes the writer's connections.
func (w *Writer) Close() {
	w.client.Close()
}
