package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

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

// writerRecordRetries is how many times kgo retries a record before failing it with Kafka's last
// error. kgo's default is to retry until the context ends, which returns only "context deadline
// exceeded" and hides Kafka's error. Four retries take about 1 second for an error Kafka answers
// (with writerMetadataMinAge), well within a Nexus request; the caller's server retries after
// that, with its own backoff. For brokers that can't be reached, the first write fails after about
// 3.5 seconds with the dial error; later ones may reach their deadline first, as kgo's backoff
// between dials grows to 5 seconds (kgo logs each dial error). kgo keeps
// retrying past this, until the context ends, when it can't tell whether Kafka wrote the record
// (REQUEST_TIMED_OUT, NOT_ENOUGH_REPLICAS_AFTER_APPEND).
const writerRecordRetries = 4

// writerMaxBatchBytes is kgo's limit on a record batch, raised from its default of 1,000,012 so
// that the broker, which checks a batch's compressed size against the topic's max.message.bytes,
// decides what is too large, not the client, which checks the size before compression. It is
// kgo's default limit on a request (BrokerMaxWriteBytes), which kgo requires it not to exceed, and
// Kafka's default socket.request.max.bytes, above which a broker closes the connection.
const writerMaxBatchBytes = 100 << 20

// NewWriter connects to the brokers in cfg.
func NewWriter(cfg Config) (*Writer, error) {
	client, err := kgo.NewClient(cfg.clientOpts(
		kgo.MetadataMinAge(writerMetadataMinAge),
		kgo.RecordRetries(writerRecordRetries),
		kgo.ProducerBatchMaxBytes(writerMaxBatchBytes),
		kgo.RecordPartitioner(roundRobinKeyless{}),
	)...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return &Writer{client: client}, nil
}

// roundRobinKeyless puts a record with a key on the partition its key hashes to, as kgo's default
// does, and spreads records with no key over the partitions in turn. kgo's default keeps keyless
// records on one partition until it has buffered 64 KiB for it, and since each write sends one
// record and waits, every write landed on the same partition: one hot partition, and a consumer
// group could give the work to only one consumer.
type roundRobinKeyless struct{}

func (roundRobinKeyless) ForTopic(topic string) kgo.TopicPartitioner {
	return &roundRobinKeylessTopic{keyed: kgo.StickyKeyPartitioner(nil).ForTopic(topic)}
}

// roundRobinKeylessTopic is roundRobinKeyless for one topic. kgo calls it for one record at a time.
type roundRobinKeylessTopic struct {
	keyed kgo.TopicPartitioner // kgo's key hashing (murmur2, as Kafka's own clients)
	next  int
}

func (p *roundRobinKeylessTopic) RequiresConsistency(r *kgo.Record) bool { return r.Key != nil }

func (p *roundRobinKeylessTopic) Partition(r *kgo.Record, n int) int {
	if r.Key != nil {
		return p.keyed.Partition(r, n)
	}
	if p.next >= n {
		p.next = 0
	}
	partition := p.next
	p.next++
	return partition
}

// Write writes rec and waits for Kafka to acknowledge it. On success Kafka has set rec's partition
// and offset. The error is Kafka's own when Kafka refused the record, and wraps ErrRejected if
// retrying won't change it.
func (w *Writer) Write(ctx context.Context, rec *kgo.Record) error {
	err := w.client.ProduceSync(ctx, rec).FirstErr()
	if err != nil && final(err) {
		return fmt.Errorf("%w: %w", ErrRejected, err)
	}
	return err
}

// retryableAnyway are errors kgo marks not retriable that a later attempt can still get past: a
// broker's unexpected internal error, which a broker restart or a leader move can cause, and the
// idempotent producer's sequence and epoch bookkeeping, which kgo resets.
var retryableAnyway = []*kerr.Error{
	kerr.UnknownServerError,
	kerr.OutOfOrderSequenceNumber,
	kerr.DuplicateSequenceNumber,
	kerr.InvalidProducerEpoch,
}

// final reports whether err is a Kafka error kgo marks not retriable, other than retryableAnyway.
func final(err error) bool {
	var ke *kerr.Error
	return errors.As(err, &ke) && !ke.Retriable && !slices.Contains(retryableAnyway, ke)
}

// Close closes the writer's connections.
func (w *Writer) Close() {
	w.client.Close()
}
