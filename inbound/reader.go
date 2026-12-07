package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexussend"
	"github.com/twmb/franz-go/pkg/kgo"
)

// commitTimeout bounds committing a delivered message.
const commitTimeout = 10 * time.Second

// deadLetterWriter writes records to the dead-letter topic.
type deadLetterWriter interface {
	Write(ctx context.Context, rec *kgo.Record) error
}

// reader reads one consumer's topic as a member of a consumer group and starts one Nexus operation for
// each message, one message at a time. It commits a message only after it has an operation (or is
// in the dead-letter topic), so a crash means messages are delivered again, never lost.
type reader struct {
	member *kafka.GroupMember
	// sender starts each operation, retrying until it starts. It returns an error only if the input is refused as too large or ctx ends.
	sender          nexussend.Sender
	deadLetters     deadLetterWriter                                   // nil when deleteDeadLetters is set
	identify        func(context.Context) (kafka.TopicIdentity, error) // the topic's current identity
	topic           string
	group           string
	deadLetterTopic string
	// deleteDeadLetters drops undeliverable messages instead of writing them to deadLetterTopic.
	deleteDeadLetters bool
	logger            *slog.Logger
	retryDelay        func(attempt int) time.Duration
	// statusInterval is how long the Inbound Connector goes without delivering before it logs a
	// status line, and how often after; 0 for never.
	statusInterval  time.Duration
	partitions      func() []int32 // the partitions this member has, for the status line
	lastDelivered   atomic.Int64   // UnixNano of the last delivery, or of starting
	deliveryStarted atomic.Int64   // UnixNano when the message being delivered was read; 0 between messages
}

// run streams until ctx ends, then returns nil. It returns an error only if Kafka can't be read.
func (r *reader) run(ctx context.Context) error {
	r.lastDelivered.Store(time.Now().UnixNano())
	r.deliveryStarted.Store(0)
	if r.statusInterval > 0 {
		go r.reportStatus(ctx)
	}
	for {
		msg, err := r.member.Next(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		if !msg.Empty() {
			r.deliveryStarted.Store(time.Now().UnixNano())
		}
		err = r.deliverBeforeRebalance(ctx, msg)
		r.deliveryStarted.Store(0)
		if err != nil {
			if ctx.Err() != nil {
				return nil // stopping; the message isn't committed, so it is delivered again
			}
			// A rebalance is waiting, and Kafka removes a member that holds one up too long.
			r.logger.Warn("A rebalance is waiting; releasing the message, which will be delivered again",
				"partition", msg.Record.Partition, "offset", msg.Record.Offset)
			r.member.Release(msg)
			continue
		}
		// Commit even if the Inbound Connector is stopping, so a clean stop doesn't deliver a
		// delivered message again.
		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		err = r.member.Commit(commitCtx, msg)
		cancel()
		if msg.Empty() {
			continue
		}
		if err != nil {
			// Delivered but not committed. If this Inbound Connector keeps the partition, its next
			// commit covers this message too. If the partition moves to another Inbound Connector, or
			// this one restarts, the message is delivered again, to the same operation ID, which
			// doesn't start it again.
			r.logger.Warn("Commit failed; this message may be read again", "partition", msg.Record.Partition,
				"offset", msg.Record.Offset, "error", err)
		}
		r.lastDelivered.Store(time.Now().UnixNano())
		r.logger.Debug("Delivered message", "partition", msg.Record.Partition, "offset", msg.Record.Offset)
	}
}

// deliverBeforeRebalance delivers msg, giving up if a rebalance is waiting. It returns an error if
// ctx ends or it gave up.
func (r *reader) deliverBeforeRebalance(ctx context.Context, msg kafka.Message) error {
	if msg.Empty() {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-r.member.RebalanceWanted():
			cancel()
		case <-ctx.Done():
		}
	}()
	source, err := r.source(ctx)
	if err != nil {
		return err
	}
	return r.deliver(ctx, source, msg.Record)
}

// errNotUTF8 is the dead-letter reason for a message whose value can't be sent as a string.
var errNotUTF8 = errors.New("the message's value is not valid UTF-8, and the operation's input is a string")

// deliver starts the operation for rec, whose input is rec's value as a string and nothing else. The sender retries
// until it starts or ctx ends. A message whose value isn't valid UTF-8, or that the server refuses
// as too large, goes to the dead-letter topic. It returns an error only if ctx ends first.
func (r *reader) deliver(ctx context.Context, source string, rec kafka.Record) error {
	if !utf8.Valid(rec.Value) {
		return r.deadLetter(ctx, rec, errNotUTF8)
	}
	id := operationID(source, rec)
	err := r.sender.Send(ctx, nexussend.Operation{
		ID:      id,
		Input:   kafkaapi.ReceiveInput{Value: string(rec.Value)},
		Summary: fmt.Sprintf("Kafka %s/%d/%d", rec.Topic, rec.Partition, rec.Offset),
	})
	if errors.Is(err, nexussend.ErrTooLarge) {
		r.logger.Error("The operation was refused", "operationID", id, "error", err)
		return r.deadLetter(ctx, rec, err)
	}
	return err
}

// deadLetter writes rec to the dead-letter topic, retrying until it is written or ctx ends: the
// message is committed once this returns, so it must not be dropped. With deleteDeadLetters, it
// deletes rec instead: it logs it and returns, so the message is committed and never delivered. It stays in Kafka until retention removes it.
func (r *reader) deadLetter(ctx context.Context, rec kafka.Record, reason error) error {
	if r.deleteDeadLetters {
		r.logger.Error("Deleting a message that can't be delivered (deleteDeadLetters)",
			"partition", rec.Partition, "offset", rec.Offset, "reason", reason)
		return nil
	}
	r.logger.Error("Sending message to the dead-letter topic", "partition", rec.Partition, "offset", rec.Offset, "deadLetterTopic", r.deadLetterTopic, "reason", reason)
	dl := kafka.DeadLetter(r.deadLetterTopic, rec, r.group, reason)
	for attempt := 1; ; attempt++ {
		err := r.deadLetters.Write(ctx, dl)
		if err == nil {
			return nil
		}
		if errors.Is(err, kafka.ErrRejected) {
			// Retrying won't change it, but the message must not be dropped: the consumer waits here,
			// uncommitted, until the topic is fixed and the Inbound Connector restarted.
			r.logger.Error("Kafka refused the dead letter for good, so this consumer can't go on: fix the dead-letter topic "+
				"(for MESSAGE_TOO_LARGE, raise its max.message.bytes to at least the topic's), then restart, or set deleteDeadLetters; retrying",
				"attempt", attempt, "deadLetterTopic", r.deadLetterTopic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
		} else {
			r.logger.Error("Could not write to the dead-letter topic; retrying", "attempt", attempt, "error", err)
		}
		if err := r.sleep(ctx, attempt); err != nil {
			return err
		}
	}
}

func (r *reader) sleep(ctx context.Context, attempt int) error {
	select {
	case <-time.After(r.retryDelay(attempt)):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
