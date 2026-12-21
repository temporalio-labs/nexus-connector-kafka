package inbound

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/twmb/franz-go/pkg/kgo"
)

// deadLetterWriter writes records to the dead-letter topic.
type deadLetterWriter interface {
	Write(ctx context.Context, rec *kgo.Record) error
}

// reader reads one consumer's topic as a member of a consumer group and starts one Nexus operation for
// each message, in order. It marks a message done only once it has an operation (or is in the
// dead-letter topic), so a message read again after a crash or rebalance is never lost; its
// operation ID means it starts nothing new.
type reader struct {
	member *kafka.GroupMember
	// join joins the consumer group again, for runRejoining after reading failed.
	join func() (*kafka.GroupMember, error)
	// sender starts each operation, retrying until it starts (see runner.SendToNexus).
	sender          Send
	deadLetters     deadLetterWriter                                   // nil when deleteDeadLetters is set
	identify        func(context.Context) (kafka.TopicIdentity, error) // the topic's current identity
	topic           string
	group           string
	deadLetterTopic string
	// deleteDeadLetters drops undeliverable messages instead of writing them to deadLetterTopic.
	deleteDeadLetters bool
	// byteValues sends each value's bytes as valueBytes instead of its text as value.
	byteValues  bool
	logger      *slog.Logger
	retryDelay  func(attempt int) time.Duration
	rejoinDelay func(attempt int) time.Duration // before joining the group again after reading failed
	// statusInterval is how long the Inbound Connector goes without delivering before it logs a
	// status line, and how often after; 0 for never.
	statusInterval  time.Duration
	partitions      func() []int32 // the partitions this member has, for the status line
	lastDelivered   atomic.Int64   // UnixNano of the last delivery, or of starting
	deliveryStarted atomic.Int64   // UnixNano when the message being delivered was read; 0 between messages
	deadLettering   atomic.Bool    // writing the message being delivered to the dead-letter topic, for the status line
}

// use makes member the reader's member, which it reads, identifies the topic and reports partitions
// with.
func (r *reader) use(member *kafka.GroupMember) {
	r.member = member
	r.identify = member.Identity
	r.partitions = member.Partitions
}

// rejoinBackoff is the delay before a reader whose reading failed joins its group again: 5 seconds,
// doubling, at most 5 minutes.
func rejoinBackoff(attempt int) time.Duration {
	return min(5*time.Second<<min(attempt-1, 6), 5*time.Minute)
}

// runRejoining runs r until ctx ends, then closes its member. When reading fails for good, such as
// for a deleted topic or a failed authorization, it logs why, leaves the group, waits rejoinDelay and
// joins again, so the consumer recovers once the cause is fixed, and the other consumers never stop.
// Leaving commits the messages marked done; one that wasn't is read again. It
// returns an error only for a bug in sending (see errSendFailed), which stops the program.
func (r *reader) runRejoining(ctx context.Context) error {
	for attempt := 1; ; attempt++ {
		started := time.Now()
		err := r.run(ctx)
		r.member.Close()
		if err == nil {
			return nil
		}
		if errors.Is(err, errSendFailed) {
			return err
		}
		if time.Since(started) > r.rejoinDelay(attempt) {
			attempt = 1 // it ran for a while: this is a new failure, not the last one again
		}
		for {
			delay := r.rejoinDelay(attempt)
			r.logger.Error("Reading the topic failed, so this consumer left its consumer group; it joins again after a delay. "+
				"Other consumers carry on", "group", r.group, "attempt", attempt, "retryIn", delay.String(), "error", err)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return nil
			}
			member, joinErr := r.join()
			if joinErr == nil {
				r.use(member)
				break
			}
			err = joinErr
			attempt++
		}
	}
}

// run streams until ctx ends, then returns nil. It returns an error only if Kafka can't be read.
func (r *reader) run(ctx context.Context) error {
	r.lastDelivered.Store(time.Now().UnixNano())
	r.deliveryStarted.Store(0)
	if r.statusInterval > 0 {
		// Stopped before run returns, since runRejoining then changes the member it reports on.
		statusCtx, stopStatus := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); r.reportStatus(statusCtx) }()
		defer func() { stopStatus(); <-done }()
	}
	for {
		msg, err := r.member.Next(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		r.deliveryStarted.Store(time.Now().UnixNano())
		source, err := r.source(ctx)
		if err == nil {
			err = r.deliver(ctx, source, msg.Record)
		}
		r.deliveryStarted.Store(0)
		if err != nil {
			if ctx.Err() != nil {
				return nil // stopping; the message isn't marked, so it is delivered again
			}
			return err // errSendFailed
		}
		r.member.Done(msg)
		r.lastDelivered.Store(time.Now().UnixNano())
		r.logger.Debug("Delivered message", "partition", msg.Record.Partition, "offset", msg.Record.Offset)
	}
}

// errNotUTF8 is the dead-letter reason for a message whose value can't be sent as a string.
var errNotUTF8 = errors.New("the message's value is not valid UTF-8, and the operation's input is a string (set byteValues to true to receive bytes)")

// errSendFailed marks an error from the sender that is neither ctx's nor ErrMessageCannotBeSent: a
// bug in the connector, such as a receiver ListInboundNexusReceivers didn't list. It stops the
// program rather than drop messages.
var errSendFailed = errors.New("sending the message to Nexus failed")

// deliver starts the operation for rec, whose input is rec's value and nothing else: as a string
// (value), or with byteValues as bytes (valueBytes). The sender retries until it starts or ctx
// ends. A message that can never be sent, such as one too large, or without byteValues one whose
// value isn't valid UTF-8, goes to the dead-letter topic. It returns an error if ctx ends first,
// or one wrapping errSendFailed.
func (r *reader) deliver(ctx context.Context, source string, rec kafka.Record) error {
	var input kafkaapi.ReceiveInput
	switch {
	case r.byteValues:
		input.ValueBytes = rec.Value // never nil: a tombstone's is empty, so it is sent as "", not left out
	case utf8.Valid(rec.Value):
		input.Value = new(string(rec.Value))
	default:
		return r.deadLetter(ctx, rec, errNotUTF8)
	}
	id := operationID(source, rec)
	err := r.sender(ctx, runner.MessageForNexus{
		OperationID: id,
		Input:       input,
		Summary:     fmt.Sprintf("Kafka %s/%d/%d", rec.Topic, rec.Partition, rec.Offset),
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, runner.ErrMessageCannotBeSent):
		r.logger.Error("The operation was refused", "operationID", id, "error", err)
		return r.deadLetter(ctx, rec, err)
	case ctx.Err() != nil:
		return ctx.Err()
	}
	return fmt.Errorf("%w: %w", errSendFailed, err)
}

// deadLetter writes rec to the dead-letter topic, retrying until it is written or ctx ends: the
// message is marked done once this returns, so it must not be dropped. If Kafka refuses the dead letter
// for good, such as MESSAGE_TOO_LARGE, it writes one without the message's value, key and headers
// instead, so the stream moves on and the dead-letter topic still records where the message is; only
// if Kafka refuses that too does it keep retrying. With deleteDeadLetters, it deletes rec instead: it
// logs it and returns, so the message is marked done and never delivered. It stays in Kafka until
// retention removes it.
func (r *reader) deadLetter(ctx context.Context, rec kafka.Record, reason error) error {
	if r.deleteDeadLetters {
		r.logger.Error("Deleting a message that can't be delivered (deleteDeadLetters)",
			"partition", rec.Partition, "offset", rec.Offset, "reason", reason)
		return nil
	}
	r.logger.Error("Sending message to the dead-letter topic", "partition", rec.Partition, "offset", rec.Offset, "deadLetterTopic", r.deadLetterTopic, "reason", reason)
	r.deadLettering.Store(true)
	defer r.deadLettering.Store(false)
	dl := kafka.DeadLetter(r.deadLetterTopic, rec, r.group, reason)
	for attempt := 1; ; attempt++ {
		err := r.deadLetters.Write(ctx, dl)
		if err == nil {
			return nil
		}
		if refused := refusedForGood(err); refused != nil {
			withoutValue := kafka.DeadLetterWithoutValue(r.deadLetterTopic, rec, r.group,
				fmt.Errorf("%w; written without its value, key and headers, since Kafka refused the dead letter with them for good: %s", reason, refused.Message))
			err = r.deadLetters.Write(ctx, withoutValue)
			if err == nil {
				r.logger.Error("Kafka refused the dead letter for good, so it was written without the message's value, key and headers; "+
					"read the message from its topic while retention keeps it", "partition", rec.Partition, "offset", rec.Offset,
					"deadLetterTopic", r.deadLetterTopic, "valueSize", len(rec.Value), "reason", reason)
				return nil
			}
		}
		if refusedForGood(err) != nil {
			// Retrying won't change it, but the message must not be dropped: the consumer waits here,
			// not marked done, until the topic is fixed and the Inbound Connector restarted.
			r.logger.Error("Kafka refused the dead letter for good, even without the message's value, so this consumer can't go on: "+
				"fix the dead-letter topic (such as its permissions), then restart, or set deleteDeadLetters; retrying",
				"attempt", attempt, "deadLetterTopic", r.deadLetterTopic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
		} else {
			r.logger.Error("Could not write to the dead-letter topic; retrying", "attempt", attempt,
				"deadLetterTopic", r.deadLetterTopic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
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

// refusedForGood is err, from writing a dead letter, if it says Kafka refused it for good: a
// non-retryable handler error, which kafka.Writer.Write returns then. Otherwise it is nil.
func refusedForGood(err error) *nexus.HandlerError {
	var he *nexus.HandlerError
	if errors.As(err, &he) && !he.Retryable() {
		return he
	}
	return nil
}
