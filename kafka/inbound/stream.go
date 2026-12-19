// Package inbound is the Inbound Connector: the steps the runner takes to run it (runnersteps.go)
// and its read loop. For each consumer, it joins a Kafka consumer group and sends each message to
// the consumer's Nexus receiver, in order, marking a message for commit only once it is sent or in
// the dead-letter topic. The runner starts each operation (runner.SendToNexus): this package is
// only about Kafka.
package inbound

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/temporalio/nexus-connector-kafka/config"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
)

// Send sends one message to a consumer's receiver: runner.SendToNexus with the receiver filled in.
type Send func(ctx context.Context, m runner.MessageForNexus) error

// Receiver is the Nexus operation consumer's messages go to.
func Receiver(consumer config.Consumer) runner.InboundNexusReceiver {
	return runner.InboundNexusReceiver{
		Endpoint:         consumer.Endpoint,
		Service:          consumer.Service,
		Operation:        consumer.Operation,
		OperationTimeout: consumer.OperationTimeout,
	}
}

// Config is what Stream needs besides the consumers' receivers.
type Config struct {
	Kafka     kafka.Config
	Consumers []config.Consumer
	// StatusInterval is how long a consumer goes without delivering before it logs a status line,
	// and how often after; 0 for never.
	StatusInterval time.Duration
	// DeadLetters writes every consumer's dead letters; nil if every consumer deletes them.
	DeadLetters *kafka.Writer
}

// NeedsDeadLetterWriter reports whether any consumer writes dead letters to a topic.
func NeedsDeadLetterWriter(consumers []config.Consumer) bool {
	return slices.ContainsFunc(consumers, func(c config.Consumer) bool { return !c.DeleteDeadLetters })
}

// Stream joins every consumer's group and streams its topic until ctx ends, sending each message
// with sendToNexus to the consumer's Receiver. It returns nil once ctx ends, after every member has
// left its group, so leaving hands this Inbound Connector's partitions to the others at once. It
// returns an error if a group can't be joined, or for a bug in sending, which stops the program.
func Stream(ctx context.Context, cfg Config, sendToNexus runner.SendToNexus) error {
	var readers []*reader
	for _, consumer := range cfg.Consumers {
		logger := slog.Default().With("topic", consumer.Topic)
		receiver := Receiver(consumer)
		send := func(ctx context.Context, m runner.MessageForNexus) error { return sendToNexus(ctx, receiver, m) }
		r, err := newReader(cfg, consumer, send, logger)
		if err != nil {
			for _, r := range readers {
				r.member.Close()
			}
			return err
		}
		readers = append(readers, r)
		logger.Info("Streaming topic", "consumer", Describe(consumer))
	}
	return runReaders(ctx, readers)
}

// newReader joins the consumer's Kafka consumer group and returns a reader for it.
func newReader(cfg Config, consumer config.Consumer, send Send, logger *slog.Logger) (*reader, error) {
	join := func() (*kafka.GroupMember, error) {
		return kafka.NewGroupMember(cfg.Kafka, consumer.Topic, consumer.Group, consumer.StartFrom)
	}
	member, err := join()
	if err != nil {
		return nil, err
	}
	r := &reader{
		join:              join,
		sender:            send,
		topic:             consumer.Topic,
		group:             consumer.Group,
		deadLetterTopic:   consumer.DeadLetterTopic,
		deleteDeadLetters: consumer.DeleteDeadLetters,
		byteValues:        consumer.ByteValues,
		logger:            logger,
		retryDelay:        backoff,
		rejoinDelay:       rejoinBackoff,
		statusInterval:    cfg.StatusInterval,
	}
	r.use(member)
	if !consumer.DeleteDeadLetters {
		r.deadLetters = cfg.DeadLetters
	}
	return r, nil
}

// runReaders runs every reader at once until ctx ends. A reader that fails rejoins its group by
// itself (runRejoining), so one consumer's failure never stops the others. Each reader's member
// leaves its group before runReaders returns. A bug in sending stops every reader, and runReaders
// returns it.
func runReaders(ctx context.Context, readers []*reader) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	for _, r := range readers {
		wg.Go(func() {
			if err := r.runRejoining(ctx); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("topic %q: %w", r.topic, err))
				mu.Unlock()
				cancel()
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// backoff is the delay before retrying the topic's identity or a dead letter: one second,
// doubling, at most 30 seconds.
func backoff(attempt int) time.Duration {
	return min(time.Second<<min(attempt-1, 5), 30*time.Second)
}

// Describe is consumer, resolved, in one line, for the log and the setup page.
func Describe(c config.Consumer) string {
	deadLetters := fmt.Sprintf("dead letters to %q", c.DeadLetterTopic)
	if c.DeleteDeadLetters {
		deadLetters = "dead letters deleted"
	}
	return fmt.Sprintf("topic %q to endpoint %q (%s/%s), group %q, start from %s, one operation per message (input: %s), "+
		"operations allowed %s, %s", c.Topic, c.Endpoint, c.Service, c.Operation, c.Group, c.StartFrom, c.Input(),
		c.OperationTimeout, deadLetters)
}
