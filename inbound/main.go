// Command inbound is the Inbound Connector. It streams the topics its consumers name into Temporal:
// for each consumer, it joins a consumer group and starts one standalone Nexus operation per message,
// one message at a time, through the consumer's Nexus endpoint. It only sends messages in: it doesn't wait for
// results. Run several to share the topics' partitions; every process runs every consumer.
//
// Settings come from the environment: every variable it reads is listed in setup.Inbound, and the
// consumers are JSON in INBOUND_CONFIG or INBOUND_CONFIG_FILE (setup.ConsumerFields). It connects to
// Temporal with the standard TEMPORAL_* variables and the temporal CLI's profile file; one of
// them must set the namespace, and each consumer its group, service and operation: none has a default.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"syscall"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexussend"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/startup"
	"github.com/temporalio/nexus-connector-kafka/setup"
	"go.temporal.io/sdk/client"
	"golang.org/x/sync/errgroup"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
	log.Print("Stopped")
}

// run streams until interrupted. It returns only after closing its connections, so leaving the
// groups hands this Inbound Connector's partitions to the others at once, even when it stops on an
// error.
func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	env := settings.OS()
	s := startup.New("Inbound Connector", env)
	cfg, err := configFrom(env)
	s.Config(err)
	opts, c := s.Temporal()
	if err := s.Problems(); err != nil {
		return err
	}
	defer c.Close()

	// Logged before waiting for Kafka, so it shows even if Kafka is slow to answer.
	log.Print(cfg.report(env, opts))
	// Every consumer's topics, sources and dead-letter topics, before any consumer starts.
	topics := setup.Topics(cfg.consumers)
	if err := s.Ready(ctx, func(ctx context.Context) error { return kafka.ConnectAtStartup(ctx, cfg.kafka, topics) }); err != nil {
		if errors.Is(err, startup.ErrStopped) {
			return nil
		}
		return err
	}

	var deadLetters *kafka.Writer
	if slices.ContainsFunc(cfg.consumers, func(r setup.Consumer) bool { return !r.DeleteDeadLetters }) {
		if deadLetters, err = kafka.NewDeadLetterWriter(ctx, cfg.kafka, deadLetterTopics(cfg.consumers)); err != nil {
			return err
		}
		defer deadLetters.Close()
	}
	var readers []*reader
	for _, consumer := range cfg.consumers {
		logger := slog.Default().With("topic", consumer.Topic)
		sender, err := newSender(c, consumer, logger)
		if err == nil {
			var r *reader
			r, err = newReader(cfg, consumer, sender, deadLetters, logger)
			readers = append(readers, r)
		}
		if err != nil {
			for _, r := range readers {
				if r != nil {
					r.member.Close()
				}
			}
			return err
		}
		log.Printf("Streaming topic %q as group %q to endpoint %q, operation %s/%s",
			consumer.Topic, consumer.Group, consumer.Endpoint, consumer.Service, consumer.Operation)
	}
	return runReaders(ctx, readers)
}

// newReader joins the consumer's Kafka consumer group and returns a reader for it.
func newReader(cfg config, consumer setup.Consumer, sender nexussend.Sender, deadLetters *kafka.Writer, logger *slog.Logger) (*reader, error) {
	member, err := kafka.NewGroupMember(cfg.kafka, consumer.Topic, consumer.Group, consumer.StartFrom)
	if err != nil {
		return nil, err
	}
	r := &reader{
		member:            member,
		sender:            sender,
		identify:          member.Identity,
		topic:             consumer.Topic,
		group:             consumer.Group,
		deadLetterTopic:   consumer.DeadLetterTopic,
		deleteDeadLetters: consumer.DeleteDeadLetters,
		logger:            logger,
		retryDelay:        nexussend.Backoff,
		statusInterval:    cfg.statusInterval,
		partitions:        member.Partitions,
	}
	if !consumer.DeleteDeadLetters {
		r.deadLetters = deadLetters
	}
	return r, nil
}

// runReaders runs every reader at once until ctx ends, then returns nil. If one fails, the others
// stop, and it returns that error. Each reader's member leaves its group before runReaders returns.
func runReaders(ctx context.Context, readers []*reader) error {
	g, gctx := errgroup.WithContext(ctx)
	for _, r := range readers {
		g.Go(func() error {
			defer r.member.Close()
			if err := r.run(gctx); err != nil {
				return fmt.Errorf("streaming the topic %q stopped: %w", r.topic, err)
			}
			return nil
		})
	}
	return g.Wait()
}

// newSender returns the sender for consumer's operations: it starts each one on consumer's endpoint,
// retrying until it starts.
func newSender(c client.Client, consumer setup.Consumer, logger *slog.Logger) (nexussend.Sender, error) {
	nexus, err := nexussend.NewNexus(c, consumer.Endpoint, consumer.Service, consumer.Operation, consumer.OperationTimeout)
	if err != nil {
		return nil, err
	}
	return nexussend.NewRetrying(nexus, nexussend.Backoff, logger), nil
}

// deadLetterTopics are the dead-letter topics consumers write to, once each.
func deadLetterTopics(consumers []setup.Consumer) []string {
	var topics []string
	for _, r := range consumers {
		if !r.DeleteDeadLetters && !slices.Contains(topics, r.DeadLetterTopic) {
			topics = append(topics, r.DeadLetterTopic)
		}
	}
	return topics
}
