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
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/logging"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexussend"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/startup"
	"github.com/temporalio/nexus-connector-kafka/setup"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
)

func main() {
	env := settings.OS()
	logging.Install(env)
	if err := run(env); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	slog.Info("Stopped")
}

// run streams until interrupted. It returns an error only for a problem found at startup. It
// returns only after closing its connections, so leaving the groups hands this Inbound Connector's
// partitions to the others at once.
func run(env settings.Env) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	s := startup.New("Inbound Connector", env)
	cfg, err := configFrom(env)
	s.Config(err)
	opts, c := s.Temporal()
	if err := s.Problems(); err != nil {
		return err
	}
	defer c.Close()

	// Written before waiting for Kafka, so it shows even if Kafka is slow to answer. Several lines for
	// people to read, so written as is rather than as one log line.
	fmt.Fprintln(os.Stderr, cfg.report(env, opts))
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
		if deadLetters, err = kafka.NewWriter(cfg.kafka); err != nil {
			return err
		}
		defer deadLetters.Close()
	}
	var readers []*reader
	for _, consumer := range cfg.consumers {
		logger := slog.Default().With("topic", consumer.Topic)
		sender, err := newSender(c, opts.DataConverter, consumer, logger)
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
		slog.Info("Streaming topic", "topic", consumer.Topic, "group", consumer.Group, "endpoint", consumer.Endpoint,
			"operation", consumer.Service+"/"+consumer.Operation)
	}
	runReaders(ctx, readers)
	return nil
}

// newReader joins the consumer's Kafka consumer group and returns a reader for it.
func newReader(cfg config, consumer setup.Consumer, sender nexussend.Sender, deadLetters *kafka.Writer, logger *slog.Logger) (*reader, error) {
	join := func() (*kafka.GroupMember, error) {
		return kafka.NewGroupMember(cfg.kafka, consumer.Topic, consumer.Group, consumer.StartFrom)
	}
	member, err := join()
	if err != nil {
		return nil, err
	}
	r := &reader{
		join:              join,
		sender:            sender,
		topic:             consumer.Topic,
		group:             consumer.Group,
		deadLetterTopic:   consumer.DeadLetterTopic,
		deleteDeadLetters: consumer.DeleteDeadLetters,
		byteValues:        consumer.ByteValues,
		logger:            logger,
		retryDelay:        nexussend.Backoff,
		rejoinDelay:       rejoinBackoff,
		statusInterval:    cfg.statusInterval,
	}
	r.use(member)
	if !consumer.DeleteDeadLetters {
		r.deadLetters = deadLetters
	}
	return r, nil
}

// runReaders runs every reader at once until ctx ends. A reader that fails rejoins its group by
// itself (runRejoining), so one consumer's failure never stops the others. Each reader's member
// leaves its group before runReaders returns.
func runReaders(ctx context.Context, readers []*reader) {
	var wg sync.WaitGroup
	for _, r := range readers {
		wg.Go(func() { r.runRejoining(ctx) })
	}
	wg.Wait()
}

// newSender returns the sender for consumer's operations: it starts each one on consumer's endpoint,
// retrying until it starts. dc is the client's data converter, which checkedSender measures inputs
// with; nil is the default.
func newSender(c client.Client, dc converter.DataConverter, consumer setup.Consumer, logger *slog.Logger) (nexussend.Sender, error) {
	nexus, err := nexussend.NewNexus(c, consumer.Endpoint, consumer.Service, consumer.Operation, consumer.OperationTimeout)
	if err != nil {
		return nil, err
	}
	if dc == nil {
		dc = converter.GetDefaultDataConverter()
	}
	return nexussend.NewRetrying(checkedSender{next: nexus, dc: dc}, nexussend.Backoff, logger), nil
}
