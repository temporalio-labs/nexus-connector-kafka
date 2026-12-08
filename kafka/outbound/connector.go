// Package outbound is the Kafka connector's Outbound Connector, as a connector.Connector that
// nexushost runs (see the outbound command, whose main only calls nexushost.Main(outbound.Connector{})).
// It serves the KafkaService Nexus service, whose one operation, write, writes messages to the
// topic the write names, if KAFKA_TOPICS lists it. Each call is a synchronous Nexus operation, with
// no activity. To consume a topic, use the Inbound Connector.
//
// Its own variables are setup.Outbound: the KAFKA_* settings, KAFKA_TOPICS and the proxy. nexushost
// adds NEXUS_TASK_QUEUE and the Temporal connection.
//
// One process serves its topics through one Nexus endpoint. Callers with different access run
// separate Outbound Connectors, each with its own KAFKA_TOPICS and NEXUS_TASK_QUEUE, behind an
// endpoint of its own.
package outbound

import (
	"context"
	"log/slog"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/connector"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/setup"
	"go.temporal.io/sdk/worker"
)

// Connector is the Outbound Connector before it is configured.
type Connector struct{}

var _ connector.Connector = Connector{}

// Command is how to run the Outbound Connector.
func (Connector) Command() string { return "go run ./outbound" }

// Settings is the Outbound Connector's own variables, setup.Outbound.
func (Connector) Settings() connector.Settings { return setup.Outbound }

// New builds the Outbound Connector from vals: Kafka's settings and KAFKA_TOPICS. It opens the
// Kafka writer, which Close closes; it doesn't connect to Kafka yet (see Wait).
func (Connector) New(vals *settings.Values, _ settings.Env) (connector.Instance, error) {
	cfg, err := setup.Kafka(vals)
	if err != nil {
		return nil, err
	}
	return newInstance(cfg, setup.KafkaTopics.From(vals), slog.Default())
}

// instance is the configured Outbound Connector.
type instance struct {
	cfg        kafka.Config
	topics     []string // KAFKA_TOPICS: the topics callers may write to
	writer     *kafka.Writer
	report     *failureReport
	stopReport context.CancelFunc
}

// newInstance opens a writer for cfg that writes to topics, and starts the report of failed
// writes, which logs to logger. Close stops both.
func newInstance(cfg kafka.Config, topics []string, logger *slog.Logger) (*instance, error) {
	writer, err := kafka.NewWriter(cfg)
	if err != nil {
		return nil, err
	}
	report := newFailureReport(logger)
	ctx, stop := context.WithCancel(context.Background())
	go report.run(ctx)
	return &instance{cfg: cfg, topics: topics, writer: writer, report: report, stopReport: stop}, nil
}

// Register registers the KafkaService Nexus service on r.
func (i *instance) Register(r worker.Registry) {
	r.RegisterNexusService(newService(newTopicWriter(i.writer, i.topics), i.report))
}

// Wait returns once Kafka can be reached and every topic in KAFKA_TOPICS exists, retrying until
// then (see kafka.ConnectAtStartup).
func (i *instance) Wait(ctx context.Context) error {
	return kafka.ConnectAtStartup(ctx, i.cfg, i.topics)
}

// Close stops the report of failed writes and closes the Kafka writer.
func (i *instance) Close() error {
	i.stopReport()
	i.writer.Close()
	return nil
}
