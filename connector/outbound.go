package connector

import (
	"context"
	"log/slog"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/setup"
	"go.temporal.io/sdk/worker"
)

// Outbound is the Outbound Connector: it serves the KafkaService Nexus service, whose one
// operation, write, writes a message to a topic in KAFKA_TOPICS.
type Outbound struct {
	cfg    kafka.Config
	topics []string // KAFKA_TOPICS: the topics callers may write to
	server *outbound.Server
}

// ConfigureConnector reads the Kafka settings and KAFKA_TOPICS, and opens the Kafka writer, which
// doesn't connect until it is used.
func (o *Outbound) ConfigureConnector(values *settings.Values, _ settings.Env) error {
	cfg, err := setup.Kafka(values)
	if err != nil {
		return err
	}
	topics := setup.KafkaTopics.From(values)
	server, err := outbound.NewServer(cfg, topics, slog.Default())
	if err != nil {
		return err
	}
	o.cfg, o.topics, o.server = cfg, topics, server
	return nil
}

// WaitUntilExternalSystemIsReachable returns once Kafka answers and has every topic in
// KAFKA_TOPICS, retrying until then. It returns an error at once for a topic Kafka keeps for itself.
func (o *Outbound) WaitUntilExternalSystemIsReachable(ctx context.Context) error {
	return kafka.ConnectAtStartup(ctx, o.cfg, o.topics)
}

// RegisterNexusOperationHandlers registers the KafkaService Nexus service.
func (o *Outbound) RegisterNexusOperationHandlers(registry worker.Registry) {
	registry.RegisterNexusService(o.server.Service())
}

// ReleaseResources closes the Kafka writer.
func (o *Outbound) ReleaseResources() error {
	o.server.Close()
	return nil
}
