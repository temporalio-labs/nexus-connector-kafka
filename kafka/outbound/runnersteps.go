package outbound

import (
	"context"
	"log/slog"

	"github.com/temporalio/nexus-connector-kafka/config"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"go.temporal.io/sdk/worker"
)

// This file is the steps the runner (nexus-connector-shared/runner) takes to run the Outbound
// Connector, in the order it takes them: configure, wait for Kafka, register the Nexus service,
// release. The runner does everything else: settings, the startup log, Temporal, the worker.

// Connector is the Outbound Connector, as cmd/outbound runs it: Kafka, KAFKA_TOPICS and the proxy.
var Connector = runner.OutboundProgram{
	Program: runner.Program{
		Settings:                  []*settings.Section{config.KafkaSection, config.OutboundSection, config.NetworkSection},
		VerifyConfigurationValues: settings.RunChecks(config.KafkaChecks...),
	},
	NewConnector: func() runner.OutboundConnector { return &connector{} },
	EndpointName: "kafka-endpoint",
}

// connector serves the KafkaService Nexus service, whose one operation, write, writes a message to
// a topic in KAFKA_TOPICS.
type connector struct {
	cfg    kafka.Config
	topics []string // KAFKA_TOPICS: the topics callers may write to
	server *Server
}

// ConfigureConnector reads the Kafka settings and KAFKA_TOPICS, and opens the Kafka writer, which
// doesn't connect until it is used.
func (c *connector) ConfigureConnector(values *settings.Values, _ settings.Env) error {
	cfg, err := config.Kafka(values)
	if err != nil {
		return err
	}
	topics := config.KafkaTopics.From(values)
	server, err := NewServer(cfg, topics, slog.Default())
	if err != nil {
		return err
	}
	c.cfg, c.topics, c.server = cfg, topics, server
	return nil
}

// WaitUntilExternalSystemIsReachable returns once Kafka answers and has every topic in
// KAFKA_TOPICS, retrying until then. It returns an error at once for a topic Kafka keeps for itself.
func (c *connector) WaitUntilExternalSystemIsReachable(ctx context.Context) error {
	return kafka.ConnectAtStartup(ctx, c.cfg, c.topics)
}

// RegisterNexusOperationHandlers registers the KafkaService Nexus service.
func (c *connector) RegisterNexusOperationHandlers(registry worker.Registry) {
	registry.RegisterNexusService(c.server.Service())
}

// ReleaseResources closes the Kafka writer.
func (c *connector) ReleaseResources() error {
	c.server.Close()
	return nil
}
