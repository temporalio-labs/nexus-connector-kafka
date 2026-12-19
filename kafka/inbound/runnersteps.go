package inbound

import (
	"context"

	"github.com/temporalio/nexus-connector-kafka/config"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// This file is the steps the runner (nexus-connector-shared/runner) takes to run the Inbound
// Connector, in the order it takes them: configure, list the receivers, wait for Kafka, read
// messages and send each to Nexus, release. The runner does everything else: settings, the startup
// log, Temporal, starting each operation.

// Connector is the Inbound Connector, as cmd/inbound runs it: Kafka, the consumers and the status
// line, and the proxy.
var Connector = runner.InboundProgram{
	Program: runner.Program{
		Settings:                  []*settings.Section{config.KafkaSection, config.InboundSection, config.NetworkSection},
		VerifyConfigurationValues: settings.RunChecks(config.InboundChecks...),
	},
	NewConnector: func() runner.InboundConnector { return &connector{} },
}

// connector, for each consumer in INBOUND_CONFIG or INBOUND_CONFIG_FILE, joins the consumer's group
// and sends each message of its topic to the consumer's Nexus receiver.
type connector struct {
	cfg Config
}

// ConfigureConnector reads the Kafka settings, the consumers and INBOUND_STATUS_INTERVAL, and
// opens the dead-letter writer if a consumer writes dead letters. It doesn't connect to Kafka.
func (c *connector) ConfigureConnector(values *settings.Values, env settings.Env) error {
	cfg, err := config.Kafka(values)
	if err != nil {
		return err
	}
	// VerifyConfigurationValues checked the consumers; this reads them again, in case the file changed.
	consumers, _, err := config.LoadConsumers(env)
	if err != nil {
		return err
	}
	c.cfg = Config{Kafka: cfg, Consumers: consumers, StatusInterval: config.InboundStatusInterval.From(values)}
	if NeedsDeadLetterWriter(consumers) {
		if c.cfg.DeadLetters, err = kafka.NewWriter(cfg); err != nil {
			return err
		}
	}
	return nil
}

// ListInboundNexusReceivers is each consumer's receiver: its endpoint, service, operation and
// operation timeout.
func (c *connector) ListInboundNexusReceivers() []runner.InboundNexusReceiver {
	receivers := make([]runner.InboundNexusReceiver, len(c.cfg.Consumers))
	for n, consumer := range c.cfg.Consumers {
		receivers[n] = Receiver(consumer)
	}
	return receivers
}

// WaitUntilExternalSystemIsReachable returns once Kafka answers and has every consumer's topic and
// dead-letter topic, retrying until then. It returns an error at once for a topic Kafka keeps for
// itself.
func (c *connector) WaitUntilExternalSystemIsReachable(ctx context.Context) error {
	return kafka.ConnectAtStartup(ctx, c.cfg.Kafka, config.Topics(c.cfg.Consumers))
}

// ReadMessagesAndSendEachToNexus streams every consumer's topic until ctx ends (see Stream): one
// message at a time per consumer, committed once sendToNexus returns nil or the message is in the
// dead-letter topic.
func (c *connector) ReadMessagesAndSendEachToNexus(ctx context.Context, sendToNexus runner.SendToNexus) error {
	return Stream(ctx, c.cfg, sendToNexus)
}

// ReleaseResources closes the dead-letter writer. Each consumer group member has left its group
// already, when ReadMessagesAndSendEachToNexus returned.
func (c *connector) ReleaseResources() error {
	if c.cfg.DeadLetters != nil {
		c.cfg.DeadLetters.Close()
	}
	return nil
}
