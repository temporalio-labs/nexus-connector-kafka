package connector

import (
	"context"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/kafka/inbound"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/setup"
)

// Inbound is the Inbound Connector: for each consumer in INBOUND_CONFIG or INBOUND_CONFIG_FILE, it
// joins the consumer's group and sends each message of its topic to the consumer's Nexus
// receiver.
type Inbound struct {
	cfg inbound.Config
}

// ConfigureConnector reads the Kafka settings, the consumers and INBOUND_STATUS_INTERVAL, and
// opens the dead-letter writer if a consumer writes dead letters. It doesn't connect to Kafka.
func (i *Inbound) ConfigureConnector(values *settings.Values, env settings.Env) error {
	cfg, err := setup.Kafka(values)
	if err != nil {
		return err
	}
	// VerifyConfigurationValues checked the consumers; this reads them again, in case the file changed.
	consumers, _, err := setup.LoadConsumers(env)
	if err != nil {
		return err
	}
	i.cfg = inbound.Config{Kafka: cfg, Consumers: consumers, StatusInterval: setup.InboundStatusInterval.From(values)}
	if inbound.NeedsDeadLetterWriter(consumers) {
		if i.cfg.DeadLetters, err = kafka.NewWriter(cfg); err != nil {
			return err
		}
	}
	return nil
}

// ListInboundNexusReceivers is each consumer's receiver: its endpoint, service, operation and
// operation timeout.
func (i *Inbound) ListInboundNexusReceivers() []runner.InboundNexusReceiver {
	receivers := make([]runner.InboundNexusReceiver, len(i.cfg.Consumers))
	for n, c := range i.cfg.Consumers {
		receivers[n] = inbound.Receiver(c)
	}
	return receivers
}

// WaitUntilExternalSystemIsReachable returns once Kafka answers and has every consumer's topic and
// dead-letter topic, retrying until then. It returns an error at once for a topic Kafka keeps for
// itself.
func (i *Inbound) WaitUntilExternalSystemIsReachable(ctx context.Context) error {
	return kafka.ConnectAtStartup(ctx, i.cfg.Kafka, setup.Topics(i.cfg.Consumers))
}

// ReadMessagesAndSendEachToNexus streams every consumer's topic until ctx ends (see
// inbound.Stream): one message at a time per consumer, committed once sendToNexus returns nil or
// the message is in the dead-letter topic.
func (i *Inbound) ReadMessagesAndSendEachToNexus(ctx context.Context, sendToNexus runner.SendToNexus) error {
	return inbound.Stream(ctx, i.cfg, sendToNexus)
}

// ReleaseResources closes the dead-letter writer. Each consumer group member has left its group
// already, when ReadMessagesAndSendEachToNexus returned.
func (i *Inbound) ReleaseResources() error {
	if i.cfg.DeadLetters != nil {
		i.cfg.DeadLetters.Close()
	}
	return nil
}
