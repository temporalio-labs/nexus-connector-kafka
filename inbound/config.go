package main

import (
	"fmt"
	"strconv"
	"time"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/logging"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/temporalclient"
	"github.com/temporalio/nexus-connector-kafka/setup"
	"go.temporal.io/sdk/client"
)

// config is the Inbound Connector's settings, read from the environment by configFrom.
type config struct {
	kafka          kafka.Config
	consumers      []setup.Consumer // from INBOUND_CONFIG or INBOUND_CONFIG_FILE: one per topic
	source         string           // where the consumers came from, for the report
	statusInterval time.Duration    // INBOUND_STATUS_INTERVAL: log a status line after this long with nothing delivered; 0 for never
}

// configFrom checks every variable the Inbound Connector reads (setup.Inbound) in env, and the
// consumers, reporting every problem at once, and returns them.
func configFrom(env settings.Env) (config, error) {
	vals, err := setup.Inbound.Load(env)
	if err != nil {
		return config{}, err
	}
	kafkaCfg, err := setup.Kafka(vals)
	if err != nil {
		return config{}, err
	}
	// Load checked the consumers already; this reads them again, in case the file changed.
	consumers, source, err := setup.LoadConsumers(env)
	if err != nil {
		return config{}, err
	}
	return config{
		kafka:          kafkaCfg,
		consumers:      consumers,
		source:         source,
		statusInterval: setup.InboundStatusInterval.From(vals),
	}, nil
}

// report is the configuration and what the Inbound Connector will do with it, for the log when it
// starts. env is what c was read from; temporal is the client options it connects to Temporal with.
func (c config) report(env settings.Env, temporal client.Options) string {
	sections := []report.Section{
		c.kafka.Settings(env),
		{Title: "Inbound Connector", Settings: []report.Setting{
			{Name: "consumers", Value: c.source},
			report.Env(env, "INBOUND_STATUS_INTERVAL", c.statusInterval),
		}},
		logging.ReportSection(env),
		temporalclient.Section(env, temporal),
	}
	var behavior []string
	for i, r := range c.consumers {
		sections = append(sections, consumerSection(i, r))
		behavior = append(behavior, consumerBehavior(r)...)
	}
	return report.Format("Inbound Connector", sections, behavior)
}

// consumerSection is r's resolved settings, each marked with where it came from unless the consumer
// set it.
func consumerSection(i int, r setup.Consumer) report.Section {
	deadLetters := r.DeadLetterTopic
	if deadLetters == "" {
		deadLetters = "(not set)"
	}
	values := map[string]string{
		"topic":             r.Topic,
		"endpoint":          r.Endpoint,
		"group":             r.Group,
		"service":           r.Service,
		"operation":         r.Operation,
		"startFrom":         string(r.StartFrom),
		"deadLetterTopic":   deadLetters,
		"deleteDeadLetters": strconv.FormatBool(r.DeleteDeadLetters),
		"byteValues":        strconv.FormatBool(r.ByteValues),
		"operationTimeout":  report.Duration(r.OperationTimeout),
	}
	s := report.Section{Title: fmt.Sprintf("Consumer %d: %s", i, r.Topic)}
	for _, f := range setup.ConsumerFields {
		v := values[f.Name]
		switch r.Origin[f.Name] {
		case setup.FromConsumer:
		case setup.FromDefaults:
			v += " (from defaults)"
		default:
			v += " (default)"
		}
		s.Settings = append(s.Settings, report.Setting{Name: f.Name, Value: v})
	}
	return s
}

// newPartitionNote is the exception to newest, for the report: a partition added to a topic the group
// already reads starts at its oldest message.
func newPartitionNote(s kafka.StartFrom) string {
	if s != kafka.StartFromNewest {
		return ""
	}
	return "; but once the group has committed on the topic, a partition with no committed offset (one added since) starts at its oldest message"
}

// consumerBehavior is what the Inbound Connector will do for r, for the report.
func consumerBehavior(r setup.Consumer) []string {
	cant := "a value that isn't valid UTF-8, or too large for an operation's input"
	if r.ByteValues {
		cant = "too large for an operation's input"
	}
	undeliverable := fmt.Sprintf("Send messages that can't be delivered (%s) to the topic %q.", cant, r.DeadLetterTopic)
	if r.DeleteDeadLetters {
		undeliverable = fmt.Sprintf("Delete messages that can't be delivered (%s): log each one and skip it, so it is never delivered.", cant)
	}
	lines := []string{
		fmt.Sprintf("Join the consumer group %q and read the topic %q.", r.Group, r.Topic),
		"A partition the consumer group has no committed offset for, or whose committed offset is no longer in the partition, " + r.StartFrom.Meaning() + newPartitionNote(r.StartFrom) + ".",
		fmt.Sprintf("Read one message at a time and start one standalone Nexus operation for it, %s/%s through the endpoint %q, "+
			"whose input is %s, allowed %s to complete, then commit it. Nothing comes back: results aren't collected.", r.Service, r.Operation, r.Endpoint, r.Input(), r.OperationTimeout),
		"Start each message's operation without waiting for it to complete: a later message can be processed before an earlier one, even from the same partition.",
		"A message read again after a crash or a rebalance gets the same operation ID, so it is never delivered to two operations.",
		undeliverable,
	}
	for i, l := range lines {
		lines[i] = fmt.Sprintf("Topic %q: %s", r.Topic, l)
	}
	return lines
}
