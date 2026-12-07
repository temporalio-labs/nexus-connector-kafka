package outbound

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// Report is the Outbound Connector's own settings and what it will do with them, for the log when
// it starts; nexushost adds the task queue and the Temporal connection. env is what the settings
// were read from.
func (i *instance) Report(env settings.Env) ([]report.Section, []string) {
	sections := []report.Section{
		i.cfg.Settings(env),
		{Title: "Outbound Connector", Settings: []report.Setting{
			report.Env(env, "KAFKA_TOPICS", strings.Join(i.topics, ",")),
		}},
	}
	behavior := []string{
		fmt.Sprintf("Serve the KafkaService Nexus service, with the operation write, for the topics %s.", quoted(i.topics)),
		"Write messages to the topic each write names within its Nexus request, with no activity, each with a dedupe-id header. " +
			"A write to a topic not listed fails as a bad request and writes nothing. " +
			"A failed write is retried by the caller's Temporal server until the caller's Nexus operation times out.",
	}
	return sections, behavior
}

// quoted is topics, each quoted, comma-separated.
func quoted(topics []string) string {
	q := make([]string, len(topics))
	for i, t := range topics {
		q[i] = strconv.Quote(t)
	}
	return strings.Join(q, ", ")
}
