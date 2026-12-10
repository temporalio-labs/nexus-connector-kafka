// Package setup lists every environment variable the Inbound Connector and the Outbound Connector
// read: the Inbound Connector's as a settings.Program (Inbound), the Outbound Connector's own as
// connector.Settings (Outbound), to which nexushost adds NEXUS_TASK_QUEUE and the Temporal section.
//
// The variables are declared here for the programs, the setup page (configui) and the docs
// (configui/gendocs) to share. The Kafka variables both programs read are KafkaSection, in
// kafka.go. The Inbound Connector's consumers are JSON in one variable, described field by field in
// consumers.go. Add a new variable here, or there for a Kafka one, with its help text and check, then
// run `make docs`.
package setup

import (
	"time"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/connector"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/logging"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// Inbound is the Inbound Connector's process and every environment variable it reads.
var Inbound = &settings.Program{
	ID:      "inbound",
	Name:    "Inbound Connector",
	Command: "go run ./inbound",
	Sections: []*settings.Section{
		KafkaSection,
		{Title: "Inbound Connector", Variables: []*settings.Variable{
			InboundConfig.Variable, InboundConfigFile.Variable, InboundStatusInterval.Variable,
		}},
		logging.Section(),
		temporalSection,
		networkSection,
	},
	Rules: append([]func(settings.Env) error{consumersRule}, KafkaRules...),
}

// Outbound is every environment variable the Outbound Connector (package kafka/outbound) reads
// besides the ones nexushost adds: NEXUS_TASK_QUEUE first and the Temporal section last.
// nexushost.Program(outbound.Connector{}) is the whole program.
var Outbound = connector.Settings{
	Sections: []*settings.Section{
		KafkaSection,
		{Title: "Outbound Connector", Variables: []*settings.Variable{KafkaTopics.Variable}},
		networkSection,
	},
	Rules:        KafkaRules,
	TemporalDocs: temporalDocs,
}

// temporalDocs is added to TEMPORAL_ADDRESS's help in the docs, for both programs.
const temporalDocs = "See [Connecting to Temporal Cloud](#connecting-to-temporal-cloud)."

// temporalSection is the Inbound Connector's Temporal variables; nexushost adds the Outbound
// Connector's. The Temporal SDK's envconfig reads them, so they have no check here.
var temporalSection = settings.Temporal{
	NamespaceHelp: "The namespace the Inbound Connector runs in. It needs standalone Nexus operations enabled. " +
		"There is no default: the Inbound Connector won't start unless this or the profile file sets it.",
	Docs: temporalDocs,
}.Section()

// networkSection is the proxy variables both programs' connection to Temporal reads. Kafka doesn't
// use them: franz-go dials brokers directly, with a plain net.Dialer.
var networkSection = &settings.Section{Title: "Network", Variables: []*settings.Variable{
	{
		Name: "HTTPS_PROXY", Default: "none", External: "gRPC", Aliases: []string{"https_proxy"},
		Mask: settings.MaskURLPassword,
		Help: "The proxy for the program's connection to Temporal, such as `http://proxy.example:8080`, or " +
			"`http://user:password@proxy.example:8080` for a proxy that asks for a password. Kafka brokers are " +
			"always reached directly, never through it. Connections to `localhost` and loopback addresses never " +
			"use a proxy.",
	},
	{
		Name: "NO_PROXY", Default: "none", External: "gRPC", Aliases: []string{"no_proxy"},
		Help: "Hosts the connection to Temporal reaches without `HTTPS_PROXY`: a comma-separated list of domains " +
			"(each with its subdomains; with a leading `.`, subdomains only), IP addresses or CIDR ranges, each " +
			"optionally with a port, or `*` for every host. Kafka doesn't use it.",
	},
}}

// InboundStatusInterval is how long the Inbound Connector goes without delivering before it logs a
// status line; 0 for never.
var InboundStatusInterval = settings.Define(settings.Variable{
	Name:    "INBOUND_STATUS_INTERVAL",
	Default: "5m",
	Help: "When nothing has been delivered for this long, such as `5m` or `1h`, the Inbound Connector logs a " +
		"status line for each consumer saying which partitions it has and when it last delivered, and again each interval " +
		"after, so a quiet topic can be told apart from a stalled Inbound Connector. `0` to turn it off.",
}, settings.Duration("INBOUND_STATUS_INTERVAL", 5*time.Minute))
