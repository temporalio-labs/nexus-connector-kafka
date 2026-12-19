// Package config declares every environment variable of the Kafka connector's own: the Kafka
// variables both programs read (KafkaSection, in kafka.go), the Inbound Connector's
// (InboundSection, with its consumers, in consumers.go), the Outbound Connector's (OutboundSection)
// and the proxy (NetworkSection), and the checks across them. kafka/outbound and kafka/inbound list
// them in each program's Settings; the runner adds the rest: NEXUS_TASK_QUEUE, logging and Temporal.
//
// The variables are declared here for the programs, the setup page and the docs
// (cmd/gendocs) to share. Add a new variable here, or in kafka.go for a Kafka one, with its help
// text and check, then run `make docs`.
package config

import (
	"time"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// InboundSection is the Inbound Connector's own variables: its consumers, and the status line.
var InboundSection = &settings.Section{Title: "Inbound Connector", Variables: []*settings.Variable{
	InboundConfig.Variable, InboundConfigFile.Variable, InboundStatusInterval.Variable,
}}

// OutboundSection is the Outbound Connector's own variable: the topics callers may write to.
var OutboundSection = &settings.Section{Title: "Outbound Connector", Variables: []*settings.Variable{KafkaTopics.Variable}}

// InboundChecks check the Inbound Connector's variables against each other: the consumers, then
// the Kafka checks. Each returns every problem it finds, or nil.
var InboundChecks = append([]func(settings.Env) error{consumersCheck}, KafkaChecks...)

// NetworkSection is the proxy variables both programs' connection to Temporal reads. Kafka doesn't
// use them: franz-go dials brokers directly, with a plain net.Dialer.
var NetworkSection = &settings.Section{Title: "Network", Variables: []*settings.Variable{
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

// SetupPageTitle is the setup page's title.
const SetupPageTitle = "Kafka connector setup"
