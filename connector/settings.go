// Package connector is the Kafka connector: the code about Kafka that the runner
// (nexus-connector-shared/runner) runs as the Outbound Connector (Outbound) and the Inbound
// Connector (Inbound). It never creates a Temporal client or worker, or reads the process's
// environment; the runner does. The Kafka code itself is in kafka/, kafka/outbound (the Nexus
// service) and kafka/inbound (the read loop); the variables are declared in setup/.
package connector

import (
	"errors"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/setup"
)

// This file is every environment variable the connector itself reads, as the two programs the
// runner runs. The runner adds its own variables (TEMPORAL_*, LOG_LEVEL, LOG_FORMAT, and the
// Outbound Connector's NEXUS_TASK_QUEUE). The variables are declared in the setup package.

// OutboundProgram is the Outbound Connector, as cmd/outbound runs it: Kafka, KAFKA_TOPICS and the
// proxy.
var OutboundProgram = runner.OutboundProgram{
	Program: runner.Program{
		Settings:                  []*settings.Section{setup.KafkaSection, setup.OutboundSection, setup.NetworkSection},
		VerifyConfigurationValues: rules(setup.KafkaRules),
	},
	NewConnector: func() runner.OutboundConnector { return &Outbound{} },
	EndpointName: "kafka-endpoint",
}

// InboundProgram is the Inbound Connector, as cmd/inbound runs it: Kafka, the consumers and the
// status line, and the proxy.
var InboundProgram = runner.InboundProgram{
	Program: runner.Program{
		Settings:                  []*settings.Section{setup.KafkaSection, setup.InboundSection, setup.NetworkSection},
		VerifyConfigurationValues: rules(setup.InboundRules),
	},
	NewConnector: func() runner.InboundConnector { return &Inbound{} },
}

// SetupPageTitle is the setup page's title.
const SetupPageTitle = "Kafka connector setup"

// rules is a VerifyConfigurationValues that runs each rule (setup.KafkaRules, the consumers') and
// returns every problem they find.
func rules(rules []func(settings.Env) error) func(*settings.Values, settings.Env) ([]string, error) {
	return func(_ *settings.Values, env settings.Env) ([]string, error) {
		var errs []error
		for _, rule := range rules {
			errs = append(errs, rule(env))
		}
		return nil, errors.Join(errs...)
	}
}
