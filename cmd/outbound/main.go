// Command outbound is the Outbound Connector: a Temporal worker that serves the connector's Nexus
// service. The runner does everything about running it; the connector package is the system's
// code. Its settings are environment variables: see docs/setup.md. This file never changes.
package main

import (
	"fmt"
	"os"

	"github.com/temporalio/nexus-connector-kafka/connector"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
)

func main() {
	if err := runner.RunOutboundConnector(connector.OutboundProgram); err != nil {
		// For people, like the startup log: every problem that kept it from starting, one per line.
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
