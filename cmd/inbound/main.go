// Command inbound is the Inbound Connector: it reads the system's messages and starts one
// standalone Nexus operation per message. The runner does everything about running it; the
// connector package is the system's code. Its settings are environment variables: see
// docs/setup.md. This file never changes.
package main

import (
	"fmt"
	"os"

	"github.com/temporalio/nexus-connector-kafka/connector"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
)

func main() {
	if err := runner.RunInboundConnector(connector.InboundProgram); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
