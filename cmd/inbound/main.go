// Command inbound is the Inbound Connector: it reads the system's messages and starts one
// standalone Nexus operation per message. The runner does everything about running it;
// kafka/inbound/runnersteps.go is the steps it takes. Its settings are environment variables: see
// docs/setup.md. This file never changes.
package main

import (
	"fmt"
	"os"

	"github.com/temporalio/nexus-connector-kafka/kafka/inbound"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
)

func main() {
	if err := runner.RunInboundConnector(inbound.Connector); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
