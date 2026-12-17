// Command configui serves the setup page, for working out and testing the connector's settings
// before running it: go run ./cmd/configui, then open http://localhost:8090. It shows and tests
// both programs through the same connector methods they run. This file changes only if the
// connector has one program: pass nil for the other.
package main

import (
	"log"
	"os"

	"github.com/temporalio/nexus-connector-kafka/connector"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/configui"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner/setuppage"
)

func main() {
	programs := setuppage.Programs(&connector.OutboundProgram, &connector.InboundProgram, "./endpoint-description.md")
	if err := configui.Run(connector.SetupPageTitle, os.Args[1:], programs); err != nil {
		log.Fatal(err)
	}
}
