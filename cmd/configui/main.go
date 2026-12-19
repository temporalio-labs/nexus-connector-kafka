// Command configui serves the setup page, for working out and testing the connector's settings
// before running it: go run ./cmd/configui, then open http://localhost:8090. It shows and tests
// both programs through the same steps they run (runnersteps.go in kafka/outbound and
// kafka/inbound). This file changes only if the connector has one program: pass nil for the other.
package main

import (
	"log"
	"os"

	"github.com/temporalio/nexus-connector-kafka/config"
	"github.com/temporalio/nexus-connector-kafka/kafka/inbound"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/configui"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner/setuppage"
)

func main() {
	programs := setuppage.Programs(&outbound.Connector, &inbound.Connector, "./endpoint-description.md")
	if err := configui.Run(config.SetupPageTitle, os.Args[1:], programs); err != nil {
		log.Fatal(err)
	}
}
