// Command gendocs writes the tables of environment variables in docs/setup.md, between the
// settings.StartMarker and settings.EndMarker lines, from the connector package's programs with
// the runner's variables, and the table of the Inbound Connector's consumer fields, between
// ConsumersStart and ConsumersEnd, from setup.ConsumerFields. Run it from the repository root,
// through `make docs`, after changing a variable; a test fails while docs/setup.md is out of date.
package main

import (
	"errors"
	"flag"
	"log"
	"os"
	"strings"

	"github.com/temporalio/nexus-connector-kafka/connector"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/setup"
)

// The consumer fields' table goes between these lines.
const (
	ConsumersStart = "<!-- consumers:start -->"
	ConsumersEnd   = "<!-- consumers:end -->"
)

// programs are the programs whose variables the docs list, in order.
var programs = []*settings.Program{runner.InboundSettings(connector.InboundProgram), runner.OutboundSettings(connector.OutboundProgram)}

func main() {
	path := flag.String("file", "docs/setup.md", "the Markdown file to update")
	flag.Parse()
	doc, err := os.ReadFile(*path)
	if err != nil {
		log.Fatal(err)
	}
	updated, err := settings.ReplaceGenerated(string(doc), settings.Markdown(programs...))
	if err != nil {
		log.Fatalf("%s: %v", *path, err)
	}
	updated, err = replaceConsumers(updated)
	if err != nil {
		log.Fatalf("%s: %v", *path, err)
	}
	if err := os.WriteFile(*path, []byte(updated), 0o644); err != nil {
		log.Fatal(err)
	}
}

// replaceConsumers returns doc with the consumer fields' table, between ConsumersStart and ConsumersEnd,
// regenerated.
func replaceConsumers(doc string) (string, error) {
	before, rest, ok := strings.Cut(doc, ConsumersStart+"\n")
	if !ok {
		return "", errors.New("no " + ConsumersStart + " line")
	}
	_, after, ok := strings.Cut(rest, ConsumersEnd)
	if !ok {
		return "", errors.New("no " + ConsumersEnd + " after " + ConsumersStart)
	}
	return before + ConsumersStart + "\n" + setup.ConsumersMarkdown() + ConsumersEnd + after, nil
}
