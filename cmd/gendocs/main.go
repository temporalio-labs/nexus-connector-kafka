// Command gendocs updates the settings reference in docs/setup.md: a table of every environment
// variable each program reads, with its default and help, and a table of the fields of the Inbound
// Connector's consumers JSON. Both are built from the same declarations the programs use. Run
// `make docs` after adding or changing a variable or consumer field; a test fails while the docs
// are out of date.
//
// It replaces only the text between the settings markers and the consumers markers in
// docs/setup.md.
package main

import (
	"errors"
	"flag"
	"log"
	"os"
	"strings"

	"github.com/temporalio/nexus-connector-kafka/config"
	"github.com/temporalio/nexus-connector-kafka/kafka/inbound"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// The consumer fields' table goes between these lines.
const (
	ConsumersStart = "<!-- consumers:start -->"
	ConsumersEnd   = "<!-- consumers:end -->"
)

// programs are the programs whose variables the docs list, in order.
var programs = []*settings.Program{runner.InboundSettings(inbound.Connector), runner.OutboundSettings(outbound.Connector)}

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
	return before + ConsumersStart + "\n" + config.ConsumersMarkdown() + ConsumersEnd + after, nil
}
