// Command starter starts the test caller's workflow. For testing only.
//
//	go run ./test/nexuscaller/starter write "a message"
//	go run ./test/nexuscaller/starter write -topic orders "an order"
//	go run ./test/nexuscaller/starter write -direct "a message"
//	go run ./test/nexuscaller/starter write -bytes-file image.png
//
// write runs WriterWorkflow, which writes with the calling plugin, and waits for it. With -direct,
// it runs DirectWriterWorkflow instead, which calls the Nexus operation itself. With -bytes-file, it
// writes the file's bytes as the message (valueBytes) instead of text. The starter only starts the
// workflow: it runs on the worker in test/nexuscaller/worker. Start that worker first, or the
// workflow waits in its task queue.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/temporalio/nexus-connector-kafka/test/nexuscaller"
	"go.temporal.io/sdk/client"
)

// errUsage means the command line is wrong; main prints how to use the starter.
var errUsage = errors.New("usage")

func main() {
	err := run(os.Args[1:])
	if errors.Is(err, errUsage) {
		fmt.Fprintln(os.Stderr, "usage: starter write [-topic topic] [-direct [-endpoint endpoint]] <message> | -bytes-file <file>")
		os.Exit(2)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	if len(args) == 0 || args[0] != "write" {
		return errUsage
	}
	opts, err := nexuscaller.ClientOptions()
	if err != nil {
		return fmt.Errorf("temporal client settings: %w", err)
	}
	c, err := client.Dial(opts)
	if err != nil {
		return fmt.Errorf("create Temporal client: %w", err)
	}
	defer c.Close()
	return write(c, args[1:])
}

// write runs a WriterWorkflow that writes its one argument as a message, or -bytes-file's bytes,
// and waits for it.
// -topic (default customers) chooses the topic. WriterWorkflow writes through the endpoint the
// worker's calling plugin holds (kafka-outbound-endpoint); with -direct, DirectWriterWorkflow
// writes through -endpoint (default kafka-outbound-endpoint) instead. Either calls that Outbound
// Connector's write operation, which adds a dedupe-id header to the message so a consumer can drop
// a copy left by a retried write.
func write(c client.Client, args []string) error {
	flags := flag.NewFlagSet("write", flag.ContinueOnError)
	topic := flags.String("topic", "customers", "the topic to write to; the Outbound Connector must allow it")
	direct := flags.Bool("direct", false, "call the Nexus operation directly, without the calling plugin")
	endpoint := flags.String("endpoint", nexuscaller.Endpoint, "with -direct, the Nexus endpoint to write through")
	bytesFile := flags.String("bytes-file", "", "write this file's bytes as the message, instead of a text argument")
	if err := flags.Parse(args); err != nil || (flags.NArg() == 1) == (*bytesFile != "") || (!*direct && *endpoint != nexuscaller.Endpoint) {
		return errUsage // without -direct, the endpoint is the one the worker's plugin holds
	}
	in := nexuscaller.WriterInput{Endpoint: *endpoint, Topic: *topic, Message: flags.Arg(0)}
	if *bytesFile != "" {
		data, err := os.ReadFile(*bytesFile)
		if err != nil {
			return err
		}
		in.Bytes = data
	}
	workflow, how := nexuscaller.WriterWorkflow, "the calling plugin"
	if *direct {
		workflow, how = nexuscaller.DirectWriterWorkflow, "a direct Nexus call"
	}
	run, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
		// No ID: the SDK generates one, so each write is its own workflow.
		TaskQueue: nexuscaller.TaskQueue,
	}, workflow, in)
	if err != nil {
		return fmt.Errorf("start the writer: %w", err)
	}
	// Wait for the workflow to finish: the message was written.
	if err := run.Get(context.Background(), nil); err != nil {
		return fmt.Errorf("write failed: %w", err)
	}
	log.Printf("Wrote the message to %s through %s, with %s", *topic, *endpoint, how)
	return nil
}
