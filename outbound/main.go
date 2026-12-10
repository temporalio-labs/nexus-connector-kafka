// Command outbound runs the Outbound Connector: the Kafka connector's outbound package
// (kafka/outbound), hosted by nexushost. It serves the KafkaService Nexus service, whose one
// operation, write, writes messages to the topic the write names, if KAFKA_TOPICS lists it.
//
// Every environment variable it reads is nexushost.Program(outbound.Connector{}): the Kafka
// settings and KAFKA_TOPICS (setup.Outbound), NEXUS_TASK_QUEUE, and the standard TEMPORAL_*
// variables and the temporal CLI's profile file. One of those must set the namespace, and
// NEXUS_TASK_QUEUE must be set: neither has a default.
package main

import (
	"fmt"
	"os"

	"github.com/temporalio/nexus-connector-kafka/kafka/outbound"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexushost"
)

func main() {
	if err := nexushost.Main(outbound.Connector{}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
