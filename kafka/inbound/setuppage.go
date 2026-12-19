package inbound

import (
	"context"
	"fmt"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
)

// RunSetupPageTest lists every consumer, resolved, then finds each consumer's topic and reads its
// last message (kafka.CheckTopic), and finds its dead-letter topic. The setup page runs it once the
// connector is configured and Kafka has every topic.
func (c *connector) RunSetupPageTest(ctx context.Context, _ map[string]string) runner.SetupPageTestResult {
	var r runner.SetupPageTestResult
	for n, consumer := range c.cfg.Consumers {
		r.Passed = append(r.Passed, fmt.Sprintf("Consumer %d: %s.", n, Describe(consumer)))
	}
	for _, consumer := range c.cfg.Consumers {
		if kafka.CheckTopic(ctx, c.cfg.Kafka, consumer.Topic, &r) && consumer.DeadLetterTopic != "" {
			kafka.CheckDeadLetterTopic(ctx, c.cfg.Kafka, consumer.DeadLetterTopic, &r)
		}
	}
	return r
}
