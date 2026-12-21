package outbound

import (
	"context"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
)

// RunSetupPageTest finds each topic in KAFKA_TOPICS and reads its last message (kafka.CheckTopic).
// The setup page runs it once the connector is configured and Kafka has every topic.
func (c *connector) RunSetupPageTest(ctx context.Context, _ map[string]string) runner.SetupPageTestResult {
	var r runner.SetupPageTestResult
	for _, topic := range c.topics {
		kafka.CheckTopic(ctx, c.cfg, topic, &r)
	}
	return r
}
