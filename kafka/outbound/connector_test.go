package outbound

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/connectortest"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/twmb/franz-go/pkg/kfake"
)

// The built-in tests, which every method of a complete connector passes, against an in-memory
// Kafka (kfake).

// builtInTopic is the topic the built-in tests write to.
const builtInTopic = "customers"

// newKafka starts an in-memory Kafka with builtInTopic and returns its brokers, as KAFKA_BROKERS.
func newKafka(t *testing.T) string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, builtInTopic))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return strings.Join(c.ListenAddrs(), ",")
}

func TestOutboundConnector(t *testing.T) {
	connectortest.TestOutboundConnector(t, connectortest.OutboundTest{
		Program: Connector,
		Environment: func(t *testing.T) settings.Map {
			return settings.Map{"KAFKA_BROKERS": newKafka(t), "KAFKA_TOPICS": builtInTopic}
		},
		Calls: []connectortest.OperationCall{{
			Service:   kafkaapi.KafkaService.ServiceName,
			Operation: kafkaapi.KafkaService.Write.Name(),
			Input:     kafkaapi.WriteInput{Topic: builtInTopic, Value: new("hello")},
			CheckOutput: func(t *testing.T, output json.RawMessage) {
				var out kafkaapi.WriteOutput
				require.NoError(t, json.Unmarshal(output, &out))
			},
		}},
		// A topic not in KAFKA_TOPICS is refused, as a bad request.
		FailingCall: &connectortest.OperationCall{
			Service:   kafkaapi.KafkaService.ServiceName,
			Operation: kafkaapi.KafkaService.Write.Name(),
			Input:     kafkaapi.WriteInput{Topic: "not-allowed", Value: new("hello")},
		},
	})
}
