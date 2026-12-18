package connector

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/connectortest"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// The built-in tests, which every method of a complete connector passes, against an in-memory
// Kafka (kfake).

// testTopic is the topic the tests write to and read from.
const testTopic = "customers"

// newKafka starts an in-memory Kafka with testTopic and returns its brokers, as KAFKA_BROKERS.
func newKafka(t *testing.T) string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, testTopic))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return strings.Join(c.ListenAddrs(), ",")
}

func TestOutboundConnector(t *testing.T) {
	connectortest.TestOutboundConnector(t, connectortest.OutboundTest{
		Program: OutboundProgram,
		Environment: func(t *testing.T) settings.Map {
			return settings.Map{"KAFKA_BROKERS": newKafka(t), "KAFKA_TOPICS": testTopic}
		},
		Calls: []connectortest.OperationCall{{
			Service:   kafkaapi.KafkaService.ServiceName,
			Operation: kafkaapi.KafkaService.Write.Name(),
			Input:     kafkaapi.WriteInput{Topic: testTopic, Value: new("hello")},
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

func TestInboundConnector(t *testing.T) {
	connectortest.TestInboundConnector(t, connectortest.InboundTest{
		Program: InboundProgram,
		Environment: func(t *testing.T) settings.Map {
			return settings.Map{
				"KAFKA_BROKERS": newKafka(t),
				"INBOUND_CONFIG": `{"consumers": [{"topic": "` + testTopic + `", "endpoint": "kafka-receiver", "group": "test-reader", ` +
					`"service": "KafkaMessageReceiver", "operation": "receive", "deleteDeadLetters": true}]}`,
			}
		},
		PutTestMessage: func(t *testing.T, env settings.Map) any {
			cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(env["KAFKA_BROKERS"], ",")...))
			require.NoError(t, err)
			defer cl.Close()
			require.NoError(t, cl.ProduceSync(context.Background(), &kgo.Record{Topic: testTopic, Value: []byte("a test message")}).FirstErr())
			return kafkaapi.ReceiveInput{Value: new("a test message")}
		},
	})
}
