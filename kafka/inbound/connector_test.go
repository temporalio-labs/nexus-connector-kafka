package inbound

import (
	"context"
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

// builtInTopic is the topic the built-in tests read from.
const builtInTopic = "customers"

// newKafka starts an in-memory Kafka with builtInTopic and returns its brokers, as KAFKA_BROKERS.
func newKafka(t *testing.T) string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, builtInTopic))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return strings.Join(c.ListenAddrs(), ",")
}

func TestInboundConnector(t *testing.T) {
	connectortest.TestInboundConnector(t, connectortest.InboundTest{
		Program: Connector,
		Environment: func(t *testing.T) settings.Map {
			return settings.Map{
				"KAFKA_BROKERS": newKafka(t),
				"INBOUND_CONFIG": `{"consumers": [{"topic": "` + builtInTopic + `", "endpoint": "kafka-receiver", "group": "test-reader", ` +
					`"service": "KafkaMessageReceiver", "operation": "receive", "deleteDeadLetters": true}]}`,
			}
		},
		PutTestMessage: func(t *testing.T, env settings.Map) any {
			cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(env["KAFKA_BROKERS"], ",")...))
			require.NoError(t, err)
			defer cl.Close()
			require.NoError(t, cl.ProduceSync(context.Background(), &kgo.Record{Topic: builtInTopic, Value: []byte("a test message")}).FirstErr())
			return kafkaapi.ReceiveInput{Value: new("a test message")}
		},
	})
}
