package inbound

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	ct "github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/configuitest"
)

// inboundEnv is a valid Inbound Connector environment, with one consumer, with vars added; an empty
// value unsets a variable.
func inboundEnv(vars settings.Map) settings.Map {
	env := settings.Map{
		"KAFKA_BROKERS": "localhost:9092",
		"INBOUND_CONFIG": `{"consumers": [{"topic": "events", "endpoint": "ep", "group": "events-reader", ` +
			`"service": "KafkaMessageReceiver", "operation": "receive", "deadLetterTopic": "events-dlq"}]}`,
	}
	for k, v := range vars {
		if v == "" {
			delete(env, k)
		} else {
			env[k] = v
		}
	}
	return env
}

// configure checks every variable the Inbound Connector reads in env and configures it, as the
// runner does.
func configure(t *testing.T, env settings.Map) (*connector, error) {
	t.Helper()
	conn := Connector.NewConnector()
	_, configured, err := runner.Configure(runner.InboundSettings(Connector), Connector.Program, conn, env)
	if configured {
		t.Cleanup(func() { _ = conn.ReleaseResources() })
	}
	return conn.(*connector), err
}

// The Inbound Connector reads its consumers, their receivers and the status interval.
func TestInbound_Configure(t *testing.T) {
	i, err := configure(t, inboundEnv(nil))
	require.NoError(t, err)
	require.Len(t, i.cfg.Consumers, 1)
	r := i.cfg.Consumers[0]
	require.Equal(t, "events", r.Topic)
	require.Equal(t, "events-reader", r.Group)
	require.Equal(t, "ep", r.Endpoint)
	require.Equal(t, "events-dlq", r.DeadLetterTopic)
	require.Equal(t, 24*time.Hour, r.OperationTimeout)
	require.Equal(t, 5*time.Minute, i.cfg.StatusInterval)
	require.NotNil(t, i.cfg.DeadLetters, "a consumer writes dead letters")
	require.Equal(t, []runner.InboundNexusReceiver{{Endpoint: "ep", Service: kafkaapi.KafkaMessageReceiver.ServiceName,
		Operation: kafkaapi.KafkaMessageReceiver.Receive.Name(), OperationTimeout: 24 * time.Hour}}, i.ListInboundNexusReceivers())

	i, err = configure(t, inboundEnv(settings.Map{"INBOUND_CONFIG": `{"consumers": [{"topic": "events", "endpoint": "ep", ` +
		`"group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`}))
	require.NoError(t, err)
	require.Nil(t, i.cfg.DeadLetters, "no consumer writes dead letters")

	_, err = configure(t, inboundEnv(settings.Map{"INBOUND_CONFIG": `{"consumers": [{"topic": "events"}]}`}))
	require.ErrorContains(t, err, "consumers[0] (events): set endpoint")

	_, err = configure(t, inboundEnv(settings.Map{"INBOUND_CONFIG": ""}))
	require.EqualError(t, err, "set INBOUND_CONFIG to the consumers, as JSON, or INBOUND_CONFIG_FILE to a file holding them")
}

// The Inbound Connector checks the Kafka settings against each other before it starts, once every
// variable is valid.
func TestConnector_ChecksTheKafkaSettings(t *testing.T) {
	_, err := configure(t, inboundEnv(settings.Map{"KAFKA_SASL_MECHANISM": "PLAIN"}))
	require.EqualError(t, err, "KAFKA_SASL_MECHANISM is set but KAFKA_USERNAME isn't: set the username and password, or unset KAFKA_SASL_MECHANISM for no login")
}

// The Inbound Connector's startup log shows its settings, never the password, and each consumer's
// receiver.
func TestInbound_StartupLog(t *testing.T) {
	var log bytes.Buffer
	env := inboundEnv(settings.Map{"KAFKA_USERNAME": "connector", "KAFKA_PASSWORD": "secret-password",
		"TEMPORAL_ADDRESS": "127.0.0.1:1", "TEMPORAL_NAMESPACE": "connectors"})
	err := runner.RunInbound(context.Background(), Connector, env, &log)
	require.ErrorContains(t, err, "Failed to connect to Temporal")
	report := log.String()
	require.NotContains(t, report, "secret-password")
	require.Regexp(t, `INBOUND_STATUS_INTERVAL +5m \(default\)\n`, report)
	require.Regexp(t, `KAFKA_CLIENT_LOG_LEVEL +warn \(default\)\n`, report)
	require.Contains(t, report, `Send messages to the operation KafkaMessageReceiver/receive on the Nexus endpoint "ep", each allowed 24h.`)
}

// The setup page's Kafka checks go through the kafka package's own Kafka code, not a client of this
// package's own.
func TestNoOwnClient(t *testing.T) {
	ct.RequireNoOwnClient(t, ".",
		"github.com/twmb/franz-go/pkg/kgo.NewClient",
		"github.com/twmb/franz-go/pkg/kadm.NewClient",
		"github.com/twmb/franz-go/pkg/kadm.NewOptClient",
	)
}
