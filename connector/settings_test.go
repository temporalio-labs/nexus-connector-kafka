package connector

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	ct "github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/configuitest"
)

// outboundEnv is the Kafka variables the Outbound Connector needs, with vars added.
func outboundEnv(vars settings.Map) settings.Map {
	env := settings.Map{"KAFKA_BROKERS": "localhost:9092", "KAFKA_TOPICS": "orders,billing"}
	maps.Copy(env, vars)
	return env
}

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

// configureOutbound checks every variable the Outbound Connector reads in env and configures it,
// as the runner does.
func configureOutbound(t *testing.T, env settings.Map) (*Outbound, error) {
	t.Helper()
	conn := OutboundProgram.NewConnector()
	_, configured, err := runner.Configure(runner.OutboundSettings(OutboundProgram), OutboundProgram.Program, conn, env)
	if configured {
		t.Cleanup(func() { _ = conn.ReleaseResources() })
	}
	return conn.(*Outbound), err
}

// configureInbound is configureOutbound for the Inbound Connector.
func configureInbound(t *testing.T, env settings.Map) (*Inbound, error) {
	t.Helper()
	conn := InboundProgram.NewConnector()
	_, configured, err := runner.Configure(runner.InboundSettings(InboundProgram), InboundProgram.Program, conn, env)
	if configured {
		t.Cleanup(func() { _ = conn.ReleaseResources() })
	}
	return conn.(*Inbound), err
}

// Loading collects all invalid values in one error rather than stopping at the first.
func TestOutbound_ReportsEveryInvalidValue(t *testing.T) {
	_, err := configureOutbound(t, settings.Map{})
	require.EqualError(t, err, "set NEXUS_TASK_QUEUE: the task queue the Outbound Connector's Nexus endpoint targets\n"+
		"set KAFKA_BROKERS: the Kafka brokers, as comma-separated host:port\n"+
		"set KAFKA_TOPICS: the topics callers may write to, comma-separated")
}

// The task queue has no default: unset, the Outbound Connector won't start.
func TestOutbound_TaskQueueRequired(t *testing.T) {
	_, err := configureOutbound(t, outboundEnv(nil))
	require.EqualError(t, err, "set NEXUS_TASK_QUEUE: the task queue the Outbound Connector's Nexus endpoint targets")
}

// KAFKA_TOPICS is exact names: an empty entry, a duplicate, or a name Kafka doesn't allow is an
// error, each reported. A name starting with _ is allowed.
func TestOutbound_Topics(t *testing.T) {
	o, err := configureOutbound(t, outboundEnv(settings.Map{"KAFKA_TOPICS": "_private, orders", "NEXUS_TASK_QUEUE": "q"}))
	require.NoError(t, err)
	require.Equal(t, []string{"_private", "orders"}, o.topics)

	_, err = configureOutbound(t, outboundEnv(settings.Map{"KAFKA_TOPICS": "orders,,billing,orders,bad*name,..", "NEXUS_TASK_QUEUE": "q"}))
	require.EqualError(t, err, "KAFKA_TOPICS: entry 2 is empty; remove the extra comma\n"+
		`KAFKA_TOPICS lists "orders" twice`+"\n"+
		`KAFKA_TOPICS: topic name "bad*name" has characters Kafka doesn't allow: use letters, digits, '.', '_' and '-'`+"\n"+
		`KAFKA_TOPICS: topic name ".." isn't allowed by Kafka`)
}

// Both programs check the Kafka rules before they start, once every variable is valid.
func TestPrograms_CheckTheKafkaRules(t *testing.T) {
	env := settings.Map{"KAFKA_SASL_MECHANISM": "PLAIN", "NEXUS_TASK_QUEUE": "q"}
	_, err := configureOutbound(t, outboundEnv(env))
	require.EqualError(t, err, "KAFKA_SASL_MECHANISM is set but KAFKA_USERNAME isn't: set the username and password, or unset KAFKA_SASL_MECHANISM for no login")
	_, err = configureInbound(t, inboundEnv(env))
	require.EqualError(t, err, "KAFKA_SASL_MECHANISM is set but KAFKA_USERNAME isn't: set the username and password, or unset KAFKA_SASL_MECHANISM for no login")
}

// The Inbound Connector reads its consumers, their receivers and the status interval.
func TestInbound_Configure(t *testing.T) {
	i, err := configureInbound(t, inboundEnv(nil))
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

	i, err = configureInbound(t, inboundEnv(settings.Map{"INBOUND_CONFIG": `{"consumers": [{"topic": "events", "endpoint": "ep", ` +
		`"group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`}))
	require.NoError(t, err)
	require.Nil(t, i.cfg.DeadLetters, "no consumer writes dead letters")

	_, err = configureInbound(t, inboundEnv(settings.Map{"INBOUND_CONFIG": `{"consumers": [{"topic": "events"}]}`}))
	require.ErrorContains(t, err, "consumers[0] (events): set endpoint")

	_, err = configureInbound(t, inboundEnv(settings.Map{"INBOUND_CONFIG": ""}))
	require.EqualError(t, err, "set INBOUND_CONFIG to the consumers, as JSON, or INBOUND_CONFIG_FILE to a file holding them")
}

// The Outbound Connector's startup log shows its settings, never the password, and where to point
// the endpoint, even when it can't start.
func TestOutbound_StartupLog(t *testing.T) {
	var log bytes.Buffer
	env := outboundEnv(settings.Map{"KAFKA_USERNAME": "connector", "KAFKA_PASSWORD": "secret-password",
		"NEXUS_TASK_QUEUE": "nexus-connector-kafka-orders", "TEMPORAL_ADDRESS": "127.0.0.1:1", "TEMPORAL_NAMESPACE": "connectors"})
	err := runner.RunOutbound(context.Background(), OutboundProgram, env, &log)
	require.ErrorContains(t, err, "Failed to connect to Temporal")
	report := log.String()
	require.NotContains(t, report, "secret-password")
	require.Regexp(t, `KAFKA_PASSWORD +set \(hidden\)\n`, report)
	require.Regexp(t, `NEXUS_TASK_QUEUE +nexus-connector-kafka-orders\n`, report)
	require.Regexp(t, `KAFKA_TOPICS +orders,billing\n`, report)
	require.Contains(t, report, `point the Outbound Connector's Nexus endpoint at it`)
	require.NotContains(t, report, "INBOUND_CONFIG", "only the Inbound Connector reads it")
}

// The Inbound Connector's startup log shows its settings, never the password, and each consumer's
// receiver.
func TestInbound_StartupLog(t *testing.T) {
	var log bytes.Buffer
	env := inboundEnv(settings.Map{"KAFKA_USERNAME": "connector", "KAFKA_PASSWORD": "secret-password",
		"TEMPORAL_ADDRESS": "127.0.0.1:1", "TEMPORAL_NAMESPACE": "connectors"})
	err := runner.RunInbound(context.Background(), InboundProgram, env, &log)
	require.ErrorContains(t, err, "Failed to connect to Temporal")
	report := log.String()
	require.NotContains(t, report, "secret-password")
	require.Regexp(t, `INBOUND_STATUS_INTERVAL +5m \(default\)\n`, report)
	require.Regexp(t, `KAFKA_CLIENT_LOG_LEVEL +warn \(default\)\n`, report)
	require.Contains(t, report, `Send messages to the operation KafkaMessageReceiver/receive on the Nexus endpoint "ep", each allowed 24h.`)
}

// A key, value or header is shown cut to maxShown bytes, at the start of a character, saying how
// long it is; one that isn't UTF-8 as base64, cut the same way.
func TestText_CutsLongValues(t *testing.T) {
	require.Equal(t, "short", text([]byte("short")))
	require.Equal(t, strings.Repeat("a", maxShown), text([]byte(strings.Repeat("a", maxShown))))
	long := strings.Repeat("a", maxShown-1) + "é" + strings.Repeat("b", 5<<20)
	require.Equal(t, strings.Repeat("a", maxShown-1)+fmt.Sprintf("... (%d bytes in all)", len(long)), text([]byte(long)))
	bin := bytes.Repeat([]byte{0xff}, 5<<20)
	got := text(bin)
	require.True(t, strings.HasPrefix(got, "(base64) /////"))
	require.True(t, strings.HasSuffix(got, fmt.Sprintf("... (%d bytes in all)", len(bin))))
	require.Less(t, len(got), maxShown+50)
}

// The setup page's Kafka checks go through the kafka package, not a client of the connector's own.
func TestNoOwnClient(t *testing.T) {
	ct.RequireNoOwnClient(t, ".",
		"github.com/twmb/franz-go/pkg/kgo.NewClient",
		"github.com/twmb/franz-go/pkg/kadm.NewClient",
		"github.com/twmb/franz-go/pkg/kadm.NewOptClient",
	)
}
