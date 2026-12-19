package outbound

import (
	"bytes"
	"context"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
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

// configure checks every variable the Outbound Connector reads in env and configures it,
// as the runner does.
func configure(t *testing.T, env settings.Map) (*connector, error) {
	t.Helper()
	conn := Connector.NewConnector()
	_, configured, err := runner.Configure(runner.OutboundSettings(Connector), Connector.Program, conn, env)
	if configured {
		t.Cleanup(func() { _ = conn.ReleaseResources() })
	}
	return conn.(*connector), err
}

// Loading collects all invalid values in one error rather than stopping at the first.
func TestOutbound_ReportsEveryInvalidValue(t *testing.T) {
	_, err := configure(t, settings.Map{})
	require.EqualError(t, err, "set NEXUS_TASK_QUEUE: the task queue the Outbound Connector's Nexus endpoint targets\n"+
		"set KAFKA_BROKERS: the Kafka brokers, as comma-separated host:port\n"+
		"set KAFKA_TOPICS: the topics callers may write to, comma-separated")
}

// The task queue has no default: unset, the Outbound Connector won't start.
func TestOutbound_TaskQueueRequired(t *testing.T) {
	_, err := configure(t, outboundEnv(nil))
	require.EqualError(t, err, "set NEXUS_TASK_QUEUE: the task queue the Outbound Connector's Nexus endpoint targets")
}

// KAFKA_TOPICS is exact names: an empty entry, a duplicate, or a name Kafka doesn't allow is an
// error, each reported. A name starting with _ is allowed.
func TestOutbound_Topics(t *testing.T) {
	o, err := configure(t, outboundEnv(settings.Map{"KAFKA_TOPICS": "_private, orders", "NEXUS_TASK_QUEUE": "q"}))
	require.NoError(t, err)
	require.Equal(t, []string{"_private", "orders"}, o.topics)

	_, err = configure(t, outboundEnv(settings.Map{"KAFKA_TOPICS": "orders,,billing,orders,bad*name,..", "NEXUS_TASK_QUEUE": "q"}))
	require.EqualError(t, err, "KAFKA_TOPICS: entry 2 is empty; remove the extra comma\n"+
		`KAFKA_TOPICS lists "orders" twice`+"\n"+
		`KAFKA_TOPICS: topic name "bad*name" has characters Kafka doesn't allow: use letters, digits, '.', '_' and '-'`+"\n"+
		`KAFKA_TOPICS: topic name ".." isn't allowed by Kafka`)
}

// The Outbound Connector checks the Kafka settings against each other before it starts, once every
// variable is valid.
func TestConnector_ChecksTheKafkaSettings(t *testing.T) {
	_, err := configure(t, outboundEnv(settings.Map{"KAFKA_SASL_MECHANISM": "PLAIN", "NEXUS_TASK_QUEUE": "q"}))
	require.EqualError(t, err, "KAFKA_SASL_MECHANISM is set but KAFKA_USERNAME isn't: set the username and password, or unset KAFKA_SASL_MECHANISM for no login")
}

// The Outbound Connector's startup log shows its settings, never the password, and where to point
// the endpoint, even when it can't start.
func TestOutbound_StartupLog(t *testing.T) {
	var log bytes.Buffer
	env := outboundEnv(settings.Map{"KAFKA_USERNAME": "connector", "KAFKA_PASSWORD": "secret-password",
		"NEXUS_TASK_QUEUE": "nexus-connector-kafka-orders", "TEMPORAL_ADDRESS": "127.0.0.1:1", "TEMPORAL_NAMESPACE": "connectors"})
	err := runner.RunOutbound(context.Background(), Connector, env, &log)
	require.ErrorContains(t, err, "Failed to connect to Temporal")
	report := log.String()
	require.NotContains(t, report, "secret-password")
	require.Regexp(t, `KAFKA_PASSWORD +set \(hidden\)\n`, report)
	require.Regexp(t, `NEXUS_TASK_QUEUE +nexus-connector-kafka-orders\n`, report)
	require.Regexp(t, `KAFKA_TOPICS +orders,billing\n`, report)
	require.Contains(t, report, `point the Outbound Connector's Nexus endpoint at it`)
	require.NotContains(t, report, "INBOUND_CONFIG", "only the Inbound Connector reads it")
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
