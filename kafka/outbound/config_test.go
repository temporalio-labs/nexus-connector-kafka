package outbound

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexushost"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"go.temporal.io/sdk/client"
)

// kafkaEnv is the Kafka variables the Outbound Connector needs, with vars added.
func kafkaEnv(vars settings.Map) settings.Map {
	env := settings.Map{"KAFKA_BROKERS": "localhost:9092", "KAFKA_TOPICS": "orders,billing"}
	maps.Copy(env, vars)
	return env
}

// load checks every variable the Outbound Connector reads in env, as nexushost does, and builds
// it.
func load(t *testing.T, env settings.Map) (*instance, error) {
	t.Helper()
	vals, err := nexushost.Program(Connector{}).Load(env)
	if err != nil {
		return nil, err
	}
	inst, err := Connector{}.New(vals, env)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { _ = inst.Close() })
	return inst.(*instance), nil
}

// Loading collects all invalid values in one error rather than stopping at the first.
func TestLoad_ReportsEveryInvalidValue(t *testing.T) {
	_, err := load(t, settings.Map{})
	require.EqualError(t, err, "set NEXUS_TASK_QUEUE: the task queue the Outbound Connector's Nexus endpoint targets\n"+
		"set KAFKA_BROKERS: the Kafka brokers, as comma-separated host:port\n"+
		"set KAFKA_TOPICS: the topics callers may write to, comma-separated")
}

// The task queue has no default: unset, the Outbound Connector won't start.
func TestLoad_TaskQueueRequired(t *testing.T) {
	_, err := load(t, kafkaEnv(nil))
	require.EqualError(t, err, "set NEXUS_TASK_QUEUE: the task queue the Outbound Connector's Nexus endpoint targets")
}

// The startup report says where to point the endpoint, and never shows the password.
func TestReport(t *testing.T) {
	env := kafkaEnv(settings.Map{
		"KAFKA_USERNAME": "connector", "KAFKA_PASSWORD": "secret-password",
		"NEXUS_TASK_QUEUE": "nexus-connector-kafka-orders",
	})
	inst, err := load(t, env)
	require.NoError(t, err)
	report := nexushost.Report(env, "nexus-connector-kafka-orders", client.Options{Namespace: "connectors", HostPort: "localhost:7233"}, inst)
	require.NotContains(t, report, "secret-password")
	require.Contains(t, report, "with the operation write")
	require.Contains(t, report, `point the Outbound Connector's Nexus endpoint at it`)
	require.Regexp(t, `NEXUS_TASK_QUEUE +nexus-connector-kafka-orders\n`, report)
	require.Contains(t, report, "with no activity")
	require.Regexp(t, `KAFKA_TOPICS +orders,billing\n`, report)
	require.Contains(t, report, `for the topics "orders", "billing"`)
	require.NotContains(t, report, "KAFKA_START_FROM", "only the Inbound Connector reads it")
}

// KAFKA_TOPICS is exact names: an empty entry, a duplicate, or a name Kafka doesn't allow is an
// error, each reported. A name starting with _ is allowed.
func TestLoad_Topics(t *testing.T) {
	inst, err := load(t, kafkaEnv(settings.Map{"KAFKA_TOPICS": "_private, orders", "NEXUS_TASK_QUEUE": "q"}))
	require.NoError(t, err)
	require.Equal(t, []string{"_private", "orders"}, inst.topics)

	_, err = load(t, kafkaEnv(settings.Map{"KAFKA_TOPICS": "orders,,billing,orders,bad*name,..", "NEXUS_TASK_QUEUE": "q"}))
	require.EqualError(t, err, "KAFKA_TOPICS: entry 2 is empty; remove the extra comma\n"+
		`KAFKA_TOPICS lists "orders" twice`+"\n"+
		`KAFKA_TOPICS: topic name "bad*name" has characters Kafka doesn't allow: use letters, digits, '.', '_' and '-'`+"\n"+
		`KAFKA_TOPICS: topic name ".." isn't allowed by Kafka`)
}
