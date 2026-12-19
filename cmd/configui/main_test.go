package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/config"
	"github.com/temporalio/nexus-connector-kafka/kafka/inbound"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/configui"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner/setuppage"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	ct "github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/configuitest"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
)

// programs are the setup page's programs, as main serves them.
var programs = setuppage.Programs(&outbound.Connector, &inbound.Connector, "./endpoint-description.md")

const pageTitle = config.SetupPageTitle

// newCluster starts an in-memory Kafka with one-partition topics, writes values to the first, and
// returns its brokers.
func newCluster(t *testing.T, topics []string, values ...string) string {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topics...))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	require.NoError(t, err)
	defer cl.Close()
	for i, v := range values {
		r := &kgo.Record{Topic: topics[0], Value: []byte(v)}
		if i == len(values)-1 {
			r.Key = []byte("k")
			r.Headers = []kgo.RecordHeader{{Key: "source", Value: []byte("test")}}
		}
		require.NoError(t, cl.ProduceSync(context.Background(), r).FirstErr())
	}
	return strings.Join(c.ListenAddrs(), ",")
}

// The page gets both programs with every variable in their settings lists, in order, and the
// values set now, but never a secret's value.
func TestSettings_JSON(t *testing.T) {
	h := configui.NewServer(pageTitle, ct.BaseEnv(t, settings.Map{
		"KAFKA_TOPICS":     "orders",
		"KAFKA_PASSWORD":   "hunter2_never_sent",
		"TEMPORAL_API_KEY": "temporal_key_never_sent",
		"https_proxy":      "http://user:proxy_pw_never_sent@proxy.example:8080",
	}), programs)
	rec := ct.Get(t, h, "/api/settings")
	require.Equal(t, http.StatusOK, rec.Code)
	require.NotContains(t, rec.Body.String(), "never_sent")

	var page configui.Page
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page))
	require.Equal(t, pageTitle, page.Title)
	require.Len(t, page.Programs, 2)
	wantTitles := [][]string{
		{"Nexus service", "Kafka", "Outbound Connector", "Network", "Logging", "Temporal"},
		{"Kafka", "Inbound Connector", "Network", "Logging", "Temporal"},
	}
	for i, want := range []*settings.Program{runner.OutboundSettings(outbound.Connector), runner.InboundSettings(inbound.Connector)} {
		p := page.Programs[i]
		require.Equal(t, want.ID, p.ID)
		require.Equal(t, want.Command, p.Command)
		var names, wantNames []string
		for _, s := range p.Sections {
			for _, v := range s.Variables {
				names = append(names, v.Name)
				require.NotEmpty(t, v.Help, v.Name)
			}
		}
		for _, v := range want.Variables() {
			wantNames = append(wantNames, v.Name)
		}
		require.Equal(t, wantNames, names, "every variable in the settings list, in its order")
		var titles []string
		for _, s := range p.Sections {
			titles = append(titles, s.Title)
		}
		require.Equal(t, wantTitles[i], titles)
		network := p.Sections[slices.Index(titles, "Network")]
		require.Equal(t, "gRPC", network.Variables[0].External)
		require.Equal(t, []string{"https_proxy"}, network.Variables[0].Aliases)
	}
	// The consumers' field: a text area, the example, and the link to the docs.
	consumers := page.Programs[1].Sections[1].Variables[0]
	require.Equal(t, "INBOUND_CONFIG", consumers.Name)
	require.True(t, consumers.Multiline)
	require.JSONEq(t, config.ConsumersExample, consumers.Example)
	require.Equal(t, "https://github.com/Evanthx/nexus-connector-kafka/blob/main/docs/setup.md#inbound-consumers", consumers.HelpURL)
	require.Equal(t, map[string]string{
		"KAFKA_TOPICS":         "orders",
		"TEMPORAL_CONFIG_FILE": filepath.Join(filepath.Dir(page.TemporalProfile.File), "none.toml"),
	}, page.Values)
	require.Equal(t, map[string]bool{
		"KAFKA_PASSWORD": true, "TEMPORAL_API_KEY": true, "TEMPORAL_CODEC_AUTH": false, "TEMPORAL_TLS_CLIENT_KEY_DATA": false,
	}, page.SecretsSet)
	// External variables: read-only, as gRPC reads them, masked, and never among the values sent.
	require.Equal(t, map[string]configui.PageExternal{
		"HTTPS_PROXY": {Set: true, From: "https_proxy", Value: "http://user:****@proxy.example:8080"},
		"NO_PROXY":    {},
	}, page.External)
}

// The Settings check reports exactly what the Inbound Connector would at startup, every invalid
// variable at once. The consumers' problems, which the connector's VerifyConfigurationValues finds
// once every variable is valid, are the Connector check's, as startup reports them.
func TestTest_ReportsEverySettingsProblemAsStartupDoes(t *testing.T) {
	programs := withTemporalTimeout(programs, time.Second)
	values := map[string]string{
		"INBOUND_CONFIG":   `{"consumers": [{"topic": "orders", "startFrom": "yesterday", "operationTimeout": "soon", "deleteDeadLetters": true}]}`,
		"TEMPORAL_ADDRESS": "127.0.0.1:1", "TEMPORAL_NAMESPACE": "connectors",
	}
	_, resp := ct.PostTest(t, configui.NewServer(pageTitle, ct.BaseEnv(t, nil), programs), configui.TestRequest{Program: "inbound", Values: values})
	require.False(t, resp.OK)
	all := runner.InboundSettings(inbound.Connector)
	_, startupErr := all.Load(settings.Map(values))
	require.Error(t, startupErr)
	require.Equal(t, strings.Split(startupErr.Error(), "\n"), ct.CheckTitled(t, resp, "Settings").Problems)
	require.Equal(t, []string{"set KAFKA_BROKERS: the Kafka brokers, as comma-separated host:port"}, ct.CheckTitled(t, resp, "Settings").Problems)
	require.Equal(t, "Fix the settings first.", ct.CheckTitled(t, resp, "Connector").Skipped)

	values["KAFKA_BROKERS"] = "127.0.0.1:1"
	_, resp = ct.PostTest(t, configui.NewServer(pageTitle, ct.BaseEnv(t, nil), programs), configui.TestRequest{Program: "inbound", Values: values})
	require.Empty(t, ct.CheckTitled(t, resp, "Settings").Problems)
	require.Contains(t, ct.CheckTitled(t, resp, "Temporal").Problems[0], "Failed to connect to Temporal at 127.0.0.1:1")
	_, _, startupErr = runner.Configure(all, inbound.Connector.Program, inbound.Connector.NewConnector(), settings.Map(values))
	problems := ct.CheckTitled(t, resp, "Connector").Problems
	require.Equal(t, strings.Split(startupErr.Error(), "\n"), problems)
	require.Equal(t, []string{
		`consumers[0] (orders): operationTimeout must be a duration such as "500ms" or "1h", not "soon"`,
		`consumers[0] (orders): startFrom must be "oldest" or "newest", not "yesterday"`,
		"consumers[0] (orders): set endpoint: the Nexus endpoint to deliver to",
		"consumers[0] (orders): set group: the Kafka consumer group it joins",
		"consumers[0] (orders): set service: the Nexus service the receiver serves, on the consumer or in defaults",
		"consumers[0] (orders): set operation: the operation started for each message, on the consumer or in defaults",
	}, problems)
}

// The Outbound Connector's Test reads each allowed topic's last message with the programs' Kafka
// code, the same one each time, using the page's values in place of those where configui runs.
func TestTest_ReadsTheLastMessage(t *testing.T) {
	programs := withTemporalTimeout(programs, time.Second)
	brokers := newCluster(t, []string{"orders", "billing"}, "first", "last order")
	h := configui.NewServer(pageTitle, ct.BaseEnv(t, settings.Map{"KAFKA_TOPICS": "replaced-by-the-page"}), programs)
	req := configui.TestRequest{Program: "outbound", Values: map[string]string{
		"KAFKA_BROKERS": brokers, "KAFKA_TOPICS": "orders,billing", "TEMPORAL_API_KEY": "typed_s3cret", "TEMPORAL_ADDRESS": "127.0.0.1:1",
		"NEXUS_TASK_QUEUE": "kafka",
	}}
	for range 2 {
		raw, resp := ct.PostTest(t, h, req)
		require.NotContains(t, raw, "s3cret")
		k := ct.CheckTitled(t, resp, "Connector")
		require.Empty(t, k.Problems)
		require.Equal(t, []string{"The connector accepts its settings (ConfigureConnector).", "The system answers (WaitUntilExternalSystemIsReachable)."}, k.Passed[:2])
		k.Passed = k.Passed[2:]
		require.Contains(t, k.Passed[0], `found the topic "orders"`)
		require.Contains(t, k.Passed[1], `Read the last message of "orders": partition 0, offset 1, timestamp `)
		require.Equal(t, []string{"Key: k", "Value: last order", "Header source: test"}, k.Passed[2:5])
		require.Contains(t, k.Passed[5], `found the topic "billing"`)
		require.Equal(t, `The topic "billing" has no messages to read.`, k.Passed[6])
	}
}

// A topic that doesn't exist keeps WaitUntilExternalSystemIsReachable waiting, as it keeps the
// program waiting, until the page's time limit; the page's log has each attempt's error.
func TestTest_MissingTopic(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out the setup page's 20-second limit")
	}
	programs := withTemporalTimeout(programs, time.Second)
	brokers := newCluster(t, []string{"orders"})
	_, resp := ct.PostTest(t, configui.NewServer(pageTitle, ct.BaseEnv(t, nil), programs), configui.TestRequest{Program: "outbound", Values: map[string]string{
		"KAFKA_BROKERS": brokers, "KAFKA_TOPICS": "orders,missing", "TEMPORAL_ADDRESS": "127.0.0.1:1", "NEXUS_TASK_QUEUE": "kafka",
	}})
	require.False(t, resp.OK)
	require.Equal(t, []string{"The system didn't answer within 20s. The setup page's log has each attempt's error."},
		ct.CheckTitled(t, resp, "Connector").Problems)
}

// The Inbound Connector's Consumers check lists every consumer resolved, then checks each consumer's topic
// and dead-letter topic in Kafka.
func TestTest_InboundConsumers(t *testing.T) {
	programs := withTemporalTimeout(programs, time.Second)
	brokers := newCluster(t, []string{"orders", "customers", "orders-dlq"}, "m")
	h := configui.NewServer(pageTitle, ct.BaseEnv(t, nil), programs)
	req := configui.TestRequest{Program: "inbound", Values: map[string]string{
		"KAFKA_BROKERS": brokers, "TEMPORAL_ADDRESS": "127.0.0.1:1", "TEMPORAL_NAMESPACE": "connectors",
		"INBOUND_CONFIG": `{"defaults": {"deadLetterTopic": "orders-dlq", "service": "KafkaMessageReceiver", "operation": "receive"}, "consumers": [
			{"topic": "orders", "endpoint": "ep", "group": "orders-reader"},
			{"topic": "customers", "endpoint": "ep2", "group": "customers-reader", "deleteDeadLetters": true, "byteValues": true}]}`,
	}}
	_, resp := ct.PostTest(t, h, req)
	r := ct.CheckTitled(t, resp, "Connector")
	require.Empty(t, r.Problems)
	r.Passed = r.Passed[2:] // configured, and Kafka has every topic
	require.Equal(t, `Consumer 0: topic "orders" to endpoint "ep" (KafkaMessageReceiver/receive), group "orders-reader", `+
		`start from oldest, one operation per message (input: {"value": ...}, the message's value as a string), operations allowed 24h0m0s, `+
		`dead letters to "orders-dlq".`, r.Passed[0])
	require.Contains(t, r.Passed[1], `Consumer 1: topic "customers" to endpoint "ep2"`)
	require.Contains(t, r.Passed[1], "dead letters deleted")
	require.Contains(t, r.Passed[1], `(input: {"valueBytes": ...}, the message's value as bytes, base64 in JSON)`)
	require.Contains(t, strings.Join(r.Passed, "\n"), `found the dead-letter topic "orders-dlq"`)
	require.Contains(t, strings.Join(r.Passed, "\n"), `found the topic "customers"`)

}

// Against a dev server: the namespace exists; the Outbound Connector's Test reports a missing
// endpoint targeting its task queue with the command to create one, and the Inbound Connector's
// that each consumer's endpoint doesn't exist, until each does.
func TestTest_Temporal(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a dev server")
	}
	cli, err := exec.LookPath("temporal")
	if err != nil {
		t.Skip("the temporal CLI is not on the PATH")
	}
	programs := withTemporalTimeout(programs, 10*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath: cli, ClientOptions: &client.Options{Namespace: "connectors"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Stop() })
	createEndpoint := func(name, taskQueue string) {
		_, err := server.Client().OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
			Spec: &nexuspb.EndpointSpec{
				Name: name,
				Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{
					Namespace: "connectors", TaskQueue: taskQueue,
				}}},
			},
		})
		require.NoError(t, err)
	}

	base := ct.BaseEnv(t, nil)
	h := configui.NewServer(pageTitle, base, programs)
	connected := []string{"No Temporal profile file at " + base["TEMPORAL_CONFIG_FILE"] + ": only the TEMPORAL_* variables apply.",
		"Connected to Temporal at " + server.FrontendHostPort() + ".", `Namespace "connectors" exists.`}
	outboundReq := configui.TestRequest{Program: "outbound", Values: map[string]string{
		"NEXUS_TASK_QUEUE": "kafka-orders", "TEMPORAL_ADDRESS": server.FrontendHostPort(), "TEMPORAL_NAMESPACE": "connectors",
		"TEMPORAL_CONFIG_FILE": base["TEMPORAL_CONFIG_FILE"], // as the page sends every variable it shows
	}}
	_, resp := ct.PostTest(t, h, outboundReq)
	temporal := ct.CheckTitled(t, resp, "Temporal")
	require.Equal(t, connected, temporal.Passed)
	require.Len(t, temporal.Problems, 1)
	require.Contains(t, temporal.Problems[0], `No Nexus endpoint targets namespace "connectors" and task queue "kafka-orders"`)
	require.Contains(t, temporal.Problems[0], "temporal operator nexus endpoint create --name kafka-endpoint --target-namespace connectors "+
		"--target-task-queue kafka-orders --description-file ./endpoint-description.md")
	createEndpoint("orders-endpoint", "kafka-orders")
	_, resp = ct.PostTest(t, h, outboundReq)
	temporal = ct.CheckTitled(t, resp, "Temporal")
	require.Empty(t, temporal.Problems)
	require.Contains(t, temporal.Passed, `Nexus endpoint "orders-endpoint" targets namespace "connectors" and task queue "kafka-orders".`)

	inboundReq := configui.TestRequest{Program: "inbound", Values: map[string]string{
		"KAFKA_BROKERS": newCluster(t, []string{"a", "b"}), "TEMPORAL_ADDRESS": server.FrontendHostPort(), "TEMPORAL_NAMESPACE": "connectors",
		"TEMPORAL_CONFIG_FILE": base["TEMPORAL_CONFIG_FILE"],
		"INBOUND_CONFIG": `{"defaults": {"deleteDeadLetters": true, "service": "KafkaMessageReceiver", "operation": "receive"}, "consumers": [` +
			`{"topic": "a", "endpoint": "receiver-endpoint", "group": "a-reader"}, {"topic": "b", "endpoint": "other-endpoint", "group": "b-reader"}]}`,
	}}
	_, resp = ct.PostTest(t, h, inboundReq)
	require.Equal(t, connected, ct.CheckTitled(t, resp, "Temporal").Passed)
	consumers := ct.CheckTitled(t, resp, "Connector")
	require.Contains(t, consumers.Problems, `Nexus endpoint "receiver-endpoint", which the program calls, doesn't exist. Create it, targeting `+
		`the namespace and task queue of the worker that serves it (a dev server forgets endpoints when it restarts): `+
		`temporal operator nexus endpoint create --name receiver-endpoint --target-namespace <namespace> --target-task-queue <task queue>`)
	require.Contains(t, strings.Join(consumers.Problems, "\n"), `Nexus endpoint "other-endpoint", which the program calls, doesn't exist.`)
	createEndpoint("receiver-endpoint", "receiver")
	_, resp = ct.PostTest(t, h, inboundReq)
	consumers = ct.CheckTitled(t, resp, "Connector")
	require.Contains(t, consumers.Passed,
		`Nexus endpoint "receiver-endpoint", which the program calls, exists: it targets namespace "connectors" and task queue "receiver".`)
	require.NotContains(t, strings.Join(consumers.Problems, "\n"), `"receiver-endpoint"`)
	require.Contains(t, strings.Join(consumers.Problems, "\n"), `Nexus endpoint "other-endpoint", which the program calls, doesn't exist.`)

	outboundReq.Values["TEMPORAL_NAMESPACE"] = "missing"
	_, resp = ct.PostTest(t, h, outboundReq)
	require.Contains(t, ct.CheckTitled(t, resp, "Temporal").Problems[0], `Namespace "missing" doesn't exist.`)
}

// The setup page refuses an internal dead-letter topic, as startup does: through the same wait.
func TestTest_InternalDeadLetterTopic(t *testing.T) {
	programs := withTemporalTimeout(programs, time.Second)
	brokers := newCluster(t, []string{"orders"})
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers))
	require.NoError(t, err)
	defer cl.Close()
	internal := "true"
	_, err = kadm.NewClient(cl).CreateTopic(context.Background(), 1, 1, map[string]*string{"kfake.is_internal": &internal}, "internal-dlq")
	require.NoError(t, err)

	_, resp := ct.PostTest(t, configui.NewServer(pageTitle, ct.BaseEnv(t, nil), programs), configui.TestRequest{Program: "inbound", Values: map[string]string{
		"KAFKA_BROKERS": brokers, "TEMPORAL_ADDRESS": "127.0.0.1:1", "TEMPORAL_NAMESPACE": "connectors",
		"INBOUND_CONFIG": `{"consumers": [{"topic": "orders", "endpoint": "ep", "group": "orders-reader", ` +
			`"service": "KafkaMessageReceiver", "operation": "receive", "deadLetterTopic": "internal-dlq"}]}`,
	}})
	require.Equal(t, []string{`The system can't be used: waiting for Kafka at ` + brokers + `: topic "internal-dlq" is a topic Kafka keeps for itself (internal); choose another topic`},
		ct.CheckTitled(t, resp, "Connector").Problems)
}

// withTemporalTimeout is a copy of programs whose Temporal checks give up after d, for a test that
// connects to an address nothing answers on.
func withTemporalTimeout(programs []configui.Program, d time.Duration) []configui.Program {
	out := make([]configui.Program, len(programs))
	for i, p := range programs {
		p.TemporalTimeout = d
		out[i] = p
	}
	return out
}
