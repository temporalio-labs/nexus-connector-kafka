package outbound

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/temporalclient"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/codectest"
	"github.com/temporalio/nexus-connector-kafka/test/nexuscaller"
	"github.com/temporalio/nexus-connector-kafka/test/testenv"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// writeWithin calls write through endpoint once with the given Nexus operation timeout.
func writeWithin(ctx workflow.Context, endpoint string, in kafkaapi.WriteInput, timeout time.Duration) error {
	c := workflow.NewNexusClient(endpoint, kafkaapi.KafkaService.ServiceName)
	return c.ExecuteOperation(ctx, kafkaapi.KafkaService.Write, in, workflow.NexusOperationOptions{ScheduleToCloseTimeout: timeout}).Get(ctx, nil)
}

// writeRawWithin calls write through endpoint once with input, which needn't be a valid
// WriteInput, as a caller without the generated types could.
func writeRawWithin(ctx workflow.Context, endpoint string, input map[string]any, timeout time.Duration) error {
	c := workflow.NewNexusClient(endpoint, kafkaapi.KafkaService.ServiceName)
	return c.ExecuteOperation(ctx, kafkaapi.KafkaService.Write.Name(), input, workflow.NexusOperationOptions{ScheduleToCloseTimeout: timeout}).Get(ctx, nil)
}

type harness struct {
	kafkaCfg  kafka.Config // with the customers and orders topics
	connector client.Client
	test      client.Client
}

// newHarness starts an in-memory Kafka and a dev server, with a worker for the test caller in the
// test namespace, whose calling plugin holds Endpoint. It serves no endpoint yet: see serve.
func newHarness(t *testing.T) harness {
	t.Helper()
	kafkaCfg := testenv.Kafka(t)
	connector, test := testenv.Temporal(t)
	caller := worker.New(test, nexuscaller.TaskQueue, worker.Options{
		Plugins: []worker.Plugin{kafkacaller.Plugin(nexuscaller.Endpoint)},
	})
	caller.RegisterWorkflow(writeWithin)
	caller.RegisterWorkflow(writeRawWithin)
	caller.RegisterWorkflow(nexuscaller.WriterWorkflow)
	caller.RegisterWorkflow(nexuscaller.DirectWriterWorkflow)
	require.NoError(t, caller.Start())
	t.Cleanup(caller.Stop)
	return harness{kafkaCfg: kafkaCfg, connector: connector, test: test}
}

// testTaskQueue is the Outbound Connector's task queue in these tests. NEXUS_TASK_QUEUE has no
// default.
const testTaskQueue = "nexus-connector-kafka"

// start is newHarness serving the customers and orders topics through Endpoint.
func start(t *testing.T) harness {
	t.Helper()
	h := newHarness(t)
	h.serve(t, nexuscaller.Endpoint, testTaskQueue, h.kafkaCfg)
	return h
}

// serve runs an Outbound Connector allowing the customers and orders topics on taskQueue, behind a
// Nexus endpoint, as one process of main would.
func (h harness) serve(t *testing.T, endpoint, taskQueue string, cfg kafka.Config) {
	t.Helper()
	testenv.Endpoint(t, h.connector, endpoint, testenv.ConnectorNamespace, taskQueue)
	runWorker(t, h.connector, taskQueue, cfg, slog.Default(), testenv.Topic, testenv.OrdersTopic)
}

// runWorker runs a worker on taskQueue with c, serving an Outbound Connector for cfg that allows
// topics, registered as the Outbound Connector registers it.
func runWorker(t *testing.T, c client.Client, taskQueue string, cfg kafka.Config, logger *slog.Logger, topics ...string) {
	t.Helper()
	server, err := NewServer(cfg, topics, logger)
	require.NoError(t, err)
	t.Cleanup(server.Close)
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterNexusService(server.Service())
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
}

// write writes each message to the customers topic through Endpoint, with the calling plugin, one
// write operation each.
func (h harness) write(t *testing.T, messages ...string) {
	t.Helper()
	h.writeTo(t, testenv.Topic, messages...)
}

func (h harness) writeTo(t *testing.T, topic string, messages ...string) {
	t.Helper()
	for _, m := range messages {
		run, err := h.test.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: nexuscaller.TaskQueue},
			nexuscaller.WriterWorkflow, nexuscaller.WriterInput{Topic: topic, Message: m})
		require.NoError(t, err)
		var out kafkaapi.WriteOutput
		require.NoError(t, run.Get(context.Background(), &out))
		require.Equal(t, kafkaapi.WriteOutput{}, out, "write returns nothing")
	}
}

// consume reads the first n messages in the customers topic, from every partition, without a
// consumer group.
func consume(t *testing.T, cfg kafka.Config, n int) []*kgo.Record {
	t.Helper()
	return consumeTopic(t, cfg, testenv.Topic, n)
}

// consumeTopic reads the first n messages in topic, from every partition, without a consumer group.
func consumeTopic(t *testing.T, cfg kafka.Config, topic string, n int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var recs []*kgo.Record
	for len(recs) < n {
		fetches := cl.PollFetches(ctx)
		require.NoError(t, ctx.Err(), "read %d of %d messages", len(recs), n)
		recs = append(recs, fetches.Records()...)
	}
	return recs
}

func values(recs []*kgo.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r.Value)
	}
	return out
}

// requireFinalWriteError checks that a caller's err is a final Nexus handler error of type
// handlerType, whose ApplicationError cause has errType and want as its one detail.
func requireFinalWriteError(t *testing.T, err error, handlerType nexus.HandlerErrorType, errType string, want kafkaapi.WriteError) {
	t.Helper()
	var he *nexus.HandlerError
	require.ErrorAs(t, err, &he, err.Error())
	require.Equal(t, handlerType, he.Type)
	require.False(t, he.Retryable())
	requireWriteError(t, err, errType, true, want)
}

// A caller in another namespace writes messages through the Outbound Connector, and they reach the
// topic as exactly the text's UTF-8 bytes, with no key and one header, a dedupe-id from its write's
// Nexus request ID.
func TestEndToEnd_Write(t *testing.T) {
	h := start(t)
	msgs := []string{"m0", `{"name": "Zoë"}`, "日本語 ✓"}
	h.write(t, msgs...)

	recs := consume(t, h.kafkaCfg, 3)
	require.ElementsMatch(t, msgs, values(recs))
	dedupe := map[string]bool{}
	for _, rec := range recs {
		require.Nil(t, rec.Key, string(rec.Value))
		require.Len(t, rec.Headers, 1)
		require.Equal(t, DedupeHeader, rec.Headers[0].Key)
		id := string(rec.Headers[0].Value)
		require.True(t, strings.HasPrefix(id, "kafka-write-"), id)
		dedupe[id] = true
	}
	require.Len(t, dedupe, 3, "each write operation has its own dedupe-id")
}

// A caller without the calling plugin writes the same way, calling the Nexus operation on an
// endpoint it names.
func TestEndToEnd_DirectWrite(t *testing.T) {
	h := start(t)
	run, err := h.test.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: nexuscaller.TaskQueue},
		nexuscaller.DirectWriterWorkflow, nexuscaller.WriterInput{Endpoint: nexuscaller.Endpoint, Topic: testenv.OrdersTopic, Message: "direct"})
	require.NoError(t, err)
	var out kafkaapi.WriteOutput
	require.NoError(t, run.Get(context.Background(), &out))
	require.Equal(t, kafkaapi.WriteOutput{}, out, "write returns nothing")
	require.Equal(t, []string{"direct"}, values(consumeTopic(t, h.kafkaCfg, testenv.OrdersTopic, 1)))
}

// A caller writes bytes with valueBytes, through Temporal's JSON, and they reach the topic exactly,
// even ones that aren't valid UTF-8, and empty bytes as an empty value, not a null one.
func TestEndToEnd_WriteBytes(t *testing.T) {
	h := start(t)
	for _, b := range [][]byte{{0xff, 0x00, 0xfe, 'a'}, {}} {
		run, err := h.test.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: nexuscaller.TaskQueue},
			nexuscaller.WriterWorkflow, nexuscaller.WriterInput{Topic: testenv.Topic, Bytes: b})
		require.NoError(t, err)
		require.NoError(t, run.Get(context.Background(), nil))
	}
	var got [][]byte
	for _, rec := range consume(t, h.kafkaCfg, 2) {
		got = append(got, rec.Value)
	}
	require.ElementsMatch(t, [][]byte{{0xff, 0x00, 0xfe, 'a'}, {}}, got)
	for _, v := range got {
		require.NotNil(t, v, "not a tombstone")
	}
}

// A write Kafka refuses for good, here a topic the Outbound Connector isn't authorized to write,
// fails the caller's operation at once with a final INTERNAL handler error naming Kafka's error: it
// isn't retried.
func TestEndToEnd_Refused(t *testing.T) {
	h := newHarness(t)
	cfg, refused := testenv.Refusing(t, func(int32) bool { return true }, kerr.TopicAuthorizationFailed)
	h.serve(t, nexuscaller.Endpoint, testTaskQueue, cfg)

	in := kafkaapi.WriteInput{Topic: testenv.Topic, Value: new("m")}
	run, err := h.test.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: nexuscaller.TaskQueue},
		writeWithin, nexuscaller.Endpoint, in, time.Minute)
	require.NoError(t, err)
	err = run.Get(context.Background(), nil)
	requireFinalWriteError(t, err, nexus.HandlerErrorTypeInternal, kafkacaller.ErrorTypeKafkaRejected,
		kafkaapi.WriteError{Topic: testenv.Topic, KafkaError: "TOPIC_AUTHORIZATION_FAILED"})
	require.Contains(t, err.Error(), "TOPIC_AUTHORIZATION_FAILED")
	require.Equal(t, 1, refused(), "a rejected write is sent once, not retried")
}

// A write that keeps failing with an error retrying could fix, here brokers that don't answer, is
// retried by the caller's server until the caller's Nexus operation times out. The caller then gets
// a timeout.
func TestEndToEnd_RetriedUntilCallerTimeout(t *testing.T) {
	h := newHarness(t)
	unreachable := h.kafkaCfg
	unreachable.Brokers = []string{"127.0.0.1:1"} // nothing listens on port 1
	h.serve(t, nexuscaller.Endpoint, testTaskQueue, unreachable)

	in := kafkaapi.WriteInput{Topic: testenv.Topic, Value: new("m")}
	run, err := h.test.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: nexuscaller.TaskQueue},
		writeWithin, nexuscaller.Endpoint, in, 25*time.Second)
	require.NoError(t, err)

	// While it retries, the reason is the caller's pending operation's last attempt failure. The
	// caller's final error is only a timeout.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		desc, err := h.test.DescribeWorkflowExecution(context.Background(), run.GetID(), run.GetRunID())
		require.NoError(c, err)
		ops := desc.GetPendingNexusOperations()
		require.Len(c, ops, 1)
		require.GreaterOrEqual(c, ops[0].GetAttempt(), int32(2), "retried")
		// kgo names the dial error if it gives up first (writerRecordRetries); once its backoff
		// between dials has grown, the deadline comes first.
		msg := ops[0].GetLastAttemptFailure().GetMessage()
		require.True(c, strings.Contains(msg, "connection refused") || strings.Contains(msg, "Kafka didn't acknowledge the write in time"), msg)
	}, 20*time.Second, 200*time.Millisecond)

	err = run.Get(context.Background(), nil)
	var timeoutErr *temporal.TimeoutError
	require.ErrorAs(t, err, &timeoutErr, err.Error())
}

// A retriable error Kafka keeps giving, NOT_ENOUGH_REPLICAS, is named in each attempt's failure,
// which the caller sees on its pending Nexus operation while its server retries.
func TestEndToEnd_RetriableKafkaErrorIsNamed(t *testing.T) {
	h := newHarness(t)
	cfg, _ := testenv.Refusing(t, func(int32) bool { return true }, kerr.NotEnoughReplicas)
	// The Outbound Connector's report of failed writes logs to logs.
	var logs lockedBuffer
	testenv.Endpoint(t, h.connector, nexuscaller.Endpoint, testenv.ConnectorNamespace, testTaskQueue)
	runWorker(t, h.connector, testTaskQueue, cfg, slog.New(slog.NewTextHandler(&logs, nil)), testenv.Topic)

	in := kafkaapi.WriteInput{Topic: testenv.Topic, Value: new("m")}
	run, err := h.test.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: nexuscaller.TaskQueue},
		writeWithin, nexuscaller.Endpoint, in, time.Minute)
	require.NoError(t, err)
	t.Cleanup(func() { _ = h.test.TerminateWorkflow(context.Background(), run.GetID(), run.GetRunID(), "test done") })
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		desc, err := h.test.DescribeWorkflowExecution(context.Background(), run.GetID(), run.GetRunID())
		require.NoError(c, err)
		ops := desc.GetPendingNexusOperations()
		require.Len(c, ops, 1)
		failure := ops[0].GetLastAttemptFailure()
		require.Contains(c, failure.GetMessage(), "NOT_ENOUGH_REPLICAS")
		require.Contains(c, failure.GetCause().GetApplicationFailureInfo().GetDetails().String(), `\"kafkaError\":\"NOT_ENOUGH_REPLICAS\"`)
		require.GreaterOrEqual(c, ops[0].GetAttempt(), int32(3), "retried")
	}, 20*time.Second, 200*time.Millisecond)

	// Several attempts failed, but within a minute the log has one summary of them.
	require.Equal(t, 1, strings.Count(logs.String(), "level=WARN"), logs.String())
	require.Contains(t, logs.String(), `1 write to topic \"customers\" failed in the last minute; last error: NOT_ENOUGH_REPLICAS`)
	require.Contains(t, logs.String(), "topic=customers failed=1 kafkaError=NOT_ENOUGH_REPLICAS retryable=true")
}

// lockedBuffer is a bytes.Buffer safe for a logger and a test to share.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Input that isn't a valid WriteInput fails at once with a BAD_REQUEST handler error saying what
// was wrong, with a WriteError detail, and writes nothing.
func TestEndToEnd_BadInput(t *testing.T) {
	h := start(t)
	input := map[string]any{"topic": testenv.Topic, "value": 1}
	run, err := h.test.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: nexuscaller.TaskQueue},
		writeRawWithin, nexuscaller.Endpoint, input, time.Minute)
	require.NoError(t, err)
	err = run.Get(context.Background(), nil)
	requireFinalWriteError(t, err, nexus.HandlerErrorTypeBadRequest, kafkacaller.ErrorTypeInvalidInput, kafkaapi.WriteError{Topic: testenv.Topic})
	require.Contains(t, err.Error(), "value: expected string")
}

// One Outbound Connector allows two topics behind one endpoint, and each write lands in the topic
// it names.
func TestEndToEnd_TwoTopics(t *testing.T) {
	h := start(t)
	h.writeTo(t, testenv.Topic, "event0", "event1")
	h.writeTo(t, testenv.OrdersTopic, "order0")

	require.ElementsMatch(t, []string{"event0", "event1"}, values(consume(t, h.kafkaCfg, 2)))
	require.Equal(t, []string{"order0"}, values(consumeTopic(t, h.kafkaCfg, testenv.OrdersTopic, 1)))
}

// A write to a topic the Outbound Connector doesn't allow, even one that exists in Kafka, fails at
// once with a BAD_REQUEST handler error and writes nothing. The error never lists the topics
// it does allow.
func TestEndToEnd_TopicNotAllowed(t *testing.T) {
	h := start(t)
	in := kafkaapi.WriteInput{Topic: testenv.DeadLetterTopic, Value: new("a")}
	run, err := h.test.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: nexuscaller.TaskQueue},
		writeWithin, nexuscaller.Endpoint, in, time.Minute)
	require.NoError(t, err)
	err = run.Get(context.Background(), nil)
	requireFinalWriteError(t, err, nexus.HandlerErrorTypeBadRequest, kafkacaller.ErrorTypeTopicNotAllowed, kafkaapi.WriteError{Topic: testenv.DeadLetterTopic})
	require.Contains(t, err.Error(), `topic "customers-dead-letters" isn't one this Outbound Connector writes to`)
	require.NotContains(t, err.Error(), testenv.OrdersTopic, "the allowed topics aren't shown")

	cl, err := kgo.NewClient(kgo.SeedBrokers(h.kafkaCfg.Brokers...))
	require.NoError(t, err)
	defer cl.Close()
	ends, err := kadm.NewClient(cl).ListEndOffsets(context.Background(), testenv.DeadLetterTopic, testenv.Topic, testenv.OrdersTopic)
	require.NoError(t, err)
	ends.Each(func(o kadm.ListedOffset) { require.Zero(t, o.Offset, "nothing written to %s", o.Topic) })
}

// With encryption, the caller's write input reaches Temporal only encrypted. The Outbound
// Connector, pointed at the codec server with TEMPORAL_CODEC_ENDPOINT as temporalclient.Options does,
// decrypts it, and the messages reach Kafka as the caller wrote them.
func TestEndToEnd_EncryptedWrite(t *testing.T) {
	kafkaCfg := testenv.Kafka(t)
	connector, test := testenv.Temporal(t)
	const endpoint, taskQueue, callerQueue = "kafka-encrypted-endpoint", "kafka-encrypted", "kafka-encrypted-caller"

	// The Outbound Connector, with the codec server set as it would be in its environment.
	// Built as the program builds them (temporalclient.Options), so the test fails if that stops
	// applying the codec.
	env := codectest.Server(t)
	env["TEMPORAL_NAMESPACE"] = testenv.ConnectorNamespace
	opts, err := temporalclient.Options(env)
	require.NoError(t, err)
	encryptedConnector, err := client.NewClientFromExisting(connector, opts)
	require.NoError(t, err)
	t.Cleanup(encryptedConnector.Close)
	testenv.Endpoint(t, connector, endpoint, testenv.ConnectorNamespace, taskQueue)
	runWorker(t, encryptedConnector, taskQueue, kafkaCfg, slog.Default(), testenv.Topic)

	// The caller, encrypting with the same key, writing with the calling plugin: the plugin
	// leaves the worker's codec as it is.
	caller := codectest.WithDemoCodec(t, test, testenv.TestNamespace)
	cw := worker.New(caller, callerQueue, worker.Options{Plugins: []worker.Plugin{kafkacaller.Plugin(endpoint)}})
	cw.RegisterWorkflow(nexuscaller.WriterWorkflow)
	require.NoError(t, cw.Start())
	t.Cleanup(cw.Stop)

	run, err := caller.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{TaskQueue: callerQueue},
		nexuscaller.WriterWorkflow, nexuscaller.WriterInput{Topic: testenv.Topic, Message: "secret-1"})
	require.NoError(t, err)
	var out kafkaapi.WriteOutput
	require.NoError(t, run.Get(context.Background(), &out))
	require.Equal(t, kafkaapi.WriteOutput{}, out, "write returns nothing")
	require.Equal(t, []string{"secret-1"}, values(consume(t, kafkaCfg, 1)))

	// In Temporal, the Nexus operation's input is ciphertext.
	history := test.GetWorkflowHistory(context.Background(), run.GetID(), run.GetRunID(), false, 0)
	var scheduled *historypb.NexusOperationScheduledEventAttributes
	for history.HasNext() {
		event, err := history.Next()
		require.NoError(t, err)
		if a := event.GetNexusOperationScheduledEventAttributes(); a != nil {
			scheduled = a
		}
	}
	require.NotNil(t, scheduled, "no Nexus operation in the caller's history")
	codectest.RequireEncrypted(t, scheduled.GetInput(), "secret-1")
}
