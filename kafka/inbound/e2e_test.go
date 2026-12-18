package inbound

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/temporalclient"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/codectest"
	"github.com/temporalio/nexus-connector-kafka/test/testenv"
	"github.com/twmb/franz-go/pkg/kgo"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
)

const (
	receiverEndpoint  = "kafka-receiver-endpoint"
	receiverTaskQueue = "kafka-receiver"
)

// receiver is a KafkaMessageReceiver in the test namespace. It records each message, and fails
// the operation for a message failFirst picks, once.
type receiver struct {
	mu        sync.Mutex
	got       []string // each message's value: its text, or its bytes
	inputs    []kafkaapi.ReceiveInput
	failed    map[string]bool
	failFirst func(value string) bool
	delay     time.Duration // how long each operation takes before it records its messages
}

func (r *receiver) values() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.got...)
}

func (r *receiver) waitFor(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(r.values()) >= n }, 30*time.Second, 50*time.Millisecond, "received %v", r.values())
}

func (r *receiver) service() *nexus.Service {
	op := nexus.NewSyncOperation(kafkaapi.KafkaMessageReceiver.Receive.Name(), func(_ context.Context, in kafkaapi.ReceiveInput, _ nexus.StartOperationOptions) (kafkaapi.ReceiveOutput, error) {
		time.Sleep(r.delay) //nolint:forbidigo // a slow receiver
		r.mu.Lock()
		defer r.mu.Unlock()
		v := string(in.ValueBytes)
		if in.Value != nil {
			v = *in.Value
		}
		r.got = append(r.got, v)
		r.inputs = append(r.inputs, in)
		if r.failFirst != nil && r.failFirst(v) && !r.failed[v] {
			r.failed[v] = true
			return kafkaapi.ReceiveOutput{}, nexus.NewOperationFailedErrorf("failing %s once", v)
		}
		return kafkaapi.ReceiveOutput{}, nil
	})
	svc := nexus.NewService(kafkaapi.KafkaMessageReceiver.ServiceName)
	svc.MustRegister(op)
	return svc
}

type e2e struct {
	kafkaCfg        kafka.Config
	starter         nexusSender
	receiver        *receiver
	connector, test client.Client
}

// startE2E runs a receiver in the test namespace, behind an endpoint, and returns a starter in the
// connectors namespace that delivers to it.
func startE2E(t *testing.T, rcv *receiver) e2e {
	t.Helper()
	kafkaCfg := testenv.Kafka(t)
	connector, test := testenv.Temporal(t)
	testenv.Endpoint(t, connector, receiverEndpoint, testenv.TestNamespace, receiverTaskQueue)
	rcv.failed = map[string]bool{}
	w := worker.New(test, receiverTaskQueue, worker.Options{})
	w.RegisterNexusService(rcv.service())
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	starter := newNexusSender(t, connector, nil, receiverEndpoint)
	return e2e{kafkaCfg: kafkaCfg, starter: starter, receiver: rcv, connector: connector, test: test}
}

// nexusSender sends each message to the KafkaMessageReceiver on its endpoint, with the runner's
// SendToNexus, as the Inbound Connector does.
type nexusSender struct {
	send     runner.SendToNexus
	receiver runner.InboundNexusReceiver
}

func (s nexusSender) Send(ctx context.Context, m runner.MessageForNexus) error {
	return s.send(ctx, s.receiver, m)
}

// newNexusSender is a nexusSender through c, whose data converter is dc (nil for the default), to
// endpoint.
func newNexusSender(t *testing.T, c client.Client, dc converter.DataConverter, endpoint string) nexusSender {
	t.Helper()
	r := runner.InboundNexusReceiver{Endpoint: endpoint, Service: kafkaapi.KafkaMessageReceiver.ServiceName,
		Operation: kafkaapi.KafkaMessageReceiver.Receive.Name(), OperationTimeout: time.Hour}
	send, err := runner.NewSendToNexus(c, dc, []runner.InboundNexusReceiver{r}, slog.Default())
	require.NoError(t, err)
	return nexusSender{send: send, receiver: r}
}

// The Inbound Connector delivers the messages to a service in another namespace, through the
// endpoint, one operation per message, each with the ID kafka-<source>-<partition>-<offset>-<timestamp>.
func TestEndToEnd_InboundDeliversIntoAnotherNamespace(t *testing.T) {
	env := startE2E(t, &receiver{})
	produce(t, env.kafkaCfg, 0, "m0", "m1")
	produce(t, env.kafkaCfg, 2, "m2")
	startInbound(t, env.kafkaCfg, "g", env.starter)
	env.receiver.waitFor(t, 3)
	require.ElementsMatch(t, []string{"m0", "m1", "m2"}, env.receiver.values())

	for _, at := range [][2]int64{{0, 0}, {0, 1}, {2, 0}} {
		_, err := env.connector.WorkflowService().DescribeNexusOperationExecution(context.Background(),
			&workflowservice.DescribeNexusOperationExecutionRequest{Namespace: testenv.ConnectorNamespace, OperationId: opID(t, env.kafkaCfg, at[0], at[1])})
		require.NoError(t, err, "partition %d offset %d", at[0], at[1])
	}
}

// A receiver gets exactly each message's value, and nothing else, whatever its key and headers; a
// tombstone arrives as "".
func TestEndToEnd_ReceiverGetsTheValueAsAString(t *testing.T) {
	env := startE2E(t, &receiver{})
	produceRecords(t, env.kafkaCfg,
		&kgo.Record{Key: []byte("k"), Value: []byte(`{"id": 1, "name": "Zoë"}`), Headers: []kgo.RecordHeader{{Key: "h", Value: []byte("x")}}},
		&kgo.Record{Key: []byte("deleted")}, // a tombstone
	)
	startInbound(t, env.kafkaCfg, "g", env.starter)
	env.receiver.waitFor(t, 2)
	// The two keys go to different partitions, which have no order between them.
	require.ElementsMatch(t, []string{`{"id": 1, "name": "Zoë"}`, ""}, env.receiver.values())
}

// With byteValues, a receiver gets exactly each message's bytes as valueBytes, even ones that
// aren't valid UTF-8, through Temporal's JSON; a tombstone arrives as empty bytes.
func TestEndToEnd_ReceiverGetsByteValues(t *testing.T) {
	env := startE2E(t, &receiver{})
	binary := []byte{0xff, 0x00, 0xfe, 'a'}
	produceRecords(t, env.kafkaCfg, &kgo.Record{Value: binary}, &kgo.Record{Key: []byte("deleted")})
	startInbound(t, env.kafkaCfg, "g", env.starter, func(rd *reader) { rd.byteValues = true })
	env.receiver.waitFor(t, 2)
	env.receiver.mu.Lock()
	defer env.receiver.mu.Unlock()
	require.ElementsMatch(t, []kafkaapi.ReceiveInput{{ValueBytes: binary}, {ValueBytes: []byte{}}}, env.receiver.inputs)
}

// A message delivered again matches the completed operation and starts nothing new.
func TestEndToEnd_RedeliveryStartsNothing(t *testing.T) {
	env := startE2E(t, &receiver{})
	input := kafka.Record{Topic: "events", Partition: 0, Offset: 7, Timestamp: "2026-10-22T00:00:00Z", Value: []byte("once")}
	id := operationID("g", input)
	require.NoError(t, env.starter.Send(context.Background(), runner.MessageForNexus{OperationID: id, Input: kafkaapi.ReceiveInput{Value: new(string(input.Value))}}))
	env.receiver.waitFor(t, 1)
	require.NoError(t, env.starter.Send(context.Background(), runner.MessageForNexus{OperationID: id, Input: kafkaapi.ReceiveInput{Value: new(string(input.Value))}}))
	require.Never(t, func() bool { return len(env.receiver.values()) > 1 }, time.Second, 50*time.Millisecond)
}

// A message whose operation failed is never run again when it is redelivered: it was delivered,
// and the redelivery counts as sent.
func TestEndToEnd_FailedOperationIsNotRunAgain(t *testing.T) {
	env := startE2E(t, &receiver{failFirst: func(v string) bool { return v == "fail-me" }})
	input := kafka.Record{Topic: "events", Partition: 0, Offset: 8, Timestamp: "2026-10-22T00:00:00Z", Value: []byte("fail-me")}
	op := runner.MessageForNexus{OperationID: operationID("g", input), Input: kafkaapi.ReceiveInput{Value: new(string(input.Value))}}
	require.NoError(t, env.starter.Send(context.Background(), op))
	env.receiver.waitFor(t, 1)
	handle := env.connector.GetNexusOperationHandle(client.GetNexusOperationHandleOptions{OperationID: op.OperationID})
	require.Eventually(t, func() bool {
		desc, err := handle.Describe(context.Background(), client.DescribeNexusOperationOptions{})
		return err == nil && desc.Status == enumspb.NEXUS_OPERATION_EXECUTION_STATUS_FAILED
	}, 30*time.Second, 100*time.Millisecond, "the operation fails")

	require.NoError(t, env.starter.Send(context.Background(), op), "a redelivered message counts as sent")
	require.Never(t, func() bool { return len(env.receiver.values()) > 1 }, 2*time.Second, 50*time.Millisecond,
		"the failed operation ran again")
}

// The server refuses an input over its size limit (2 MiB on a dev server; the value is sent as
// a JSON string, so 2.5 MiB of it), and the sender reports it as unsendable,
// so it goes to the dead-letter topic rather than being retried.
func TestEndToEnd_ServerRefusalIsUndeliverable(t *testing.T) {
	env := startE2E(t, &receiver{})
	input := kafka.Record{Topic: "events", Timestamp: "2026-10-22T00:00:00Z", Value: []byte(strings.Repeat("x", 2500*1024))}
	err := env.starter.Send(context.Background(), runner.MessageForNexus{OperationID: operationID("g", input), Input: kafkaapi.ReceiveInput{Value: new(string(input.Value))}})
	require.ErrorIs(t, err, runner.ErrMessageCannotBeSent, "%v", err)
}

// An input over gRPC's 4 MiB limit is refused before the server's own size check, as "message after
// decompression larger than max". The sender reports it as unsendable, rather than retrying forever.
func TestEndToEnd_OverGRPCLimitIsUndeliverable(t *testing.T) {
	env := startE2E(t, &receiver{})
	op := runner.MessageForNexus{OperationID: "kafka-too-large-for-grpc", Input: kafkaapi.ReceiveInput{Value: new(strings.Repeat("x", 5<<20))}}
	err := env.starter.Send(context.Background(), op)
	require.ErrorIs(t, err, runner.ErrMessageCannotBeSent, "%v", err)
}

// With encryption, what the Inbound Connector sends is stored in Temporal only encrypted, and a
// receiver with the same key reads the messages.
func TestEndToEnd_EncryptedDelivery(t *testing.T) {
	connector, test := testenv.Temporal(t)
	const endpoint, taskQueue = "kafka-encrypted-receiver-endpoint", "kafka-encrypted-receiver"
	testenv.Endpoint(t, connector, endpoint, testenv.TestNamespace, taskQueue)
	rcv := &receiver{failed: map[string]bool{}}
	w := worker.New(codectest.WithDemoCodec(t, test, testenv.TestNamespace), taskQueue, worker.Options{})
	w.RegisterNexusService(rcv.service())
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)

	// The Inbound Connector's client, with the codec server set as it would be in its environment.
	// Built as the program builds them (temporalclient.Options), so the test fails if that stops
	// applying the codec.
	env := codectest.Server(t)
	env["TEMPORAL_NAMESPACE"] = testenv.ConnectorNamespace
	opts, err := temporalclient.Options(env)
	require.NoError(t, err)
	encrypted, err := client.NewClientFromExisting(connector, opts)
	require.NoError(t, err)
	t.Cleanup(encrypted.Close)
	sender := newNexusSender(t, encrypted, opts.DataConverter, endpoint)

	input := kafka.Record{Topic: "events", Timestamp: "2026-10-22T00:00:00Z", Value: []byte("secret-2")}
	id := operationID("encrypted", input)
	require.NoError(t, sender.Send(context.Background(), runner.MessageForNexus{OperationID: id, Input: kafkaapi.ReceiveInput{Value: new(string(input.Value))}, Summary: "Kafka events/0/0"}))
	rcv.waitFor(t, 1)
	require.Equal(t, []string{"secret-2"}, rcv.values())

	resp, err := connector.WorkflowService().DescribeNexusOperationExecution(context.Background(),
		&workflowservice.DescribeNexusOperationExecutionRequest{Namespace: testenv.ConnectorNamespace, OperationId: id, IncludeInput: true})
	require.NoError(t, err)
	codectest.RequireEncrypted(t, resp.GetInput(), "secret-2")
	codectest.RequireEncrypted(t, resp.GetInfo().GetUserMetadata().GetSummary(), "events")
}

// Two consumers deliver two topics to two endpoints, each through its own consumer group.
func TestEndToEnd_TwoConsumersTwoEndpoints(t *testing.T) {
	env := startE2E(t, &receiver{})
	const second = "kafka-receiver-endpoint-orders"
	testenv.Endpoint(t, env.connector, second, testenv.TestNamespace, receiverTaskQueue)
	ordersStarter := newNexusSender(t, env.connector, nil, second)
	produce(t, env.kafkaCfg, 0, "customer0")
	produceTo(t, env.kafkaCfg, testenv.OrdersTopic, 2, "order0")

	readers := []*reader{
		newConsumerReader(t, env.kafkaCfg, testenv.Topic, "customers-group", env.starter),
		newConsumerReader(t, env.kafkaCfg, testenv.OrdersTopic, "orders-group", ordersStarter),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = runReaders(ctx, readers); close(done) }()
	env.receiver.waitFor(t, 2)
	require.ElementsMatch(t, []string{"customer0", "order0"}, env.receiver.values())
	cancel()
	<-done
}
