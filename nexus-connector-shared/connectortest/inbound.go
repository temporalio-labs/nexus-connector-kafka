package connectortest

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner/setuppage"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/codectest"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
)

// InboundTest is what the built-in tests need to know about an Inbound Connector.
type InboundTest struct {
	// Program is the connector's program, as cmd/inbound runs it.
	Program runner.InboundProgram
	// Environment returns the connector's own settings that work in a test, such as the address of
	// a fake of the system it starts. The tests create the Nexus endpoints its receivers name, and
	// add Temporal's settings.
	Environment func(t *testing.T) settings.Map
	// PutTestMessage puts one new message in the system, the system env (from Environment)
	// configures, for the connector to read, and returns the input its Nexus operation should get,
	// such as the generated ReceiveInput.
	PutTestMessage func(t *testing.T, env settings.Map) (expectedInput any)
	// SetupPageTestFields are values for the program's SetupPageTestFields, by ID, for the setup
	// page's Test. Optional.
	SetupPageTestFields map[string]string
}

// TestInboundConnector runs the built-in tests of an Inbound Connector:
//
//   - Settings: as for TestOutboundConnector.
//   - ConfigureConnector, ListInboundNexusReceivers (at least one, each complete),
//     WaitUntilExternalSystemIsReachable and ReleaseResources succeed.
//   - The program starts, sends a message put in the system to its receiver's operation with the
//     expected input, never shows a secret in its startup log, and stops cleanly. Started again,
//     it doesn't deliver that message a second time: it acknowledged it, or its OperationID is
//     stable.
//   - The connector makes no Temporal client or payload codec of its own, and with a payload codec
//     set, the operation's input reaches Temporal encrypted.
//   - The setup page's Test passes.
func TestInboundConnector(t *testing.T, it InboundTest) {
	p := it.Program
	require.NotNil(t, p.NewConnector, "set NewConnector in the connector's InboundProgram")
	all := runner.InboundSettings(p)
	envFor := func(t *testing.T) settings.Map { return environment(t, it.Environment) }
	extra := settings.Map{"TEMPORAL_NAMESPACE": connectorNamespace}

	checkSettings(t, p.Program, all, envFor, extra)

	// receiversFor is the receivers a connector configured with env lists, each complete.
	receiversFor := func(t *testing.T, env settings.Map) []runner.InboundNexusReceiver {
		t.Helper()
		values, err := all.Load(merge(env, extra))
		require.NoError(t, err, "the test's Environment doesn't pass the settings' own checks")
		conn := p.NewConnector()
		require.NoError(t, conn.ConfigureConnector(values, merge(env, extra)), "ConfigureConnector failed")
		defer func() { require.NoError(t, conn.ReleaseResources(), "ReleaseResources failed") }()
		receivers := conn.ListInboundNexusReceivers()
		require.NotEmpty(t, receivers, "ListInboundNexusReceivers returns none")
		for _, r := range receivers {
			require.NotEmpty(t, r.Endpoint, "a receiver has no Endpoint")
			require.NotEmpty(t, r.Service, "a receiver has no Service")
			require.NotEmpty(t, r.Operation, "a receiver has no Operation")
		}
		return receivers
	}

	t.Run("ConfigureListReceiversAndWaitForTheSystem", func(t *testing.T) {
		env := envFor(t)
		receiversFor(t, env)
		configureAndWait(t, p.NewConnector(), all, merge(env, extra))
	})

	t.Run("DeliversEachMessageOnce", func(t *testing.T) {
		env := envFor(t)
		receivers := receiversFor(t, env)
		require.NotNil(t, it.PutTestMessage, "set PutTestMessage in the connector's test file")
		server := startDevServer(t)
		got := startReceivers(t, server, receivers)
		programEnv := server.programEnv(t, env)
		run := func(ctx context.Context, log *syncBuffer) error { return runner.RunInbound(ctx, p, programEnv, log) }

		log, stop := runProgram(t, run)
		want := it.PutTestMessage(t, env)
		payloads := got.wait(t, 1)
		wantJSON, err := json.Marshal(want)
		require.NoError(t, err)
		require.JSONEq(t, string(wantJSON), string(payloads[0].GetData()), "the operation's input isn't what PutTestMessage expects")
		requireNoSecrets(t, all, programEnv, log.String())
		stop()

		// Started again, as after a crash or a deploy, it must not deliver the message again.
		_, stop = runProgram(t, run)
		time.Sleep(5 * time.Second)
		require.Len(t, got.payloads(), 1, "the message was delivered again after a restart: acknowledge each message once sendToNexus returns nil, and give it the same OperationID every time it is read")
		stop()
	})

	t.Run("EncryptsPayloads", func(t *testing.T) {
		requireNoTemporalClientOfItsOwn(t, p.NewConnector())
		env := envFor(t)
		receivers := receiversFor(t, env)
		require.NotNil(t, it.PutTestMessage, "set PutTestMessage in the connector's test file")
		server := startDevServer(t)
		// The receivers have no codec, so they get what Temporal holds.
		got := startReceivers(t, server, receivers)
		programEnv := server.programEnv(t, merge(env, codectest.Server(t)))
		_, stop := runProgram(t, func(ctx context.Context, log *syncBuffer) error {
			return runner.RunInbound(ctx, p, programEnv, log)
		})
		it.PutTestMessage(t, env)
		requireEncrypted(t, "the operation's input", got.wait(t, 1)[0])
		stop()
	})

	t.Run("SetupPageTestPasses", func(t *testing.T) {
		env := envFor(t)
		receivers := receiversFor(t, env)
		server := startDevServer(t)
		startReceivers(t, server, receivers)
		requireSetupPagePasses(t, setuppage.Programs(nil, &p, "")[0], server.programEnv(t, env), it.SetupPageTestFields)
	})
}

// received is every input the test's receivers got, as Temporal sent it.
type received struct {
	mu   sync.Mutex
	list []*commonpb.Payload
}

func (r *received) payloads() []*commonpb.Payload {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*commonpb.Payload(nil), r.list...)
}

// wait returns the inputs once there are n, failing the test if that takes over waitTimeout.
func (r *received) wait(t *testing.T, n int) []*commonpb.Payload {
	t.Helper()
	require.Eventually(t, func() bool { return len(r.payloads()) >= n }, waitTimeout, 100*time.Millisecond,
		"no operation reached the receiver within %s", waitTimeout)
	return r.payloads()
}

// startReceivers creates each receiver's endpoint, routing to a worker in the test
// namespace that serves every receiver's operation, recording its input as Temporal sent it.
func startReceivers(t *testing.T, server *devServer, receivers []runner.InboundNexusReceiver) *received {
	t.Helper()
	got := &received{}
	const taskQueue = "receivers"
	services := map[string]*nexus.Service{}
	endpoints := map[string]bool{}
	for _, r := range receivers {
		if !endpoints[r.Endpoint] {
			endpoints[r.Endpoint] = true
			server.endpoint(t, r.Endpoint, testNamespace, taskQueue)
		}
		svc := services[r.Service]
		if svc == nil {
			svc = nexus.NewService(r.Service)
			services[r.Service] = svc
		}
		if svc.Operation(r.Operation) != nil {
			continue
		}
		require.NoError(t, svc.Register(nexus.NewSyncOperation(r.Operation,
			func(_ context.Context, in converter.RawValue, _ nexus.StartOperationOptions) (struct{}, error) {
				got.mu.Lock()
				defer got.mu.Unlock()
				got.list = append(got.list, in.Payload())
				return struct{}{}, nil
			})))
	}
	w := worker.New(server.test, taskQueue, worker.Options{})
	for _, svc := range services {
		w.RegisterNexusService(svc)
	}
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	return got
}

// requireEncrypted fails the test unless payload is the demo codec's ciphertext.
func requireEncrypted(t *testing.T, what string, payload *commonpb.Payload) {
	t.Helper()
	require.NotNil(t, payload, "%s isn't in Temporal", what)
	require.Equal(t, "binary/encrypted", string(payload.GetMetadata()["encoding"]),
		"%s reached Temporal unencrypted: the runner's client options apply the codec, so check the connector makes no Temporal client of its own", what)
}
