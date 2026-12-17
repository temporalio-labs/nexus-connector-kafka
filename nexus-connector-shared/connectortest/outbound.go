package connectortest

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner/setuppage"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/codectest"
	failurepb "go.temporal.io/api/failure/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// OutboundTest is what the built-in tests need to know about an Outbound Connector.
type OutboundTest struct {
	// Program is the connector's program, as cmd/outbound runs it.
	Program runner.OutboundProgram
	// Environment returns the connector's own settings that work in a test, such as the address of
	// a fake of the system it starts. The tests add the task queue and Temporal's settings.
	Environment func(t *testing.T) settings.Map
	// Calls are example calls the connector must serve successfully: at least one, and one per
	// operation it registers.
	Calls []OperationCall
	// FailingCall, if set, is an example call the connector must refuse, such as one with input
	// the system rejects. The tests check its error reaches Temporal encrypted. Optional.
	FailingCall *OperationCall
	// SetupPageTestFields are values for the program's SetupPageTestFields, by ID, for the setup
	// page's Test. Optional.
	SetupPageTestFields map[string]string
}

// OperationCall is one call to an operation, from a workflow, through a Nexus endpoint.
type OperationCall struct {
	Service   string // such as the generated MyService.ServiceName
	Operation string // such as the generated MyService.Send.Name()
	Input     any    // such as the generated SendInput
	// CheckOutput, if set, checks the operation's output, as JSON.
	CheckOutput func(t *testing.T, output json.RawMessage)
}

// TestOutboundConnector runs the built-in tests of an Outbound Connector:
//
//   - Settings: the connector declares its variables, required ones are refused when unset, and
//     the test's Environment passes every check, VerifyConfigurationValues' included.
//   - ConfigureConnector, WaitUntilExternalSystemIsReachable and ReleaseResources succeed.
//   - The program starts, serves every call in Calls successfully, never shows a secret in its
//     startup log, and stops cleanly.
//   - The connector makes no Temporal client or payload codec of its own, and with a payload codec
//     set, every call's input and output, and FailingCall's error, reach Temporal encrypted.
//   - The setup page's Test passes.
func TestOutboundConnector(t *testing.T, ot OutboundTest) {
	p := ot.Program
	require.NotNil(t, p.NewConnector, "set NewConnector in the connector's OutboundProgram")
	all := runner.OutboundSettings(p)
	envFor := func(t *testing.T) settings.Map { return environment(t, ot.Environment) }
	extra := settings.Map{runner.TaskQueueEnvVar: "connector-test", "TEMPORAL_NAMESPACE": connectorNamespace}

	checkSettings(t, p.Program, all, envFor, extra)

	t.Run("ConfigureAndWaitForTheSystem", func(t *testing.T) {
		env := envFor(t)
		configureAndWait(t, p.NewConnector(), all, merge(env, extra))
	})

	t.Run("ServesEveryCall", func(t *testing.T) {
		env := envFor(t)
		require.NotEmpty(t, ot.Calls, "list an example call for each operation in Calls in the connector's test file")
		server := startDevServer(t)
		programEnv := server.programEnv(t, merge(env, settings.Map{runner.TaskQueueEnvVar: "outbound"}))
		server.endpoint(t, "outbound-endpoint", connectorNamespace, "outbound")
		log, stop := runProgram(t, func(ctx context.Context, log *syncBuffer) error {
			return runner.RunOutbound(ctx, p, programEnv, log)
		})
		caller := startCaller(t, server.test, "caller")
		for _, call := range ot.Calls {
			out, _ := callOperation(t, caller, "caller", "outbound-endpoint", call)
			if call.CheckOutput != nil {
				call.CheckOutput(t, out)
			}
		}
		requireNoSecrets(t, all, programEnv, log.String())
		stop()
	})

	t.Run("EncryptsPayloads", func(t *testing.T) {
		requireNoTemporalClientOfItsOwn(t, p.NewConnector())
		env := envFor(t)
		require.NotEmpty(t, ot.Calls, "list an example call for each operation in Calls in the connector's test file")
		server := startDevServer(t)
		// The program with a codec server set, as it would be in its environment; the caller
		// encrypting with the same key.
		programEnv := server.programEnv(t, merge(env, codectest.Server(t), settings.Map{runner.TaskQueueEnvVar: "outbound"}))
		server.endpoint(t, "outbound-endpoint", connectorNamespace, "outbound")
		_, stop := runProgram(t, func(ctx context.Context, log *syncBuffer) error {
			return runner.RunOutbound(ctx, p, programEnv, log)
		})
		encrypted := codectest.WithDemoCodec(t, server.test, testNamespace)
		caller := startCaller(t, encrypted, "encrypted-caller")
		_, run := callOperation(t, caller, "encrypted-caller", "outbound-endpoint", ot.Calls[0])

		history := server.test.GetWorkflowHistory(context.Background(), run.GetID(), run.GetRunID(), false, 0)
		var scheduled *historypb.NexusOperationScheduledEventAttributes
		var completed *historypb.NexusOperationCompletedEventAttributes
		for history.HasNext() {
			event, err := history.Next()
			require.NoError(t, err)
			if a := event.GetNexusOperationScheduledEventAttributes(); a != nil {
				scheduled = a
			}
			if a := event.GetNexusOperationCompletedEventAttributes(); a != nil {
				completed = a
			}
		}
		require.NotNil(t, scheduled, "no Nexus operation in the caller's history")
		requireEncrypted(t, "the operation's input", scheduled.GetInput())
		require.NotNil(t, completed, "the Nexus operation didn't complete")
		requireEncrypted(t, "the operation's output", completed.GetResult())
		if ot.FailingCall != nil {
			requireFailureEncrypted(t, server.test, callOperationExpectingFailure(t, caller, "encrypted-caller", "outbound-endpoint", *ot.FailingCall))
		}
		stop()
	})

	t.Run("SetupPageTestPasses", func(t *testing.T) {
		env := envFor(t)
		server := startDevServer(t)
		server.endpoint(t, "outbound-endpoint", connectorNamespace, "outbound")
		programEnv := server.programEnv(t, merge(env, settings.Map{runner.TaskQueueEnvVar: "outbound"}))
		requireSetupPagePasses(t, setuppage.Programs(&p, nil, "")[0], programEnv, ot.SetupPageTestFields)
	})
}

// callerInput is what the test's caller workflow calls.
type callerInput struct {
	Endpoint, Service, Operation string
	Input                        json.RawMessage
}

// callerWorkflow calls one Nexus operation, as a workflow using the connector would, and returns
// its output.
func callerWorkflow(ctx workflow.Context, in callerInput) (json.RawMessage, error) {
	fut := workflow.NewNexusClient(in.Endpoint, in.Service).ExecuteOperation(ctx, in.Operation, in.Input,
		workflow.NexusOperationOptions{ScheduleToCloseTimeout: waitTimeout})
	var out json.RawMessage
	err := fut.Get(ctx, &out)
	return out, err
}

// startCaller runs a worker for callerWorkflow on taskQueue with c.
func startCaller(t *testing.T, c client.Client, taskQueue string) client.Client {
	t.Helper()
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterWorkflow(callerWorkflow)
	require.NoError(t, w.Start())
	t.Cleanup(w.Stop)
	return c
}

// callOperation calls call through endpoint from a workflow on taskQueue, failing the test unless
// it succeeds within waitTimeout. It returns the output and the workflow run.
func callOperation(t *testing.T, c client.Client, taskQueue, endpoint string, call OperationCall) (json.RawMessage, client.WorkflowRun) {
	t.Helper()
	input, err := json.Marshal(call.Input)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout+10*time.Second)
	defer cancel()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue, WorkflowExecutionTimeout: waitTimeout + 5*time.Second},
		callerWorkflow, callerInput{Endpoint: endpoint, Service: call.Service, Operation: call.Operation, Input: input})
	require.NoError(t, err)
	var out json.RawMessage
	require.NoError(t, run.Get(ctx, &out), "calling %s/%s failed", call.Service, call.Operation)
	return out, run
}

// callOperationExpectingFailure calls call as callOperation does, failing the test unless the
// operation fails. It returns the workflow run.
func callOperationExpectingFailure(t *testing.T, c client.Client, taskQueue, endpoint string, call OperationCall) client.WorkflowRun {
	t.Helper()
	input, err := json.Marshal(call.Input)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout+10*time.Second)
	defer cancel()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: taskQueue, WorkflowExecutionTimeout: waitTimeout + 5*time.Second},
		callerWorkflow, callerInput{Endpoint: endpoint, Service: call.Service, Operation: call.Operation, Input: input})
	require.NoError(t, err)
	require.Error(t, run.Get(ctx, nil), "FailingCall %s/%s succeeded: give one the connector refuses", call.Service, call.Operation)
	return run
}

// requireFailureEncrypted fails the test unless the failed Nexus operation in run's history carries
// the connector's error encrypted: every failure the handler sent has its message and stack trace
// in encoded attributes, so only "Encoded failure" is readable.
func requireFailureEncrypted(t *testing.T, c client.Client, run client.WorkflowRun) {
	t.Helper()
	history := c.GetWorkflowHistory(context.Background(), run.GetID(), run.GetRunID(), false, 0)
	var failure *failurepb.Failure
	for history.HasNext() {
		event, err := history.Next()
		require.NoError(t, err)
		if a := event.GetNexusOperationFailedEventAttributes(); a != nil {
			failure = a.GetFailure()
		}
	}
	require.NotNil(t, failure, "FailingCall's operation didn't fail in the caller's history")
	encoded := 0
	for f := failure.GetCause(); f != nil; f = f.GetCause() { // below the server's own "operation failed"
		if f.GetEncodedAttributes() != nil {
			encoded++
			continue
		}
		require.Empty(t, f.GetStackTrace(), "a failure from the connector reached Temporal with its stack trace readable: %v", f)
		require.Contains(t, []string{"", "Encoded failure"}, f.GetMessage(),
			"a failure from the connector reached Temporal with its message readable (%q): the runner's failure converter encrypts it, so check the connector makes no Temporal client of its own", f.GetMessage())
	}
	require.NotZero(t, encoded, "no failure from the connector was encrypted: %v", failure)
}

// syncBuffer is a bytes.Buffer safe to write from the program while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
