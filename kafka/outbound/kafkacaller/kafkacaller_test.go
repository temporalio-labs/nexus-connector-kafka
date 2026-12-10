package kafkacaller

import (
	"context"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func writeWorkflow(ctx workflow.Context, in kafkaapi.WriteInput) (kafkaapi.WriteOutput, error) {
	return Write(ctx, in, workflow.NexusOperationOptions{ScheduleToCloseTimeout: time.Minute})
}

// fakeService is a KafkaService whose write keeps its input in *got.
func fakeService(got *kafkaapi.WriteInput) *nexus.Service {
	svc := nexus.NewService(kafkaapi.KafkaService.ServiceName)
	svc.MustRegister(nexus.NewSyncOperation(kafkaapi.KafkaService.Write.Name(),
		func(_ context.Context, in kafkaapi.WriteInput, _ nexus.StartOperationOptions) (kafkaapi.WriteOutput, error) {
			*got = in
			return kafkaapi.WriteOutput{}, nil
		}))
	return svc
}

// With the plugin on the worker, Write calls KafkaService's write on its endpoint with the input it
// was given.
func TestWrite_WithPlugin(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.SetWorkerOptions(worker.Options{Plugins: []worker.Plugin{Plugin("kafka-endpoint")}})
	var got kafkaapi.WriteInput
	env.RegisterNexusService(fakeService(&got))
	in := kafkaapi.WriteInput{Topic: "orders", Value: []byte("m")}
	env.ExecuteWorkflow(writeWorkflow, in)
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, in, got)
}

// Without the plugin, Write says to add it, and calls nothing.
func TestWrite_WithoutPlugin(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterNexusService(fakeService(new(kafkaapi.WriteInput)))
	env.ExecuteWorkflow(writeWorkflow, kafkaapi.WriteInput{Topic: "orders", Value: []byte("m")})
	require.ErrorContains(t, env.GetWorkflowError(), "no Nexus endpoint for KafkaService: add the connector's calling plugin")
}

func TestPlugin_RequiresEndpoint(t *testing.T) {
	require.Panics(t, func() { Plugin("") })
}
