// Package kafkacaller is the Kafka connector's calling plugin, for the workers whose workflows
// write to Kafka through the Outbound Connector. Add the plugin to the worker once, with the Nexus
// endpoint that reaches the Outbound Connector, and its workflows write in one line:
//
//	w := worker.New(c, "my-queue", worker.Options{
//		Plugins: []worker.Plugin{kafkacaller.Plugin("kafka-endpoint")},
//	})
//
//	out, err := kafkacaller.Write(ctx, kafkaapi.WriteInput{Topic: "orders", Value: &text}, // or ValueBytes: bytes
//		workflow.NexusOperationOptions{ScheduleToCloseTimeout: 15 * time.Minute})
//
// It is callplugin for KafkaService. It doesn't touch payload codecs: Write uses the worker's own
// data converter, so with encryption the worker needs the same codec as the Outbound Connector
// (docs/encryption.md). Calling the Outbound Connector through Nexus directly, with no plugin,
// works the same (docs/calling-nexus.md).
package kafkacaller

import (
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/callplugin"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// The type of a failed write's cause, an ApplicationError (appErr.Type()), for callers to tell
// failures apart. Callers in other languages match the same strings.
const (
	// ErrorTypeTopicNotAllowed: the topic isn't one the Outbound Connector writes to. A BAD_REQUEST
	// handler error, not retried. Nothing was written.
	ErrorTypeTopicNotAllowed = "TopicNotAllowed"
	// ErrorTypeInvalidInput: the input isn't a valid WriteInput. A BAD_REQUEST handler error, not
	// retried. Nothing was written.
	ErrorTypeInvalidInput = "InvalidInput"
	// ErrorTypeKafkaRejected: Kafka refused the message for good, such as MESSAGE_TOO_LARGE. A
	// non-retryable INTERNAL handler error. Nothing was written.
	ErrorTypeKafkaRejected = "KafkaRejected"
	// ErrorTypeKafkaUnavailable: anything else, such as Kafka unreachable or slow to acknowledge. A
	// retryable UNAVAILABLE handler error, which the caller's server retries until the operation
	// times out.
	ErrorTypeKafkaUnavailable = "KafkaUnavailable"
)

// Plugin is the worker plugin that gives the worker's workflows endpoint, the Nexus endpoint that
// reaches the Outbound Connector, for Write. Add it to worker.Options.Plugins. It panics if
// endpoint is empty.
func Plugin(endpoint string) worker.Plugin {
	p, err := callplugin.New(kafkaapi.KafkaService.ServiceName, endpoint)
	if err != nil {
		panic(err) //nolint:forbidigo // like regexp.MustCompile: the endpoint is a constant in the caller's code
	}
	return p
}

// Write writes in's message to in.Topic through the Outbound Connector, on the endpoint the
// worker's Plugin holds. Its output is empty: no error means the message was written. It is an
// error if the worker has no Plugin.
//
// Set opts.ScheduleToCloseTimeout: the caller's Temporal server retries a failed write until it
// passes, and nothing else stops the retries. The caller then gets a timeout error; the last
// attempt's failure, on the pending Nexus operation, has the reason.
func Write(ctx workflow.Context, in kafkaapi.WriteInput, opts workflow.NexusOperationOptions) (kafkaapi.WriteOutput, error) {
	endpoint, err := callplugin.Endpoint(ctx, kafkaapi.KafkaService.ServiceName)
	if err != nil {
		return kafkaapi.WriteOutput{}, err
	}
	var out kafkaapi.WriteOutput
	err = workflow.NewNexusClient(endpoint, kafkaapi.KafkaService.ServiceName).
		ExecuteOperation(ctx, kafkaapi.KafkaService.Write, in, opts).Get(ctx, &out)
	return out, err
}
