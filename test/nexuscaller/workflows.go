// Package nexuscaller is for testing only. Its workflows run in their own namespace and call the
// Outbound Connector's KafkaService through a Nexus endpoint, the way a real caller would, to write
// a message, in the two ways a caller can: WriterWorkflow with the calling plugin
// (kafkacaller.Write, on the endpoint the worker's kafkacaller.Plugin holds), and
// DirectWriterWorkflow with a Nexus client on an endpoint it names.
//
// Each write names its topic, which must be one the Outbound Connector behind the endpoint allows.
// The walkthrough in docs/testing.md runs one Outbound Connector allowing two topics, customers and
// orders, behind Endpoint.
package nexuscaller

import (
	"time"

	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
	"go.temporal.io/sdk/workflow"
)

const (
	// Namespace is the test programs' default namespace.
	Namespace = "kafka-test"
	// TaskQueue is the test caller worker's task queue.
	TaskQueue = "kafka-nexuscaller"
	// Endpoint routes to the Outbound Connector, which allows the customers and orders topics.
	Endpoint = "kafka-outbound-endpoint"
)

// WriterInput starts WriterWorkflow or DirectWriterWorkflow.
type WriterInput struct {
	// Endpoint is the Nexus endpoint DirectWriterWorkflow writes through. WriterWorkflow ignores
	// it: it writes through the endpoint its worker's calling plugin holds.
	Endpoint string
	// Topic is the topic to write to: one the endpoint's Outbound Connector allows.
	Topic string
	// Message is the message to write, as text (WriteInput.Value), unless Bytes is set.
	Message string
	// Bytes, if not nil, is the message to write as bytes (WriteInput.ValueBytes) instead.
	Bytes []byte
}

// writeInput is the write operation's input for in: Bytes as valueBytes if set, else Message as
// value. A write takes exactly one of them.
func (in WriterInput) writeInput() kafkaapi.WriteInput {
	if in.Bytes != nil {
		return kafkaapi.WriteInput{Topic: in.Topic, ValueBytes: in.Bytes}
	}
	return kafkaapi.WriteInput{Topic: in.Topic, Value: &in.Message}
}

// writeOptions are both workflows' Nexus operation options. A failed write is retried by the
// workflow's Temporal server until ScheduleToCloseTimeout, and nothing else stops the retries, so
// always set one. If it passes, the call fails with a timeout error; the last attempt's failure, on
// the pending Nexus operation, has the reason.
var writeOptions = workflow.NexusOperationOptions{ScheduleToCloseTimeout: 15 * time.Minute}

// WriterWorkflow writes in.Message (or in.Bytes) to in.Topic with the calling plugin, through the endpoint its
// worker's kafkacaller.Plugin holds. It runs once and finishes:
// one write operation for the message.
func WriterWorkflow(ctx workflow.Context, in WriterInput) (kafkaapi.WriteOutput, error) {
	return kafkacaller.Write(ctx, in.writeInput(), writeOptions)
}

// DirectWriterWorkflow is WriterWorkflow without the calling plugin: it calls the write operation
// with a Nexus client on in.Endpoint, as a caller in any language would.
func DirectWriterWorkflow(ctx workflow.Context, in WriterInput) (kafkaapi.WriteOutput, error) {
	kafkaService := workflow.NewNexusClient(in.Endpoint, kafkaapi.KafkaService.ServiceName)
	write := in.writeInput()
	var out kafkaapi.WriteOutput
	err := kafkaService.ExecuteOperation(ctx, kafkaapi.KafkaService.Write, write, writeOptions).Get(ctx, &out)
	return out, err
}
