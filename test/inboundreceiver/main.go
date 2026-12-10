// Command inboundreceiver receives the Inbound Connector's messages. For testing only.
//
// It serves the KafkaMessageReceiver Nexus service. Each receive starts ReceiveWorkflow, which
// logs the message. It connects with the standard TEMPORAL_* variables and the temporal CLI's
// profile file; the namespace defaults to kafka-test. With DEMO_ENCRYPTION_KEY set, it decrypts what
// the Inbound Connector sent through the demo codec server (the block marked ENCRYPTION in main).
package main

import (
	"context"
	"log"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/encryption" // ENCRYPTION (optional): delete with the block in main
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/contrib/envconfig"
	"go.temporal.io/sdk/temporalnexus"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

const (
	defaultNamespace = "kafka-test"
	// taskQueue is the receiver's task queue. The Inbound Connector's Nexus endpoint targets it.
	taskQueue = "kafka-receiver"
)

// ReceiveWorkflow is the Temporal workflow that each receive starts, one per message. It is
// durable: it can run a series of activities, child workflows, or timers to process the message,
// and the Nexus operation completes when it does. Here it stands in for that work and only logs
// the message; a real receiver would call its activities and register them on the worker in main.
//
// It doesn't loop. Each run handles one message and returns. The loop is in the Inbound Connector,
// which starts a new receive operation, and so a new ReceiveWorkflow, for every message it reads.
// The worker in main keeps running and takes each one from the task queue.
//
// Its input is the message's value and nothing else: no topic, key or headers. The value is text
// in in.Value, or, when the consumer sets byteValues, bytes in in.ValueBytes; never both. A
// tombstone (null value) arrives as "" or empty bytes. Its result is ignored.
func ReceiveWorkflow(ctx workflow.Context, in kafkaapi.ReceiveInput) (kafkaapi.ReceiveOutput, error) {
	if in.Value != nil {
		workflow.GetLogger(ctx).Info("Received message", "value", *in.Value)
	} else {
		workflow.GetLogger(ctx).Info("Received message as bytes", "bytes", len(in.ValueBytes))
	}
	return kafkaapi.ReceiveOutput{}, nil
}

// receiveOperation starts ReceiveWorkflow for each message. The workflow ID is the Nexus request
// ID, which the server stores with the operation, so it is the same on every attempt to start it
// and a retried start finds the workflow already running instead of starting another.
func receiveOperation() nexus.Operation[kafkaapi.ReceiveInput, kafkaapi.ReceiveOutput] {
	return temporalnexus.NewWorkflowRunOperation(kafkaapi.KafkaMessageReceiver.Receive.Name(), ReceiveWorkflow,
		func(_ context.Context, _ kafkaapi.ReceiveInput, opts nexus.StartOperationOptions) (client.StartWorkflowOptions, error) {
			return client.StartWorkflowOptions{ID: "kafka-message-" + opts.RequestID}, nil
		})
}

func main() {
	opts, err := envconfig.LoadDefaultClientOptions()
	if err != nil {
		log.Fatalf("Temporal client settings: %v", err)
	}
	if opts.Namespace == "" {
		opts.Namespace = defaultNamespace
	}
	// ======================= BEGIN ENCRYPTION (optional) =======================
	// Keep this block to encrypt every payload this program sends to Temporal, with the demo codec
	// under the passphrase in DEMO_ENCRYPTION_KEY; unset, it does nothing. Delete it, and the
	// import marked ENCRYPTION, to leave payloads unencrypted: nothing else depends on it.
	// The connector programs encrypt through a codec server instead: see docs/encryption.md.
	if key := encryption.Key(); key != "" {
		dc, err := encryption.DataConverter(key)
		if err != nil {
			log.Fatalf("Encryption: %v", err)
		}
		opts.DataConverter = dc
		opts.FailureConverter = encryption.FailureConverter(dc) // so errors can be read too, and are encrypted
	}
	// ======================== END ENCRYPTION (optional) ========================
	c, err := client.Dial(opts)
	if err != nil {
		log.Fatalf("Failed to create Temporal client: %v", err)
	}
	defer c.Close()

	svc := nexus.NewService(kafkaapi.KafkaMessageReceiver.ServiceName)
	svc.MustRegister(receiveOperation())
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterNexusService(svc)
	w.RegisterWorkflow(ReceiveWorkflow)
	log.Printf("Receiving on namespace %q, task queue %q", opts.Namespace, taskQueue)
	// Run polls the task queue until interrupted: each message the Inbound Connector delivers arrives
	// as a receive operation, which starts a ReceiveWorkflow on this worker.
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("Worker stopped: %v", err)
	}
}
