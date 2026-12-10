# Calling the Outbound Connector with the plugin (Go)

A Go workflow writes to Kafka through the Outbound Connector in one line, with the calling plugin
`kafkacaller`. Add the plugin to your worker once, with the Nexus endpoint that reaches the Outbound
Connector; your workflows then call `kafkacaller.Write` without naming the endpoint.

From another language, or from Go without the plugin, see [Calling through Nexus](calling-nexus.md).
Both reach the same operation.

## Add the plugin to your worker

```go
import "github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"

w := worker.New(c, "my-queue", worker.Options{
    Plugins: []worker.Plugin{kafkacaller.Plugin("kafka-endpoint")},
})
```

`kafka-endpoint` is the Nexus endpoint that targets the Outbound Connector ([Setup](setup.md)). Your
worker's namespace must be allowed to call it. Add the plugin to `worker.Options`, not
`client.Options`.

## Write from a workflow

```go
import (
    "github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
    "github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
)

func OrderWorkflow(ctx workflow.Context, order string) error {
    _, err := kafkacaller.Write(ctx, kafkaapi.WriteInput{Topic: "orders", Value: &order}, // or ValueBytes: data
        workflow.NexusOperationOptions{ScheduleToCloseTimeout: 15 * time.Minute})
    return err
}
```

`Write` writes one message to a topic in the Outbound Connector's `KAFKA_TOPICS`. No error means it
was written. The message gets a `dedupe-id` header, the same on every retry, so consumers can drop
duplicates.

- **Always set `ScheduleToCloseTimeout`.** A failed write is retried until it succeeds or the
  timeout runs out; nothing else stops the retries.
- **Errors** are ordinary Temporal errors: check whether the error is retryable, and read Kafka's
  error code from its `WriteError` detail. See [Errors](calling-nexus.md#errors).

`WriterWorkflow` in [`test/nexuscaller`](../test/nexuscaller/workflows.go) is a working example.

## Encryption

The plugin doesn't touch payload codecs. With encryption, your worker needs the same codec and keys
as the Outbound Connector. See [Encryption](encryption.md).
