# Calling the Outbound Connector with the plugin (Go)

A Go workflow writes to Kafka through the Outbound Connector in one line, with the calling plugin
`kafkacaller` (`kafka/outbound/kafkacaller`). Add the plugin to your worker once, with the Nexus
endpoint that reaches the Outbound Connector; your workflows then call `kafkacaller.Write` without
naming the endpoint.

To call it from another language, or from Go without the plugin, see
[Calling the Outbound Connector through Nexus](calling-nexus.md). Both reach the same operation:
the plugin only saves naming the endpoint in every workflow.

## Add the plugin to your worker

```go
import "github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"

w := worker.New(c, "my-queue", worker.Options{
    Plugins: []worker.Plugin{kafkacaller.Plugin("kafka-endpoint")},
})
```

`kafka-endpoint` is the Nexus endpoint that targets the Outbound Connector's namespace and
`NEXUS_TASK_QUEUE` ([Setup](setup.md)). Your worker's namespace must be allowed to call it.

Add it to `worker.Options.Plugins`, not `client.Options.Plugins`: on the client it would apply to
every worker made from that client. The plugin doesn't run the Outbound Connector, read its
settings or check anything: that happens in the Outbound Connector.

## Write from a workflow

```go
import (
    "github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
    "github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
)

func OrderWorkflow(ctx workflow.Context, order []byte) error {
    _, err := kafkacaller.Write(ctx, kafkaapi.WriteInput{Topic: "orders", Value: order},
        workflow.NexusOperationOptions{ScheduleToCloseTimeout: 15 * time.Minute})
    return err
}
```

`Write` writes one message to the topic it names, which must be one in the Outbound Connector's
`KAFKA_TOPICS`. It takes only the topic and the message, and returns nothing: no error means the
message was written. The message has no key, and one header, `dedupe-id`, which is the same on
every retry of the write.

- **Always set `ScheduleToCloseTimeout`.** The caller's Temporal server retries a failed write until
  it passes, and nothing else stops the retries. The call then fails with a timeout error; the last
  attempt's failure, on the workflow's pending Nexus operation (`temporal workflow describe`), has
  the reason.
- **Errors** are the operation's: a topic not allowed is a `BAD_REQUEST` handler error, a message
  Kafka refused for good a non-retryable one, each with a `kafkaapi.WriteError` detail. See
  [Errors from `write`](../AGENTS.md#errors-from-write).
- If the worker has no plugin, `Write` fails with `no Nexus endpoint for KafkaService: add the
  connector's calling plugin to this worker's options (worker.Options.Plugins)`.

[`test/nexuscaller`](../test/nexuscaller) is a working example: its worker adds the plugin, and
`WriterWorkflow` writes with `kafkacaller.Write`.

## Encryption

The plugin doesn't touch payload codecs. `Write` uses the worker's own data converter, so with
encryption your worker needs the same codec and keys as the Outbound Connector, which uses them
through its codec server (`TEMPORAL_CODEC_ENDPOINT`). A plugin can't set a codec (a codec is a
client option), and setting one would replace yours. See [Encryption](encryption.md).
