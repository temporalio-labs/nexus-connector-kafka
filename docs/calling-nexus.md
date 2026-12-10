# Calling the Outbound Connector through Nexus

The Outbound Connector serves one Nexus operation, `KafkaService.write`. Any workflow calls it with
its SDK's Nexus client, naming the endpoint, the service and the operation. In Go, [the calling
plugin](calling-with-plugin.md) saves naming the endpoint each time.

## The operation

| | |
|---|---|
| Service | `KafkaService` |
| Operation | `write` |
| Input | `WriteInput`: `topic` (one in the Outbound Connector's `KAFKA_TOPICS`) and exactly one of `value`, the message's value as text, written as its UTF-8 bytes, or `valueBytes`, its bytes (base64 in JSON; bytes in the generated types), written as they are. Both or neither is a `BAD_REQUEST`. |
| Output | `WriteOutput`, empty. No error means the message was written. |

`write` can't set a key or headers, or write a tombstone (null value).

The contract is [`clients/kafka.nexusrpc.yaml`](../clients/kafka.nexusrpc.yaml). Typed callers
generated from it for Go, Python, TypeScript, Java and C# are in [`clients/`](../clients/README.md).

Each message gets a `dedupe-id` header, the same on every retry of the write. Delivery is at least
once: a retried write can leave a copy in the topic, and consumers that can't tolerate a duplicate
drop it by `dedupe-id`.

**Always set a schedule-to-close timeout.** A failed write is retried until it succeeds or the
timeout runs out; nothing else stops the retries.

The examples use the endpoint `kafka-endpoint`. Your workflow's namespace must be allowed to call
it.

## Go

```go
c := workflow.NewNexusClient("kafka-endpoint", kafkaapi.KafkaService.ServiceName)
var out kafkaapi.WriteOutput
err := c.ExecuteOperation(ctx, kafkaapi.KafkaService.Write,
    kafkaapi.WriteInput{Topic: "orders", Value: &order}, // or ValueBytes: data
    workflow.NexusOperationOptions{ScheduleToCloseTimeout: 15 * time.Minute}).Get(ctx, &out)
```

`DirectWriterWorkflow` in [`test/nexuscaller/workflows.go`](../test/nexuscaller/workflows.go) is a
working example.

## Python

With the generated client in [`clients/python/kafkaapi`](../clients/python/kafkaapi/__init__.py):

```python
from kafkaapi import KafkaService, WriteInput

client = workflow.create_nexus_client(service=KafkaService, endpoint="kafka-endpoint")
out = await client.execute_operation(
    KafkaService.write,
    WriteInput(topic="orders", value=order),
    schedule_to_close_timeout=timedelta(minutes=15),
)
```

## TypeScript

With the generated client in [`clients/typescript/kafkaapi`](../clients/typescript/kafkaapi/index.ts):

```ts
import { kafkaService } from './kafkaapi';

const client = wf.createNexusServiceClient({ service: kafkaService, endpoint: 'kafka-endpoint' });
const out = await client.executeOperation('write', { topic: 'orders', value: order }, { scheduleToCloseTimeout: '15m' });
```

## Java

With the generated interface `KafkaService`, in package `io.temporal.connectors.kafka` in
[`clients/java`](../clients/java/io/temporal/connectors/kafka/KafkaService.java):

```java
KafkaService kafka = Workflow.newNexusServiceStub(KafkaService.class,
    NexusServiceOptions.newBuilder()
        .setEndpoint("kafka-endpoint")
        .setOperationOptions(NexusOperationOptions.newBuilder()
            .setScheduleToCloseTimeout(Duration.ofMinutes(15))
            .build())
        .build());
WriteOutput out = kafka.write(input);
```

## .NET

With the generated C# client in [`clients/dotnet`](../clients/dotnet/Services.cs) (namespace
`Temporalio.Connectors.Kafka`):

```csharp
var kafka = Workflow.CreateNexusWorkflowClient<IKafkaService>("kafka-endpoint");
var output = await kafka.ExecuteNexusOperationAsync(
    svc => svc.Write(new WriteInput { Topic = "orders", Value = order }),
    new() { ScheduleToCloseTimeout = TimeSpan.FromMinutes(15) });
```

## Errors

Errors from `write` are ordinary Temporal Nexus errors. The one thing to check is whether the error
is retryable:

- **Not retryable**: the write can't succeed as sent, such as a topic the Outbound Connector doesn't
  allow, invalid input, or a message Kafka refused (too large, or not authorized). Nothing was
  written. Fix it before sending again.
- **Retryable**: Kafka unreachable, slow, or temporarily failing. Temporal retries it for you until
  your timeout. If it never succeeds, your call fails with a timeout error; the last attempt's
  failure, shown on the workflow's pending Nexus operation (`temporal workflow describe`), says why.

The error's cause is an `ApplicationError` whose `Type()` names the failure (`TopicNotAllowed`,
`InvalidInput`, `KafkaRejected`, or `KafkaUnavailable` — from `kafkacaller.ErrorType*` in Go, or
the same string in other languages). It always has one detail, a `WriteError`: the `topic`, and
`kafkaError`, Kafka's error code (such as `MESSAGE_TOO_LARGE`), empty when the failure didn't
come from Kafka.

```go
import "github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"

var appErr *temporal.ApplicationError
if errors.As(err, &appErr) {
    var details kafkaapi.WriteError
    _ = appErr.Details(&details)
    switch appErr.Type() {
    case kafkacaller.ErrorTypeTopicNotAllowed, kafkacaller.ErrorTypeInvalidInput:
        // not written; fix the topic or the input
    case kafkacaller.ErrorTypeKafkaRejected:
        // not written; details.KafkaError is Kafka's code, such as MESSAGE_TOO_LARGE
    case kafkacaller.ErrorTypeKafkaUnavailable:
        // retried until timeout
    }
}
```

```python
from temporalio.exceptions import ApplicationError, NexusOperationError

try:
    await client.execute_operation(KafkaService.write, WriteInput(topic="orders", value=order),
                                   schedule_to_close_timeout=timedelta(minutes=15))
except NexusOperationError as err:
    cause = err.__cause__
    while cause is not None and not isinstance(cause, ApplicationError):
        cause = cause.__cause__
    if cause is not None:
        kafka_error = cause.details[0]["kafkaError"]  # Kafka's code, or ""
        if cause.type in ("TopicNotAllowed", "InvalidInput"):
            pass  # not written; fix the topic or the input
        elif cause.type == "KafkaRejected":
            pass  # not written; kafka_error is Kafka's code, such as MESSAGE_TOO_LARGE
        # KafkaUnavailable: retried until timeout
```

```ts
import { ApplicationFailure, NexusOperationFailure } from '@temporalio/common';
import { HandlerError } from 'nexus-rpc';

try {
  await client.executeOperation('write', { topic: 'orders', value: order }, { scheduleToCloseTimeout: '15m' });
} catch (err) {
  if (!(err instanceof NexusOperationFailure)) throw err;
  let cause: unknown = err.cause;
  while (cause instanceof HandlerError && 'cause' in cause) cause = cause.cause;
  if (cause instanceof ApplicationFailure) {
    const { kafkaError } = cause.details?.[0] as { kafkaError: string };
    switch (cause.type) {
      case 'TopicNotAllowed': case 'InvalidInput':
        break; // not written; fix the topic or the input
      case 'KafkaRejected':
        break; // not written; kafkaError is Kafka's code, such as MESSAGE_TOO_LARGE
      // KafkaUnavailable: retried until timeout
    }
  }
}
```

## Encryption

With encryption, your workers need the same codec and keys as the Outbound Connector: see
[Encryption](encryption.md).
