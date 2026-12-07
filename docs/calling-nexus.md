# Calling the Outbound Connector through Nexus

The Outbound Connector serves one Nexus operation, `KafkaService.write`, behind a Nexus endpoint. A
workflow in any language with Temporal Nexus calls it with its SDK's Nexus client, naming the
endpoint, the service and the operation. In Go, [the calling plugin](calling-with-plugin.md) does
the same in one line without naming the endpoint each time; this page is for calling without it.

## The operation

| | |
|---|---|
| Service | `KafkaService` |
| Operation | `write`, synchronous |
| Input | `WriteInput`: `topic` (one in the Outbound Connector's `KAFKA_TOPICS`) and `value`, the message; both required. In JSON, `value` is base64. |
| Output | `WriteOutput`: empty. A call that returns without an error wrote the message. |
| Errors | See [Errors from `write`](../AGENTS.md#errors-from-write). |

The contract is [`kafka.nexusrpc.yaml`](../kafka.nexusrpc.yaml). nexgen generates typed callers from
it for Go (committed, in `generated/kafkaapi`), Java, Python and TypeScript: see
[Typed clients](clients.md). .NET callers write the input type by hand, as JSON matching the
contract, and call the operation by name.

**Always set a schedule-to-close timeout.** The caller's Temporal server retries a failed write
until it passes, and nothing else stops the retries. The call then fails with a timeout error;
the last attempt's failure, on the workflow's pending Nexus operation, has the reason.

The examples use the endpoint `kafka-endpoint`. Your workflow's namespace must be allowed to call
it.

## Go

```go
c := workflow.NewNexusClient("kafka-endpoint", kafkaapi.KafkaService.ServiceName)
var out kafkaapi.WriteOutput
err := c.ExecuteOperation(ctx, kafkaapi.KafkaService.Write,
    kafkaapi.WriteInput{Topic: "orders", Value: order},
    workflow.NexusOperationOptions{ScheduleToCloseTimeout: 15 * time.Minute}).Get(ctx, &out)
```

`DirectWriterWorkflow` in [`test/nexuscaller/workflows.go`](../test/nexuscaller/workflows.go) is a
working example.

## Python

With the types nexgen generates into `kafkaapi`:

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

With the types nexgen generates into `kafkaapi`:

```ts
import { kafkaService } from './kafkaapi';

const client = wf.createNexusServiceClient({ service: kafkaService, endpoint: 'kafka-endpoint' });
const out = await client.executeOperation('write', { topic: 'orders', value: order }, { scheduleToCloseTimeout: '15m' });
```

## Java

With the interface nexgen generates (`KafkaService`, here in `com.example.kafkaapi`):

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

nexgen doesn't generate .NET. Define records matching the contract's `WriteInput` (JSON names
`topic` and `value`) and the empty `WriteOutput`, and call the operation by name:

```csharp
var client = Workflow.CreateNexusWorkflowClient("KafkaService", "kafka-endpoint");
var output = await client.ExecuteNexusOperationAsync<WriteOutput>(
    "write",
    new WriteInput("orders", value),
    new() { ScheduleToCloseTimeout = TimeSpan.FromMinutes(15) });
```

## Encryption

Your workers need the same codec and keys as the Outbound Connector: see
[Encryption](encryption.md).
