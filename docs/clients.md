# Typed clients

A workflow calls the Outbound Connector through Nexus by naming a service, an operation, and an
input. You can build that input by hand as JSON, but a typed client is easier: your editor knows the
fields, and a bad request fails in your code, with the field named, before it is sent.

## The contract

The Kafka connector's operations are defined in one file,
[`kafka.nexusrpc.yaml`](../kafka.nexusrpc.yaml), its *contract*. It names two services:

- **`KafkaService`**, served by the Outbound Connector: `write`, which writes one message to the
  topic it names (`WriteInput.topic`, required; one the Outbound Connector allows) and returns its
  `partition` and `offset`.
- **`KafkaMessageReceiver`**, which the Inbound Connector calls: `receive`, one call per message,
  whose input is `ReceiveInput`, an object with one field, `value`: the message's value as a string
  (`""` for a null or empty value), and nothing else. Messages whose value isn't valid UTF-8 aren't
  sent; they go to the dead-letter topic. Implement this service to receive a consumer's messages.

The contract also defines every input and output type as JSON Schema. It is the source of truth for
what a request may contain; the Outbound Connector rejects anything it doesn't allow.

## nexgen

[nexgen](https://github.com/temporalio/nexgen) is a code generator from Temporal. Given a contract,
it writes, for one language:

- the input and output types, which check the contract when they are encoded and decoded, and
- a service definition you pass to that language's Nexus client.

It doesn't write the call itself; you still use your Temporal SDK's Nexus client, as in
[Calling the Outbound Connector through Nexus](calling-nexus.md). In Go, the calling plugin makes
the call for you: see [Calling with the plugin](calling-with-plugin.md).

## Go

Go types are already generated and committed in this repo, in `generated/kafkaapi`. Import them:

```go
import "github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
```

[`test/nexuscaller/workflows.go`](../test/nexuscaller/workflows.go) shows a complete write using
these types.

## Other languages

Download nexgen 0.2.9, the version this repo pins (macOS on Apple silicon shown; the release also
has `x86_64-apple-darwin`, `aarch64-unknown-linux-gnu`, and `x86_64-unknown-linux-gnu`):

```bash
curl --silent --show-error --fail --location \
  https://github.com/temporalio/nexgen/releases/download/v0.2.9/nexgen-v0.2.9-aarch64-apple-darwin.tar.gz \
  | tar --extract --gzip nexgen
```

Then, from your project, with a copy of `kafka.nexusrpc.yaml`:

```bash
./nexgen python     kafka.nexusrpc.yaml --output kafkaapi
./nexgen typescript kafka.nexusrpc.yaml --output kafkaapi
./nexgen java       kafka.nexusrpc.yaml --output src/main/java/com/example/kafkaapi --package-name com.example.kafkaapi
```

For Java, the last part of `--package-name` must match the output folder's name.

To see what each language produces without setting up a project, run `make clients` in this repo.
It generates all four into `.build/clients/<language>`, which is not committed.

## Without a generated client

Any Nexus client can send the input as plain JSON. The fields are defined in
[`kafka.nexusrpc.yaml`](../kafka.nexusrpc.yaml) and described in
[AGENTS.md](../AGENTS.md#run-the-outbound-connector). A request that breaks the contract is
rejected with a `BAD_REQUEST` handler error.

## When the contract changes

Regenerate your client from the new `kafka.nexusrpc.yaml`. The service and operation names on the
wire are pinned in the contract, so a regenerated client keeps reaching the same operations.

The inputs changed when each operation went to one message: `write` took `topic`, `key`, `value`
and `headers` directly (no `messages` list) and returned `partition` and `offset`. It now takes
only `topic` and `value`, and returns an empty `WriteOutput`; the `Header` type is gone from the
contract. Callers of `write` built against an older contract must regenerate and update their code.

`receive` once took a `Record` (topic, partition, offset, timestamp, key, value, headers), and
before that a `records` list. It now takes `ReceiveInput`, whose only field is `value`, the
message's value as a string (not base64), and the `Record` type is gone from the contract.
Services implementing `receive` must regenerate and update their code.
