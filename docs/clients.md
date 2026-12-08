# Typed clients

A workflow calls the Outbound Connector by naming a service, an operation and an input. A typed
client makes that easier: your editor knows the fields, and a bad request fails in your code before
it is sent.

## The contract

The connector's operations are defined in [`kafka.nexusrpc.yaml`](../kafka.nexusrpc.yaml), its
*contract*. It names two services:

- **`KafkaService`**, served by the Outbound Connector: `write`, which writes one message (`topic`
  and `value`) and returns an empty `WriteOutput`.
- **`KafkaMessageReceiver`**, which the Inbound Connector calls: `receive`, one call per message,
  whose input is `ReceiveInput`, `{value}`, the message's value as a string. Implement this service
  to receive messages.

## nexgen

[nexgen](https://github.com/temporalio/nexgen) generates, from the contract, the input and output
types and a service definition you pass to your SDK's Nexus client. You still make the call with
your SDK, as in [Calling through Nexus](calling-nexus.md).

## Go

Go types are generated and committed in this repo:

```go
import "github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
```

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

For Java, the last part of `--package-name` must match the output folder's name. To see what each
language produces, run `make clients` in this repo; it writes them to `.build/clients/<language>`.

Without a generated client, send the input as plain JSON matching the contract. `value` must be
standard, padded base64. Input that breaks the contract fails with a `BAD_REQUEST` error saying
what was wrong.

## When the contract changes

Regenerate your client from the new `kafka.nexusrpc.yaml`. Older versions of the contract took more
fields: `write` once took a `key` and `headers` and returned `partition` and `offset`, and `receive`
once took the message's Kafka metadata. Code built against those must regenerate and update.
