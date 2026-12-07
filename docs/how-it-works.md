# How it works

The Kafka connector ships as two programs: the Inbound Connector and the Outbound Connector.

## Folders

| Folder | What is in it |
|---|---|
| `kafka/` | Kafka code both programs share: connecting, reading one message at a time, writing, dead letters. No Temporal code. |
| `inbound/` | Method 1: the Inbound Connector, which streams each message into Temporal. |
| `kafka/outbound/` | Method 2: the Outbound Connector, which serves `write` as a Nexus operation, as a `connector.Connector` that `nexushost` runs. `kafka/outbound/kafkacaller` is its calling plugin, for callers' Go workers ([Calling with the plugin](calling-with-plugin.md)). |
| `outbound/` | The Outbound Connector's command: `main` only calls `nexushost.Main(outbound.Connector{})`. |
| `setup/` | Every environment variable each program reads (`setup.Inbound`; `setup.Outbound`, the Outbound Connector's own, to which `nexushost` adds `NEXUS_TASK_QUEUE` and the Temporal section), with its help, default and check; `kafka.go` has the Kafka variables both programs read, `topics.go` the Outbound Connector's `KAFKA_TOPICS`, and `consumers.go` the Inbound Connector's consumers (JSON), field by field. The programs load their configuration through it. |
| `configui/` | The setup page (`make configui`): `connector.go` lists the two programs and their Kafka checks; the page itself is in `nexus-connector-shared/configui`. It shows `setup.Inbound` and `nexushost.Program(outbound.Connector{})`, tests values without changing any environment, and lists the `export` lines; see [Setup](setup.md#work-out-your-settings-in-a-browser). Not part of either program. `configui/gendocs` writes `docs/setup.md`'s tables (`make docs`). |
| `generated/kafkaapi/` | Go types for the contract, generated from `kafka.nexusrpc.yaml`. |
| `version/` | `Version`, the release version; the release workflows tag a release `v<Version>` (see [Releasing](../RELEASING.md)). |
| `test/` | Testing only: a receiver for the Inbound Connector, a caller for the Outbound Connector, shared end-to-end test setup, and a local Kafka. |
| `nexus-connector-shared/` | Code every Go connector shares, the same in every Go connector repo; see its [README](../nexus-connector-shared/README.md). `settings` (declaring and reading environment variables; the only code that reads the environment), `temporalclient` (the Temporal client options), `codec` ([encryption](encryption.md)), `startup` (how each program starts), `connector` (the contract between a connector and its host), `nexushost` (runs a connector as a Nexus service: the task queue, Temporal, startup, the worker, shutdown), `callplugin` (the calling plugin `kafkacaller` wraps), `report` (the startup report), `deadline` (a call's time limit, for Outbound Connectors whose calls run as standalone activities; this repo's doesn't use it), `nexussend` (how the Inbound Connector sends each message, one operation per message: starting the operation and retrying), `configui` (the setup page), and test helpers with the demo codec (`test/encryption`). |

At the top level, `kafka.nexusrpc.yaml` is the contract and `endpoint-description.md` is the
description for the Outbound Connector's Nexus endpoint.

## The contract

[`kafka.nexusrpc.yaml`](../kafka.nexusrpc.yaml) defines two Nexus services:

- **`KafkaService`**, served by the Outbound Connector: `write`, one message per call. Its input is
  `topic`, `key` (optional), `value` and `headers`; its output is the message's `partition` and
  `offset`.
- **`KafkaMessageReceiver`**, which the Inbound Connector calls: `receive`, one call per message.
  You implement it to receive a consumer's messages.

`receive`'s input is `ReceiveInput`, an object with one field, `value`: the message's value as a
string, and nothing else: no topic, partition, offset, key, headers or timestamp, so the receiver needs to know nothing about Kafka. A message
with no value at all (null in Kafka, a tombstone, which on a compacted topic deletes its key) and
one with an empty value are both sent as `""`. A value that isn't valid UTF-8 can't be carried
faithfully as a string, so that message goes to the dead-letter topic instead (see below). Its
output, `ReceiveOutput`, is empty, and the Inbound Connector ignores it.

`make generate` turns the contract into `generated/kafkaapi` with
[nexgen](https://github.com/temporalio/nexgen). The generated types check their input when decoded.

### Changing the contract

Edit `kafka.nexusrpc.yaml`, then run `make generate` and commit `generated/kafkaapi`. It
downloads nexgen into `.build/` the first time. CI fails if the generated code is out of date.

A change to the contract changes the wire format: callers of `write` and services implementing
`receive` regenerate their clients from the new contract (see [Typed clients](clients.md)). Earlier versions sent several messages per
operation (`messages` in `write`, `records` in `receive`); each operation now carries exactly one.
`receive` later took a `Record` with the message's Kafka metadata; it now takes only the value, as
a string in `ReceiveInput.value`.

## Reading one message at a time

Each consumer reads one message at a time: it waits until Kafka has one, starts its operation,
commits it, then reads the next. Messages from one partition are always read in order.

## Where reading starts

A group that has committed offsets continues after them. For a partition the group has no committed
offset for (a new group, or a partition added to the topic), the consumer's `startFrom` decides: `oldest`,
the default, starts at the oldest message still in the topic, and `newest` reads only messages
written from then on. The Inbound Connector commits a start chosen this way before reading from it,
so an Inbound Connector that stops before its first commit starts at the same place even with
`newest`.

## The Inbound Connector

The Inbound Connector streams one or more topics, each a **consumer** in its JSON configuration
(`INBOUND_CONFIG` or `INBOUND_CONFIG_FILE`; see [Inbound consumers](setup.md#inbound-consumers)). Each
consumer runs on its own: its own Kafka client and consumer group, its own sender,
and its own log lines, marked `topic=`. A consumer that can't deliver, such as one whose endpoint is
missing, retries without holding up the others. A consumer that fails for good (its Kafka client
closing) stops every consumer: each leaves its consumer group and the process exits with the error.
The process starts no consumer until Kafka has every consumer's topic and dead-letter topic.

Each consumer is a live member of its consumer group (the consumer's `group`, which every consumer must
set: there is no default, so a missing one can't silently share another deployment's group). Kafka splits the topic's partitions among the group's
members, so running more Inbound Connectors with the same consumers spreads the load, up to one per
partition. When one stops, Kafka gives its partitions to the others. Every process runs every
consumer; to give a busy topic processes of its own, run it in a separate deployment.

For each message, it starts one standalone Nexus operation through the consumer's `endpoint`, whose
input is `{value}`, the message's value as a string, with the summary `Kafka <topic>/<partition>/<offset>`. It doesn't wait for the operation to finish. Once
Temporal accepts it, it commits the message and reads the next.

**Throughput.** Each consumer starts roughly one operation per round trip to Temporal, per process.
To go faster, run more Inbound Connectors in the consumer's group, up to one per partition.

**Nothing comes back.** The Inbound Connector only sends messages in. It doesn't receive the
operations' results, and it can't send replies to Kafka. A service that needs to send something back
to Kafka uses the Outbound Connector's `write`.

**Delivery is at least once.** If the Inbound Connector stops after starting a message's operation
but before committing, or a rebalance or a failed commit intervenes, the message is read again. Each
operation's ID is built from its message: `kafka-<source>-<partition>-<offset>`. `<source>` is 32 hex
characters, a hash of the Kafka cluster's ID, the topic's name and ID, and the group. The topic's ID
changes if the topic is deleted and created again, so a new topic's offsets don't reuse the old
one's IDs.

The start uses two policies: `USE_EXISTING` (if the operation is still running, attach to it) and
`REJECT_DUPLICATE` (if it has closed, count it as delivered, whether it succeeded or failed). An
operation is never run twice: a failed one was delivered, and is handled in Temporal.

**A message is never delivered to two operations.** A message read again gets the same ID, so it
attaches to its operation or counts as delivered.

**The dead-letter topic.** A message goes to the consumer's `deadLetterTopic` when no retry could deliver
it: its value isn't valid UTF-8, so it can't be sent as a string (it is never sent), or the server
refuses it as too large ("exceeds size limit", or gRPC's own "message larger than max", which comes
first for a large enough input). The dead letter keeps the message's key, value and
headers, and adds headers saying where it came from and why. Set a consumer's `deleteDeadLetters` to `true` to delete undeliverable
messages instead. Every other error (Temporal unreachable, missing endpoint, etc.) is retried with
backoff until it works. The stream waits rather than drain into dead letters.

**When an Inbound Connector operation fails.** Once Temporal accepts an operation, it is durable. An
operation still ends unsuccessfully if the receiving service fails it, it is cancelled or
terminated, or it runs past the consumer's `operationTimeout`. To find these:

```bash
temporal nexus operation list --namespace connectors \
  --query 'ExecutionStatus IN ("Failed", "TimedOut", "Canceled", "Terminated")'
```

See [Troubleshooting](troubleshooting.md#when-an-inbound-connector-operation-fails) for how to replay them.

## Ordering

Kafka orders messages within a partition, never across partitions. The Inbound Connector doesn't
keep that order through Temporal. For each message, it starts its operation and moves on as soon
as Temporal accepts it; it commits then too. It never waits for an operation to complete, so the
next message's operation for a partition can run alongside, or before, the previous one. A failed
operation doesn't hold anything back: find it with `temporal nexus operation list` (see above).

Operations start in offset order, but the receiver gets only each message's value, not its
offset. A receiver that needs order needs the messages to carry it, such as a sequence number in
the value.

## The Outbound Connector

**An allowlist of topics.** An Outbound Connector writes to the topics in `KAFKA_TOPICS`, exact
names, no wildcards. Each `write` names its topic; one not on the list fails at once as a `BAD_REQUEST`
handler error, with nothing written, and the error never shows the list. Everyone who can
call the endpoint can write to every listed topic, so callers with different access get separate
Outbound Connectors, each with its own `KAFKA_TOPICS`, `NEXUS_TASK_QUEUE` and endpoint. Every
listed topic must exist at startup, and topics Kafka marks internal are refused. A listed topic
deleted later makes its writes fail as retryable, like any other outage, until the caller's timeout.

**One task queue.** The endpoint targets `NEXUS_TASK_QUEUE`, such as `nexus-connector-kafka`. It
has no default, so a missing setting can't silently share another Outbound Connector's queue.
One worker on it serves the Nexus service. There is no activity or workflow behind it. `nexushost`
owns the task queue, the Temporal connection, startup and the worker; the `kafka/outbound` package
supplies the Kafka settings, waiting for Kafka (`kafka.ConnectAtStartup`), the Nexus service it
registers, and closing the writer.

**`write(topic, message)`** writes one message to the topic, waits for Kafka to acknowledge it, and
returns its `partition` and `offset`. The message gets a `dedupe-id` header,
`kafka-write-<Nexus request ID>`. The caller's Temporal
server stores the request ID with the operation, so the header is the same on every attempt, and
consumers can drop the copies a retried write leaves.
[`test/nexuscaller/workflows.go`](../test/nexuscaller/workflows.go) shows a call with the calling
plugin (`WriterWorkflow`, [Calling with the plugin](calling-with-plugin.md)) and one through Nexus
directly (`DirectWriterWorkflow`, [Calling through Nexus](calling-nexus.md)).

**Each attempt runs within one Nexus request.** `write` is a synchronous Nexus operation: it writes
and replies within the request. The caller's Temporal server gives the request a deadline (10
seconds by default, dynamic config `component.nexusoperations.request.timeout`). The write stops
waiting for Kafka 1 second before it, so it can reply with the reason.

**Retries are the caller's server's.** A write Kafka refuses for good (`kafka.ErrRejected`, such
as a message too large, or `TOPIC_AUTHORIZATION_FAILED`) fails the operation at once with a
non-retryable `INTERNAL` handler error. A message that failed with an error a moment later can pass
(`UNKNOWN_SERVER_ERROR`, the idempotent producer's sequence and epoch errors) is sent again within
the attempt, at once and then halfway to its deadline; if it still fails, it is refused for good too.
Every handler error's cause is an `ApplicationError` with no error type of the connector's own and
one detail, a `WriteError` (the topic, and Kafka's error code if any), so callers branch on
Temporal's handler error types and read the details; no Go error is carried as a cause, which
Temporal would otherwise turn into errors typed with Go's internal type names. Any
other failure is a retryable `UNAVAILABLE` handler error, which the caller's
Temporal server retries with its own backoff (server-wide: 1 second, growing to at most 1 hour
between attempts; `component.nexusoperations.retryPolicy.*`) until the caller's Nexus operation's
`ScheduleToCloseTimeout`. Nothing else bounds the retries, so callers must give the call a timeout.
A caller whose retries never succeed gets a timeout error, not the Kafka error; see
[Troubleshooting](troubleshooting.md#a-write-times-out-with-no-kafka-error).

**The Outbound Connector only writes.** To consume a topic, run the Inbound Connector.

## Cost

Temporal Cloud bills by [Action](https://docs.temporal.io/evaluate/cloud/actions):

- **The Inbound Connector:** one standalone Nexus operation per message, plus whatever the
  receiving service starts for it. It costs nothing while the topic is idle.
- **The Outbound Connector:** each `write` is one Action, for its Nexus operation, and writes one
  message. There is no activity behind it.

So every message costs at least one Action each way. A busy topic costs in proportion to its
message rate.

## Possible future changes

- **Reading at a workflow's own pace.** The Outbound Connector once had a `read` operation: a
  workflow read a batch, then acknowledged it on its next read. It was removed because it can't
  guarantee a single consumer per consumer group (Kafka gives that only to live members, and the
  Outbound Connector committed from outside the group), or that a batch is ever acknowledged (that
  depends on the caller calling again). It could come back with a single owner per group, such as a
  Temporal workflow that serializes the group's reads, if there is demand. A read with no consumer
  group that commits nothing, like `kafka.ReadLast`, would also be safe, for ad-hoc reads.
- **Completion callbacks for the Inbound Connector.** Once the Go SDK supports them, the Inbound
  Connector could write replies to Kafka when an operation completes — but only replies, not
  messages that originate in the caller.
