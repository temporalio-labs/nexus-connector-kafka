# How it works

For maintainers. The Kafka connector ships as two programs: the Inbound Connector and the Outbound
Connector. [AGENTS.md](../AGENTS.md) has a file-by-file walkthrough of the code.

## Folders

| Folder | What is in it |
|---|---|
| `kafka/` | Kafka code both programs share: connecting, reading one message at a time, writing, dead letters. No Temporal code. |
| `inbound/` | The Inbound Connector. |
| `kafka/outbound/` | The Outbound Connector, as a `connector.Connector` that `nexushost` runs. `kafkacaller` is its calling plugin for Go workers. |
| `outbound/` | The Outbound Connector's command: `main` only calls `nexushost.Main(outbound.Connector{})`. |
| `setup/` | Every environment variable and consumer field each program reads, with its help, default and check. |
| `configui/` | The setup page (`make configui`), and `gendocs`, which writes `docs/setup.md`'s tables (`make docs`). |
| `generated/kafkaapi/` | Go types generated from the contract. |
| `version/` | `Version`, the release version (see [Releasing](../RELEASING.md)). |
| `test/` | A receiver, a caller, end-to-end test setup, and a local Kafka. |
| `nexus-connector-shared/` | Code shared by every Go connector repo; see its [README](../nexus-connector-shared/README.md). |

## The contract

[`kafka.nexusrpc.yaml`](../kafka.nexusrpc.yaml) defines two Nexus services:

- **`KafkaService`**, served by the Outbound Connector: `write`, whose input is `topic` and `value`
  and whose output is empty.
- **`KafkaMessageReceiver`**, which the Inbound Connector calls: `receive`, whose input is
  `ReceiveInput`, `{value}`, the message's value as a string. Users implement it.

To change it, edit the file, run `make generate`, and commit `generated/kafkaapi`. CI fails if the
generated code is out of date. A change to the contract changes the wire format: callers and
receivers must regenerate (see [Typed clients](clients.md)).

## The Inbound Connector

Each topic is a **consumer** with its own Kafka client, consumer group and log lines (`topic=`). A
consumer is a live member of its group: Kafka splits the topic's partitions among the group's
members, so running more Inbound Connectors spreads the load, up to one per partition.

**One message at a time.** Each consumer waits for a message, starts its standalone Nexus operation,
commits once Temporal accepts it, then reads the next. It doesn't wait for the operation to finish,
and it never receives results. A message that can't be delivered yet, such as while Temporal is
unreachable, holds up that consumer in that process; other consumers carry on.

**At least once, never two operations.** A message read again (after a restart, rebalance or failed
commit) gets the same operation ID, `kafka-<source>-<partition>-<offset>-<timestamp>`, where
`<source>` hashes the cluster, topic and group. The start uses `USE_EXISTING` and
`REJECT_DUPLICATE`, so a message read again attaches to its operation or counts as delivered, even
if that operation failed. A failed operation is handled in Temporal, never run again by the Inbound
Connector.

**Ordering.** Operations start in offset order, but the Inbound Connector doesn't wait for one to
complete before starting the next, so they can finish in any order. The receiver gets no offsets, so
messages that need order must carry it.

**The dead-letter topic.** Only messages no retry could deliver go there: a value that isn't valid
UTF-8, or one too large for an operation's input (checked before sending, at 4 MiB once encoded, and
by the server's refusal). Every other error is retried forever, so an outage pauses the stream rather
than draining it into dead letters. If Kafka refuses a dead letter for good, such as one over the
dead-letter topic's size limit, the Inbound Connector writes one without the message's value, with
headers saying where the message is, and logs an ERROR.

**A consumer whose reading fails** (a deleted topic, a failed authorization) leaves its group, waits
(5 seconds, doubling, at most 5 minutes) and joins again; the others keep running. The process exits
only for a problem found at startup.

### Where reading starts

A group with committed offsets continues after them. For a partition with no committed offset, or
one whose committed offset is no longer in the partition (retention removed it, or the topic was
created again), the consumer's `startFrom` decides: `oldest`, the default, or `newest`. `newest`
applies only on the group's first start; a partition added to the topic later starts at its oldest
message, so nothing written to it is skipped. The Inbound Connector commits the start it chose
before reading, so a restart before the first commit starts at the same place.

## The Outbound Connector

**An allowlist of topics.** `write` refuses a topic not in `KAFKA_TOPICS` as `BAD_REQUEST`, without
naming the allowed topics. Callers with different access get separate Outbound Connectors.

**A synchronous Nexus operation.** There is no activity or workflow: one worker on
`NEXUS_TASK_QUEUE` serves the Nexus service, and each attempt writes once within one Nexus request.
The caller's Temporal server gives the request a deadline (10 seconds by default); the write stops
waiting for Kafka 1 second before it, so it can reply with the reason. `nexushost` owns the task
queue, the Temporal connection, startup and the worker.

**The message.** It has no key and one header, `dedupe-id: kafka-write-<Nexus request ID>`. The
request ID is the same on every attempt, so consumers can drop duplicates. Writes go to the
topic's partitions in turn.

**Retries are the caller's server's.** Within an attempt, the Kafka client retries Kafka's retryable
errors for about a second, then returns Kafka's error. A write Kafka refuses for good (such as
`MESSAGE_TOO_LARGE`) is a non-retryable `INTERNAL` handler error. Anything else is a retryable
`UNAVAILABLE` one, which the caller's server retries until the caller's timeout. Every error's cause
is an `ApplicationError` with a `WriteError` detail (the topic and Kafka's error code), and no Go
error is carried as a cause.

**At least once.** If Kafka takes a message but acknowledges it after the deadline, the caller's
server retries and the message is written again, with the same `dedupe-id`.

## Cost

Temporal Cloud bills by [Action](https://docs.temporal.io/evaluate/cloud/actions). The Inbound
Connector starts one Nexus operation per message, plus whatever the receiver runs, and costs nothing
while the topic is idle. Each `write` is one Nexus operation.

## Possible future changes

- **Reading at a workflow's own pace.** The Outbound Connector once had a `read` operation. It was
  removed because it couldn't guarantee a single consumer per group, or that a batch was ever
  acknowledged. It could come back with a single owner per group, such as a workflow that serializes
  the group's reads.
- **Completion callbacks for the Inbound Connector.** Once the Go SDK supports them, the Inbound
  Connector could write replies to Kafka when an operation completes.
