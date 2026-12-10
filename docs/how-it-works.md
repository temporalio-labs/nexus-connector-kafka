# How it works

The Kafka connector ships as two programs: the Inbound Connector and the Outbound Connector (see
[the diagram](../README.md#kafka-connector)). [AGENTS.md](../AGENTS.md) has a file-by-file
walkthrough of the code.

## Guarantees and limits

- **Auth**: the Kafka login lives only on the connector, in its environment; see
  [Connecting to Kafka](setup.md#connecting-to-kafka).
- **Encryption**: payloads to Temporal can be encrypted with your codec; Kafka messages aren't. See
  [Encryption](encryption.md).
- **Delivery**: at least once both ways: inbound, never two operations for one message; outbound, a
  retried write can be written twice, with the same `dedupe-id`. See [The Inbound
  Connector](#the-inbound-connector) and [The Outbound Connector](#the-outbound-connector).
- **Ordering**: none; operations and writes can finish in any order. See
  [The Inbound Connector](#the-inbound-connector).
- **Size limits**: an inbound message's operation input up to just under 2 MiB once encoded
  (Temporal's 2 MiB payload limit less a margin for the receiver; base64, with `byteValues`,
  adds a third), or the server's limit if lower, else it is dead-lettered; a write up to the
  topic's `max.message.bytes`. See
  [The Inbound Connector](#the-inbound-connector).

## The contract

[`clients/kafka.nexusrpc.yaml`](../clients/kafka.nexusrpc.yaml) defines `KafkaService.write`, which the
Outbound Connector serves, and `KafkaMessageReceiver.receive`, which you implement for the Inbound
Connector; [`clients/`](../clients/README.md) has the clients generated from it. A change to it changes the wire format, so callers and
receivers must regenerate.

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

**Text or bytes.** The receiver gets each value as text in `value`, or, with the consumer's
`byteValues`, as bytes in `valueBytes`, so any value can be delivered.

**The dead-letter topic.** Only messages no retry could deliver go there: without `byteValues`, a
value that isn't valid UTF-8, or one too large for an operation's input (checked before sending,
at just under 2 MiB once encoded, and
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
waiting for Kafka 1 second before it, so it can reply with the reason.

**The message.** Its value is `value`'s UTF-8 bytes, or `valueBytes`'s bytes; the input sets
exactly one, or the write is a `BAD_REQUEST`. It has no key and one header, `dedupe-id: kafka-write-<Nexus request ID>`. The
request ID is the same on every attempt, so consumers can drop duplicates. Writes go to the
topic's partitions in turn.

**Retries are the caller's server's.** Within an attempt, the Kafka client retries Kafka's retryable
errors for about a second, then returns Kafka's error. A write Kafka refuses for good (such as
`MESSAGE_TOO_LARGE`) is a non-retryable `INTERNAL` handler error. Anything else is a retryable
`UNAVAILABLE` one, which the caller's server retries until the caller's timeout. See
[Errors](calling-nexus.md#errors).

**At least once.** If Kafka takes a message but acknowledges it after the deadline, the caller's
server retries and the message is written again, with the same `dedupe-id`.

## Cost

Temporal Cloud bills by [Action](https://docs.temporal.io/evaluate/cloud/actions). The Inbound
Connector starts one Nexus operation per message, plus whatever the receiver runs, and costs nothing
while the topic is idle. Each `write` is one Nexus operation.

## Possible future changes

- **Reading at a workflow's own pace**, with a single owner per consumer group, such as a workflow
  that serializes the group's reads.
- **Completion callbacks for the Inbound Connector.** Once the Go SDK supports them, the Inbound
  Connector could write replies to Kafka when an operation completes.
