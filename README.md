![Nexus Connectors](docs/images/NexusConnectors.webp)

# Kafka Connector

## What are Nexus Connectors?

A Nexus connector lets a Temporal workflow work with a system outside Temporal, such as a message
broker, a payment provider, a chat platform, or an HTTP API, without writing that integration
itself. Each connector runs as a Temporal worker and offers its operations through a
[Nexus](https://docs.temporal.io/nexus) endpoint. Some operations map directly to one call on the
outside system; others wrap several calls into one durable step, such as creating, finalizing, and
sending an invoice. Because callers reach the connector through Nexus, it is written once and
called from any language Temporal supports, with [typed clients](docs/clients.md) generated from
the connector's contract.

Connectors lower the cost of adopting Temporal. Teams arriving from platforms that ship
hundreds of prebuilt connectors can reach the systems they already depend on without building
each integration by hand, and a service moving into Temporal can keep talking to the services
around it over the Kafka topics or HTTP calls they already use. Running a connector behind a Nexus
endpoint also keeps credentials in one place: the connector holds the keys, and you decide which
namespaces may call which endpoint, such as a write endpoint for one team and not another,
following the principle of least privilege.

## What is the Kafka Connector?

**Durable Kafka integration for Temporal workflows.** The Kafka connector bridges Kafka topics and
Temporal. It ships as two programs, which share their Kafka code and can run side by side on the
same topics:

- **The Inbound Connector** reads messages from one or more Kafka topics and sends each topic's to a
  Nexus endpoint you implement: it brings messages **in** to Temporal from Kafka. Your operation
  receives only each message's value, as a string (`{"value": "..."}`), so it needs to know nothing
  about Kafka.
- **The Outbound Connector** runs as a Nexus operation that writes messages to the Kafka topics it
  allows: it sends messages **out** of Temporal to Kafka.

```
 Inbound Connector                           namespace: kafka-test
┌──────────────────────────────┐  Nexus     ┌─────────────────────────────────┐
│ consumer group member        │──────────▶ │ KafkaMessageReceiver.receive    │
│  one operation per message   │  endpoint  │  (your service; one call per    │
└──────────────────────────────┘            │   message, input: its value as  │
                                            │   a string, {value})            │
                                            └─────────────────────────────────┘

 namespace: kafka-test                       namespace: connectors
┌──────────────────────────────┐  Nexus     ┌─────────────────────────────────┐
│ your workflow                │──────────▶ │ Outbound Connector:             │
│  write(topic, message)       │  endpoint  │  KafkaService.write →           │
│                              │ ◀───────── │  writes to Kafka                │
└──────────────────────────────┘            └─────────────────────────────────┘
```

## The problem it solves

Every team that connects Kafka to Temporal tends to build the same things:

- **A polling and delivery loop.** Kafka splits a topic's partitions across a consumer group's
  members. The Inbound Connector handles assignment, rebalancing, commits, and at-least-once
  delivery into Temporal, so each message reaches a Nexus operation without you writing any of
  that.
- **At-least-once delivery guarantees.** Each message gets its own operation, and is committed
  only after Temporal accepts it. If the Inbound Connector restarts before committing, a message
  read again reuses its operation ID (built from its partition and offset), so its operation is
  never started twice, even if it failed: a failure is handled in Temporal.
- **Dead-letter handling.** Messages that can't be delivered (a value that isn't valid UTF-8 text,
  or one too large for an operation's input) go to a dead-letter topic instead of stalling the
  stream indefinitely.
- **Writing with retries.** One `write` writes one message, given only its topic and value.
  It fails at once, not retried, if Kafka refused the message for good (such as one over the
  broker's size limit: fix it first) or the topic isn't allowed, with Kafka's error code in the
  error's details. Any other failure, such as Kafka
  unreachable, is retried for you until your call times out. Delivery is at least once: a write whose reply is lost (the Outbound Connector crashing after
  Kafka accepted it, or Kafka taking too long to confirm it) is retried, and its message is
  written again. Consumers that can't tolerate a duplicate drop them by `dedupe-id`.
- **Identifying retried writes.** The Outbound Connector adds a `dedupe-id` header to each written
  message, the same on every retry, so consumers can drop a message a retried write sent twice.
  Kafka doesn't drop them itself: a consumer that can't tolerate a duplicate dedupes on this
  header.
- **Keeping credentials in one place.** The Outbound Connector holds the Kafka login. Callers
  reach the topics it allows (`KAFKA_TOPICS`) through a Nexus endpoint without needing Kafka access
  themselves.

## When to use it

Use it when:

- Workflows need to receive every message from a Kafka topic without writing a polling loop.
- Workflows write to Kafka and want retries, retry-safe `dedupe-id` headers, and credential isolation handled for
  them.
- Multiple namespaces or languages write to the same topic through one Outbound Connector that
  holds the Kafka login.
- You want to control who can write by granting access to a Nexus endpoint rather than
  distributing credentials.

It is not a fit when:

- Your Kafka logs in with AWS IAM, OAuth, or Kerberos (not currently supported). TLS, a username
  and password, and client certificates (mTLS) are supported; see [Connecting to
  Kafka](docs/setup.md#connecting-to-kafka).
- You need exactly-once delivery; the Inbound Connector delivers at least once.
- You need topic wildcards or patterns: both programs take exact topic names.

## Message order

**Messages can be processed out of order.** The Inbound Connector starts each message's operation
without waiting for the one before to complete, so your receiver can use every worker it has.
Operations start in offset order, but two messages from the same partition can run at the same time
and finish in either order, and a failed operation doesn't hold back the ones after it. Your
receiver gets only each message's value, not its offset, so if it needs order, the messages must
carry it themselves, such as a sequence number in the value.

**A message is never delivered to two operations.** If the Inbound Connector stops
after starting a message's operation but before committing, the message is read again, gets the
same operation ID, and doesn't start a second operation. Still make the receiver idempotent, as a
receiver should be: process each message in a workflow whose ID is derived from the Nexus request
ID (the same on every attempt to start one operation), so a retried start finds the workflow
already running instead of starting another.

See [How it works: ordering](docs/how-it-works.md#ordering).

## FAQ

**Why do I need this? I can write an Activity that reads from or writes to Kafka myself.**
You can, and for a single write that is often enough. To consume a topic, you also need to manage
consumer group membership and offsets, commit them correctly, and restart cleanly after a failure.
The Inbound Connector does all of that. Running the Outbound Connector behind a Nexus endpoint adds
what an activity in your own worker can't: other teams, namespaces, and languages call the same
Outbound Connector, the Kafka login lives only on it, and access is granted per endpoint.
The trade-off is a Nexus call in front of each operation.

**Can I generate strongly typed clients for this Outbound Connector?**
Yes. The Outbound Connector's operations are defined in `kafka.nexusrpc.yaml`, and a tool called
nexgen generates typed input and output classes in Go, Python, TypeScript, and Java. See
[Typed clients](docs/clients.md).

**How do I connect it to my Kafka's login and TLS?**
Set `KAFKA_TLS=true` if your Kafka needs encrypted connections, and either `KAFKA_USERNAME` and
`KAFKA_PASSWORD` (with `KAFKA_SASL_MECHANISM` if it isn't SCRAM-SHA-256) or a client certificate,
on the Outbound Connector or Inbound Connector process. [Connecting to
Kafka](docs/setup.md#connecting-to-kafka) explains which to use, with a Confluent Cloud example. See [Environment variables](docs/setup.md#environment-variables)
for every variable, and [the setup page](docs/setup.md#work-out-your-settings-in-a-browser) to try
your settings before running either program.

**Is delivery at-least-once or exactly-once?**
At-least-once. The Inbound Connector commits a message only after Temporal accepts its operation. If
it restarts before committing, the message is read again, but its operation ID comes from its
partition and offset, so it never starts a second operation. The
Outbound Connector's `write` adds a `dedupe-id` header that is stable across retries; use it to
deduplicate on the consumer side.

**How fast does the Inbound Connector go, and what does it cost?**
Each message is its own Nexus operation, so each costs one operation (and whatever your receiver
runs). Each consumer reads one message at a time, so an Inbound Connector starts roughly one operation
per round trip to Temporal per consumer. To go faster, run more Inbound Connectors in the consumer's
consumer group, up to one per partition. See [How it works: cost](docs/how-it-works.md#cost).

**Can my data reach Temporal only encrypted?**
Yes. Set `TEMPORAL_CODEC_ENDPOINT` to your payload codec server on both programs, or build them
with your codec, and every payload they send is encrypted before it leaves the process. Your own
workers use the same codec. Messages in Kafka are not changed. See [Encryption](docs/encryption.md).

**Where does reading start — from the beginning of the topic or from now?**
From the consumer's `startFrom`: `oldest` (the default) starts at the oldest message still in the topic;
`newest` reads only messages written after the Inbound Connector starts. This applies only when the
Inbound Connector's consumer group has no committed offsets yet. See
[How it works: where reading starts](docs/how-it-works.md#where-reading-starts).

**What is the difference between the Inbound Connector and the Outbound Connector?**
The Inbound Connector pushes every message into Temporal as it arrives: it is a live member of a
consumer group, delivers continuously, scales across partitions, and costs nothing while the topic is idle.
The Outbound Connector lets workflows write messages through `write`, one per call. Both can run on the same
topic at the same time.
See [How it works](docs/how-it-works.md) for more detail.

## Documentation

- [Setup](docs/setup.md): prerequisites, creating endpoints, running the programs, and every
  environment variable. To work out and test the environment variables in a form, run
  `make configui` and open <http://localhost:8090>: its **Test** checks every variable as the
  program does at startup, connects to Temporal and checks the namespace and the Nexus endpoint,
  and reads each topic's last message through the programs' own Kafka code (see
  [Work out your settings in a browser](docs/setup.md#work-out-your-settings-in-a-browser)).
- [Testing](docs/testing.md): demo walkthrough with a local dev server and Docker Kafka, and unit
  and end-to-end tests.
- [Calling with the plugin](docs/calling-with-plugin.md): writing to Kafka from Go workflows in
  one line, with the calling plugin (`kafkacaller`) on your worker. The plugin doesn't touch
  codecs: with encryption, your workers use the same codec as the Outbound Connector.
- [Calling through Nexus](docs/calling-nexus.md): calling `write` with your SDK's Nexus client, in
  Go without the plugin, or in Java, Python, TypeScript (typed callers generated by nexgen) or .NET
  (written by hand).
- [Typed clients](docs/clients.md): the contract, and generating clients for Go, Python,
  TypeScript, and Java.
- [How it works](docs/how-it-works.md): folders, the contract, reading one message at a time, the Inbound
  Connector and the Outbound Connector in depth, cost, and possible future changes.
- [Encryption](docs/encryption.md): encrypting every payload so data reaches Temporal only
  encrypted, with your codec server or a codec compiled in, and trying it in the demo.
- [Troubleshooting](docs/troubleshooting.md): startup diagnostics, error types, consumer group
  rules, and known limitations.
- [Releasing](RELEASING.md): how to release a new version.

AI agents: see [AGENTS.md](AGENTS.md) for how to set up and run the Kafka connector, and how the code
works.

## License

MIT License, please see [LICENSE](LICENSE) for details.
