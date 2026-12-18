<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/NexusConnectorsLogo2Dark.png">
  <img alt="Nexus Connectors" src="docs/images/NexusConnectorsLogo2.png">
</picture>
</p>

# Kafka Connector

> [!WARNING]
> This project is experimental and may change without notice.
>
> - It may never become a long-term supported Temporal product. It may change drastically, or stop
>   being maintained.
> - There is no extra charge for the connector itself. On Temporal Cloud, the Actions it uses are
>   billed at the standard rate.

A Nexus connector lets a Temporal workflow work with a system outside Temporal without writing that
integration itself. It runs as a Temporal worker and offers its operations through a
[Nexus](https://docs.temporal.io/nexus) endpoint, so it is written once and called from any language
Temporal supports. The connector holds the credentials, and you decide which namespaces may call
which endpoint.

The Kafka connector ships as two programs, which can run side by side on the same topics:

- **The Inbound Connector** reads messages from Kafka topics and starts one Nexus operation per
  message on a service you implement. Your receiver gets each message's value as a string
  (`{"value": "..."}`), or as bytes if you choose, so it needs to know nothing about Kafka.
- **The Outbound Connector** serves a Nexus operation, `write`, that writes one message to a Kafka
  topic it allows.

```
 namespace: connectors                       namespace: kafka-test
┌──────────────────────────────┐  Nexus     ┌─────────────────────────────────┐
│ Inbound Connector:           │──────────▶ │ your receiver:                  │
│  consumer group member,      │  endpoint  │  KafkaMessageReceiver.receive,  │
│  one operation per message   │            │  input: the message's value     │
└──────────────────────────────┘            └─────────────────────────────────┘

 namespace: kafka-test                       namespace: connectors
┌──────────────────────────────┐  Nexus     ┌─────────────────────────────────┐
│ your workflow:               │──────────▶ │ Outbound Connector:             │
│  write(topic, message)       │  endpoint  │  KafkaService.write →           │
│                              │ ◀───────── │  writes to Kafka                │
└──────────────────────────────┘            └─────────────────────────────────┘
```

The namespaces are the demo's: each label names the namespace the box below it runs in.

## When to use it

**Use the Inbound Connector** when workflows need every message from a Kafka topic. You could write
your own consumer, but then you manage consumer group membership, offsets, commits and restarts. The
Inbound Connector does all of that, sends a message no retry could deliver (too large, or, unless
it delivers bytes, not valid UTF-8) to a dead-letter topic, retries everything else until it is delivered ([how](docs/how-it-works.md#the-inbound-connector)),
and scales by running more copies, up to one per partition.

**Use the Outbound Connector** when workflows write to Kafka. For a single workflow, an activity
that writes to Kafka is often enough. Behind a Nexus endpoint, the Outbound Connector adds what an
activity in your own worker can't: other teams, namespaces and languages write through the same
Outbound Connector, the Kafka login lives only on it, and access is granted per endpoint. Failed
writes are retried for you, and each message carries a `dedupe-id` header, the same on every retry,
so consumers can drop duplicates.

**Your data can be encrypted whenever it leaves your workers.** Both programs can use your payload
codec, so what they send to Temporal is encrypted. See [Encryption](docs/encryption.md).

What to know before you start:

- **Delivery is at least once.** Make your receiver idempotent: base its workflow ID on the Nexus
  request ID, as [the example receiver](test/inboundreceiver/main.go) does.
- **Messages can be processed out of order.** The Inbound Connector doesn't wait for one message's
  operation to finish before starting the next. If order matters, put it in the message, such as a
  sequence number.
- **Never share the Inbound Connector's consumer group** with any other Kafka consumer.
- **Every message costs at least one Temporal Action**, in either direction.
- **Authentication:** TLS, a username and password (SCRAM or PLAIN), and client certificates (mTLS)
  are supported. AWS IAM, OAuth and Kerberos are not yet supported.
- **Topics are named one by one** (no wildcards).
- **Message values are text by default.** `write` takes `value`, text, and writes its UTF-8 bytes,
  or `valueBytes` for any bytes. The receiver gets `value`, text, and a value read that isn't
  UTF-8 goes to the dead-letter topic, unless the consumer sets `byteValues`, when it gets
  `valueBytes` instead.

## Documentation

**How it works**

- [How it works](docs/how-it-works.md): guarantees and limits, the design and the code.

**Setup**

There are a lot of options, because the connector is meant to be flexible enough for many Kafka
setups. Most of them can stay at their defaults: you need a handful of settings to get started.

- [Setup](docs/setup.md): create the endpoints, set the environment variables and run each program.
- There is a setup page that tests your configuration and makes sure everything is set up right:
  run `make configui` and open <http://localhost:8090>. To try it out against a local Kafka, see
  [Testing: try the setup page](docs/testing.md#try-the-setup-page).
- At startup, each program checks all its settings, and won't start if anything is wrong; it tells
  you what to fix.

**How to call it**

- Write to Kafka (Outbound Connector):
  - [From Go, with the calling plugin](docs/calling-with-plugin.md): one line in your workflow.
  - [From any language, through Nexus](docs/calling-nexus.md): Go, Python, TypeScript, Java, .NET.
- Receive messages from Kafka (Inbound Connector): [implement the
  receiver](docs/setup.md#1-implement-the-receiver).

**Usage and encryption**

- [Typed clients](clients/README.md): generated callers for Go, Python, TypeScript, Java and C#.
- [Encryption](docs/encryption.md): encrypting every payload with your codec.
- [Troubleshooting](docs/troubleshooting.md): common problems and how to fix them.

**Testing**

- [Testing](docs/testing.md): a demo with a local Temporal and Kafka. A good place to get sample
  code: a working receiver and a working caller.

**For maintainers**

- [Releasing](RELEASING.md): how to release a new version.

AI agents: see [AGENTS.md](AGENTS.md).

## License

MIT License, please see [LICENSE](LICENSE) for details.
