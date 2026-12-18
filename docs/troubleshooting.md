# Troubleshooting

## Logs

Both programs log to stderr. Set `LOG_LEVEL` (`info` by default; `debug` for more) and `LOG_FORMAT`
(`text` or `json`); see [Environment variables](setup.md#environment-variables).

## The program won't start

It lists every problem with its settings or its Temporal connection at once, and exits:

```
The Outbound Connector can't start:
Invalid Outbound Connector configuration:
  - set KAFKA_TOPICS: the topics callers may write to, comma-separated
Failed to connect to Temporal:
  - failed reaching server: ... connection refused
```

Fix what it names. To find problems before starting, use the [setup page](setup.md#test-your-settings).

## The program waits for Kafka

Nothing starts until Kafka has every topic the program uses. Until then it logs, every 5 seconds:

```
WARN  Can't reach Kafka or see these topics yet; retrying  topics=orders,dead-letters error=...
```

Fix the cause and it carries on by itself:

| The error says | Fix |
|---|---|
| `connection refused` or a dial error | Check `KAFKA_BROKERS`. |
| `SASL_AUTHENTICATION_FAILED` | Check `KAFKA_USERNAME`, `KAFKA_PASSWORD` and `KAFKA_SASL_MECHANISM`. |
| `is SASL missing?` | Kafka needs a login: set `KAFKA_USERNAME` and `KAFKA_PASSWORD`. |
| `is TLS missing?`, `plaintext connection speaking to a tls endpoint`, or `EOF` | Set `KAFKA_TLS=true`. |
| `i/o timeout` with TLS on | Use the broker's TLS port, or unset `KAFKA_TLS`. |
| `certificate signed by unknown authority` | Set `KAFKA_TLS_SERVER_CA_CERT_PATH` to your CA's certificate. |
| `certificate required` or `bad certificate` | Kafka needs a client certificate: set `KAFKA_TLS_CLIENT_CERT_PATH` and `KAFKA_TLS_CLIENT_KEY_PATH`. |
| `UNKNOWN_TOPIC_OR_PARTITION` | A topic in `topics=` doesn't exist: create it. |

See [Connecting to Kafka](setup.md#connecting-to-kafka).

## A write fails or times out

See [Errors](calling-nexus.md#errors). A write that keeps failing for a retryable reason is retried
until the caller's timeout, so the caller sees a timeout error rather than Kafka's. To find why, run
`temporal workflow describe` on the caller's workflow: its pending Nexus operation shows the last
attempt's failure. The Outbound Connector's log also has the Kafka errors.

If writes to every topic stall while one topic is failing, fix that topic: repeated failures can make
the caller's Temporal server pause all writes to the endpoint for a while.

## A stream stops moving

Read the Inbound Connector's log; each consumer's lines carry `topic=`. Every
`INBOUND_STATUS_INTERVAL` without a delivery, each consumer logs one of:

- **`Waiting for messages`** with partitions: the topic is quiet. With `no partitions`, other
  Inbound Connectors in the group have them all.
- **`Still delivering a message: waiting for its operation to start`**: it can't reach Temporal, or
  the endpoint doesn't exist. The `The operation didn't start; retrying` lines say why. These are
  retried forever, never dead-lettered, so an outage pauses the stream instead of draining it.
- **`Still delivering a message: waiting for the dead-letter topic to take it`**: see
  [Messages are in the dead-letter topic](#messages-are-in-the-dead-letter-topic).

**`Reading the topic failed, so this consumer left its consumer group`** (ERROR): a deleted topic
or a failed authorization, for example. It rejoins by itself once the cause is fixed.

## A receiver's operation failed

The Inbound Connector commits a message once Temporal accepts its operation, and never starts it
again, even if it fails: the failure is handled in Temporal. Find failed operations with:

```bash
temporal nexus operation list --namespace connectors \
  --query 'ExecutionStatus IN ("Failed", "TimedOut", "Canceled", "Terminated")'
```

- **An activity in the receiver's workflow keeps failing**: fix and deploy the receiver's worker. The
  next retry runs the new code.
- **The receiver's workflow failed**: fix and deploy the worker, then reset the workflow, in the
  Temporal UI (**Reset** at the first workflow task) or for many at once:

  ```bash
  temporal workflow reset --namespace <receiver namespace> \
    --query 'ExecutionStatus = "Failed" AND WorkflowType = "<type>"' \
    --type FirstWorkflowTask --reason "fixed the receiver"
  ```

  The reset runs the work again, so the receiver must be idempotent.

## Messages are in the dead-letter topic

Only messages that can't be sent go there: a value that isn't valid UTF-8 text (such as Avro or
Protobuf bytes), or one too large for an operation. The `dead-letter-reason` header says which. To
deliver binary values, set the consumer's `byteValues` to `true`: the receiver then gets every
value as bytes, in `valueBytes`. Failures inside your receiver
never go there: see [A receiver's operation failed](#a-receivers-operation-failed).

If a dead letter is over the dead-letter topic's `max.message.bytes`, it is written without the
message's value; its headers say where to read the message. If Kafka refuses even that (such as
for permissions), the consumer waits: fix the dead-letter topic and restart, or set
`deleteDeadLetters`.

## The Inbound Connector falls behind

Each consumer starts one operation at a time, roughly one per round trip to Temporal. Run
more Inbound Connectors with the same consumers, up to one per partition.

## Another consumer misses messages, or old messages are read again

- **Never share the Inbound Connector's consumer group** with any other Kafka consumer: they split
  the messages between them. Give anything else its own group.
- **Kafka forgets an idle group's offsets** after `offsets.retention.minutes` (7 days by default). A
  group whose Inbound Connectors all stop for longer starts again where `startFrom` says.
- **After a crash or a rebalance**, messages from the last few seconds are read again: commits go
  to Kafka every few seconds. They start no new operations.

## Shutdown is slow

Leaving the consumer group during a rebalance can take as long as Kafka's session timeout. Give the
process a shutdown grace period of about 60 seconds (such as Kubernetes
`terminationGracePeriodSeconds`). Being killed sooner is safe, only slower to hand over.

## Encryption

See [Encryption](encryption.md) for the setup.

- **The program waits at startup, logging `Can't use the payload codec yet`**: the codec server
  isn't reachable, or refused the request (`Unauthorized`: check `TEMPORAL_CODEC_AUTH`). Fix it and
  the program carries on.
- **Payloads reach Temporal unencrypted**: the startup report's `payload codec` line says what is
  used. If it logged `The payload codec returned a test payload unchanged`, `TEMPORAL_CODEC_ENDPOINT`
  points at a server that doesn't encode; the program runs anyway. To check what Temporal stores,
  run `temporal workflow show --output json` on a receiver's workflow: each payload's `encoding`
  should be `binary/encrypted` (base64 in the output).
- **A worker can't decode `binary/encrypted` payloads**: it has no codec, or a different one or
  different keys. Every worker that reads these payloads needs the same codec and keys. For the
  Temporal UI, set the codec server in its settings (`--ui-codec-endpoint` on a dev server).
- **The codec fails while running**: each call to the codec server is retried for a few seconds,
  then:
  - The Inbound Connector doesn't send the message. It logs `The operation didn't start; retrying`
    naming the codec server, and the consumer waits on that message until the codec works. Nothing
    is dead-lettered or started twice.
  - The Outbound Connector fails the write with a retryable error, which the caller's server retries
    until the caller's timeout. If the codec fails after the message was written, the retry writes
    it again, with the same `dedupe-id`.
