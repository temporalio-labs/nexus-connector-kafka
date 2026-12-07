# Troubleshooting

## Reading startup logs

Both programs log a configuration report at startup: every setting, defaults marked, the password
shown only as set or not set, and what the program will do. Read it back to confirm the setup.

Then the program waits for Kafka and every topic it uses: the Outbound Connector's `KAFKA_TOPICS`,
and every consumer's topic and dead-letter topic for the Inbound Connector. Nothing starts until Kafka
has them all. It logs a warning every 5 seconds, naming the topics it can't see yet:

```
WARN  Can't reach Kafka or see these topics yet; retrying  topics=orders,dead-letters error=...
```

Common reasons:

| Reason | Cause | Fix |
|---|---|---|
| `connection refused` or dial error | Brokers wrong or unreachable. | Check `KAFKA_BROKERS`. |
| `SASL_AUTHENTICATION_FAILED` | Username or password wrong, or the wrong `KAFKA_SASL_MECHANISM`. | Check `KAFKA_USERNAME`, `KAFKA_PASSWORD` and `KAFKA_SASL_MECHANISM`. |
| `UNSUPPORTED_SASL_MECHANISM` | Kafka doesn't accept that login method. | Set `KAFKA_SASL_MECHANISM` to one it accepts. |
| `is TLS missing?`, `plaintext connection speaking to a tls endpoint`, or `EOF` | Kafka needs TLS and the program isn't using it. | Set `KAFKA_TLS=true`. |
| `i/o timeout` with TLS on | The broker's port doesn't use TLS. | Unset `KAFKA_TLS`, or use the broker's TLS port. |
| `certificate is not trusted` or `certificate signed by unknown authority` | The brokers' certificate isn't from a CA the program trusts. | Set `KAFKA_TLS_SERVER_CA_CERT_PATH` to the CA's certificate. |
| `certificate required` or `bad certificate` | Kafka needs a client certificate (mTLS), or refused the one given. | Set or check `KAFKA_TLS_CLIENT_CERT_PATH` and `KAFKA_TLS_CLIENT_KEY_PATH`. |
| `UNKNOWN_TOPIC_OR_PARTITION` | A topic named in `topics=` doesn't exist. | Create it, or check `KAFKA_TOPICS` or the consumers. |

A topic Kafka marks internal (such as `__consumer_offsets`) stops the program at once, with
`is a topic Kafka keeps for itself (internal)`: remove it from `KAFKA_TOPICS` or the consumers. Topics
whose names merely start with `_` are fine.

Once Kafka has every topic, it logs `Connected to Kafka brokers=... topics=... cluster=...`.

Before waiting for Kafka, both programs verify their configuration and connect to Temporal.
If anything fails, the program reports every problem in one message rather than stopping at the
first:

```
The Outbound Connector can't start:
Invalid Outbound Connector configuration:
  - set KAFKA_TOPICS: the topics callers may write to, comma-separated
Failed to connect to Temporal:
  - failed reaching server: ... connection refused
```

To find these problems before starting either program, use the
[setup page](setup.md#work-out-your-settings-in-a-browser) (`make configui`): its **Test** makes
the same checks, and connects to Kafka and reads each topic's last message.

The Inbound Connector's consumers are checked the same way, every problem at once, each naming its
consumer, such as `consumers[1] (customers): set endpoint: the Nexus endpoint to deliver to`. Invalid JSON
names the line and column.

## After startup: reading the log

Once running, the log shows what the Kafka client and the consumer group are doing, so a stream
that stops moving says why:

- `Kafka client: ...` lines (`component=kafka-client`) come from the Kafka client library itself,
  at `KAFKA_CLIENT_LOG_LEVEL` (`warn` by default): brokers it can't reach, failed logins, consumer
  group errors. During a Kafka outage these repeat until Kafka is back. Set
  `KAFKA_CLIENT_LOG_LEVEL=debug` to see every request when chasing a problem.
- `The consumer group gave this Inbound Connector partitions` and `... took partitions` (INFO)
  show each rebalance. `This Inbound Connector lost partitions` (WARN) means its group session
  ended, such as when Kafka was unreachable; it rejoins by itself, and the next `gave ...
  partitions` line shows it has.
- Each consumer's lines from the Inbound Connector carry `topic=`, so one consumer can be told from
  another.
- `Waiting for messages` (INFO), for each consumer, every `INBOUND_STATUS_INTERVAL` (5 minutes by default) with
  nothing delivered, lists the partitions it has and when it last delivered. Partitions and no
  errors means the topic is quiet. `no partitions` means the group gave it none: other Inbound
  Connectors in the group have them all, or the group hasn't finished joining; look for the group's
  lines above it.

## Errors from `write`

Every error `write` returns is a Nexus handler error, typed with Temporal's own handler error
types. Its cause is an `ApplicationError` with no error type of the connector's own, and always
one detail, a `WriteError`: the topic the write named and Kafka's error code (`kafkaError`, empty
when the failure didn't come from Kafka). A failure that retrying can't fix ends the operation at
once, and nothing was written:

| Handler error | Cause | Fix |
|---|---|---|
| `BAD_REQUEST` | The write named a topic the Outbound Connector doesn't allow (`topic "x" isn't one this Outbound Connector writes to`). `kafkaError` is empty. | Fix the topic name, or add it to `KAFKA_TOPICS` and restart, and resend it. |
| `INTERNAL`, non-retryable | Kafka refused the message for good, such as a message over the broker's size limit (`kafkaError` `MESSAGE_TOO_LARGE`), or `TOPIC_AUTHORIZATION_FAILED`. | Fix the message or the Kafka login's permissions on the topic, and resend it. |

A broker's `UNKNOWN_SERVER_ERROR`, and the idempotent producer's sequence and epoch errors, which
kgo marks final, are tried again within the same attempt, at once and then halfway to its
deadline, before they count as refused for good. A write that failed for a reason
that may pass (Kafka unreachable, slow, or not acknowledging, or a listed topic deleted after
startup) is retried by the caller's
Temporal server, with its own backoff, until the caller's Nexus operation times out.

### A write times out with no Kafka error

A caller whose write never succeeds gets a timeout error (`operation timed out (type:
ScheduleToClose)`), not the Kafka error. To find the reason:

- While the caller's server is still retrying, the reason is the last attempt's failure on the
  caller workflow's pending Nexus operation. `temporal workflow describe --workflow-id <id>`
  (in the caller's namespace) shows pending Nexus operations, such as `Kafka didn't acknowledge the
  write in time; the Outbound Connector's log has the Kafka client's errors`.
- The Outbound Connector's log has the Kafka client's own errors (`Kafka client: ...` lines), such
  as brokers it can't reach.

Give every call to `write` a Nexus operation timeout (`ScheduleToCloseTimeout`). Nothing else stops
the caller's server retrying a failing write.

## Consumer group rules

**Never share the Inbound Connector's consumer group** with any other live Kafka consumer. Each
consumer group gets every message, so separate groups can read the same topic independently.

**Kafka forgets an idle group's offsets** after `offsets.retention.minutes` (7 days by default)
since the group's last commit. A consumer group whose Inbound Connectors all stop for longer starts
again where the consumer's `startFrom` says.

## When an Inbound Connector operation fails

A message is committed once Temporal accepts its operation. Find operations that ended
unsuccessfully:

```bash
temporal nexus operation list --namespace connectors \
  --query 'ExecutionStatus IN ("Failed", "TimedOut", "Canceled", "Terminated")'
```

Each ID names the partition and offset, so you know which message it held.

The Inbound Connector never starts a failed operation again: its message was delivered, and the
failure is handled in Temporal, in the receiver's namespace. Moving the consumer group's offset back
doesn't run it again either: a message read again gets the same ID, which counts as delivered.

- **An activity in the receiver's workflow keeps failing** (the workflow is still running): fix and
  deploy the receiver's worker. The activity's next retry runs the new code. Nothing else to do.
- **The receiver's workflow failed**: fix and deploy the worker, then reset the workflow. In the
  Temporal UI, open the receiver's namespace, filter the workflows by status Failed, open one, and
  choose **Reset** at the first workflow task; it runs again from its input, the message. For many
  at once:

  ```bash
  temporal workflow reset --namespace <receiver namespace> \
    --query 'ExecutionStatus = "Failed" AND WorkflowType = "<type>"' \
    --type FirstWorkflowTask --reason "fixed the receiver"
  ```

  The reset runs the work again, so the receiver must be idempotent.
- **The receiver has no workflow** (a synchronous handler): nothing in Temporal holds the work to
  run again, which is why the receiver should be backed by a workflow.

## The Inbound Connector won't dead-letter on outages

Only two kinds of message go to the dead-letter topic: one whose value isn't valid UTF-8 (the
operation's input is a string, so it is never sent; the dead letter's `dead-letter-reason` header
says "not valid UTF-8"), and one too large for an operation's input. Every other error
(Temporal unreachable, endpoint missing, standalone Nexus operations not enabled) is retried
forever. The consumer waits rather than drain working messages into dead letters; the other consumers
carry on. Read the Inbound Connector's log, for the consumer's `topic=`, to diagnose a stalled stream.

A dead letter Kafka refuses for good, such as one over the dead-letter topic's `max.message.bytes`
(`MESSAGE_TOO_LARGE`), stalls its consumer too: the message is never dropped. The log says `Kafka refused
the dead letter for good`. Raise the dead-letter topic's `max.message.bytes` to at least the streamed
topic's, then restart the Inbound Connector, or set the consumer's `deleteDeadLetters`. The Inbound
Connector reads each dead-letter topic's `max.message.bytes` at startup and allows records that
large.

An error a consumer can't recover from, such as its Kafka client closing, stops every consumer: each
leaves its consumer group, and the process exits with the error, for your process manager to
restart.

## The Inbound Connector falls behind the topic

A consumer reads one message at a time and starts roughly one operation per round
trip to Temporal, per process. A topic busier than that falls behind: run more Inbound Connectors
with the same consumers, up to one per partition.

## Known limitations

- **No wildcards.** `KAFKA_TOPICS` and the consumers name exact topics.
- **Changing topics takes a restart**, for both programs.
- **No AWS IAM, OAuth, or Kerberos login yet.** TLS, a username and password (SCRAM-SHA-256,
  SCRAM-SHA-512, PLAIN), and client certificates (mTLS) are supported. See [Connecting to
  Kafka](setup.md#connecting-to-kafka).
- **The dead-letter topic is only for messages that can't be sent**: a value that isn't valid
  UTF-8, or one Temporal refuses as too large. The Inbound Connector doesn't see failures inside the
  operations it starts.
- **Binary values aren't delivered.** The receiver's input is the value as a string (`ReceiveInput.value`), so a message
  whose value isn't valid UTF-8 (such as Avro or Protobuf bytes) goes to the dead-letter topic.
  Write such values as text, such as JSON or base64, to deliver them.
- **The receiver gets only the value.** Its key, headers, timestamp, topic, partition and offset
  aren't sent. Put anything the receiver needs in the value.
- **`write` can't write a tombstone.** A message's `value` is always bytes, so `write` has no way
  to write a null value.

## Relevant documentation

- [Temporal Nexus](https://docs.temporal.io/nexus)
- [Temporal Cloud actions billing](https://docs.temporal.io/evaluate/cloud/actions)
- [Temporal CLI reference](https://docs.temporal.io/cli)
