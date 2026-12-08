# Troubleshooting

## The program won't start

Each program checks all its settings at startup and connects to Temporal. If anything is wrong, it
lists every problem at once and exits:

```
The Outbound Connector can't start:
Invalid Outbound Connector configuration:
  - set KAFKA_TOPICS: the topics callers may write to, comma-separated
Failed to connect to Temporal:
  - failed reaching server: ... connection refused
```

Fix what it names. To find problems before starting, use the [setup page](setup.md#test-your-settings)
(`make configui`). Once it starts, the program logs a configuration report: read it back to confirm
the setup.

## The program waits for Kafka

Nothing starts until Kafka has every topic the program uses. Until then it logs, every 5 seconds:

```
WARN  Can't reach Kafka or see these topics yet; retrying  topics=orders,dead-letters error=...
```

Fix the cause and it carries on by itself. The common ones:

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
until the caller's timeout, so the caller sees a timeout error rather than Kafka's. To find why:

- `temporal workflow describe --workflow-id <id>` in the caller's namespace shows the last attempt's
  failure on the pending Nexus operation.
- The Outbound Connector's log sums up failed writes per topic, at most once a minute, with the last
  error, and logs writes that failed for good at once.

If writes to every topic stall while one topic is failing, fix that topic: repeated failures can make
the caller's Temporal server pause all writes to the endpoint for a while.

## A stream stops moving

Read the Inbound Connector's log. Each consumer's lines carry `topic=`, and one consumer stalling
doesn't hold up the others.

- **`Waiting for messages`** with partitions and no errors: the topic is quiet. With `no
  partitions`, other Inbound Connectors in the group have them all.
- **`Still delivering a message`**: the consumer is stuck on one message, usually because it can't
  reach Temporal or the endpoint doesn't exist. The WARN lines above it say why. These errors are
  retried forever rather than sent to the dead-letter topic, so an outage pauses the stream instead
  of draining it.
- **`Reading the topic failed, so this consumer left its consumer group`**: such as a deleted topic
  or a failed authorization. It rejoins by itself once the cause is fixed.

For more detail from the Kafka client, set `KAFKA_CLIENT_LOG_LEVEL=info`.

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
Protobuf bytes), or one too large for an operation. The dead letter's `dead-letter-reason` header says
which. To deliver binary values, write them as text, such as JSON or base64. Failures inside your
receiver never go to the dead-letter topic: see [A receiver's operation
failed](#a-receivers-operation-failed).

## The Inbound Connector falls behind

Each consumer reads one message at a time, roughly one operation per round trip to Temporal. Run
more Inbound Connectors with the same consumers, up to one per partition.

## Consumer group rules

- **Never share the Inbound Connector's consumer group** with any other Kafka consumer. Separate
  groups each get every message, so give anything else its own group.
- **Kafka forgets an idle group's offsets** after `offsets.retention.minutes` (7 days by default). A
  group whose Inbound Connectors all stop for longer starts again where `startFrom` says.
- **Give the process a shutdown grace period of about 60 seconds** (such as Kubernetes
  `terminationGracePeriodSeconds`). Leaving the group during a rebalance can take as long as Kafka's
  session timeout. Being killed sooner is safe, only slower to hand over.

## Known limitations

- **No wildcards.** Topics are exact names, and changing them takes a restart.
- **No AWS IAM, OAuth or Kerberos login yet.**
- **The receiver gets only the value**, as text: not the key, headers, timestamp or offset.
- **`write` can't write a key, headers, or a tombstone** (null value).
