# AGENTS.md

Instructions for AI agents that set up and run the Kafka connector. The `docs/` directory has the
full user-facing documentation; this file has what you need to act, and the mistakes to avoid.

| Doc | What is in it |
|---|---|
| [`docs/setup.md`](docs/setup.md) | Prerequisites, creating endpoints, running the programs, the setup page (`make configui`), and every environment variable (tables generated from the settings files). |
| [`docs/testing.md`](docs/testing.md) | Demo walkthrough with a local dev server and Docker Kafka, unit tests. |
| [`clients/`](clients/README.md) | The contract and the typed clients generated from it for Go, Python, TypeScript, Java and C#. |
| [`docs/how-it-works.md`](docs/how-it-works.md) | Folders, the contract, the Outbound Connector and the Inbound Connector in depth, cost, possible future changes. |
| [`docs/encryption.md`](docs/encryption.md) | Encrypting every payload with the user's codec (codec server or compiled in), what is and isn't encrypted, the encrypted demo. |
| [`docs/troubleshooting.md`](docs/troubleshooting.md) | Problems by symptom: startup, stalled streams, dead letters, consumer groups, encryption, logs. |
| [`RELEASING.md`](RELEASING.md) | Releasing a version: bump `version/version.go`, then the Prepare release and Publish release workflows. |

## What this is

A Temporal connector for **Kafka topics** (Go). It ships as two programs: the Inbound
Connector and the Outbound Connector.

| Program | Use it to | How it reaches Temporal |
|---|---|---|
| `inbound/` | Move every message from one or more topics into Temporal as it arrives. | For each consumer (a topic and its endpoint, in JSON), joins a Kafka consumer group and starts one standalone Nexus operation per message, one message at a time, through the consumer's Nexus endpoint, on a service you implement: `KafkaMessageReceiver.receive`, whose input is the message's value: `{value}`, a string, or with the consumer's `byteValues`, `{valueBytes}`, bytes. One-way: it never receives results. |
| `outbound/` | Let workflows write to Kafka. | Serves `KafkaService.write` as a Nexus operation behind a Nexus endpoint. Workflows call it, naming a topic on its allowlist (`KAFKA_TOPICS`): from Go with the calling plugin (`kafkacaller`), or from any language through Nexus directly. Its code is the `kafka/outbound` package; `outbound/main.go` only calls `nexushost.Main(outbound.Connector{})`. |

Choose by the user's need. To consume a topic, use the Inbound Connector: the Outbound Connector
only writes. To write to Kafka, use the Outbound Connector. They can run side by side on the same
topics.

The Inbound Connector streams every topic in its consumers; the Outbound Connector writes to every
topic in `KAFKA_TOPICS`. No wildcards: exact names only. Topics Kafka marks internal are refused;
names starting with `_` are fine. Changing topics takes a restart.

## Requirements

- Go 1.26 or later. Build with `go build -o bin/ ./inbound ./outbound`, or run with `go run`.
- Temporal Server 1.32 or later (Temporal CLI 1.9.1 or later for a local dev server), or Temporal
  Cloud.
  - The Inbound Connector's namespace needs **standalone Nexus operations**. Dev server:
    `--dynamic-config-value nexusoperation.enableStandalone=true`. On Temporal Cloud, ask the user
    to confirm with Temporal that they are enabled for the namespace. Don't assume.
  - The Outbound Connector needs no special server feature.
- Kafka reachable from the process. Supported: plaintext or TLS (`KAFKA_TLS`, optionally
  `KAFKA_TLS_SERVER_CA_CERT_PATH`), and no login, a username and password (`KAFKA_SASL_MECHANISM`:
  `SCRAM-SHA-256` default, `SCRAM-SHA-512`, `PLAIN`), or mTLS (`KAFKA_TLS_CLIENT_CERT_PATH`,
  `KAFKA_TLS_CLIENT_KEY_PATH`). AWS IAM, OAuth and Kerberos are not supported: tell the user
  instead of working around it. `docs/setup.md#connecting-to-kafka` maps hosted services to settings.

Both programs connect to Temporal like the `temporal` CLI: `TEMPORAL_ADDRESS`,
`TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`, `TEMPORAL_TLS_*`, and the CLI's profile file. The
namespace is required (the variable or the profile's `namespace`); any name works, including
`default`, and these docs use `connectors`. Nexus connectors can share a namespace and are kept
apart by task queue, so two Outbound Connectors in one namespace, such as one per group of callers
with different access, need different `NEXUS_TASK_QUEUE` values. Settings that decide where work
runs or who shares it (namespace, `NEXUS_TASK_QUEUE`, each consumer's `group`, `service` and
`operation`) have no default, so a missing one stops the program at startup instead of silently
sending work to, or sharing a queue or consumer group with, another deployment.

The setup page shows External variables (`HTTPS_PROXY`, `NO_PROXY`, read by gRPC for the Temporal
connection only, never by Kafka) read-only and masked from its own environment, and shows what the
selected Temporal profile file sets beside each `TEMPORAL_*` field.

## Run the Inbound Connector

1. **Implement the receiver.** `KafkaMessageReceiver.receive` is a Nexus service the user writes,
   in any Temporal SDK with Nexus handlers. Its input is `ReceiveInput`, the message's value and
   nothing else (no topic, partition, offset, key, headers or timestamp), so the receiver needs to
   know nothing about Kafka. It holds exactly one field: `value`, the value as a string, or, when the
   consumer sets `byteValues` to `true`, `valueBytes`, its bytes (base64 in JSON; `[]byte` in Go,
   where `value` is a `*string`). A null value (tombstone) or empty value arrives as `""` in either.
   Without `byteValues`, a value that isn't valid UTF-8 is never sent: it goes to the dead-letter
   topic with the reason "not valid UTF-8". Its output, `ReceiveOutput`, is empty. Schema in `clients/kafka.nexusrpc.yaml`; Go types in
   `clients/go/kafkaapi`. Back it with a workflow,
   so the work is durable and isn't bound by a synchronous handler's deadline (under 10 seconds).
   `test/inboundreceiver/main.go` is a working Go example to copy. One receiver can serve several
   consumers, but it can't tell which topic a message came from.
2. **Make the receiver idempotent.** Delivery is at least once. A message read again (crash,
   rebalance, failed commit) gets the same operation ID, so it never starts a second operation.
   Base the receiver's workflow ID on the Nexus request ID, the same on every attempt to start one
   operation, as the example does.
3. **Create a Nexus endpoint** per receiver, targeting its namespace and task queue:

   ```bash
   temporal operator nexus endpoint create --name <endpoint> \
     --target-namespace <receiver namespace> --target-task-queue <receiver task queue>
   ```

   On Temporal Cloud, create it in the Cloud UI or with `tcld`, and allow the Inbound Connector's
   namespace to call it.
4. **Create the dead-letter topics** in Kafka, or plan to set `deleteDeadLetters` to `true`. Each
   consumer needs one or the other, not both. A dead-letter topic can't be a topic any consumer streams.
5. **Write the consumers** as JSON, in `INBOUND_CONFIG` or a file named by `INBOUND_CONFIG_FILE`
   (exactly one). A `defaults` section, then `consumers`; each consumer sets `topic`, `endpoint` and
   `group`, and overrides any default:

   ```json
   {
     "defaults": { "service": "KafkaMessageReceiver", "operation": "receive",
                   "deadLetterTopic": "dead-letters" },
     "consumers": [
       { "topic": "orders", "endpoint": "orders-receiver", "group": "orders-reader" },
       { "topic": "customers", "endpoint": "customers-receiver", "group": "customers-reader" }
     ]
   }
   ```

   Fields (built-in default): `topic`, `endpoint`, `group` (required, consumers only: the consumer
   group, used as is), `service` and `operation` (required, on the consumer or in `defaults`; the
   names the docs use are `KafkaMessageReceiver` and `receive`), `startFrom` (`oldest` or `newest`), `deadLetterTopic`, `deleteDeadLetters`
   (`false`), `byteValues` (`false`; `true` delivers `valueBytes`), `operationTimeout` (`"24h"`, at least `"1s"`). Strict: unknown keys, and a key set twice
   in one object, are errors. `""` or `null` is the same as
   leaving a field out. On a consumer, `deadLetterTopic` or `deleteDeadLetters` replaces the other
   from `defaults`. No two consumers may share a topic or a consumer group. `docs/setup.md#inbound-consumers`
   has the full table and example; `make configui`'s **Insert example** fills one in.
6. **Set the environment and run** `inbound`:

   | Variable | Value |
   |---|---|
   | `KAFKA_BROKERS` | Comma-separated `host:port`. |
   | `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_SASL_MECHANISM`, `KAFKA_TLS*` | Kafka login and TLS, if needed (see Requirements). |
   | `INBOUND_CONFIG` or `INBOUND_CONFIG_FILE` | The consumers from step 5. |
   | `TEMPORAL_NAMESPACE` | The Inbound Connector's namespace, such as `connectors`. Required (or the profile file's `namespace`). |

   Optional: `INBOUND_STATUS_INTERVAL` (`5m`), `KAFKA_CLIENT_LOG_LEVEL` (`warn`), `LOG_LEVEL`
   (`info`), `LOG_FORMAT` (`text` or `json`). `docs/setup.md`
   lists every variable. It starts no consumer until Kafka has every consumer's topic and dead-letter
   topic.
7. **Scale out** by running more Inbound Connectors with the same consumers, up to one per partition.
   Each consumer reads one message at a time, roughly one operation start per round trip to Temporal
   per process, so this is how to go faster. Every process runs every consumer; split a busy topic
   into its own deployment.

## Run the Outbound Connector

1. **Set the environment and run** `outbound`:

   | Variable | Value |
   |---|---|
   | `KAFKA_BROKERS` | As for the Inbound Connector. |
   | `KAFKA_TOPICS` | The topics callers may write to, comma-separated exact names. Each must exist at startup. |
   | `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_SASL_MECHANISM`, `KAFKA_TLS*` | If needed. |
   | `NEXUS_TASK_QUEUE` | Required, such as `nexus-connector-kafka`. Give each Outbound Connector in a namespace its own. |
   | `TEMPORAL_NAMESPACE` | The Outbound Connector's namespace, such as `connectors`. Required (or the profile file's `namespace`). |

   Everyone who can call the endpoint can write to every listed topic. For callers with different
   access, run separate Outbound Connectors with their own `KAFKA_TOPICS`, `NEXUS_TASK_QUEUE` and
   endpoint.

2. **Create a Nexus endpoint** that targets the Outbound Connector's namespace and
   `NEXUS_TASK_QUEUE` exactly.

   ```bash
   temporal operator nexus endpoint create --name <endpoint> \
     --target-namespace connectors --target-task-queue nexus-connector-kafka \
     --description-file ./endpoint-description.md
   ```

3. **Call it from a workflow**, one of two ways:
   - **Go, with the calling plugin**: add `kafkacaller.Plugin("<endpoint>")` to the caller's
     `worker.Options.Plugins` (not the client's), then `kafkacaller.Write(ctx, kafkaapi.WriteInput{...},
     workflow.NexusOperationOptions{ScheduleToCloseTimeout: ...})`. `WriterWorkflow` in
     `test/nexuscaller/workflows.go` is the example. See `docs/calling-with-plugin.md`.
   - **Any language, through Nexus directly**: a Nexus client for `KafkaService` on that endpoint.
     Typed callers for Go, Python, TypeScript, Java and C# are committed in `clients/`.
     `DirectWriterWorkflow` is the Go example. See `docs/calling-nexus.md`.

   The plugin doesn't touch codecs: with encryption, the caller's worker needs the same codec as
   the Outbound Connector. `write`
   writes one message: it takes `topic` (required; one in `KAFKA_TOPICS`) and exactly one of
   `value`, the message's value as text, written as its UTF-8 bytes (`""` writes an empty value), or
   `valueBytes`, its bytes (base64 in JSON), written as they are; it returns an empty `WriteOutput`. In
   Go, `Value` is a `*string` and `ValueBytes` a `[]byte` (nil means unset). The message has no key and gets one
   header, `dedupe-id`, that stays the same when the write is retried. Writes go to the topic's
   partitions in turn (round-robin), so they have no order. **Give the call a timeout** (`ScheduleToCloseTimeout`): the caller's Temporal server
   retries a failed write until it, and nothing else stops the retries.

   The contract once took several messages per operation (`write`'s `messages`, `receive`'s
   `records`, the `PartlyWritten` error), and later took an optional `key` and `headers` and returned
   `{partition, offset}`. Those wire formats are gone: callers built against them must
   regenerate from `clients/kafka.nexusrpc.yaml` (`clients/README.md`). `receive` later took a `Record` with
   the message's Kafka metadata; receivers built against it must regenerate and take `ReceiveInput`.
   `write`'s `value` was once base64 in JSON; callers built against it must regenerate. Receivers
   generated before `valueBytes` require `value`, so they refuse a `byteValues` consumer's input.

## Encryption

To keep data from reaching Temporal unencrypted, set `TEMPORAL_CODEC_ENDPOINT` (and
`TEMPORAL_CODEC_AUTH` if needed) on both programs to the user's payload codec server, or build them
with a codec appended to `codec.PayloadCodecs` in an `init`. The user's own workers (receiver,
callers) must use the same codec and keys. Each program checks the codec at startup and waits for
it. Errors are encrypted too (details, message, stack trace; the type stays readable), so the user's
workers need the same failure converter (`EncodeCommonAttributes: true`) to read them. Kafka
messages are not encrypted by it. `docs/encryption.md` has the setup, what is and isn't
encrypted, and the demo (`DEMO_ENCRYPTION_KEY`, `go run ./nexus-connector-shared/test/encryption/codecserver`).

## Rules that break things when ignored

- **Never share the Inbound Connector's consumer group** with any other live Kafka consumer. Each
  consumer group gets every message, so separate groups can read the same topic.
- **Every message costs at least one billable Action.** The Inbound Connector starts one Nexus
  operation per message, and each `write` writes one. There is no rate limit: the Inbound
  Connector sends as fast as it reads.
- **The Inbound Connector won't dead-letter on outages.** Only messages whose value isn't valid
  UTF-8 (unless the consumer sets `byteValues`), or that are too large for an operation's input, go to the dead-letter topic. Every other error, such as Temporal unreachable or
  an endpoint that doesn't exist, is retried forever, and the stream waits: one message at a time,
  so that message holds up every partition its consumer has in that process. Read the Inbound
  Connector's log, not the dead-letter topic, to diagnose a stalled stream.
- **Messages can be processed out of order.** The Inbound Connector never waits for an operation
  to complete, so two messages from one partition can run at once and finish in either order. The
  receiver gets no offsets, so a receiver that needs order needs the messages to carry it (such as
  a sequence number in the value). There is no ordered mode. Make the receiver idempotent per
  message (a workflow ID from the Nexus request ID).
- **An operation is never started twice, even after it fails.** Its message was delivered; the
  failure is handled in Temporal, never by the Inbound Connector running it again or
  dead-lettering it. Don't add a retry or a dead letter for a failed operation. The Inbound
  Connector doesn't even see failures in the receiver: a message
  is committed once Temporal accepts its operation. Find failed ones with:

  ```bash
  temporal nexus operation list --namespace <Inbound Connector's namespace> \
    --query 'ExecutionStatus IN ("Failed", "TimedOut", "Canceled", "Terminated")'
  ```

  `docs/troubleshooting.md` has the recovery steps: fix the receiver, then reset its workflow.

## Check it is working

Both programs check their configuration (including each `KAFKA_BROKERS` entry as `host:port`, and
a username and password set together), connect to Temporal and check the namespace exists at
startup, before waiting for Kafka. If anything fails, the program reports every problem in one
message and exits. `KAFKA_SASL_MECHANISM=PLAIN` without TLS only logs a WARN (cleartext password):

```
The Outbound Connector can't start:
Invalid Outbound Connector configuration:
  - set KAFKA_TOPICS: the topics callers may write to, comma-separated
Failed to connect to Temporal:
  - failed reaching server: ... connection refused
```

If configuration and Temporal are OK, both programs log:

1. A configuration report: every setting, defaults marked, the password shown only as set or not,
   then what the program will do. Read it back to the user to confirm the setup.
2. `Connected to Kafka brokers=... topics=... cluster=...`, once Kafka has every topic (the
   Outbound Connector's `KAFKA_TOPICS`; every consumer's topic and dead-letter topic). Until then, a
   `WARN Can't reach Kafka or see these topics yet; retrying` every 5 seconds, naming the missing
   `topics=`, with the reason:
   - `connection refused` or a dial error means the brokers are wrong or unreachable.
   - `SASL_AUTHENTICATION_FAILED` means the username, password or `KAFKA_SASL_MECHANISM` is wrong.
   - `is TLS missing?` or `plaintext connection speaking to a tls endpoint` means Kafka needs
     `KAFKA_TLS=true`; `certificate is not trusted` means it
     needs `KAFKA_TLS_SERVER_CA_CERT_PATH`; `certificate required` means it needs a client
     certificate.
   - `UNKNOWN_TOPIC_OR_PARTITION` means a topic doesn't exist.
   - `is a topic Kafka keeps for itself (internal)` stops the program at once: remove that topic.

   Fix the cause; the program carries on by itself once Kafka answers.

   After startup, `Kafka client:` lines (`KAFKA_CLIENT_LOG_LEVEL`, warn by default), the consumer
   group's partition lines, and each consumer's `Waiting for messages` status line (every consumer's lines
   carry `topic=`) show why a stream stopped moving. One consumer stalled (endpoint missing, Temporal
   unreachable) doesn't hold up the others. A consumer whose reading fails for good (deleted topic,
   failed authorization) logs `Reading the topic failed` (ERROR), leaves its group and joins again
   after a backoff (5s to 5m); the others keep running, and the process doesn't exit.
   `docs/troubleshooting.md` explains each. A SIGTERM during a rebalance can wait out a dead
   member's session timeout (about 45s): give the process a longer grace period (Kubernetes
   `terminationGracePeriodSeconds`).

Then:
- **Inbound Connector:** `temporal nexus operation list --namespace <Inbound Connector's namespace>`
  shows one operation per message, with IDs `kafka-<source>-<partition>-<offset>-<timestamp>` (the
  message's timestamp in Unix ms) and summaries
  `Kafka <topic>/<partition>/<offset>`. Each delivery logs `DEBUG Delivered message`, so at the
  default level a healthy stream logs nothing per message.
- **Outbound Connector:** a caller's `write` returns without an error, and the Outbound
  Connector logs `Wrote message topic=... partition=... offset=...`. A caller workflow that never
  progresses usually means no worker is polling the caller's own task queue.

## Errors from `write`

`write` names its topic (`WriteInput.topic`, required) and is a synchronous Nexus operation: each attempt runs within one Nexus request, which the
caller's Temporal server gives a deadline (10 seconds by default, server dynamic config
`component.nexusoperations.request.timeout`). The write stops waiting for Kafka 1 second before it,
to reply with the reason.

Every error is a Nexus handler error with one of Temporal's own handler error types. Its cause is
an `ApplicationError` with a type (one of `kafkacaller.ErrorType*`) and always one detail, a
`kafkaapi.WriteError`: `topic`, and `kafkaError`, Kafka's error code (empty when the failure
didn't come from Kafka).

- **Topic not allowed**: a `BAD_REQUEST` handler error, not retried, when the write named a topic
  not in `KAFKA_TOPICS` (message `topic "x" isn't one this Outbound Connector writes to`; the
  allowlist is never shown to callers). Nothing was written.
- **Bad input**: a `BAD_REQUEST` handler error, not retried, when the input isn't a valid
  `WriteInput` (message `invalid write input: ` and what was wrong, such as `topic: required`,
  `value: expected string`, `value or valueBytes: required`, `value and valueBytes: set only one`,
  `topic is set twice`, `valueBytes: must be base64-encoded`, or `not valid UTF-8 (an invalid byte,
  or an unpaired surrogate escape such as \ud800): send bytes as valueBytes`). Nothing was written.
- **Refused for good**: a non-retryable `INTERNAL` handler error, with Kafka's message, when Kafka
  refused the message for good (such as one over the topic's `max.message.bytes`, which the broker
  checks after compression; the Outbound Connector doesn't check sizes itself: `MESSAGE_TOO_LARGE`, or
  `TOPIC_AUTHORIZATION_FAILED`). Nothing was written. Fix it before resending.

  ```go
  var appErr *temporal.ApplicationError
  if errors.As(err, &appErr) && appErr.Type() == kafkacaller.ErrorTypeKafkaRejected {
      var details kafkaapi.WriteError
      _ = appErr.Details(&details)
      // the message wasn't written; details.KafkaError is Kafka's code, such as MESSAGE_TOO_LARGE
  }
  ```
- **Anything else** (Kafka unreachable, slow, or not acknowledging; a retryable Kafka error such
  as `NOT_ENOUGH_REPLICAS` that kgo still had after a few quick retries, about a second; a broker's
  `UNKNOWN_SERVER_ERROR` or the idempotent producer's sequence and epoch errors, which kgo marks
  final but a later attempt can pass): a retryable `UNAVAILABLE` handler error, with the same kind
  of cause and details, naming Kafka's error when there is one. Each attempt writes once. A slow
  acknowledgement (the broker took the message but acknowledged after the deadline) is retried
  too, so the topic can hold copies with the same `dedupe-id`. The caller's Temporal server retries it with its own backoff (1 second, growing to
  at most 1 hour between attempts; `component.nexusoperations.retryPolicy.*`) until the caller's
  Nexus operation times out. The caller then gets a timeout error (`operation timed out (type:
  ScheduleToClose)`), not the Kafka error. While it retries, the reason is the last attempt's
  failure on the caller workflow's pending Nexus operation (`temporal workflow describe`), and the
  Outbound Connector's log has the Kafka client's errors.

The Outbound Connector logs a write that failed for good at once: `ERROR Write failed for good;
it won't be retried`, with `topic`, `kafkaError`, `retryable`, `handlerError` and `error`. It sums
up the failures the caller's server retries, per topic, at most once a minute: the first at once,
then `WARN 14 writes to topic "orders" failed in the last minute; last error: ...`, with `topic`,
`failed`, `kafkaError` and `retryable`. It logs nothing while writes succeed. The line warns that
repeated failures can make the caller's Temporal server stop sending writes to the endpoint, for
every topic, for a while (its Nexus circuit breaker); the connector can't see that, since the
requests then never reach it.

## Work out settings with the user

Run `make configui` (or `go run ./configui --addr localhost:8090`) with the user's variables
exported, and have them open <http://localhost:8090> (localhost only). `test/kafka/scripts/configui.sh`
does the same against the local Docker Kafka, with its settings filled in. The page has both
programs; it shows each variable with its help and default, secrets only as set or not set. Its
**Test**, for the chosen program:

- **Settings**: every variable, checked exactly as the program checks them at startup.
- **Temporal**: connects as the program would and checks the namespace exists. For the Outbound
  Connector, that an endpoint targets the namespace and `NEXUS_TASK_QUEUE` (it shows the create
  command if not).
- **Kafka** (Outbound Connector): for each topic in `KAFKA_TOPICS`, `kafka.Identify`, then
  `kafka.ReadLast` (the topic's last message, no consumer group, nothing committed) with the
  programs' own Kafka code, showing Kafka's whole error on failure.
- **Consumers** (Inbound Connector, once the consumers are valid): every consumer resolved; that each
  consumer's endpoint exists; then each consumer's topic as above, and that its dead-letter topic exists.

`INBOUND_CONFIG` is a text area with **Insert example** (`setup.ConsumersExample`) and a link to
docs/setup.md#inbound-consumers.

It changes no environment; it lists the `export` lines to set where the program runs.

## Try it locally first

`docs/testing.md` has the full demo walkthrough with a local dev server and Docker Kafka
(`test/kafka/`): the Inbound Connector with two consumers (`test/kafka/consumers.json`) and the example
receiver, and one Outbound Connector allowing two topics with the example caller. Run it top to bottom without stopping programs in between.

## Changing the code

### Commands

```bash
make test              # go test -race; end-to-end tests need `temporal` on PATH (no Docker: Kafka is kfake)
go test -short ./...   # skip the end-to-end (dev server) tests
go test ./kafka -run TestGroupMember_CommitIsWhereTheGroupResumes -v
make generate          # regenerate every language in clients/ from clients/kafka.nexusrpc.yaml (downloads nexgen to .build/)
make docs              # regenerate docs/setup.md's tables of environment variables from the settings files
make configui          # serve the setup page on http://localhost:8090
make lint              # golangci-lint
make version           # print version/version.go's Version, failing unless it is a valid release version
make ci                # version, vet, workflowcheck, lint, test
```

Needs Go SDK v1.50 or later (the standalone Nexus client).

### Rules for changes

- The contract is `clients/kafka.nexusrpc.yaml`. After editing it, run `make generate` and commit
  `clients/`; never edit generated code by hand. Optional fields become pointers. nexgen
  only accepts object inputs, which is why `receive` takes `ReceiveInput{value}`, not a bare string.
- `kafka/` has no Temporal imports; keep it that way. It returns sentinel errors
  (`ErrRejected`) that the Outbound Connector maps to a Nexus handler error. Both programs share it.
- **A new environment variable goes in the settings file only**: a `settings.Define` with its
  help, default, required and check, in a section of `setup.Inbound` and/or `setup.Outbound` in
  `setup/settings.go`, or, for a Kafka variable both programs read, in `setup.KafkaSection` in
  `setup/kafka.go`. Read it with `.From(vals)` in `configFrom` (`inbound/config.go`) or
  `Connector.New` (`kafka/outbound/connector.go`), or `setup.Kafka`. `NEXUS_TASK_QUEUE` and the
  Outbound Connector's Temporal section belong to `nexushost`, not this repo. Use the shared parse functions (`settings.Text`,
  `settings.PositiveInt`, `settings.Minutes`, ...) where one fits. Then run `make docs`; a test fails while
  docs/setup.md is stale. A rule between variables, such as "`INBOUND_CONFIG` or
  `INBOUND_CONFIG_FILE`, not both", goes in the `Program`'s `Rules`.
- **A new per-consumer setting of the Inbound Connector goes in `setup.ConsumerFields`** (`setup/consumers.go`):
  name, help, default and parse, a field on `setup.Consumer`, the built-in default in `builtIn`, the
  example (`ConsumersExample`: in `defaults` and the second consumer), any rule in `consumerRules`, the
  report (`consumerSection`, `consumerBehavior` in `inbound/config.go`) and `make docs` (the consumers table
  between `consumers:start` and `consumers:end`). Never read the environment directly
  (`os.Getenv`, `os.LookupEnv`, `os.Environ`, ...): only `nexus-connector-shared/settings/env.go`
  may, and its `nobypass_test.go` fails otherwise.
- Add a new setting to the program's startup report too (`config.report` in `inbound/config.go`,
  built with `report.Format` and `report.Env`; `instance.Report` in `kafka/outbound/config.go`,
  sections built with `report.Env`, which `nexushost` formats). The
  report never shows the password.
- **Releases are made by the release workflows, never by hand**: don't push a `v*` tag or
  publish a draft release. To release, bump `Version` in `version/version.go` in a pull request,
  then follow [RELEASING.md](RELEASING.md).
- For a test that guards a fix, revert the fix and confirm the test fails before calling it done.
  Existing guard tests were checked this way.
- **`nexus-connector-shared/` is the same in every Go connector repo** (apart from the module path).
  Change it only for something every connector needs, then copy it to the other repos with the
  create-nexus-connector skill's `scripts/sync-shared.sh` and run `make ci` in each. Code about
  Kafka never goes there. Its [README](nexus-connector-shared/README.md) lists the packages.

### How the code works

**`kafka/`**
- `GroupMember` (Inbound Connector) is a kgo consumer group with `DisableAutoCommit` and
  `BlockRebalanceOnPoll`.
  - `chooseStarts` (`AdjustFetchOffsetsFn`) resolves each assigned partition's start with
    `startOffset` and commits it before consuming. A release or stop before the first
    commit then can't let the next member choose `newest` again.
  - `Commit`, `Release`, and `Close` must call `AllowRebalance`, or leaving the group hangs.
  - `OnPartitionsCallbackBlocked` closes `RebalanceWanted()`. `Next` then returns early, and the
    Inbound Connector `Release`s an undelivered message: `SetOffsets` back to it, then
    `AllowRebalance`.
- `Identify` reads the cluster ID and topic ID with a plain client, since a new group client would
  join the group. `GroupMember.Identity` does the same through the member.
- `auth.go`: `Config.authOpts` adds `kgo.DialTLSConfig` when `Config.TLS` is set and the SASL
  mechanism (`Mechanism`, "" = SCRAM-SHA-256) when `Username` is. `TLSFiles.Load` builds the
  `tls.Config` from the CA, client certificate and key paths. `setup/kafka.go` reads the variables;
  `KafkaRules` (in both programs' `Rules`) checks them together and that the files load, and
  `setup.Kafka` returns an error since it reads the files. Tests use kfake's `EnableSASL`,
  `Superuser` and `TLS` with certificates from `test/testcerts`.
- `clientOpts` gives every kgo client `kgo.WithLogger(clientLogger)` (`kafka/logger.go`): franz-go
  logs nothing without one, so connection, login and group errors after startup were invisible.
  Its level is `KAFKA_CLIENT_LOG_LEVEL`, warn by default (`Config.ClientLogLevel`, nil = warn).
- `GroupMember` logs partitions assigned and revoked (INFO) and lost (WARN), and keeps them for
  `Partitions()`.
- `fetchErrors` logs `ErrDataLoss` and `ErrGroupSession`, which kgo recovers from, rather than
  failing.
- `Record` (`record.go`) is a message as read, with its topic, partition, offset, key and
  headers, for operation IDs, dead letters and the setup page. It isn't sent: the Inbound
  Connector sends only its value. `Record.Tombstone` marks a null value; dead letters keep the null.
- `GroupMember.Next` polls for one record at a time (`PollRecords(ctx, 1)`) and returns a
  `Message`, or an empty one when a rebalance is waiting.
- `startOffset` and kgo's `ConsumeResetOffset` implement a consumer's `startFrom` for the Inbound
  Connector: with no committed offset, and when the committed offset is no longer in the log
  (retention, or a recreated topic), which `chooseStarts` logs as a WARN (`warnCommitGone`).
  `newest` holds only on the group's first start: once the group has a commit on any partition of
  the topic (`groupStarted`, which asks Kafka for the whole topic's commits when the assigned
  partitions have none), a partition with no commit, one added since, starts at oldest (INFO log).
  `groupLogger` drops franz-go's "were we kicked from the group?" WARN while `chooseStarts`
  commits: kgo logs it for that first commit on every first start, though the commit succeeded. The topic is an argument everywhere (`Identify`, `ReadLast`, `NewGroupMember`), not
  part of `Config`, since one process uses several. `TopicIdentity.Internal` marks a topic Kafka
  keeps for itself. `listBounds` serves both `GroupMember` and `ReadLast`.
- `ConnectAtStartup(ctx, cfg, topics)` wraps `WaitForTopics`: `Identify` every topic every 5
  seconds, 10 seconds per attempt, a WARN per failed attempt naming the missing topics, INFO once
  all are there. An internal topic ends it at once with `ErrInternalTopic`. Both programs call it after the startup report and before
  dialing Temporal, because kgo connects lazily and would otherwise wait silently.

**`inbound/`**
- `main.run` builds one `reader` per consumer (`newReader`: its own `GroupMember`, sender from
  `newSender`, and logger `With("topic", ...)`; one dead-letter `Writer` shared, from `kafka.NewWriter`:
  the broker judges each dead letter against the dead-letter topic's `max.message.bytes`, after
  compression, and a refusal comes back as `ErrRejected` within about a second (see `deadLetter`)) after `Ready` waits
  for every consumer's topics, then `runReaders` runs each reader's `runRejoining` until ctx ends.
  When `run` fails (a fetch error kgo can't recover from, such as a deleted topic or a failed
  authorization), `runRejoining` closes the member (leaving the group; nothing more is committed, so
  a message that was out is read again from the last commit), logs an ERROR, waits `rejoinBackoff`
  (5s, doubling, at most 5m; reset after a run longer than the wait) and joins again with `join`,
  while the other readers keep running. Each reader closes its member before `runReaders` returns.
  `run` stops its `reportStatus` before returning, since `use` then swaps the member.
- `reader.run` loops: `Next`, then `deliver`, then `Commit`, one message at a time.
  - `deliver` starts one operation whose input is `ReceiveInput{Value: &text}`, or, with the
    consumer's `byteValues` (`reader.byteValues`), `ReceiveInput{ValueBytes: value}` (never nil:
    `Record.Value` is empty for a tombstone, so it is sent as `""`), with the summary
    `Kafka <topic>/<partition>/<offset>`. Without `byteValues`, a value that isn't valid UTF-8 goes
    to `deadLetter` with `errNotUTF8` instead, never sent.
  - `Commit` uses a context that survives shutdown.
- `reader` sends each operation through a `nexussend.Sender` built by `newSender` in `main.go`:
  `Retrying` around `checkedSender` (`send.go`) around `Nexus`, one per consumer. There is no rate
  limit. `checkedSender` encodes each input with the client's data converter (codec included) and
  refuses one over `maxInputSize` (2 MiB less 64 KiB, leaving the receiver room) as `ErrTooLarge` without
  sending it, and says `can't reach Temporal` for `Unavailable` and deadline errors.
- Only two things go to the dead-letter topic: a message whose value isn't valid UTF-8
  (`errNotUTF8`, checked before sending, unless `byteValues`), and a message whose start the server refuses with an
  `InvalidArgument` saying the input exceeds the size limit, or that gRPC refuses as larger than its
  message limit (`ResourceExhausted` with no cause, "message larger than max" or "message after
  decompression larger than max", as a serviceerror or a plain gRPC status), which comes first for
  a large enough input (`refusedAsTooLarge`), or that `checkedSender` refuses first. Throttling and quotas (`ResourceExhausted` with a
  cause) are retried. Every other error retries forever, so an outage stalls
  the stream instead of draining it into dead letters. A consumer's `deleteDeadLetters`
  makes `deadLetter` log and skip instead. A dead letter Kafka refuses for good (`ErrRejected`, such
  as `MESSAGE_TOO_LARGE`) is written again as `kafka.DeadLetterWithoutValue` (no key, value or
  headers; `dead-letter-source`, `dead-letter-value-size`, the group and the reason), with an ERROR
  naming the partition and offset. Only if Kafka refuses that too is it retried: the message is never
  dropped, so the consumer waits, uncommitted, until the topic is fixed and the program restarted.
- `reportStatus` (`status.go`) logs, per consumer, `Waiting for messages` with the member's partitions every
  `INBOUND_STATUS_INTERVAL` (5m; 0 off) in which nothing was delivered, or `Still delivering a
  message`, waiting for its operation to start or (`deadLettering`) for the dead-letter topic.
- The operation ID (`operationid.go`) is `kafka-<source>-<partition>-<offset>-<timestamp>` (Unix ms). `sourceKey` hashes cluster ID,
  topic ID, topic, and group as a JSON array, which can't be ambiguous, and the identity is
  fetched for every message. A message read again gets the same ID, so it is never delivered to
  two operations. The timestamp gives a different message at a reused position (a topic recreated
  on brokers before 2.8, an unclean leader election) its own ID, rather than one that counts as
  delivered. The release that added it changes IDs once: a message read again across that upgrade
  may be delivered twice.

**`outbound/` and `kafka/outbound/`**
- `outbound/main.go` only calls `nexushost.Main(outbound.Connector{})` and exits with its error; the code is the
  `kafka/outbound` package. `Connector` (`connector.go`) implements `connector.Connector`:
  `Settings` is `setup.Outbound`, `New` reads `setup.Kafka` and `KAFKA_TOPICS` and opens the
  `kafka.Writer`. Its `instance` implements `connector.Instance`: `Register` registers the
  KafkaService Nexus service (`newService`), `Wait` is `kafka.ConnectAtStartup`, `Report` is the
  Kafka and `KAFKA_TOPICS` sections and the behavior lines (`config.go`), `Close` closes the
  writer. `nexushost` does the rest: loads and checks every variable (an error from `New` is one
  more startup problem), connects to Temporal, logs the report, waits on the codec and `Wait`,
  creates the worker on `NEXUS_TASK_QUEUE`, calls `Register`, runs, and calls `Close`.
- One process serves the topics in `KAFKA_TOPICS` behind one endpoint. `topicWriter` holds them as
  a set; `write` refuses any other topic with `topicNotAllowed` before sending anything, which
  `handlerError` maps to `BAD_REQUEST`. Its message never lists the allowed topics.
- `write` is a synchronous Nexus operation (`nexus.NewSyncOperation` in `service.go`), with no
  activity or workflow. One worker on `NEXUS_TASK_QUEUE` (made by `nexushost`) serves the Nexus
  service; nothing is registered as an activity. It writes with a deadline `replyMargin` (1 second) before the Nexus
  request's, so it can reply with the reason.
- `topicWriter.write` (`write.go`) writes `value`'s UTF-8 bytes, or `valueBytes`'s bytes, with no key and one header,
  `dedupe-id: kafka-write-<Nexus request ID>`, and returns the record as written, whose partition
  and offset only the log uses: the caller gets an empty `WriteOutput`.
  The caller's server stores the request ID with the operation, so it is the same on every attempt.
- `kafka.Writer.Write` writes one record, once; its error wraps `ErrRejected` when kgo marks it not
  retriable, except `retryableAnyway` (`UNKNOWN_SERVER_ERROR` and the idempotent producer's
  sequence and epoch errors), which a later attempt can pass. `NewWriter` sets kgo's:
  - `MetadataMinAge` to 250ms: after a retryable error kgo refreshes metadata and checks the
    context only then, and at its 5-second default a write overran its deadline and the Nexus
    request with it.
  - `RecordRetries` to 4 (`writerRecordRetries`): at kgo's unlimited default a persistent
    retryable error (`NOT_ENOUGH_REPLICAS`) ran to the deadline and came back as only `context
    deadline exceeded`; now kgo gives up after about a second with Kafka's error. kgo ignores the
    limit when it can't tell whether the record was written (`REQUEST_TIMED_OUT`,
    `NOT_ENOUGH_REPLICAS_AFTER_APPEND`).
  - `ProducerBatchMaxBytes` to 100 MiB (`writerMaxBatchBytes`, as high as kgo allows with its
    default `BrokerMaxWriteBytes`): kgo's 1 MB default refused, before compression, records the
    topic allowed. The broker decides, after compression. The Inbound Connector's dead letters use
    `NewWriter` too.
  - `RecordPartitioner` to `roundRobinKeyless`: keyed records hash as kgo's default does;
    keyless ones go to the partitions in turn. kgo's default (uniform bytes, 64 KiB) kept every
    one-at-a-time write on one partition.
- `newService` (`service.go`) takes the input as a `converter.RawValue` and `decodeInput` decodes
  it, so bad input is a `badInput` (`BAD_REQUEST`) naming each field's problem (the generated
  decoder's violations), not the SDK's bare `cannot deserialize operation input`. It also requires
  exactly one of `value` and `valueBytes`, which the contract can't (nexgen 0.2.13 refuses a
  `oneOf` of `required` lists beside `properties`); a decoded empty `valueBytes` is empty bytes,
  not nil, so nil means unset. It passes every
  failed write to the instance's `failureReport` (`failures.go`, on `slog`): ERROR at once if
  final; retryable ones counted per topic and logged as one WARN at most every
  `failureReportInterval` (1 minute), the first at once, the rest by `flush`, which `run` calls
  every second until `Close`. Tests set its `now`. The SDK itself also logs each handler error at
  ERROR (`Handler returned error while processing Nexus task`), through the worker's logger.
- `handlerError` (`errors.go`) maps `topicNotAllowed` and `badInput` to `BAD_REQUEST`, `kafka.ErrRejected` to a
  non-retryable `INTERNAL` handler error, and anything else to a retryable `UNAVAILABLE` one. Each
  has an `ApplicationError` cause with one of `kafkacaller.ErrorType*` and a `WriteError` detail (Kafka's code from
  the wrapped `*kerr.Error`); the Go error itself is never the cause, since Temporal would type each
  wrapped layer with its Go type name. The caller's server retries the `UNAVAILABLE` one until the
  caller's operation times out.
- `kafka/outbound/kafkacaller` is the calling plugin, for callers' Go workers. `Plugin(endpoint)`
  is `callplugin.New("KafkaService", endpoint)` (it panics on an empty endpoint); `Write(ctx,
  kafkaapi.WriteInput, workflow.NexusOperationOptions)` reads the endpoint with
  `callplugin.Endpoint` and calls `write` through the generated client, returning `WriteOutput`.
  It imports neither `kafka/outbound` nor franz-go.

**`setup/`**
- `setup/settings.go` declares `Inbound`, the Inbound Connector's `settings.Program`, and
  `Outbound`, the Outbound Connector's `connector.Settings` (the Kafka section, `KAFKA_TOPICS`, the
  Network section, the Kafka rules); `nexushost.Program(outbound.Connector{})` adds
  `NEXUS_TASK_QUEUE` first and the Temporal section last. Every variable, in sections, with its
  check, plus the Inbound Connector's consumers rule.
  `setup/topics.go` is `KAFKA_TOPICS` and `CheckTopicName`. `setup/consumers.go` is the consumers:
  `ConsumerFields` (one table for parsing, docs and example), `ParseConsumers` (strict JSON, every problem
  at once, `consumers[i] (topic)` labels, line and column for syntax errors), `consumerRules`,
  `LoadConsumers` (`INBOUND_CONFIG` or the file `INBOUND_CONFIG_FILE` names; a file, not the
  environment), `Topics`, `ConsumersMarkdown` and `ConsumersExample`. The
  Kafka section is `KafkaSection` (`setup/kafka.go`), shared by both; the Temporal section
  lists the variables envconfig reads, unchecked. They live in a package of their own because
  `inbound` is a main package, which configui can't import, both programs share the Kafka section,
  and `kafka/` has no Temporal imports.
- The Inbound Connector's `configFrom(env)` calls `Load`, which reports every problem at once (rules
  only once every variable is valid), then reads each value with `.From(vals)`; `main` passes
  `settings.OS()`. For the Outbound Connector, `nexushost` calls `Load` and passes the values to
  `Connector.New`.

**`nexus-connector-shared/`** (the same in every Go connector repo; see its README)
- `connector`: the contract between a connector and its host, `Connector` (`Command`, `Settings`,
  `New`) and `Instance` (`Register`, `Wait`, `Report`, `Close`).
- `nexushost`: runs a `Connector` as the Outbound Connector. `Program(conn)` is every variable it
  reads (the "Nexus service" section with `NEXUS_TASK_QUEUE`, the connector's sections, Temporal),
  for configui and gendocs; `Main(conn)` is the whole `main`, built on `startup`.
- `callplugin`: the calling plugin, a worker plugin whose interceptor puts a service's endpoint in
  each workflow's and activity's context; `Endpoint` and `ActivityEndpoint` read it back.
- `startup`: the Inbound Connector's `main`, and `nexushost`, are `startup.New`, `Config(err)` for its settings, `Temporal()` (client
  options from `temporalclient.Options`, then the dial, then `DescribeNamespace`: a namespace Temporal
  says doesn't exist is a problem), `Problems()` (every problem in one error,
  exit), the startup report, then `Ready(ctx, waits...)`: the payload codec first, then
  `kafka.ConnectAtStartup`. `ErrStopped` means interrupted while waiting: stop quietly.
- `temporalclient.Options(env)`: envconfig from env (TEMPORAL_* and the profile file), an error
  if neither sets the namespace (no default), then `codec.Apply`. `Section` is the report's Temporal section.
- `report`: `Format`, `Section`, `Setting`, `Env` (marks defaults) for the startup reports.
- `logging`: `LOG_LEVEL` and `LOG_FORMAT` (`Section`, in both programs' settings, so `Load` reports
  a bad value), `New`, and `Install` (`slog.SetDefault`, stderr), called first by the Inbound
  Connector's `main` and `nexushost.Main`. `startup.Temporal` gives the client
  `log.NewStructuredLogger(s.Logger)`, so SDK lines share the format. The startup report and the
  can't-start problems are written to stderr as plain text, not through slog.
- `deadline`: a call's time limit, for Outbound Connectors whose calls run as standalone
  activities. This repo's Outbound Connector doesn't use it.
- `settings`: `Program`, `Load(env)`, `Define`/`Typed`, `Env` (`OS()` or `Map`), and `Markdown` for
  the docs tables.

**`nexus-connector-shared/nexussend`** (no Kafka code)
- `Nexus` starts operations with `USE_EXISTING` and `REJECT_DUPLICATE`: an ID is never run twice,
  even if its operation failed. `NexusOperationExecutionAlreadyStarted` counts as sent;
  `refusedAsTooLarge` maps the server's size refusal to `ErrTooLarge`.
- `Retrying` retries every error but `ErrTooLarge` forever, with `Backoff`, until ctx
  ends. A retry never runs a closed operation again.

**`nexus-connector-shared/codec`**
- `Apply(env, &opts)`, called by `temporalclient.Options` after the namespace is final, wraps the data
  converter in `PayloadCodecs` (compiled in) and a remote codec for `TEMPORAL_CODEC_ENDPOINT` or
  the profile's codec section, with `X-Namespace` and `TEMPORAL_CODEC_AUTH`, and sets a failure
  converter on it with `EncodeCommonAttributes` (the SDK's default ignores the data converter). Not envconfig's
  `IncludeRemoteCodec`.
- `WaitAtStartup` round-trips a test payload (`Check`) until it works, after the startup report;
  `Describe` is the report's `payload codec` line. `ErrUnchanged`: a codec that encodes nothing.

**`configui/`**
- The setup page, never imported by either program. The page is `nexus-connector-shared/configui`
  (it renders only from `/api/settings`; its own tests use made-up programs); this repo's
  `main.go` runs it and `connector.go` lists the two programs and their Kafka checks (`checkKafka`, `checkConsumers`). A test runs against a `settings.Map` built from the process's environment
  with the page's values in place of every variable the program owns; nothing calls `os.Setenv`.
- `GET /api/settings`: the programs and the environment's values. Secrets are sent only as set or
  not set. `POST /api/test`: the Settings, Temporal and Kafka checks; secret values are redacted
  from every message.
- `connector.go`: the Outbound Connector's Check runs `checkKafka` per allowed topic; the Inbound
  Connector's is `checkConsumers` (resolved consumers, each endpoint looked up with its own Temporal
  client from `temporalclient.Options`, then Kafka per consumer), so the shared page's API is
  unchanged. The shared page renders `settings.Variable`'s `Multiline`, `Example` and `HelpURL`.
- `localOnly` refuses a non-localhost `Host` and non-JSON POSTs, so other sites can't use it
  through the browser.
- `kafka.ReadLast` (`kafka/last.go`) reads each partition's last offset with no consumer group,
  and keeps the message with the latest timestamp; on a tie, the higher partition. If every
  partition ends in a transaction marker (a transactional producer's topic), it finds nothing by
  the deadline and returns `ErrNoneAtEnd`, which the Check reports as passed: it connected and read
  without error. An empty topic passes too.
- `configui/gendocs` writes docs/setup.md's tables between the `settings:start` and `settings:end`
  markers (`make docs`); its test fails if they are stale.

**`test/`** (test only)
- `testenv`: kfake plus a dev server with both namespaces.
- `nexuscaller`: `WriterWorkflow` writes one message to a topic with the calling plugin
  (`kafkacaller.Write`; the worker adds `kafkacaller.Plugin(Endpoint)`); `DirectWriterWorkflow` does the same with a Nexus client on `WriterInput.Endpoint`.
  The starter's `write` command (`-topic`, `-direct`, `-endpoint` with `-direct`, exactly one
  message, or `-bytes-file` to write a file's bytes as `valueBytes`) starts one.
- `inboundreceiver`: the example receiver. `ReceiveWorkflow(ctx, kafkaapi.ReceiveInput)` logs the
  message's value (or, for `valueBytes`, its length in bytes), with workflow ID `kafka-message-<Nexus request ID>`.
- `nexus-connector-shared/test/encryption`: the demo AES-GCM codec (`DEMO_ENCRYPTION_KEY`) and `codecserver`. The caller and the
  receiver use it in blocks marked `BEGIN ENCRYPTION (optional)` / `END ENCRYPTION (optional)`, plus
  an import marked `ENCRYPTION (optional)`; deleting them leaves working code.
- `kafka/`: docker-compose, `.env`, `consumers.json` (the demo's two inbound consumers), plus seed,
  produce, consume, and configui scripts. Seed creates `customers`, `orders` and `dead-letters`, and
  writes 10 messages to `customers` and 3 to `orders`.

### Testing notes

- kfake sometimes answers a fetch only when the client's 5-second fetch wait ends, even with
  records available, so a test waiting for a message needs a timeout longer than 5 seconds.
