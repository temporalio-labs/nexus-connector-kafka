# Setup

How to configure and run the Kafka connector's two programs: the Inbound Connector and the Outbound
Connector. For a guided walkthrough with a local dev server and Docker Kafka, see
[Testing](testing.md).

## Prerequisites

- **Go 1.26** or later.
- **Temporal CLI 1.9.1** or later (it includes Temporal Server 1.32). Check with
  `temporal --version`.
- **Docker**, for the local Kafka (if using the demo setup).

## Run the Inbound Connector

The Inbound Connector streams every message from one or more Kafka topics into Temporal as it
arrives. Each topic is a **consumer**: for each, it joins a consumer group and starts one standalone
Nexus operation per message, one message at a time, through the consumer's Nexus endpoint.

### 1. Implement the receiver

Implement `KafkaMessageReceiver.receive` — a Nexus service you write, in any Temporal SDK. Its
input is `ReceiveInput`, an object with one field, `value`: the message's value as a string, and
nothing else (no topic, key, headers or offset), so it needs to know nothing about Kafka (schema in
`kafka.nexusrpc.yaml`; Go types in `generated/kafkaapi`). A null value (tombstone) or an empty one arrives
as `""`. A message whose value isn't valid UTF-8 is never sent: it goes to the dead-letter topic.
Its output, `ReceiveOutput`, is empty. Back it with a workflow so the work is durable.
`test/inboundreceiver/main.go` is a working Go example to copy. One receiver can serve several
consumers, or each consumer can have its own; the receiver can't tell which topic a message came from,
so give consumers whose messages need different handling their own receivers.

Make the receiver idempotent. Delivery is at least once: a message read again gets the same
operation ID, so it never starts a second operation. Base the workflow ID on the Nexus request ID,
which is the same on every attempt to start one operation, as the example does.

### 2. Create the dead-letter topics

For each consumer, create a topic in Kafka for undeliverable messages, or plan to set
`deleteDeadLetters` to `true`. A consumer needs one or the other, not both. Consumers can share a
dead-letter topic, but it can't be a topic any consumer streams.

### 3. Create the Nexus endpoints

One per receiver:

```bash
temporal operator nexus endpoint create \
  --name <endpoint> \
  --target-namespace <receiver namespace> \
  --target-task-queue <receiver task queue>
```

On Temporal Cloud, create it in the Cloud UI or with `tcld`, and allow the Inbound Connector's
namespace to call it.

### 4. Write the consumers, set environment variables and run

The consumers are JSON, in `INBOUND_CONFIG` or in a file named by `INBOUND_CONFIG_FILE`. See
[Inbound consumers](#inbound-consumers). The smallest has one consumer:

```json
{"consumers": [{"topic": "orders", "endpoint": "orders-receiver", "group": "orders-reader",
  "service": "KafkaMessageReceiver", "operation": "receive", "deadLetterTopic": "orders-dlq"}]}
```

| Variable | Set it to |
|---|---|
| `KAFKA_BROKERS` | Your Kafka brokers, comma-separated `host:port`. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Your Kafka username and password, if your Kafka needs a login. See [Connecting to Kafka](#connecting-to-kafka). |
| `KAFKA_TLS` | `true` if your Kafka needs encrypted connections, as hosted Kafka services do. |
| `INBOUND_CONFIG` or `INBOUND_CONFIG_FILE` | The consumers, as JSON, or the path of a file holding them. Exactly one. |
| `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE` | Your Temporal server and namespace, such as `connectors` (required: no default), plus `TEMPORAL_API_KEY` for Temporal Cloud. The namespace needs standalone Nexus operations. |

To work them out and test them in a browser first, use the
[setup page](#work-out-your-settings-in-a-browser). Every variable the Inbound Connector reads is in
[Environment variables](#environment-variables).

Then run:

```bash
export TEMPORAL_NAMESPACE=connectors
go run ./inbound
# or build first: go build -o bin/ ./inbound && ./bin/inbound
```

The Inbound Connector waits until Kafka has every consumer's topic and dead-letter topic before it
starts any consumer. If one consumer stops on an error, the others stop too, every consumer group is
left, and the process exits with an error, for your process manager to restart. Changing the consumers
takes a restart.

Each consumer reads one message at a time and starts roughly one operation per round trip to
Temporal. Scale out by running more Inbound Connectors with the same consumers, up to one per
partition of the busiest topic. Every process runs every consumer; Inbound Connectors with the same consumers share each
consumer's Kafka consumer group (its `group`). To give a busy topic processes of its own, run it
in a separate deployment with its own consumers.

## Run the Outbound Connector

The Outbound Connector serves `KafkaService` with a `write` operation. Each write names its topic,
which must be one the Outbound Connector allows (`KAFKA_TOPICS`). To consume a topic, use the
Inbound Connector.

### 1. Set environment variables and run

| Variable | Set it to |
|---|---|
| `KAFKA_BROKERS` | Your Kafka brokers, comma-separated `host:port`. |
| `KAFKA_TOPICS` | The topics callers may write to, comma-separated exact names. A write to any other topic fails as a bad request and writes nothing. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | Your Kafka username and password, if your Kafka needs a login. See [Connecting to Kafka](#connecting-to-kafka). |
| `KAFKA_TLS` | `true` if your Kafka needs encrypted connections, as hosted Kafka services do. |
| `NEXUS_TASK_QUEUE` | The task queue to serve, such as `nexus-connector-kafka` (required: no default). Give each Outbound Connector in a namespace its own. |
| `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE` | Your Temporal server and namespace, such as `connectors` (required: no default), plus `TEMPORAL_API_KEY` for Temporal Cloud. The Outbound Connector needs no special server feature. |

Everyone who can call the endpoint can write to every topic on the list. For callers with
different access, run separate Outbound Connectors, each with its own `KAFKA_TOPICS` and
`NEXUS_TASK_QUEUE`, behind endpoints of their own. Every listed topic must exist when the Outbound
Connector starts; topics Kafka marks internal are refused. Changing the list takes a restart.

To work them out and test them in a browser first, use the [setup
page](#work-out-your-settings-in-a-browser). Every variable the Outbound Connector reads is in
[Environment variables](#environment-variables).

Then run:

```bash
export TEMPORAL_NAMESPACE=connectors NEXUS_TASK_QUEUE=nexus-connector-kafka
go run ./outbound
# or build first: go build -o bin/ ./outbound && ./bin/outbound
```

### 2. Create the Nexus endpoint

Target the Outbound Connector's namespace and `NEXUS_TASK_QUEUE` exactly.

```bash
temporal operator nexus endpoint create \
  --name <endpoint> \
  --target-namespace connectors \
  --target-task-queue nexus-connector-kafka \
  --description-file ./endpoint-description.md
```

## Starting Temporal

The Inbound Connector's namespace needs standalone Nexus operations, a dynamic config value on a
dev server. The Outbound Connector needs no special server feature.

```bash
temporal server start-dev \
  --dynamic-config-value nexusoperation.enableStandalone=true \
  --namespace connectors \
  --namespace kafka-test
```

The `connectors` namespace is where the Inbound Connector and the Outbound Connector run.
`kafka-test` is where test programs run. On Temporal Cloud, confirm with Temporal that standalone
Nexus operations are enabled for the Inbound Connector's namespace.

## Work out your settings in a browser

To work out the variables in a form and test them before starting either program, run:

```bash
make configui    # or: go run ./configui --addr localhost:8090
```

and open <http://localhost:8090>. Choose the Inbound Connector or the Outbound Connector at the top.
The page shows every variable in [Environment variables](#environment-variables) with its help and
default, and the value set in the terminal you started it from. Secrets (`KAFKA_PASSWORD`,
`TEMPORAL_API_KEY`) show only as set or not set; a secret you type is used for the test only, never
shown again or saved. **Test** checks:

- **Settings**: every variable, as the program checks them at startup, listing every problem at
  once.
- **Temporal**: it connects as the program would, then checks that the namespace exists. For the
  Outbound Connector, it checks that a Nexus endpoint targets the namespace and `NEXUS_TASK_QUEUE`,
  and shows the command to create one if none does.
- **Kafka** (Outbound Connector): for each topic in `KAFKA_TOPICS`, it connects with the programs'
  own Kafka code, finds the topic, and reads its last message, without joining a consumer group or
  committing anything. A failure shows Kafka's whole error.
- **Consumers** (Inbound Connector), once the consumers are valid: every consumer as resolved, with its
  defaults filled in; that each consumer's endpoint exists, and where it leads; then, for each consumer,
  its topic and last message, as above, and that its dead-letter topic exists.

`INBOUND_CONFIG` is a text area with an **Insert example** button, which fills in an example with
two consumers, and a link to [Inbound consumers](#inbound-consumers).

The page ends with the `export` lines to set, with a `<set NAME>` placeholder for each secret. It
never changes the program's environment, and it only answers on localhost, since it handles
credentials.

To try it against a local Kafka, run `test/kafka/scripts/configui.sh` from the repository root
(requires Docker): it starts the local Kafka, seeds it, writes one more message to be the topic's
last, and runs the page with the local Kafka's settings filled in. See [Testing](testing.md) for the
full demo.

## Connecting to Kafka

Kafka has two separate settings, and your Kafka may need both: whether the connection is
encrypted (TLS), and how the program logs in. Whoever runs your Kafka can tell you which it uses,
or look at the settings of a client that already connects (`security.protocol` and
`sasl.mechanism` in a Java client's properties).

**Encryption (TLS).** Set `KAFKA_TLS=true` if your Kafka needs it, as hosted Kafka services such as
Confluent Cloud, AWS MSK, Aiven and Azure Event Hubs do. If your brokers' certificates come from
your company's own certificate authority rather than a public one, set
`KAFKA_TLS_SERVER_CA_CERT_PATH` to its certificate; this turns TLS on by itself.

**Logging in.** Choose the one your Kafka uses:

| Your Kafka logs in with | Set |
|---|---|
| Nothing | Nothing. |
| A username and password | `KAFKA_USERNAME`, `KAFKA_PASSWORD`, and `KAFKA_SASL_MECHANISM` to how Kafka checks them: `SCRAM-SHA-256` (the default), `SCRAM-SHA-512` (AWS MSK, Strimzi), or `PLAIN` (Confluent Cloud API keys, Azure Event Hubs). |
| A client certificate (mTLS) | `KAFKA_TLS_CLIENT_CERT_PATH` and `KAFKA_TLS_CLIENT_KEY_PATH`, the certificate and its private key, as PEM files. This turns TLS on by itself. |

`PLAIN` sends the password as it is, so use it only with TLS.

For example, Confluent Cloud:

```bash
export KAFKA_BROKERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
export KAFKA_TLS=true
export KAFKA_SASL_MECHANISM=PLAIN
export KAFKA_USERNAME=<API key>
export KAFKA_PASSWORD=<API secret>
```

The startup report shows the login method and whether TLS is on. If Kafka refuses the connection,
see [Troubleshooting](troubleshooting.md#reading-startup-logs).

Not supported yet: AWS IAM (MSK's own login), OAuth, and Kerberos.

## Connecting to Temporal Cloud

Both programs connect to Temporal the way the `temporal` CLI does: set `TEMPORAL_ADDRESS` to your
namespace's gRPC endpoint, `TEMPORAL_NAMESPACE` to your namespace name, and `TEMPORAL_API_KEY`
to an API key. The CLI's profile file and the other `TEMPORAL_*` variables in the
[Temporal tables](#environment-variables) also work.

The namespace has no default: set `TEMPORAL_NAMESPACE` or the profile file's `namespace`, or the
program won't start; the variable wins if both are set. Any name works, including `default`. These
docs use `connectors`.

Nexus connectors can share a namespace. They are kept apart by task queue: each serves its own
(here `NEXUS_TASK_QUEUE`, such as `nexus-connector-kafka`, also required). Two Outbound Connectors
in one namespace, such as one per group of callers, need different `NEXUS_TASK_QUEUE` values.
Neither has a default, so a missing setting can't silently send work to another deployment's
namespace or share its task queue.

The Inbound Connector's namespace needs **standalone Nexus operations**. Confirm with Temporal
that they are enabled for your namespace before running it. The Outbound Connector needs no special
server feature.

## Inbound consumers

The Inbound Connector's topics, and how each is delivered, are JSON: in `INBOUND_CONFIG`, or in a
file named by `INBOUND_CONFIG_FILE` (set exactly one). A file is easier to keep in version control
and to mount from a secret or config map; the variable is handy for a one-off.

The JSON has a `defaults` section, then `consumers`, one per topic. A consumer takes each setting from
itself, else from `defaults`, else from the built-in default in the table below. `topic`,
`endpoint` and `group` go on each consumer, never in `defaults`. `service` and `operation` have no
built-in default: set them on each consumer or in `defaults`. An empty string (`""`) or `null` is the same as
leaving the field out. A consumer that sets `deadLetterTopic` or `deleteDeadLetters` replaces the other
from `defaults`, so one consumer can delete its dead letters while the rest send them to a topic.
Parsing is strict: an unknown key, or a value of the wrong type, is an error, and every problem is
reported at once, each naming its consumer (`consumers[1] (customers): ...`). Durations are strings, such
as `"1s"` or `"24h"`.

**Consumer groups.** Every consumer sets its `group`, used as it is; there is no default, so a
missing setting can't silently share a consumer group with another deployment. Inbound Connectors
with the same consumer and group share the group and split its partitions. No two consumers may have the
same group, and no topic may be in two consumers.

This example is also the setup page's **Insert example**: `defaults` lists every field that can
have a default, with its built-in value (`service` and `operation`, which have none, name the
contract's); the first consumer has only what can't come from `defaults`;
the second sets every field, clearing the default dead-letter topic so that `deleteDeadLetters` can
be on.

```json
{
  "defaults": {
    "service": "KafkaMessageReceiver",
    "operation": "receive",
    "startFrom": "oldest",
    "deadLetterTopic": "dead-letters",
    "deleteDeadLetters": false,
    "operationTimeout": "24h"
  },
  "consumers": [
    { "topic": "orders", "endpoint": "orders-receiver", "group": "orders-reader" },
    {
      "topic": "customers",
      "endpoint": "customers-receiver",
      "group": "customers-reader",
      "service": "KafkaMessageReceiver",
      "operation": "receive",
      "startFrom": "newest",
      "deadLetterTopic": "",
      "deleteDeadLetters": true,
      "operationTimeout": "1h"
    }
  ]
}
```

The fields (generated from `setup/consumers.go` with `make docs`):

<!-- consumers:start -->
| Field | In `defaults` | Default | Meaning |
|---|---|---|---|
| `topic` | no: on each consumer | required | The topic to stream. Each topic is in one consumer only. |
| `endpoint` | no: on each consumer | required | The Nexus endpoint the consumer delivers messages to, one operation per message. It routes to the receiver you implement, `KafkaMessageReceiver.receive`, whose input is `{"value": ...}`, the message's value as a string and nothing else. |
| `group` | no: on each consumer | required | The consumer group the consumer joins, used as is. Inbound Connectors with the same group share the topic's partitions. Don't share it with any other consumer, or with an Inbound Connector in another environment; no two consumers may use the same group. |
| `service` | yes | required | The Nexus service the receiver serves, such as `KafkaMessageReceiver`, the contract's name. Set it on the consumer or in `defaults`. |
| `operation` | yes | required | The operation started for each message, such as `receive`, the contract's name. Its input is `{"value": ...}`, the message's value as a string; its output is ignored. Set it on the consumer or in `defaults`. |
| `startFrom` | yes | `oldest` | Where a consumer group with no committed offset starts reading a partition: `oldest`, every message still in the topic, or `newest`, only messages written from then on. See [How it works](how-it-works.md#where-reading-starts). |
| `deadLetterTopic` | yes | none | An existing topic, not one any consumer streams, for messages that can't be delivered: a value that isn't valid UTF-8, or one too large for an operation's input. Set this or `deleteDeadLetters`, not both. On a consumer, either one replaces the other from `defaults`. |
| `deleteDeadLetters` | yes | `false` | `true` to log and skip messages that can't be delivered (a value that isn't valid UTF-8, or too large), instead of writing them to `deadLetterTopic`. |
| `operationTimeout` | yes | `"24h"` | How long each operation may take, such as `"30m"` or `"24h"`. More than 0. |
<!-- consumers:end -->

## Environment variables

Set these where each program runs. The [setup page](#work-out-your-settings-in-a-browser) shows
the same lists and tests your values. The tables below are generated from `setup/settings.go` and,
for the Kafka variables both programs share, `setup/kafka.go`, with `make docs`: change a variable
there, not here.

<!-- settings:start -->
**Inbound Connector** (`go run ./inbound`):

### Kafka

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `KAFKA_BROKERS` | yes |  | The Kafka brokers to connect to, as a comma-separated list of `host:port`, such as `broker1:9092,broker2:9092`. One reachable broker is enough to find the rest. |
| `KAFKA_USERNAME` |  | none: no login | Your Kafka username, if Kafka needs a login. Leave it and `KAFKA_PASSWORD` unset if it doesn't. See [Connecting to Kafka](#connecting-to-kafka). |
| `KAFKA_PASSWORD` (secret) |  | none | The password for `KAFKA_USERNAME`. The startup report shows only whether it is set. |
| `KAFKA_SASL_MECHANISM` |  | SCRAM-SHA-256 | How Kafka checks `KAFKA_USERNAME` and `KAFKA_PASSWORD`: `SCRAM-SHA-256`, `SCRAM-SHA-512` (AWS MSK), or `PLAIN` (Confluent Cloud, Azure Event Hubs). `PLAIN` sends the password as it is, so use it with TLS. |
| `KAFKA_TLS` |  | on if any KAFKA_TLS_*_PATH is set, else off | `true` to connect to Kafka with TLS (encrypted), as most hosted Kafka services require. The system's certificate authorities check the brokers' certificates unless `KAFKA_TLS_SERVER_CA_CERT_PATH` is set. |
| `KAFKA_TLS_SERVER_CA_CERT_PATH` |  | the system's | The path to the certificate (PEM) of the authority that signed the brokers' certificates, if it isn't a public one. Turns on TLS. |
| `KAFKA_TLS_CLIENT_CERT_PATH` |  | none | For mTLS: the path to the client certificate (PEM) the program logs in with, with `KAFKA_TLS_CLIENT_KEY_PATH`. Turns on TLS. |
| `KAFKA_TLS_CLIENT_KEY_PATH` |  | none | For mTLS: the path to the client certificate's private key (PEM), with `KAFKA_TLS_CLIENT_CERT_PATH`. |
| `KAFKA_CLIENT_LOG_LEVEL` |  | warn | How much the Kafka client library (franz-go) logs, in the program's log; at `warn`, failed connections to brokers, failed logins and consumer group errors, which show why the program stopped making progress: `error`, `warn`, `info` or `debug`; `info` and `debug` log much more, for chasing a problem. |

### Inbound Connector

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `INBOUND_CONFIG` | unless INBOUND_CONFIG_FILE is set |  | The consumers, as JSON: a `defaults` section, then `consumers`, one per topic, each with its `topic` and `endpoint` and any setting that differs from `defaults`. Set this or `INBOUND_CONFIG_FILE`, not both. See [Inbound consumers](#inbound-consumers). |
| `INBOUND_CONFIG_FILE` | unless INBOUND_CONFIG is set |  | The path to a file holding the consumers, as `INBOUND_CONFIG` would. Set this or `INBOUND_CONFIG`, not both. |
| `INBOUND_STATUS_INTERVAL` |  | 5m | When nothing has been delivered for this long, such as `5m` or `1h`, the Inbound Connector logs a status line for each consumer saying which partitions it has and when it last delivered, and again each interval after, so a quiet topic can be told apart from a stalled Inbound Connector. `0` to turn it off. |

### Temporal

gRPC headers sent with every call to Temporal: `TEMPORAL_GRPC_META_<NAME>` sends header `<name>`, lower case with `-` for `_`. Shown as secrets, since a header can hold credentials.

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `TEMPORAL_ADDRESS` |  | localhost:7233 | The Temporal frontend's `host:port`; for Temporal Cloud, the namespace's gRPC endpoint. The Temporal SDK's `envconfig` reads this and every variable below as the `temporal` CLI does: each one that is set overrides the profile file's value. See [Connecting to Temporal Cloud](#connecting-to-temporal-cloud). |
| `TEMPORAL_NAMESPACE` | unless the profile file sets it |  | The namespace the Inbound Connector runs in. It needs standalone Nexus operations enabled. There is no default: the Inbound Connector won't start unless this or the profile file sets it. |
| `TEMPORAL_API_KEY` (secret) |  | none | An API key, for a Temporal Cloud namespace that uses API key authentication. Turns on TLS unless `TEMPORAL_TLS` is `false`. |
| `TEMPORAL_PROFILE` |  | default | The profile to read from the profile file. If it is set and the file has no such profile, the program can't connect; `default` may be missing. |
| `TEMPORAL_CONFIG_FILE` |  | temporalio/temporal.toml in the user's config directory | The profile file, which `temporal config set` writes. A missing file is fine: only the variables apply. The user's config directory is `~/.config` on Linux (or `$XDG_CONFIG_HOME`) and `~/Library/Application Support` on macOS. |
| `TEMPORAL_TLS` |  | on with an API key or any TLS setting, else off | `true` or `1` to connect with TLS, `false` or `0` not to. Any other value is ignored. |
| `TEMPORAL_TLS_CLIENT_CERT_PATH` |  | none | The path to the client certificate for mTLS, with `TEMPORAL_TLS_CLIENT_KEY_PATH`. |
| `TEMPORAL_TLS_CLIENT_CERT_DATA` |  | none | The client certificate for mTLS itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_KEY_DATA`. |
| `TEMPORAL_TLS_CLIENT_KEY_PATH` |  | none | The path to the client certificate's private key, with `TEMPORAL_TLS_CLIENT_CERT_PATH`. |
| `TEMPORAL_TLS_CLIENT_KEY_DATA` (secret) |  | none | The client certificate's private key itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_CERT_DATA`. |
| `TEMPORAL_TLS_SERVER_CA_CERT_PATH` |  | the system's | The path to the CA certificate to verify the server with, for a server whose certificate the system doesn't trust. |
| `TEMPORAL_TLS_SERVER_CA_CERT_DATA` |  | the system's | The CA certificate itself, in PEM, instead of a path. |
| `TEMPORAL_TLS_SERVER_NAME` |  | the address's host | The name to expect on the server's certificate, and to send as SNI. |
| `TEMPORAL_TLS_DISABLE_HOST_VERIFICATION` |  | false | `true` or `1` to accept a server certificate that doesn't name the host. For testing only. |
| `TEMPORAL_CLIENT_AUTHORITY` |  | the address | The `:authority` header to send, for a proxy or load balancer that routes on it. |
| `TEMPORAL_CODEC_ENDPOINT` |  | none: payloads are not encoded | A payload codec server, such as `https://codec.example.com`, to encrypt every payload the program sends to Temporal and decrypt every payload it reads, so data reaches Temporal only encrypted. The same codec server the Temporal UI uses works. The program checks it at startup and waits for it. See [Encryption](encryption.md). |
| `TEMPORAL_CODEC_AUTH` (secret) |  | none | The `Authorization` header value to send to `TEMPORAL_CODEC_ENDPOINT`, such as `Bearer <token>`. |
| `TEMPORAL_GRPC_META_<NAME>` (secret) |  |  | The header's value. |

### Network

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTPS_PROXY` |  | none | *Read by gRPC from the process's environment; also as `https_proxy` when unset or empty.* The proxy for the program's connection to Temporal, such as `http://proxy.example:8080`, or `http://user:password@proxy.example:8080` for a proxy that asks for a password. Kafka brokers are always reached directly, never through it. Connections to `localhost` and loopback addresses never use a proxy. |
| `NO_PROXY` |  | none | *Read by gRPC from the process's environment; also as `no_proxy` when unset or empty.* Hosts the connection to Temporal reaches without `HTTPS_PROXY`: a comma-separated list of domains (each with its subdomains; with a leading `.`, subdomains only), IP addresses or CIDR ranges, each optionally with a port, or `*` for every host. Kafka doesn't use it. |

**Outbound Connector** (`go run ./outbound`):

### Nexus service

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `NEXUS_TASK_QUEUE` | yes |  | The task queue the Outbound Connector polls and its Nexus endpoint targets. There is no default. Give each Outbound Connector in a namespace its own. |

### Kafka

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `KAFKA_BROKERS` | yes |  | The Kafka brokers to connect to, as a comma-separated list of `host:port`, such as `broker1:9092,broker2:9092`. One reachable broker is enough to find the rest. |
| `KAFKA_USERNAME` |  | none: no login | Your Kafka username, if Kafka needs a login. Leave it and `KAFKA_PASSWORD` unset if it doesn't. See [Connecting to Kafka](#connecting-to-kafka). |
| `KAFKA_PASSWORD` (secret) |  | none | The password for `KAFKA_USERNAME`. The startup report shows only whether it is set. |
| `KAFKA_SASL_MECHANISM` |  | SCRAM-SHA-256 | How Kafka checks `KAFKA_USERNAME` and `KAFKA_PASSWORD`: `SCRAM-SHA-256`, `SCRAM-SHA-512` (AWS MSK), or `PLAIN` (Confluent Cloud, Azure Event Hubs). `PLAIN` sends the password as it is, so use it with TLS. |
| `KAFKA_TLS` |  | on if any KAFKA_TLS_*_PATH is set, else off | `true` to connect to Kafka with TLS (encrypted), as most hosted Kafka services require. The system's certificate authorities check the brokers' certificates unless `KAFKA_TLS_SERVER_CA_CERT_PATH` is set. |
| `KAFKA_TLS_SERVER_CA_CERT_PATH` |  | the system's | The path to the certificate (PEM) of the authority that signed the brokers' certificates, if it isn't a public one. Turns on TLS. |
| `KAFKA_TLS_CLIENT_CERT_PATH` |  | none | For mTLS: the path to the client certificate (PEM) the program logs in with, with `KAFKA_TLS_CLIENT_KEY_PATH`. Turns on TLS. |
| `KAFKA_TLS_CLIENT_KEY_PATH` |  | none | For mTLS: the path to the client certificate's private key (PEM), with `KAFKA_TLS_CLIENT_CERT_PATH`. |
| `KAFKA_CLIENT_LOG_LEVEL` |  | warn | How much the Kafka client library (franz-go) logs, in the program's log; at `warn`, failed connections to brokers, failed logins and consumer group errors, which show why the program stopped making progress: `error`, `warn`, `info` or `debug`; `info` and `debug` log much more, for chasing a problem. |

### Outbound Connector

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `KAFKA_TOPICS` | yes |  | The topics callers may write to, as a comma-separated list of exact names, such as `orders,billing`. A write names its topic; one not on this list is refused as a bad request (`BAD_REQUEST`) and nothing is written. Every topic must exist when the Outbound Connector starts. Topics Kafka marks internal are refused. |

### Network

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTPS_PROXY` |  | none | *Read by gRPC from the process's environment; also as `https_proxy` when unset or empty.* The proxy for the program's connection to Temporal, such as `http://proxy.example:8080`, or `http://user:password@proxy.example:8080` for a proxy that asks for a password. Kafka brokers are always reached directly, never through it. Connections to `localhost` and loopback addresses never use a proxy. |
| `NO_PROXY` |  | none | *Read by gRPC from the process's environment; also as `no_proxy` when unset or empty.* Hosts the connection to Temporal reaches without `HTTPS_PROXY`: a comma-separated list of domains (each with its subdomains; with a leading `.`, subdomains only), IP addresses or CIDR ranges, each optionally with a port, or `*` for every host. Kafka doesn't use it. |

### Temporal

gRPC headers sent with every call to Temporal: `TEMPORAL_GRPC_META_<NAME>` sends header `<name>`, lower case with `-` for `_`. Shown as secrets, since a header can hold credentials.

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `TEMPORAL_ADDRESS` |  | localhost:7233 | The Temporal frontend's `host:port`; for Temporal Cloud, the namespace's gRPC endpoint. The Temporal SDK's `envconfig` reads this and every variable below as the `temporal` CLI does: each one that is set overrides the profile file's value. See [Connecting to Temporal Cloud](#connecting-to-temporal-cloud). |
| `TEMPORAL_NAMESPACE` | unless the profile file sets it |  | The namespace the Outbound Connector runs in. The Nexus endpoint must target it and `NEXUS_TASK_QUEUE`. There is no default: the Outbound Connector won't start unless this or the profile file sets it. |
| `TEMPORAL_API_KEY` (secret) |  | none | An API key, for a Temporal Cloud namespace that uses API key authentication. Turns on TLS unless `TEMPORAL_TLS` is `false`. |
| `TEMPORAL_PROFILE` |  | default | The profile to read from the profile file. If it is set and the file has no such profile, the program can't connect; `default` may be missing. |
| `TEMPORAL_CONFIG_FILE` |  | temporalio/temporal.toml in the user's config directory | The profile file, which `temporal config set` writes. A missing file is fine: only the variables apply. The user's config directory is `~/.config` on Linux (or `$XDG_CONFIG_HOME`) and `~/Library/Application Support` on macOS. |
| `TEMPORAL_TLS` |  | on with an API key or any TLS setting, else off | `true` or `1` to connect with TLS, `false` or `0` not to. Any other value is ignored. |
| `TEMPORAL_TLS_CLIENT_CERT_PATH` |  | none | The path to the client certificate for mTLS, with `TEMPORAL_TLS_CLIENT_KEY_PATH`. |
| `TEMPORAL_TLS_CLIENT_CERT_DATA` |  | none | The client certificate for mTLS itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_KEY_DATA`. |
| `TEMPORAL_TLS_CLIENT_KEY_PATH` |  | none | The path to the client certificate's private key, with `TEMPORAL_TLS_CLIENT_CERT_PATH`. |
| `TEMPORAL_TLS_CLIENT_KEY_DATA` (secret) |  | none | The client certificate's private key itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_CERT_DATA`. |
| `TEMPORAL_TLS_SERVER_CA_CERT_PATH` |  | the system's | The path to the CA certificate to verify the server with, for a server whose certificate the system doesn't trust. |
| `TEMPORAL_TLS_SERVER_CA_CERT_DATA` |  | the system's | The CA certificate itself, in PEM, instead of a path. |
| `TEMPORAL_TLS_SERVER_NAME` |  | the address's host | The name to expect on the server's certificate, and to send as SNI. |
| `TEMPORAL_TLS_DISABLE_HOST_VERIFICATION` |  | false | `true` or `1` to accept a server certificate that doesn't name the host. For testing only. |
| `TEMPORAL_CLIENT_AUTHORITY` |  | the address | The `:authority` header to send, for a proxy or load balancer that routes on it. |
| `TEMPORAL_CODEC_ENDPOINT` |  | none: payloads are not encoded | A payload codec server, such as `https://codec.example.com`, to encrypt every payload the program sends to Temporal and decrypt every payload it reads, so data reaches Temporal only encrypted. The same codec server the Temporal UI uses works. The program checks it at startup and waits for it. See [Encryption](encryption.md). |
| `TEMPORAL_CODEC_AUTH` (secret) |  | none | The `Authorization` header value to send to `TEMPORAL_CODEC_ENDPOINT`, such as `Bearer <token>`. |
| `TEMPORAL_GRPC_META_<NAME>` (secret) |  |  | The header's value. |

<!-- settings:end -->
