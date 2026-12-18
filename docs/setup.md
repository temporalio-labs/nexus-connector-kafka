# Setup

How to configure and run the Kafka connector's two programs, the Inbound Connector and the Outbound
Connector. To try both locally first, with a dev server and Docker Kafka, see [Testing](testing.md).

Most settings have defaults you can keep. The [setup page](#test-your-settings) tests your
configuration before you run anything, and each program checks its settings at startup and lists
every problem at once.

## Prerequisites

- **Go 1.26** or later.
- **Temporal CLI 1.9.1** or later (Temporal Server 1.32) for a local dev server, or Temporal Cloud.
- **Docker**, for the local Kafka in the demo.

## Run the Inbound Connector

The Inbound Connector reads one or more Kafka topics. Each topic is a **consumer**: it joins a
consumer group and starts one Nexus operation per message, through the consumer's Nexus endpoint.

### 1. Implement the receiver

Implement `KafkaMessageReceiver.receive`, a Nexus service you write in any Temporal SDK. Its input
is `ReceiveInput`: the message's value as a string in `value`, or, if the consumer sets
`byteValues` to `true`, as bytes in `valueBytes` (base64 in JSON). Never both; an empty or null
value is `""` in either. Its output, `ReceiveOutput`, is empty. The schema is in
[`clients/kafka.nexusrpc.yaml`](../clients/kafka.nexusrpc.yaml); generated types are in [`clients/`](../clients/README.md).
[`test/inboundreceiver/main.go`](../test/inboundreceiver/main.go) is a working Go example to copy.

- **Back it with a workflow**, so the work is durable.
- **Make it idempotent.** Delivery is at least once. Base the workflow ID on the Nexus request ID,
  which is the same on every attempt to start one operation, as the example does.
- The receiver gets only the value: not the topic, key, headers or offset. One receiver can serve
  several consumers, but can't tell them apart, so put anything it needs in the value.

### 2. Create the dead-letter topics

Messages that can't be delivered (one too large for an operation, or, without `byteValues`, a
value that isn't valid UTF-8 text) go to a dead-letter topic. Create one in Kafka, or set the consumer's
`deleteDeadLetters` to `true` to log and skip them instead. Consumers can share a dead-letter topic.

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

The consumers are JSON, in `INBOUND_CONFIG` or in a file named by `INBOUND_CONFIG_FILE` (see
[Inbound consumers](#inbound-consumers)). The smallest has one consumer:

```json
{"consumers": [{"topic": "orders", "endpoint": "orders-receiver", "group": "orders-reader",
  "service": "KafkaMessageReceiver", "operation": "receive", "deadLetterTopic": "orders-dlq"}]}
```

| Variable | Set it to |
|---|---|
| `KAFKA_BROKERS` | Your Kafka brokers, comma-separated `host:port`. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_TLS` | If your Kafka needs a login or TLS. See [Connecting to Kafka](#connecting-to-kafka). |
| `INBOUND_CONFIG` or `INBOUND_CONFIG_FILE` | The consumers, as JSON, or the path of a file holding them. |
| `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE` | Your Temporal server and namespace, such as `connectors`, plus `TEMPORAL_API_KEY` for Temporal Cloud. The namespace needs standalone Nexus operations (see [Starting Temporal](#starting-temporal)). |

Then run:

```bash
export TEMPORAL_NAMESPACE=connectors
go run ./cmd/inbound
# or build first: go build -o bin/ ./cmd/inbound && ./bin/inbound
```

**To go faster**, run more Inbound Connectors with the same consumers, up to one per partition. They
share each consumer's group, and Kafka splits the partitions between them. Changing the consumers
takes a restart.

## Run the Outbound Connector

The Outbound Connector serves `KafkaService.write`, which writes one message to a topic it allows.

### 1. Set environment variables and run

| Variable | Set it to |
|---|---|
| `KAFKA_BROKERS` | Your Kafka brokers, comma-separated `host:port`. |
| `KAFKA_TOPICS` | The topics callers may write to, comma-separated exact names. Each must exist. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD`, `KAFKA_TLS` | If your Kafka needs a login or TLS. See [Connecting to Kafka](#connecting-to-kafka). |
| `NEXUS_TASK_QUEUE` | The task queue to serve, such as `nexus-connector-kafka`. |
| `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE` | Your Temporal server and namespace, such as `connectors`, plus `TEMPORAL_API_KEY` for Temporal Cloud. |

```bash
export TEMPORAL_NAMESPACE=connectors NEXUS_TASK_QUEUE=nexus-connector-kafka
go run ./cmd/outbound
# or build first: go build -o bin/ ./cmd/outbound && ./bin/outbound
```

Everyone who can call the endpoint can write to every listed topic. For callers with different
access, run separate Outbound Connectors, each with its own `KAFKA_TOPICS`, `NEXUS_TASK_QUEUE` and
endpoint. Changing the list takes a restart.

### 2. Create the Nexus endpoint

Target the Outbound Connector's namespace and `NEXUS_TASK_QUEUE`:

```bash
temporal operator nexus endpoint create \
  --name <endpoint> \
  --target-namespace connectors \
  --target-task-queue nexus-connector-kafka \
  --description-file ./endpoint-description.md
```

Then call it from a workflow: [with the Go plugin](calling-with-plugin.md) or [through
Nexus](calling-nexus.md).

## Check it works

Send a message and see it arrive: [Testing](testing.md) demo steps
[5](testing.md#5-write-a-message-and-watch-it-arrive-terminal-6) and
[8](testing.md#8-write-to-each-topic-terminal-6). If something fails: [Troubleshooting](troubleshooting.md).

## Starting Temporal

The Inbound Connector's namespace needs standalone Nexus operations. On a dev server:

```bash
temporal server start-dev \
  --dynamic-config-value nexusoperation.enableStandalone=true \
  --namespace connectors \
  --namespace kafka-test
```

On Temporal Cloud, confirm with Temporal that standalone Nexus operations are enabled for the
Inbound Connector's namespace. The Outbound Connector needs no special server feature.

## Test your settings

```bash
make configui    # or: go run ./cmd/configui --addr localhost:8090
```

Open <http://localhost:8090> and choose the Inbound Connector or the Outbound Connector. The page
shows every variable with its help and default, filled in from the terminal you started it in. Fill
in the rest and choose **Test**: it checks your settings as the program would, connects to Temporal
and Kafka, and checks your endpoints and topics. For the consumers, **Insert example** fills in a
starting point. The page ends with the `export` lines to set. It only answers on localhost, and never
saves the secrets you type.

To try it against the local Kafka, see [Testing: try the setup page](testing.md#try-the-setup-page).

## Connecting to Kafka

Your Kafka may need encryption (TLS), a login, or both. Whoever runs your Kafka can tell you which,
or look at a client that already connects (`security.protocol` and `sasl.mechanism`).

**TLS.** Set `KAFKA_TLS=true`, as hosted Kafka services such as Confluent Cloud, AWS MSK, Aiven and
Azure Event Hubs need. If your brokers' certificates come from your company's own certificate
authority, set `KAFKA_TLS_SERVER_CA_CERT_PATH` to its certificate.

**Logging in.** Choose the one your Kafka uses:

| Your Kafka logs in with | Set |
|---|---|
| Nothing | Nothing. |
| A username and password | `KAFKA_USERNAME`, `KAFKA_PASSWORD`, and `KAFKA_SASL_MECHANISM`: `SCRAM-SHA-256` (the default), `SCRAM-SHA-512` (AWS MSK, Strimzi), or `PLAIN` (Confluent Cloud API keys, Azure Event Hubs). Use `PLAIN` only with TLS. |
| A client certificate (mTLS) | `KAFKA_TLS_CLIENT_CERT_PATH` and `KAFKA_TLS_CLIENT_KEY_PATH`, as PEM files. |

Certificate files are read when the program starts: certificates replaced on disk take effect at
the next restart.

For example, Confluent Cloud:

```bash
export KAFKA_BROKERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
export KAFKA_TLS=true
export KAFKA_SASL_MECHANISM=PLAIN
export KAFKA_USERNAME=<API key>
export KAFKA_PASSWORD=<API secret>
```

Not supported yet: AWS IAM (MSK's own login), OAuth, and Kerberos. If Kafka refuses the connection,
see [Troubleshooting](troubleshooting.md#the-program-waits-for-kafka).

## Connecting to Temporal Cloud

Both programs connect to Temporal the way the `temporal` CLI does: set `TEMPORAL_ADDRESS` to your
namespace's gRPC endpoint, `TEMPORAL_NAMESPACE` to its name, and `TEMPORAL_API_KEY` to an API key.
The CLI's profile file and the other `TEMPORAL_*` variables below also work.

The namespace and `NEXUS_TASK_QUEUE` have no defaults. Connectors can share a namespace: each
serves its own task queue.

## Inbound consumers

The Inbound Connector's consumers are JSON, in `INBOUND_CONFIG` or in a file named by
`INBOUND_CONFIG_FILE` (set exactly one). A file is easier to keep in version control.

The JSON has `defaults`, then `consumers`, one per topic. Each consumer takes a setting from itself,
else from `defaults`, else from the built-in default. `topic`, `endpoint` and `group` go on each
consumer. Durations are strings, such as `"1s"` or `"24h"`.

**Give each consumer its own `group`**, and never share it with any other Kafka consumer, or with an
Inbound Connector in another environment. Inbound Connectors with the same consumers share the group
and split its partitions.

This example is also the setup page's **Insert example**. The first consumer has only what can't
come from `defaults`; the second sets every field, deleting its dead letters instead of keeping
them.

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
| `endpoint` | no: on each consumer | required | The Nexus endpoint the consumer delivers messages to, one operation per message. It routes to the receiver you implement, `KafkaMessageReceiver.receive`, whose input is the message's value and nothing else (see `byteValues`). |
| `group` | no: on each consumer | required | The consumer group the consumer joins, used as is. Inbound Connectors with the same group share the topic's partitions. Don't share it with any other consumer, or with an Inbound Connector in another environment; no two consumers may use the same group. |
| `service` | yes | required | The Nexus service the receiver serves, such as `KafkaMessageReceiver`, the contract's name. Set it on the consumer or in `defaults`. |
| `operation` | yes | required | The operation started for each message, such as `receive`, the contract's name. Its input is the message's value (see `byteValues`); its output is ignored. Set it on the consumer or in `defaults`. |
| `startFrom` | yes | `oldest` | Where a partition starts when the consumer group has no committed offset for it, or its committed offset is no longer in the partition (retention removed it, or the topic was created again; a warning says so): `oldest`, every message still in the topic, or `newest`, only messages written from then on. `newest` is for the group's first start: once the group has a committed offset on any partition of the topic, a partition with none (one added since) starts at `oldest`, so nothing written to it is skipped. See [How it works](how-it-works.md#where-reading-starts). |
| `deadLetterTopic` | yes | none | An existing topic, not one any consumer streams, for messages that can't be delivered: one too large for an operation's input, or, unless `byteValues` is `true`, a value that isn't valid UTF-8. Set this or `deleteDeadLetters`, not both. On a consumer, either one replaces the other from `defaults`. |
| `deleteDeadLetters` | yes | `false` | `true` to log and skip messages that can't be delivered (too large, or a value that isn't valid UTF-8), instead of writing them to `deadLetterTopic`. |
| `byteValues` | yes | `false` | `true` to deliver each value as bytes, `{"valueBytes": ...}` (base64 in JSON), so any value can be delivered; a null (tombstone) or empty value arrives as `""`. `false` delivers it as text, `{"value": ...}`, and sends a value that isn't valid UTF-8 to the dead-letter topic. |
| `operationTimeout` | yes | `"24h"` | How long each operation may take, such as `"30m"` or `"24h"`. At least `"1s"`. |
<!-- consumers:end -->

## Environment variables

Set these where each program runs. The [setup page](#test-your-settings) shows the same lists and
tests your values. The tables are generated from `setup/settings.go` and `setup/kafka.go` with
`make docs`: change a variable there, not here.

<!-- settings:start -->
**Inbound Connector** (`go run ./cmd/inbound`):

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
| `KAFKA_CLIENT_LOG_LEVEL` |  | warn | How much the Kafka client library (franz-go) logs, in the program's log; at `warn`, failed connections to brokers, failed logins and consumer group errors, which show why the program stopped making progress: `error`, `warn`, `info` or `debug`; `info` and `debug` log much more, for chasing a problem. `debug` lines show only with `LOG_LEVEL=debug`. |

### Inbound Connector

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `INBOUND_CONFIG` | unless INBOUND_CONFIG_FILE is set |  | The consumers, as JSON: a `defaults` section, then `consumers`, one per topic, each with its `topic` and `endpoint` and any setting that differs from `defaults`. Set this or `INBOUND_CONFIG_FILE`, not both. See [Inbound consumers](#inbound-consumers). |
| `INBOUND_CONFIG_FILE` | unless INBOUND_CONFIG is set |  | The path to a file holding the consumers, as `INBOUND_CONFIG` would. Set this or `INBOUND_CONFIG`, not both. |
| `INBOUND_STATUS_INTERVAL` |  | 5m | When nothing has been delivered for this long, such as `5m` or `1h`, the Inbound Connector logs a status line for each consumer saying which partitions it has and when it last delivered, and again each interval after, so a quiet topic can be told apart from a stalled Inbound Connector. `0` to turn it off. |

### Network

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTPS_PROXY` |  | none | *Read by gRPC from the process's environment; also as `https_proxy` when unset or empty.* The proxy for the program's connection to Temporal, such as `http://proxy.example:8080`, or `http://user:password@proxy.example:8080` for a proxy that asks for a password. Kafka brokers are always reached directly, never through it. Connections to `localhost` and loopback addresses never use a proxy. |
| `NO_PROXY` |  | none | *Read by gRPC from the process's environment; also as `no_proxy` when unset or empty.* Hosts the connection to Temporal reaches without `HTTPS_PROXY`: a comma-separated list of domains (each with its subdomains; with a leading `.`, subdomains only), IP addresses or CIDR ranges, each optionally with a port, or `*` for every host. Kafka doesn't use it. |

### Logging

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `LOG_LEVEL` |  | info | The least severe log lines to write: `debug`, `info`, `warn` or `error`. `debug` is for chasing a problem. |
| `LOG_FORMAT` |  | text | `text` for `key=value` lines, or `json` for one JSON object per line, for a log collector. |

### Temporal

gRPC headers sent with every call to Temporal: `TEMPORAL_GRPC_META_<NAME>` sends header `<name>`, lower case with `-` for `_`. Shown as secrets, since a header can hold credentials.

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `TEMPORAL_ADDRESS` |  | localhost:7233 | The Temporal frontend's `host:port`; for Temporal Cloud, the namespace's gRPC endpoint. The Temporal SDK's `envconfig` reads this and every variable below as the `temporal` CLI does: each one that is set overrides the profile file's value. |
| `TEMPORAL_NAMESPACE` | unless the profile file sets it |  | The namespace the Inbound Connector starts its Nexus operations in. It needs standalone Nexus operations enabled. There is no default: the Inbound Connector won't start unless this or the profile file sets it. |
| `TEMPORAL_API_KEY` (secret) |  | none | An API key, for a Temporal Cloud namespace that uses API key authentication. Turns on TLS unless `TEMPORAL_TLS` is `false`. |
| `TEMPORAL_PROFILE` |  | default | The profile to read from the profile file. If it is set and the file has no such profile, the program can't connect; `default` may be missing. |
| `TEMPORAL_CONFIG_FILE` |  | temporalio/temporal.toml in the user's config directory | The profile file, which `temporal config set` writes. A missing file is fine: only the variables apply. The user's config directory is `~/.config` on Linux (or `$XDG_CONFIG_HOME`) and `~/Library/Application Support` on macOS. |
| `TEMPORAL_TLS` |  | on with an API key or any TLS setting, else off | `true` or `1` to connect with TLS, `false` or `0` not to. Any other value stops the program at startup. |
| `TEMPORAL_TLS_CLIENT_CERT_PATH` |  | none | The path to the client certificate for mTLS, with `TEMPORAL_TLS_CLIENT_KEY_PATH`. |
| `TEMPORAL_TLS_CLIENT_CERT_DATA` |  | none | The client certificate for mTLS itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_KEY_DATA`. |
| `TEMPORAL_TLS_CLIENT_KEY_PATH` |  | none | The path to the client certificate's private key, with `TEMPORAL_TLS_CLIENT_CERT_PATH`. |
| `TEMPORAL_TLS_CLIENT_KEY_DATA` (secret) |  | none | The client certificate's private key itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_CERT_DATA`. |
| `TEMPORAL_TLS_SERVER_CA_CERT_PATH` |  | the system's | The path to the CA certificate to verify the server with, for a server whose certificate the system doesn't trust. |
| `TEMPORAL_TLS_SERVER_CA_CERT_DATA` |  | the system's | The CA certificate itself, in PEM, instead of a path. |
| `TEMPORAL_TLS_SERVER_NAME` |  | the address's host | The name to expect on the server's certificate, and to send as SNI. |
| `TEMPORAL_TLS_DISABLE_HOST_VERIFICATION` |  | false | `true` or `1` to accept a server certificate that doesn't name the host. For testing only. A value other than `true`, `false`, `1` or `0` stops the program at startup. |
| `TEMPORAL_CLIENT_AUTHORITY` |  | the address | The `:authority` header to send, for a proxy or load balancer that routes on it. |
| `TEMPORAL_CODEC_ENDPOINT` |  | none: payloads are not encoded | A payload codec server, such as `https://codec.example.com`, to encrypt every payload the program sends to Temporal and decrypt every payload it reads, so data reaches Temporal only encrypted. The same codec server the Temporal UI uses works. The program checks it at startup and waits for it. See [Encryption](encryption.md). |
| `TEMPORAL_CODEC_AUTH` (secret) |  | none | The `Authorization` header value to send to `TEMPORAL_CODEC_ENDPOINT`, such as `Bearer <token>`. |
| `TEMPORAL_GRPC_META_<NAME>` (secret) |  |  | The header's value. |

**Outbound Connector** (`go run ./cmd/outbound`):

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
| `KAFKA_CLIENT_LOG_LEVEL` |  | warn | How much the Kafka client library (franz-go) logs, in the program's log; at `warn`, failed connections to brokers, failed logins and consumer group errors, which show why the program stopped making progress: `error`, `warn`, `info` or `debug`; `info` and `debug` log much more, for chasing a problem. `debug` lines show only with `LOG_LEVEL=debug`. |

### Outbound Connector

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `KAFKA_TOPICS` | yes |  | The topics callers may write to, as a comma-separated list of exact names, such as `orders,billing`. A write names its topic; one not on this list is refused as a bad request (`BAD_REQUEST`) and nothing is written. Every topic must exist when the Outbound Connector starts. Topics Kafka marks internal are refused. |

### Network

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `HTTPS_PROXY` |  | none | *Read by gRPC from the process's environment; also as `https_proxy` when unset or empty.* The proxy for the program's connection to Temporal, such as `http://proxy.example:8080`, or `http://user:password@proxy.example:8080` for a proxy that asks for a password. Kafka brokers are always reached directly, never through it. Connections to `localhost` and loopback addresses never use a proxy. |
| `NO_PROXY` |  | none | *Read by gRPC from the process's environment; also as `no_proxy` when unset or empty.* Hosts the connection to Temporal reaches without `HTTPS_PROXY`: a comma-separated list of domains (each with its subdomains; with a leading `.`, subdomains only), IP addresses or CIDR ranges, each optionally with a port, or `*` for every host. Kafka doesn't use it. |

### Logging

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `LOG_LEVEL` |  | info | The least severe log lines to write: `debug`, `info`, `warn` or `error`. `debug` is for chasing a problem. |
| `LOG_FORMAT` |  | text | `text` for `key=value` lines, or `json` for one JSON object per line, for a log collector. |

### Temporal

gRPC headers sent with every call to Temporal: `TEMPORAL_GRPC_META_<NAME>` sends header `<name>`, lower case with `-` for `_`. Shown as secrets, since a header can hold credentials.

| Variable | Required | Default | Meaning |
|---|---|---|---|
| `TEMPORAL_ADDRESS` |  | localhost:7233 | The Temporal frontend's `host:port`; for Temporal Cloud, the namespace's gRPC endpoint. The Temporal SDK's `envconfig` reads this and every variable below as the `temporal` CLI does: each one that is set overrides the profile file's value. |
| `TEMPORAL_NAMESPACE` | unless the profile file sets it |  | The namespace the Outbound Connector runs in. Its Nexus endpoint must target it and `NEXUS_TASK_QUEUE`. There is no default: the Outbound Connector won't start unless this or the profile file sets it. |
| `TEMPORAL_API_KEY` (secret) |  | none | An API key, for a Temporal Cloud namespace that uses API key authentication. Turns on TLS unless `TEMPORAL_TLS` is `false`. |
| `TEMPORAL_PROFILE` |  | default | The profile to read from the profile file. If it is set and the file has no such profile, the program can't connect; `default` may be missing. |
| `TEMPORAL_CONFIG_FILE` |  | temporalio/temporal.toml in the user's config directory | The profile file, which `temporal config set` writes. A missing file is fine: only the variables apply. The user's config directory is `~/.config` on Linux (or `$XDG_CONFIG_HOME`) and `~/Library/Application Support` on macOS. |
| `TEMPORAL_TLS` |  | on with an API key or any TLS setting, else off | `true` or `1` to connect with TLS, `false` or `0` not to. Any other value stops the program at startup. |
| `TEMPORAL_TLS_CLIENT_CERT_PATH` |  | none | The path to the client certificate for mTLS, with `TEMPORAL_TLS_CLIENT_KEY_PATH`. |
| `TEMPORAL_TLS_CLIENT_CERT_DATA` |  | none | The client certificate for mTLS itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_KEY_DATA`. |
| `TEMPORAL_TLS_CLIENT_KEY_PATH` |  | none | The path to the client certificate's private key, with `TEMPORAL_TLS_CLIENT_CERT_PATH`. |
| `TEMPORAL_TLS_CLIENT_KEY_DATA` (secret) |  | none | The client certificate's private key itself, in PEM, instead of a path, with `TEMPORAL_TLS_CLIENT_CERT_DATA`. |
| `TEMPORAL_TLS_SERVER_CA_CERT_PATH` |  | the system's | The path to the CA certificate to verify the server with, for a server whose certificate the system doesn't trust. |
| `TEMPORAL_TLS_SERVER_CA_CERT_DATA` |  | the system's | The CA certificate itself, in PEM, instead of a path. |
| `TEMPORAL_TLS_SERVER_NAME` |  | the address's host | The name to expect on the server's certificate, and to send as SNI. |
| `TEMPORAL_TLS_DISABLE_HOST_VERIFICATION` |  | false | `true` or `1` to accept a server certificate that doesn't name the host. For testing only. A value other than `true`, `false`, `1` or `0` stops the program at startup. |
| `TEMPORAL_CLIENT_AUTHORITY` |  | the address | The `:authority` header to send, for a proxy or load balancer that routes on it. |
| `TEMPORAL_CODEC_ENDPOINT` |  | none: payloads are not encoded | A payload codec server, such as `https://codec.example.com`, to encrypt every payload the program sends to Temporal and decrypt every payload it reads, so data reaches Temporal only encrypted. The same codec server the Temporal UI uses works. The program checks it at startup and waits for it. See [Encryption](encryption.md). |
| `TEMPORAL_CODEC_AUTH` (secret) |  | none | The `Authorization` header value to send to `TEMPORAL_CODEC_ENDPOINT`, such as `Bearer <token>`. |
| `TEMPORAL_GRPC_META_<NAME>` (secret) |  |  | The header's value. |

<!-- settings:end -->
