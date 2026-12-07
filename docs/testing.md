# Testing

## Unit tests

```bash
make test              # all tests, with the race detector
go test -short ./...   # skip the end-to-end tests
```

The tests need no Docker. They run Kafka in memory with franz-go's `kfake`. The end-to-end tests
are skipped if `temporal` isn't on the `PATH`. `make ci` runs vet, workflowcheck, lint, and the
tests, as CI does.

What the tests cover:

- `setup/`: parsing the Inbound Connector's consumers (syntax errors with line and column, unknown
  keys, wrong types), merging defaults, the required group, service and operation, every consumer rule, and
  `KAFKA_TOPICS`.
- `kafka/`: reading as a group member (one message at a time in offset order, commits, releasing a
  message, a released first message surviving a handoff, noticing a waiting rebalance, where it starts), fetch
  errors Kafka's client recovers from, tombstones, waiting for several topics at startup, and
  refusing a topic Kafka marks internal.
- `inbound/`: delivery order, commits, redelivery with the same operation ID, releasing a stuck
  message for a rebalance, operation IDs' source key and its check on every message, which refusals
  count as undeliverable, retries, the dead-letter topic, a consumer that can't deliver not holding up another, and one failing consumer
  stopping every consumer with each member leaving its group. Its end-to-end tests start a dev server
  and deliver to a receiver in another namespace, and two consumers to two endpoints.
- `kafka/`: `writer_test.go` has a fake Kafka (`testenv.Refusing`) refuse a write, and checks which
  errors are refused for good (`kafka.ErrRejected`) and which are left to retry.
- `kafka/outbound/write_test.go`: the tries within one attempt against a fake that refuses a set number
  of times: the second try is at once, the third waits until halfway, a failure left after three
  tries is final, and the topic holds the message exactly once.
- `kafka/outbound/`: its configuration and startup report, and the `dedupe-id` header built from the
  Nexus request ID, `KAFKA_TOPICS`, and refusing a topic not on the list. `TestHandlerError` checks every handler error's type and that its cause always has a `WriteError` detail, with no error type of the connector's own. Its end-to-end tests
  write across namespaces through the endpoint with the calling plugin and with a direct Nexus call, write two topics through one Outbound Connector,
  refuse a topic not allowed as `BAD_REQUEST` with nothing written, fail a write Kafka refuses at once as a non-retryable `INTERNAL` handler error with Kafka's error code in its details, retry a
  failing write until the caller's Nexus operation times out, and write with encryption through the
  calling plugin.
- `kafka/outbound/kafkacaller/`: `Write` calls `write` on the endpoint its plugin holds, and says
  to add the plugin when the worker has none.

## Demo

The demo is one run-through, top to bottom. Steps 1 and 2 start Temporal and Kafka, which both
methods use. Steps 3 to 5 try Method 1 (stream two topics), and steps 6 to 8 try Method 2 (write
to two topics) alongside it. **Leave every program running until [Tear down](#tear-down)**: by the
end you have six terminals open.

### Prerequisites

- **Go 1.26** or later.
- **Temporal CLI 1.9.1** or later. Check with `temporal --version`.
- **Docker**, for the local Kafka.

Run every command from the repository root.

### 1. Start Temporal (terminal 1)

```bash
temporal server start-dev \
  --dynamic-config-value nexusoperation.enableStandalone=true \
  --namespace connectors \
  --namespace kafka-test
```

The `connectors` namespace is where the Inbound Connector and the Outbound Connector run, and
`kafka-test` is where the test programs run. The Web UI is at <http://localhost:8233>.

### 2. Start Kafka and seed it (terminal 2)

```bash
docker compose -f test/kafka/docker-compose.yml up -d --wait
test/kafka/scripts/seed.sh
```

This starts a single-node Kafka on `localhost:9092` that requires a username and password, and
returns when it is up. It also listens with TLS on `9094` and with mTLS on `9095`; see [Try TLS and
mTLS](#try-tls-and-mtls). The seed script creates two topics with 3 partitions each, `customers` and
`orders`, plus `dead-letters` for the Inbound Connector. It writes 10 messages to `customers` and 3
to `orders`. The settings are in [`test/kafka/.env`](../test/kafka/.env), and the Inbound
Connector's consumers in [`test/kafka/consumers.json`](../test/kafka/consumers.json).

## Method 1: stream messages into Temporal

### 3. Create the endpoints and start the receiver (terminal 2)

The Inbound Connector has two consumers: `customers` to `kafka-receiver-endpoint`, and `orders` to
`kafka-orders-receiver-endpoint`. Both endpoints lead to the same example receiver here; each
could have its own.

```bash
temporal operator nexus endpoint create \
  --name kafka-receiver-endpoint \
  --target-namespace kafka-test \
  --target-task-queue kafka-receiver
temporal operator nexus endpoint create \
  --name kafka-orders-receiver-endpoint \
  --target-namespace kafka-test \
  --target-task-queue kafka-receiver
go run ./test/inboundreceiver
```

### 4. Start the Inbound Connector (terminal 3)

```bash
set -a; source test/kafka/.env; set +a
export TEMPORAL_NAMESPACE=connectors
go run ./inbound
```

`.env` sets `INBOUND_CONFIG_FILE=test/kafka/consumers.json`. The namespace has no default, so it is
exported here. The startup report shows each consumer with
its settings resolved, then the Inbound Connector delivers the 10 seeded customers and 3 seeded
orders, one operation per message. Terminal 2 logs each message:

```
INFO  Received message ... WorkflowID kafka-message-<Nexus request ID> ... value seed message 1 of 10
```

### 5. Write a message and watch it arrive (terminal 6)

Open another terminal; step 8 uses it too.

```bash
test/kafka/scripts/produce.sh "hello from the console producer"
test/kafka/scripts/produce.sh "an order from the console producer" orders
```

Terminal 2 logs both within a second or two. **Leave the Inbound Connector running** before you
go on.

In the Web UI, the `connectors` namespace shows one standalone Nexus operation per message under
Nexus, and `kafka-test` shows the `ReceiveWorkflow` each one started.

## Method 2: write through the Outbound Connector

Keep everything from steps 1 to 5 running. One Outbound Connector allows both topics
(`KAFKA_TOPICS=customers,orders` in `.env`) behind one endpoint, `kafka-outbound-endpoint`; each
write names its topic. The Inbound Connector from step 4 still streams both, so what you write
reaches the receiver.

### 6. Start the Outbound Connector (terminal 4)

```bash
temporal operator nexus endpoint create \
  --name kafka-outbound-endpoint \
  --target-namespace connectors \
  --target-task-queue nexus-connector-kafka \
  --description-file ./endpoint-description.md
set -a; source test/kafka/.env; set +a
export TEMPORAL_NAMESPACE=connectors NEXUS_TASK_QUEUE=nexus-connector-kafka
go run ./outbound
```

### 7. Start the test caller's worker (terminal 5)

```bash
go run ./test/nexuscaller/worker
```

The test caller's worker polls `kafka-nexuscaller` and runs `WriterWorkflow` and
`DirectWriterWorkflow`. Its calling plugin (`kafkacaller.Plugin`) holds `kafka-outbound-endpoint`
for `WriterWorkflow`. Once started, it
logs that it is waiting and then nothing more: this is expected. Step 8 starts a workflow.

### 8. Write to each topic (terminal 6)

```bash
go run ./test/nexuscaller/starter write "customer Ada"
go run ./test/nexuscaller/starter write -direct -topic orders "first order"
```

Each command writes one message and logs `Wrote the message to <topic> through
kafka-outbound-endpoint, with ...`. The first starts a `WriterWorkflow`, which writes with the
calling plugin (`kafkacaller.Write`, [Calling with the plugin](calling-with-plugin.md)). The second,
with `-direct`, starts a `DirectWriterWorkflow`, which calls the Nexus operation itself on the
endpoint it names (`-endpoint`, default `kafka-outbound-endpoint`; [Calling through
Nexus](calling-nexus.md)). The receiver in terminal 2 logs both messages, delivered by the Inbound Connector. To see a write refused, name a topic the Outbound
Connector doesn't allow:

```bash
go run ./test/nexuscaller/starter write -topic dead-letters "not allowed"
```

It fails at once with a `BAD_REQUEST` handler error, `topic "dead-letters" isn't one this Outbound
Connector writes to`, and writes nothing. To see what is in a topic from the command line:

```bash
test/kafka/scripts/consume.sh orders
```

It prints every message in the topic, with its partition, offset and headers, then exits after 5
seconds without new messages. It reads from the beginning under a throwaway consumer group of its
own, so it never moves the Inbound Connector's offsets; run it as often as you like. Among the 3
seeded orders is `first order`, with a `dedupe-id` header the Outbound Connector added. Partitions
print interleaved, so it isn't necessarily the last line. With no topic, it shows `customers`.

## Run it encrypted

To run the same demo with every payload encrypted, see
[Encryption: try it in the demo](encryption.md#try-it-in-the-demo).

## Try TLS and mTLS

The local Kafka also has TLS listeners, with certificates from a test CA that it makes in
`test/kafka/certs/` the first time it starts. To run any step above over TLS, set these in its
terminal after loading `test/kafka/.env`:

```bash
# TLS, with a username and password (SCRAM-SHA-256, SCRAM-SHA-512 or PLAIN)
export KAFKA_BROKERS=localhost:9094
export KAFKA_TLS_SERVER_CA_CERT_PATH=test/kafka/certs/ca.pem
export KAFKA_SASL_MECHANISM=PLAIN

# or mTLS: a client certificate instead of a username and password
export KAFKA_BROKERS=localhost:9095
export KAFKA_TLS_SERVER_CA_CERT_PATH=test/kafka/certs/ca.pem
export KAFKA_TLS_CLIENT_CERT_PATH=test/kafka/certs/client.pem
export KAFKA_TLS_CLIENT_KEY_PATH=test/kafka/certs/client-key.pem
unset KAFKA_USERNAME KAFKA_PASSWORD
```

The startup report's `KAFKA_TLS` line shows what the program uses.

## Tear down

When you are done, stop the programs with Ctrl-C, then:

```bash
docker compose -f test/kafka/docker-compose.yml down -v
temporal operator nexus endpoint delete --name kafka-receiver-endpoint
temporal operator nexus endpoint delete --name kafka-orders-receiver-endpoint
temporal operator nexus endpoint delete --name kafka-outbound-endpoint
```

Stopping the dev server discards everything else, including the endpoints.
