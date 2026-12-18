# Testing

The demo below runs both programs against a local Temporal and Kafka. It is also a good place to get
sample code:

- [`test/inboundreceiver`](../test/inboundreceiver/main.go): a working receiver for the Inbound Connector,
  backed by a workflow and idempotent.
- [`test/nexuscaller`](../test/nexuscaller/workflows.go): a working caller for the Outbound Connector, with the
  calling plugin (`WriterWorkflow`) and through Nexus directly (`DirectWriterWorkflow`).
- [`test/kafka/consumers.json`](../test/kafka/consumers.json): an Inbound Connector configuration
  with two consumers.

## Unit tests

```bash
make test              # all tests, with the race detector
go test -short ./...   # skip the end-to-end tests
```

The tests need no Docker: they run Kafka in memory. The end-to-end tests start a dev server, and are
skipped if `temporal` isn't on the `PATH`. `make ci` runs what CI does.

## Demo

Run it top to bottom. Steps 1 and 2 start Temporal and Kafka; steps 3 to 5 try the Inbound
Connector, and steps 6 to 8 the Outbound Connector alongside it. **Leave every program running until
[Tear down](#tear-down)**: by the end you have six terminals open. Run every command from the
repository root.

You need Go 1.26 or later, Temporal CLI 1.9.1 or later, and Docker.

### 1. Start Temporal (terminal 1)

```bash
temporal server start-dev \
  --dynamic-config-value nexusoperation.enableStandalone=true \
  --namespace connectors \
  --namespace kafka-test
```

Both programs run in `connectors`; the test programs run in `kafka-test`. The Web UI is at
<http://localhost:8233>.

### 2. Start Kafka and seed it (terminal 2)

```bash
docker compose -f test/kafka/docker-compose.yml up -d --wait
test/kafka/scripts/seed.sh
```

This starts a Kafka on `localhost:9092` that requires a username and password. The seed script
creates `customers` and `orders` (3 partitions each) and `dead-letters`, and writes 10 messages to
`customers` and 3 to `orders`. The settings are in [`test/kafka/.env`](../test/kafka/.env).

## The Inbound Connector

### 3. Create the endpoints and start the receiver (terminal 2)

The Inbound Connector has two consumers, each with its own endpoint; both lead to the same example
receiver here.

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
go run ./cmd/inbound
```

It delivers the 13 seeded messages, one operation each. Terminal 2 logs each one:

```
INFO  Received message ... WorkflowID kafka-message-<Nexus request ID> ... value seed message 1 of 10
```

### 5. Write a message and watch it arrive (terminal 6)

```bash
test/kafka/scripts/produce.sh "hello from the console producer"
test/kafka/scripts/produce.sh "an order from the console producer" orders
```

Terminal 2 logs both within a second or two. In the Web UI, `connectors` shows one Nexus operation
per message, and `kafka-test` the `ReceiveWorkflow` each one started.

## The Outbound Connector

One Outbound Connector allows both topics (`KAFKA_TOPICS=customers,orders` in `.env`) behind one
endpoint. The Inbound Connector still streams both, so what you write reaches the receiver.

### 6. Start the Outbound Connector (terminal 4)

```bash
temporal operator nexus endpoint create \
  --name kafka-outbound-endpoint \
  --target-namespace connectors \
  --target-task-queue nexus-connector-kafka \
  --description-file ./endpoint-description.md
set -a; source test/kafka/.env; set +a
export TEMPORAL_NAMESPACE=connectors NEXUS_TASK_QUEUE=nexus-connector-kafka
go run ./cmd/outbound
```

### 7. Start the test caller's worker (terminal 5)

```bash
go run ./test/nexuscaller/worker
```

It logs that it is waiting and then nothing more, until step 8 starts a workflow.

### 8. Write to each topic (terminal 6)

```bash
go run ./test/nexuscaller/starter write "customer Ada"
go run ./test/nexuscaller/starter write -direct -topic orders "first order"
```

The first writes with the calling plugin, the second (`-direct`) through Nexus directly. The
receiver in terminal 2 logs both. To see a write refused, name a topic the Outbound Connector
doesn't allow:

```bash
go run ./test/nexuscaller/starter write -topic dead-letters "not allowed"
```

It fails at once with a `BAD_REQUEST` error and writes nothing. To see what is in a topic, with
each message's `dedupe-id` header:

```bash
test/kafka/scripts/consume.sh orders
```

## Try the setup page

The [setup page](setup.md#test-your-settings) checks settings, Temporal and Kafka the way the
programs do. To try it against the local Kafka, you need Temporal and the endpoints from the demo.
If you ran the demo above, skip to the last step: everything else is in place.

1. Start Temporal as in [step 1](#1-start-temporal-terminal-1).
2. Create the endpoints. The Outbound Connector's check looks for an endpoint that targets
   `connectors` and `nexus-connector-kafka`, and the Inbound Connector's checks look for each
   consumer's endpoint:

   ```bash
   temporal operator nexus endpoint create \
     --name kafka-outbound-endpoint \
     --target-namespace connectors \
     --target-task-queue nexus-connector-kafka \
     --description-file ./endpoint-description.md
   temporal operator nexus endpoint create \
     --name kafka-receiver-endpoint \
     --target-namespace kafka-test \
     --target-task-queue kafka-receiver
   temporal operator nexus endpoint create \
     --name kafka-orders-receiver-endpoint \
     --target-namespace kafka-test \
     --target-task-queue kafka-receiver
   ```

3. Run the page:

   ```bash
   test/kafka/scripts/configui.sh
   ```

   It starts Kafka and seeds it (as in [step 2](#2-start-kafka-and-seed-it-terminal-2); running it
   again adds the seed messages again), writes one more message to `customers`, and runs
   `make configui` with `test/kafka/.env`'s settings, `TEMPORAL_NAMESPACE=connectors` and
   `NEXUS_TASK_QUEUE=nexus-connector-kafka` filled in.

Open <http://localhost:8090>, choose the Inbound Connector or the Outbound Connector, and choose
**Test**. Among its checks, it reads the last message the script wrote to `customers`. To see a
check fail, delete an endpoint, or stop Kafka (`docker compose -f test/kafka/docker-compose.yml
stop`), and test again.

Ctrl-C stops the page, but the local Kafka keeps running. To stop it:

```bash
docker compose -f test/kafka/docker-compose.yml down -v   # stops it and deletes its topics and data
docker compose -f test/kafka/docker-compose.yml stop      # or: just stops it, keeps the data
```

[Tear down](#tear-down) also removes the endpoints.

## Run it encrypted

See [Encryption: try it in the demo](encryption.md#try-it-in-the-demo).

## Try TLS and mTLS

The local Kafka also listens with TLS on `9094` and mTLS on `9095`. To run any step over TLS, set
these in its terminal after loading `test/kafka/.env`:

```bash
# TLS, with a username and password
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

## Against your own Kafka

Run the demo without step 2, with your own `KAFKA_BROKERS` and credentials in place of
`test/kafka/.env`'s, and your topics in `KAFKA_TOPICS` and the consumers file. In step 5, write with
your own producer: the scripts use the Docker Kafka. See [Try TLS and mTLS](#try-tls-and-mtls) for
the TLS variables and [Connecting to Kafka](setup.md#connecting-to-kafka) for what to set.

## Tear down

Stop the programs with Ctrl-C, then:

```bash
docker compose -f test/kafka/docker-compose.yml down -v
temporal operator nexus endpoint delete --name kafka-receiver-endpoint
temporal operator nexus endpoint delete --name kafka-orders-receiver-endpoint
temporal operator nexus endpoint delete --name kafka-outbound-endpoint
```
