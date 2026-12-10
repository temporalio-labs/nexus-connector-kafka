# Kafka Connector

Writes to the Kafka topics this Outbound Connector allows. The `KafkaService` service has one
operation:

- `write` writes one message, `{topic, value}`, and returns nothing. The message gets a
  `dedupe-id` header that stays the same if the write is retried.

A write fails at once, not retried, if Kafka refused the message for good, such as one over the
broker's size limit (a non-retryable `INTERNAL` handler error), or the topic isn't one this
Outbound Connector writes to (`BAD_REQUEST`). Nothing was written. Every error's cause is an
`ApplicationError` whose type says what failed (`TopicNotAllowed`, `InvalidInput`, `KafkaRejected`
or `KafkaUnavailable`) and whose details are a `WriteError`: the topic, and Kafka's error code if Kafka
refused it. Other failures are retried until the caller's Nexus operation
times out, so give the call a timeout.
