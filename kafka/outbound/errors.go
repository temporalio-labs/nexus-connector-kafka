package outbound

import (
	"errors"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.temporal.io/sdk/temporal"
)

// handlerError turns err, from writing to topic, into what the write operation returns: a Nexus
// handler error classified by Temporal's own types. Its cause is an ApplicationError with one of
// kafkacaller's error types and one detail, a kafkaapi.WriteError naming the topic and Kafka's
// error code, so callers always have details to read. A final error means
// nothing was written; after a retryable one the message may have been written (a late
// acknowledgement), and the retry writes it again.
//
//   - A topic the Outbound Connector doesn't write to (TopicNotAllowed), or input that isn't a
//     valid WriteInput (badInput, InvalidInput): BAD_REQUEST, not retried.
//   - Kafka refused the message for good (kafka.ErrRejected, KafkaRejected): a non-retryable
//     INTERNAL handler error and a non-retryable cause.
//   - Anything else (KafkaUnavailable): a retryable UNAVAILABLE handler error, which the caller's
//     server retries until the caller's Nexus operation times out.
//
// The details' topic is clipped (truncate): it is the caller's, of any length, and a write it
// refuses can name a topic far longer than any Kafka allows.
func handlerError(topic string, err error) *nexus.HandlerError {
	details := kafkaapi.WriteError{Topic: truncate(topic), KafkaError: kafkaErrorCode(err)}
	var notAllowed *topicNotAllowed
	var bad *badInput
	switch {
	case errors.As(err, &notAllowed):
		return &nexus.HandlerError{
			Type:    nexus.HandlerErrorTypeBadRequest,
			Message: err.Error(),
			Cause:   applicationError(err, kafkacaller.ErrorTypeTopicNotAllowed, true, details),
		}
	case errors.As(err, &bad):
		return &nexus.HandlerError{
			Type:    nexus.HandlerErrorTypeBadRequest,
			Message: err.Error(),
			Cause:   applicationError(err, kafkacaller.ErrorTypeInvalidInput, true, details),
		}
	case errors.Is(err, kafka.ErrRejected):
		return &nexus.HandlerError{
			Type:          nexus.HandlerErrorTypeInternal,
			Message:       err.Error(),
			Cause:         applicationError(err, kafkacaller.ErrorTypeKafkaRejected, true, details),
			RetryBehavior: nexus.HandlerErrorRetryBehaviorNonRetryable,
		}
	}
	return &nexus.HandlerError{
		Type:    nexus.HandlerErrorTypeUnavailable,
		Message: err.Error(),
		Cause:   applicationError(err, kafkacaller.ErrorTypeKafkaUnavailable, false, details),
	}
}

// kafkaErrorCode is Kafka's error code in err, such as MESSAGE_TOO_LARGE, or "" if err isn't
// from Kafka.
func kafkaErrorCode(err error) string {
	var kafkaErr *kerr.Error
	if errors.As(err, &kafkaErr) {
		return kafkaErr.Message
	}
	return ""
}

// applicationError is err as an ApplicationError of errType with details as its one detail. It
// never carries err itself as a cause: Temporal would turn each wrapped Go error into an
// ApplicationError typed with the Go type's name.
func applicationError(err error, errType string, nonRetryable bool, details kafkaapi.WriteError) error {
	return temporal.NewApplicationErrorWithOptions(err.Error(), errType, temporal.ApplicationErrorOptions{
		NonRetryable: nonRetryable,
		Details:      []any{details},
	})
}
