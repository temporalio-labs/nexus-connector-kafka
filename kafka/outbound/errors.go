package outbound

import (
	"errors"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.temporal.io/sdk/temporal"
)

// handlerError turns err, from writing to topic, into what the write operation returns: a Nexus
// handler error classified by Temporal's own types, with no error type of the connector's own. Its
// cause is an ApplicationError with an empty type and one detail, a kafkaapi.WriteError naming
// the topic and Kafka's error code, so callers always have details to read. Nothing was written.
//
//   - A topic the Outbound Connector doesn't write to: BAD_REQUEST, not retried.
//   - Kafka refused the message for good (kafka.ErrRejected): a non-retryable INTERNAL handler
//     error and a non-retryable cause.
//   - Anything else: a retryable UNAVAILABLE handler error, which the caller's server retries until
//     the caller's Nexus operation times out.
func handlerError(topic string, err error) error {
	details := kafkaapi.WriteError{Topic: topic}
	var kafkaErr *kerr.Error
	if errors.As(err, &kafkaErr) {
		details.KafkaError = kafkaErr.Message
	}
	var notAllowed *topicNotAllowed
	switch {
	case errors.As(err, &notAllowed):
		return &nexus.HandlerError{
			Type:    nexus.HandlerErrorTypeBadRequest,
			Message: err.Error(),
			Cause:   applicationError(err, true, details),
		}
	case errors.Is(err, kafka.ErrRejected):
		return &nexus.HandlerError{
			Type:          nexus.HandlerErrorTypeInternal,
			Message:       err.Error(),
			Cause:         applicationError(err, true, details),
			RetryBehavior: nexus.HandlerErrorRetryBehaviorNonRetryable,
		}
	}
	return &nexus.HandlerError{
		Type:    nexus.HandlerErrorTypeUnavailable,
		Message: err.Error(),
		Cause:   applicationError(err, false, details),
	}
}

// applicationError is err as an ApplicationError with an empty type and details as its one
// detail. It never carries err itself as a cause: Temporal would turn each wrapped Go error into
// an ApplicationError typed with the Go type's name.
func applicationError(err error, nonRetryable bool, details kafkaapi.WriteError) error {
	return temporal.NewApplicationErrorWithOptions(err.Error(), "", temporal.ApplicationErrorOptions{
		NonRetryable: nonRetryable,
		Details:      []any{details},
	})
}
