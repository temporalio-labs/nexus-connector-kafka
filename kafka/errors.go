package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.temporal.io/sdk/temporal"
)

// writeError is err, from writing a record to topic within ctx, as what Writer.Write returns: a
// Nexus handler error classified by Temporal's own types, which the write operation returns as it
// is and the Inbound Connector's dead letters check with Retryable. Its cause is an ApplicationError
// with one of kafkacaller's error types and one detail, a kafkaapi.WriteError naming the topic and
// Kafka's error code, so callers always have details to read.
//
//   - Kafka refused the record for good (final: KafkaRejected): a non-retryable INTERNAL handler
//     error and a non-retryable cause. Nothing was written.
//   - Anything else (KafkaUnavailable): a retryable UNAVAILABLE handler error, which the caller's
//     server retries until the caller's Nexus operation times out. The record may have been
//     written (a late acknowledgement), and the retry writes it again.
//
// When ctx's deadline passed, the message says Kafka didn't acknowledge in time: kgo's own error
// is then only the deadline, and its log has the reasons.
func writeError(ctx context.Context, topic string, err error) *nexus.HandlerError {
	details := kafkaapi.WriteError{Topic: topic, KafkaError: errorCode(err)}
	if final(err) {
		msg := "kafka rejected the write: " + err.Error()
		return &nexus.HandlerError{
			Type:          nexus.HandlerErrorTypeInternal,
			Message:       msg,
			Cause:         applicationError(msg, kafkacaller.ErrorTypeKafkaRejected, true, details),
			RetryBehavior: nexus.HandlerErrorRetryBehaviorNonRetryable,
		}
	}
	msg := err.Error()
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		msg = fmt.Sprintf("%s: Kafka didn't acknowledge the write in time; the log has the Kafka client's errors", msg)
	}
	return &nexus.HandlerError{
		Type:    nexus.HandlerErrorTypeUnavailable,
		Message: msg,
		Cause:   applicationError(msg, kafkacaller.ErrorTypeKafkaUnavailable, false, details),
	}
}

// errorCode is Kafka's error code in err, such as MESSAGE_TOO_LARGE, or "" if err isn't from Kafka.
func errorCode(err error) string {
	var kafkaErr *kerr.Error
	if errors.As(err, &kafkaErr) {
		return kafkaErr.Message
	}
	return ""
}

// applicationError is an ApplicationError with msg, errType and details as its one detail. It
// never carries a Go error as a cause: Temporal would turn each wrapped Go error into an
// ApplicationError typed with the Go type's name.
func applicationError(msg, errType string, nonRetryable bool, details kafkaapi.WriteError) error {
	return temporal.NewApplicationErrorWithOptions(msg, errType, temporal.ApplicationErrorOptions{
		NonRetryable: nonRetryable,
		Details:      []any{details},
	})
}
