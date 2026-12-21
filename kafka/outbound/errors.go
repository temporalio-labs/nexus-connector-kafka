package outbound

import (
	"errors"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
	"go.temporal.io/sdk/temporal"
)

// The write operation's errors are Nexus handler errors classified by Temporal's own types, each
// with an ApplicationError cause of one of kafkacaller's error types and one detail, a
// kafkaapi.WriteError. kafka.Writer.Write returns those for Kafka's failures; the two below are the
// Outbound Connector's own, both BAD_REQUEST, not retried, with nothing written. A topic in them is
// the caller's, of any length, so they clip it (truncate).

// topicNotAllowed is a write to a topic KAFKA_TOPICS doesn't list. Its message never lists the
// allowed topics: callers needn't learn them.
func topicNotAllowed(topic string) *nexus.HandlerError {
	return badRequest(topic, kafkacaller.ErrorTypeTopicNotAllowed,
		`topic "`+truncate(topic)+`" isn't one this Outbound Connector writes to`)
}

// invalidInput is write input that isn't a valid WriteInput: reason says what was wrong. topic is
// as much of it as was read.
func invalidInput(topic, reason string) *nexus.HandlerError {
	return badRequest(topic, kafkacaller.ErrorTypeInvalidInput, "invalid write input: "+reason)
}

// badRequest is a BAD_REQUEST handler error with msg, whose cause is a non-retryable
// ApplicationError of errType with a WriteError naming topic, clipped.
func badRequest(topic, errType, msg string) *nexus.HandlerError {
	return &nexus.HandlerError{
		Type:    nexus.HandlerErrorTypeBadRequest,
		Message: msg,
		Cause: temporal.NewApplicationErrorWithOptions(msg, errType, temporal.ApplicationErrorOptions{
			NonRetryable: true,
			Details:      []any{kafkaapi.WriteError{Topic: truncate(topic)}},
		}),
	}
}

// writeErrorDetails is the WriteError detail of he's cause, or an empty one if it has none.
func writeErrorDetails(he *nexus.HandlerError) kafkaapi.WriteError {
	var details kafkaapi.WriteError
	var appErr *temporal.ApplicationError
	if errors.As(he, &appErr) {
		_ = appErr.Details(&details)
	}
	return details
}
