package kafka

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka/outbound/kafkacaller"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.temporal.io/sdk/temporal"
)

// requireCause checks that he's cause is an ApplicationError of errType, with the given
// retryability and want as its one detail.
func requireCause(t *testing.T, he *nexus.HandlerError, errType string, nonRetryable bool, want kafkaapi.WriteError) {
	t.Helper()
	var appErr *temporal.ApplicationError
	require.ErrorAs(t, he, &appErr)
	require.Equal(t, errType, appErr.Type())
	require.Equal(t, nonRetryable, appErr.NonRetryable())
	var got kafkaapi.WriteError
	require.NoError(t, appErr.Details(&got))
	require.Equal(t, want, got)
}

// Every write error is one of Temporal's own handler error types, with an ApplicationError cause
// that always has a WriteError detail: a refused write is a final INTERNAL one; anything else is a
// retryable UNAVAILABLE one, which the caller's server retries, with no Go error types leaking
// into its cause.
func TestWriteError(t *testing.T) {
	ctx := context.Background()
	he := writeError(ctx, "orders", fmt.Errorf("write: %w", kerr.MessageTooLarge))
	require.Equal(t, nexus.HandlerErrorTypeInternal, he.Type)
	require.False(t, he.Retryable())
	require.Contains(t, he.Message, "MESSAGE_TOO_LARGE")
	requireCause(t, he, kafkacaller.ErrorTypeKafkaRejected, true, kafkaapi.WriteError{Topic: "orders", KafkaError: "MESSAGE_TOO_LARGE"})

	transient := fmt.Errorf("write: %w", errors.New("REQUEST_TIMED_OUT"))
	he = writeError(ctx, "orders", transient)
	require.True(t, he.Retryable())
	require.Equal(t, nexus.HandlerErrorTypeUnavailable, he.Type)
	require.Equal(t, "write: REQUEST_TIMED_OUT", he.Message)
	requireCause(t, he, kafkacaller.ErrorTypeKafkaUnavailable, false, kafkaapi.WriteError{Topic: "orders"})
	require.NotErrorIs(t, he, transient, "the Go error isn't carried as a cause")

	he = writeError(ctx, "orders", fmt.Errorf("write: %w", kerr.NotLeaderForPartition))
	require.True(t, he.Retryable())
	requireCause(t, he, kafkacaller.ErrorTypeKafkaUnavailable, false, kafkaapi.WriteError{Topic: "orders", KafkaError: "NOT_LEADER_FOR_PARTITION"})
}

// A write whose deadline passed says Kafka didn't acknowledge it in time, since kgo's own error is
// then only the deadline; one canceled (at shutdown) doesn't.
func TestWriteError_SaysWhenTheDeadlinePassed(t *testing.T) {
	expired, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	<-expired.Done()
	he := writeError(expired, "orders", context.DeadlineExceeded)
	require.Equal(t, "context deadline exceeded: Kafka didn't acknowledge the write in time; the log has the Kafka client's errors", he.Message)
	require.True(t, he.Retryable())

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	he = writeError(canceled, "orders", context.Canceled)
	require.Equal(t, "context canceled", he.Message)
}
