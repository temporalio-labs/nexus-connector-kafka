package kafka

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
)

// Only Kafka errors kgo marks not retriable are final, and not those a later attempt can get past
// (retryableAnyway), which the caller's server retries instead. kgo handles most of
// retryableAnyway itself, so a fake broker can't show them all reaching Write.
func TestFinal(t *testing.T) {
	for _, err := range []error{kerr.MessageTooLarge, kerr.TopicAuthorizationFailed, fmt.Errorf("wrapped: %w", kerr.RecordListTooLarge)} {
		require.True(t, final(err), err.Error())
	}
	for _, err := range []error{kerr.UnknownServerError, kerr.OutOfOrderSequenceNumber, kerr.DuplicateSequenceNumber,
		kerr.InvalidProducerEpoch, fmt.Errorf("wrapped: %w", kerr.UnknownServerError),
		kerr.NotEnoughReplicas, kerr.NotLeaderForPartition, context.DeadlineExceeded, nil} {
		require.False(t, final(err), "%v", err)
	}
}
