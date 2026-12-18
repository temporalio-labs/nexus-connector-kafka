package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Only a refusal for size counts as too large; other refusals concern the setup, so they are
// retried rather than giving up on every message.
func TestRefusedAsTooLarge(t *testing.T) {
	require.True(t, refusedAsTooLarge(serviceerror.NewInvalidArgument("input exceeds size limit")))
	require.False(t, refusedAsTooLarge(serviceerror.NewInvalidArgument("schedule-to-close timeout exceeds the namespace maximum")))
	require.False(t, refusedAsTooLarge(serviceerror.NewNotFound("endpoint not found")))

	// gRPC's own limit on a request's size, before the server's: ResourceExhausted with no cause.
	require.True(t, refusedAsTooLarge(serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED,
		"grpc: received message larger than max (5000123 vs. 4194304)")))
	require.True(t, refusedAsTooLarge(fmt.Errorf("start: %w", serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED,
		"grpc: trying to send message larger than max (5000123 vs. 4194304)"))))
	// What a server says about a request that was compressed on the wire.
	require.True(t, refusedAsTooLarge(serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED,
		"grpc: received message after decompression larger than max (5000123 vs. 4194304)")))
	// As the SDK returns it from a dev server: a plain gRPC status, not a serviceerror.
	require.True(t, refusedAsTooLarge(fmt.Errorf("start: %w", status.Error(codes.ResourceExhausted,
		"grpc: received message after decompression larger than max 4194304"))))
	require.False(t, refusedAsTooLarge(status.Error(codes.ResourceExhausted, "busy")))
	// Throttling and quotas are retried.
	require.False(t, refusedAsTooLarge(serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_RPS_LIMIT, "namespace rate limit exceeded")))
	require.False(t, refusedAsTooLarge(serviceerror.NewResourceExhausted(enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED, "busy")))
}

func TestCheckSize(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	require.NoError(t, checkSize(dc, strings.Repeat("a", maxInputSize-100)))
	err := checkSize(dc, strings.Repeat("a", maxInputSize+1))
	require.ErrorIs(t, err, ErrMessageCannotBeSent)
	require.ErrorContains(t, err, "over the")
}

// A value the payload converter can't encode is refused for good; a codec that fails, such as a
// codec server down, is retried.
func TestCheckSize_EncodingErrors(t *testing.T) {
	dc := converter.GetDefaultDataConverter()
	err := checkSize(dc, make(chan int)) // JSON can't encode a channel
	require.ErrorIs(t, err, ErrMessageCannotBeSent)

	down := converter.NewCodecDataConverter(dc, failingCodec{})
	err = checkSize(down, "a message")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrMessageCannotBeSent)
}

// failingCodec fails every encode, as a remote codec does while its server is down.
type failingCodec struct{}

func (failingCodec) Encode([]*commonpb.Payload) ([]*commonpb.Payload, error) {
	return nil, errors.New("codec server unreachable")
}

func (failingCodec) Decode(p []*commonpb.Payload) ([]*commonpb.Payload, error) { return p, nil }

func TestBackoff(t *testing.T) {
	require.Equal(t, time.Second, backoff(1))
	require.Equal(t, 2*time.Second, backoff(2))
	require.Equal(t, 16*time.Second, backoff(5))
	require.Equal(t, 30*time.Second, backoff(6))
	require.Equal(t, 30*time.Second, backoff(100))
}

func fastRetry(int) time.Duration { return time.Millisecond }

func TestRetryUntilStarted_RetriesUntilStarted(t *testing.T) {
	attempts := 0
	err := retryUntilStarted(t.Context(), fastRetry, slog.Default(), func() error {
		attempts++
		if attempts < 3 {
			return errors.New("unavailable")
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 3, attempts)
}

// Can never be sent is final: retrying the same input can't help.
func TestRetryUntilStarted_CannotBeSentIsNotRetried(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second) // a retry would run until this
	defer cancel()
	attempts := 0
	err := retryUntilStarted(ctx, fastRetry, slog.Default(), func() error {
		attempts++
		return fmt.Errorf("%w: too large", ErrMessageCannotBeSent)
	})
	require.ErrorIs(t, err, ErrMessageCannotBeSent)
	require.Equal(t, 1, attempts)
}

func TestRetryUntilStarted_StopsWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := retryUntilStarted(ctx, fastRetry, slog.Default(), func() error { return errors.New("unavailable") })
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
