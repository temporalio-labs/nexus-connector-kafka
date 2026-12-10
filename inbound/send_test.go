package main

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexussend"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/converter"
)

// recordingSender records whether anything was sent, and fails with err.
type recordingSender struct {
	sent bool
	err  error
}

func (s *recordingSender) Send(context.Context, nexussend.Operation) error {
	s.sent = true
	return s.err
}

func bigOp() nexussend.Operation {
	return nexussend.Operation{ID: "op", Input: kafkaapi.ReceiveInput{Value: new(strings.Repeat("x", maxInputSize))}}
}

// An input whose encoded size is over what a request to Temporal can carry is refused as too large,
// so it goes to the dead-letter topic, and is never sent: sent, gRPC refuses it, and a message once
// stalled its consumer forever that way.
func TestCheckedSender_TooLargeIsNotSent(t *testing.T) {
	next := &recordingSender{}
	err := checkedSender{next: next, dc: converter.GetDefaultDataConverter()}.Send(context.Background(), bigOp())
	require.ErrorIs(t, err, nexussend.ErrTooLarge)
	require.ErrorContains(t, err, "over the 2031616 bytes")
	require.False(t, next.sent)
}

// The size is measured after the codec, which is what Temporal receives: a codec that compresses
// lets the same input through.
func TestCheckedSender_SizeIsAfterTheCodec(t *testing.T) {
	next := &recordingSender{}
	dc := converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), converter.NewZlibCodec(converter.ZlibCodecOptions{AlwaysEncode: true}))
	require.NoError(t, checkedSender{next: next, dc: dc}.Send(context.Background(), bigOp()))
	require.True(t, next.sent)
}

// An error that means Temporal couldn't be reached says so, not only "context deadline exceeded".
func TestCheckedSender_UnreachableSaysSo(t *testing.T) {
	for _, cause := range []error{
		serviceerror.NewDeadlineExceeded("context deadline exceeded"),
		serviceerror.NewUnavailable("connection refused"),
		context.DeadlineExceeded,
	} {
		err := checkedSender{next: &recordingSender{err: cause}, dc: converter.GetDefaultDataConverter()}.
			Send(context.Background(), nexussend.Operation{ID: "op", Input: kafkaapi.ReceiveInput{Value: new("v")}})
		require.ErrorContains(t, err, "can't reach Temporal")
		require.ErrorIs(t, err, cause)
	}
	other := errors.New("endpoint not found")
	err := checkedSender{next: &recordingSender{err: other}, dc: converter.GetDefaultDataConverter()}.
		Send(context.Background(), nexussend.Operation{ID: "op", Input: kafkaapi.ReceiveInput{Value: new("v")}})
	require.Equal(t, other, err)
}
