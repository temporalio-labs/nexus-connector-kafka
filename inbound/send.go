package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexussend"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

// maxInputSize is the most an operation's encoded input can be. A start request carries it, and
// the server's gRPC refuses a request over 4 MiB ("message after decompression larger than max").
// An input this size can't fit with the rest of the request; one a little smaller still can be
// refused, which nexussend reports as ErrTooLarge too.
const maxInputSize = 4 << 20

// checkedSender is a Sender layer, inside the retries, for what nexussend.Nexus can't know about the
// Inbound Connector's messages and logs.
type checkedSender struct {
	next nexussend.Sender
	// dc is the client's data converter, codec included: what Temporal receives is its output.
	dc converter.DataConverter
}

// Send refuses op as too large, without sending it, if its encoded input is over maxInputSize: else
// gRPC refuses it in a way that once looked retryable, and one message stalled its consumer forever.
// An error that means Temporal couldn't be reached says so, since on its own it is only "context
// deadline exceeded".
func (s checkedSender) Send(ctx context.Context, op nexussend.Operation) error {
	payload, err := s.dc.ToPayload(op.Input)
	if err != nil {
		return fmt.Errorf("encode the operation's input: %w", err) // such as a codec server down: retried
	}
	if size := proto.Size(payload); size > maxInputSize {
		return fmt.Errorf("%w: its input is %d bytes encoded, over the %d bytes a request to Temporal can carry",
			nexussend.ErrTooLarge, size, maxInputSize)
	}
	err = s.next.Send(ctx, op)
	var unavailable *serviceerror.Unavailable
	var deadline *serviceerror.DeadlineExceeded
	if err != nil && ctx.Err() == nil &&
		(errors.As(err, &unavailable) || errors.As(err, &deadline) || errors.Is(err, context.DeadlineExceeded)) {
		return fmt.Errorf("can't reach Temporal, or it didn't answer in time: %w", err)
	}
	return err
}
