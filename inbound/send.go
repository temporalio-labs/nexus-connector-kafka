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

// maxInputSize is the most an operation's encoded input can be: Temporal's payload limit (2 MiB, on
// Temporal Cloud and by default) less inputMargin. The server checks the operation's input against
// that limit, then the receiver's workflow input, which is a few bytes larger and holds whatever the
// receiver adds. An input that passes the first and fails the second starts an operation that
// fails, and its message is committed, never dead-lettered. The margin leaves the receiver room. A
// server with a lower limit refuses a larger input itself, which nexussend reports as ErrTooLarge
// too.
const maxInputSize = 2<<20 - inputMargin

// inputMargin is how far under Temporal's payload limit maxInputSize is.
const inputMargin = 64 << 10

// checkedSender is a Sender layer, inside the retries, for what nexussend.Nexus can't know about the
// Inbound Connector's messages and logs.
type checkedSender struct {
	next nexussend.Sender
	// dc is the client's data converter, codec included: what Temporal receives is its output.
	dc converter.DataConverter
}

// Send refuses op as too large, without sending it, if its encoded input is over maxInputSize, so
// its message goes to the dead-letter topic (see maxInputSize).
// An error that means Temporal couldn't be reached says so, since on its own it is only "context
// deadline exceeded".
func (s checkedSender) Send(ctx context.Context, op nexussend.Operation) error {
	payload, err := s.dc.ToPayload(op.Input)
	if err != nil {
		return fmt.Errorf("encode the operation's input: %w", err) // such as a codec server down: retried
	}
	if size := proto.Size(payload); size > maxInputSize {
		return fmt.Errorf("%w: its input is %d bytes encoded, over the %d bytes the Inbound Connector sends (Temporal's 2 MiB payload limit, less %d bytes for the receiver)",
			nexussend.ErrTooLarge, size, maxInputSize, inputMargin)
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
