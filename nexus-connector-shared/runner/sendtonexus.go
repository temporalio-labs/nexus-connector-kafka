package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// This file is the SendToNexus an Inbound Connector gets: each message starts its receiver's
// operation as a standalone Nexus operation, retried until it starts.

// maxInputSize is the most a message's encoded input can be: Temporal's payload limit (2 MiB, on
// Temporal Cloud and by default) less inputMargin, which leaves the receiver room to add to it,
// such as in its own workflow's input. A server with a lower limit refuses a larger input itself,
// which is ErrMessageCannotBeSent too.
const maxInputSize = 2<<20 - inputMargin

const inputMargin = 64 << 10

// NewSendToNexus returns the SendToNexus an Inbound Connector gets. receivers are the connector's,
// already checked (CheckReceivers): a message for any other receiver, or with no OperationID, is a
// bug in the connector, returned as a plain error so the program stops rather than the connector
// dropping messages. dc is c's data converter (the client options'), codec included, which
// measures each input; nil is the default.
func NewSendToNexus(c client.Client, dc converter.DataConverter, receivers []InboundNexusReceiver, logger *slog.Logger) (SendToNexus, error) {
	if dc == nil {
		dc = converter.GetDefaultDataConverter()
	}
	nexusClients := map[InboundNexusReceiver]client.NexusClient{}
	for _, r := range receivers {
		nc, err := c.NewNexusClient(client.NexusClientOptions{Endpoint: r.Endpoint, Service: r.Service})
		if err != nil {
			return nil, err
		}
		nexusClients[r] = nc
	}
	return func(ctx context.Context, r InboundNexusReceiver, m MessageForNexus) error {
		nc, ok := nexusClients[r]
		if !ok {
			return fmt.Errorf("the connector sent a message to %s/%s on endpoint %q, which ListInboundNexusReceivers didn't list", r.Service, r.Operation, r.Endpoint)
		}
		if m.OperationID == "" {
			return errors.New("the connector sent a message with no OperationID")
		}
		measured := false
		return retryUntilStarted(ctx, backoff, logger.With("endpoint", r.Endpoint, "operationID", m.OperationID), func() error {
			if !measured { // once: with a remote codec, encoding is a request
				if err := checkSize(dc, m.Input); err != nil {
					return err
				}
				measured = true
			}
			return start(ctx, nc, r, m)
		})
	}, nil
}

// retryUntilStarted calls attempt until it returns nil or an error wrapping
// ErrMessageCannotBeSent, waiting delay(n) after the nth failure and logging it. Outages and setup
// errors are retried, never given up on, so the Inbound Connector waits for them to be fixed. It
// returns ctx's error if ctx ends first.
func retryUntilStarted(ctx context.Context, delay func(attempt int) time.Duration, logger *slog.Logger, attempt func() error) error {
	for n := 1; ; n++ {
		err := attempt()
		if err == nil || errors.Is(err, ErrMessageCannotBeSent) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		logger.Warn("The operation didn't start; retrying", "attempt", n, "error", err)
		select {
		case <-time.After(delay(n)):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// backoff is retryUntilStarted's delay: one second, doubling, at most 30 seconds.
func backoff(attempt int) time.Duration {
	return min(time.Second<<min(attempt-1, 5), 30*time.Second)
}

// checkSize returns an error wrapping ErrMessageCannotBeSent if input, encoded by dc, is over
// maxInputSize, or if dc's payload converter can't encode this value (it would refuse it on every
// try), and an error to retry if a codec fails, such as a codec server down.
func checkSize(dc converter.DataConverter, input any) error {
	payload, err := dc.ToPayload(input)
	if errors.Is(err, converter.ErrUnableToEncode) || errors.Is(err, converter.ErrUnableToFindConverter) {
		return fmt.Errorf("%w: its input can't be encoded: %w", ErrMessageCannotBeSent, err)
	}
	if err != nil {
		return fmt.Errorf("encode the operation's input: %w", err)
	}
	if size := proto.Size(payload); size > maxInputSize {
		return fmt.Errorf("%w: its input is %d bytes encoded, over the %d bytes allowed (Temporal's 2 MiB payload limit, less %d bytes for the receiver)",
			ErrMessageCannotBeSent, size, maxInputSize, inputMargin)
	}
	return nil
}

// start starts m's operation once. With these policies, a start with an ID already used starts
// nothing new: if its operation is running, the start attaches to it; if it has closed, whether it
// succeeded or failed, the server reports it already started, which counts as started. So an
// operation ID is delivered at most once; a failed operation was delivered, and is handled in
// Temporal, where its receiver's workflow can be fixed and reset.
func start(ctx context.Context, nc client.NexusClient, r InboundNexusReceiver, m MessageForNexus) error {
	_, err := nc.ExecuteOperation(ctx, r.Operation, m.Input, client.StartNexusOperationOptions{
		ID:                     m.OperationID,
		ScheduleToCloseTimeout: r.OperationTimeout,
		IDConflictPolicy:       enumspb.NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING,
		IDReusePolicy:          enumspb.NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE,
		Summary:                m.Summary,
	})
	var started *serviceerror.NexusOperationExecutionAlreadyStarted
	var unavailable *serviceerror.Unavailable
	var deadline *serviceerror.DeadlineExceeded
	switch {
	case err == nil || errors.As(err, &started):
		return nil
	case refusedAsTooLarge(err):
		return fmt.Errorf("%w: the server refused its input as too large: %w", ErrMessageCannotBeSent, err)
	case ctx.Err() == nil && (errors.As(err, &unavailable) || errors.As(err, &deadline) || errors.Is(err, context.DeadlineExceeded)):
		return fmt.Errorf("can't reach Temporal, or it didn't answer in time: %w", err)
	}
	return err
}

// refusedAsTooLarge reports whether an operation was refused because its input is too large: the
// one refusal that is about the message, not the setup. That is the server's InvalidArgument
// ("exceeds size limit"), or gRPC's own limit on a request's size, which comes first for a large
// enough input: ResourceExhausted with no cause, saying "message larger than max", or, as a server
// says it, "message after decompression larger than max", which can arrive as a plain gRPC status
// rather than a serviceerror. Other refusals, including throttling and quotas (ResourceExhausted
// with a cause) and other InvalidArguments such as an operation timeout the namespace doesn't
// allow, would refuse every message alike, so they are retried, and the Inbound Connector waits
// for the setup to be fixed rather than giving up on every message.
func refusedAsTooLarge(err error) bool {
	var invalid *serviceerror.InvalidArgument
	if errors.As(err, &invalid) && strings.Contains(invalid.Error(), "exceeds size limit") {
		return true
	}
	overGRPCLimit := func(msg string) bool {
		return strings.Contains(msg, "message larger than max") || strings.Contains(msg, "message after decompression larger than max")
	}
	var exhausted *serviceerror.ResourceExhausted
	if errors.As(err, &exhausted) {
		return exhausted.Cause == enumspb.RESOURCE_EXHAUSTED_CAUSE_UNSPECIFIED && overGRPCLimit(exhausted.Error())
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.ResourceExhausted && overGRPCLimit(st.Message())
}
