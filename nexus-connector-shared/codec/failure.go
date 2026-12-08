package codec

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime"

	"github.com/nexus-rpc/sdk-go/nexus"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
)

// failureConverter is the failure converter Apply sets, made safe for a codec that fails.
//
// The SDK's default failure converter panics when the codec can't encode an error's message or
// details (sdk-go v1.51.0, internal/failure_converter.go:206 and internal/error.go:1143). A Nexus
// or activity worker recovers the panic but drops the task unanswered, so it runs again only once
// it times out, and with the codec server down, every task did that. Here a failure that can't be
// encoded is replaced by a retryable one that says why and carries nothing else, since what it
// replaces may hold the data the codec exists to protect.
//
// Programs using it run Nexus operations and activities, never workflows: in a workflow task the
// panic would be better left to fail the task.
type failureConverter struct {
	converter.FailureConverter
}

func (c failureConverter) ErrorToFailure(err error) (f *failurepb.Failure) {
	// An activity whose result can't be encoded fails with the codec's own error, unwrapped (a
	// wrapped one is something else, such as an input that couldn't be encoded): say what that
	// means, as the codec error alone doesn't.
	var resultErr *Error
	if ce, ok := err.(*Error); ok && ce.Op == "encode" {
		resultErr = ce
		err = temporal.NewApplicationErrorWithCause(resultNotEncoded(ce), "", ce)
	}
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		codecErr, ok := r.(error)
		var bug runtime.Error // such as a nil pointer: a bug, not the codec
		if !ok || errors.As(codecErr, &bug) {
			panic(r) //nolint:forbidigo // not the SDK's codec-error panic: leave it to whoever handled it before
		}
		f = unencodedFailure(err, codecErr, resultErr)
	}()
	return c.FailureConverter.ErrorToFailure(err)
}

// WithSerializationContext keeps the wrapped converter's serialization context, if it has one.
func (c failureConverter) WithSerializationContext(ctx converter.SerializationContext) converter.FailureConverter {
	return failureConverter{converter.WithFailureConverterSerializationContext(c.FailureConverter, ctx)}
}

// plainFailures converts a failure with no payloads, so the codec isn't used.
var plainFailures = temporal.NewDefaultFailureConverter(temporal.DefaultFailureConverterOptions{})

func resultNotEncoded(ce *Error) string {
	return fmt.Sprintf("the result could not be encoded with the payload codec, so this attempt fails and is "+
		"retried, doing its work again (such as sending a request): %v", ce)
}

// unencodedFailure is a retryable failure in place of err, which the codec couldn't encode;
// resultErr, if not nil, is the codec failing to encode a result, which err stands for.
func unencodedFailure(err, codecErr error, resultErr *Error) *failurepb.Failure {
	msg := "an error could not be encoded with the payload codec, so it is not sent, and this attempt " +
		"fails and is retried: " + codecErr.Error()
	if resultErr != nil {
		msg = resultNotEncoded(resultErr)
	}
	// Not err itself: it may hold what the codec protects.
	slog.Error("Payload codec failed: " + msg)
	var handlerErr *nexus.HandlerError
	if errors.As(err, &handlerErr) {
		// Internal is retryable: the caller's server retries the Nexus task.
		return plainFailures.ErrorToFailure(&nexus.HandlerError{Type: nexus.HandlerErrorTypeInternal, Message: msg})
	}
	return plainFailures.ErrorToFailure(temporal.NewApplicationError(msg, ""))
}
