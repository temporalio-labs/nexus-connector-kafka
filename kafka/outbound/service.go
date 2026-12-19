package outbound

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/config"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/temporalnexus"
)

// replyMargin is how long before the Nexus request's deadline a write stops waiting for Kafka, so
// the handler can still reply with why it failed rather than let the request time out.
const replyMargin = time.Second

// newService builds the KafkaService Nexus service. Its one operation, write, is synchronous: it
// writes within the Nexus request and returns, with no activity or workflow behind it. Each
// attempt has until replyMargin before the request's deadline (10 seconds by default on the
// server). A failure retrying can fix is a retryable handler error, which the caller's server
// retries with its own backoff until the caller's Nexus operation times out; a write Kafka refused
// for good, bad input, or a topic not allowed, is final (see errors.go and kafka.Writer.Write).
// report logs failed writes.
//
// It takes its input as a RawValue (after the payload codec, if any) and decodes it itself:
// otherwise the SDK refuses bad input with only "cannot deserialize operation input", saying
// neither what was wrong nor carrying a WriteError.
func newService(w *topicWriter, report *failureReport) *nexus.Service {
	write := nexus.NewSyncOperation(kafkaapi.KafkaService.Write.Name(),
		func(ctx context.Context, raw converter.RawValue, opts nexus.StartOperationOptions) (kafkaapi.WriteOutput, error) {
			in, err := decodeInput(raw)
			if err == nil {
				writeCtx := ctx
				if deadline, ok := ctx.Deadline(); ok {
					var cancel context.CancelFunc
					writeCtx, cancel = context.WithDeadline(ctx, deadline.Add(-replyMargin))
					defer cancel()
				}
				var rec *kgo.Record
				if rec, err = w.write(writeCtx, opts.RequestID, in); err == nil {
					temporalnexus.GetLogger(ctx).Info("Wrote message", "topic", in.Topic, "partition", rec.Partition, "offset", rec.Offset)
					return kafkaapi.WriteOutput{}, nil
				}
			}
			// Every error decodeInput and write return is a handler error.
			var he *nexus.HandlerError
			if !errors.As(err, &he) {
				he = &nexus.HandlerError{Type: nexus.HandlerErrorTypeInternal, Message: err.Error()}
			}
			report.failed(in.Topic, he)
			return kafkaapi.WriteOutput{}, he
		})
	svc := nexus.NewService(kafkaapi.KafkaService.ServiceName)
	svc.MustRegister(write)
	return svc
}

// maxReasonLen caps each reason in an invalidInput, since the generated decoder quotes each unknown
// field's name, and a name can be megabytes.
const maxReasonLen = 200

// decodeInput decodes raw, JSON, as a WriteInput with exactly one of value and valueBytes, which
// the contract can't require itself. On error it returns an invalidInput saying what was wrong (each
// field's problem, or why it isn't JSON), and as much of the input as it read, for its topic.
func decodeInput(raw converter.RawValue) (kafkaapi.WriteInput, error) {
	var in kafkaapi.WriteInput
	var data []byte
	if p := raw.Payload(); p != nil {
		data = p.GetData()
	}
	if !validText(data) {
		return in, invalidInput(in.Topic, "not valid UTF-8 (an invalid byte, or an unpaired surrogate escape such as \\ud800): send bytes as valueBytes")
	}
	err := json.Unmarshal(data, &in)
	if err == nil {
		// json.Unmarshal lets the last of a key set twice win, so a check that read the first
		// would see another topic or value than the one written.
		if dups := config.DuplicateKeys(data); len(dups) > 0 {
			return in, invalidInput(in.Topic, truncate(dups[0].Error()))
		}
		// An empty valueBytes decodes to empty bytes, not nil, so nil means it was left out.
		switch {
		case in.Value != nil && in.ValueBytes != nil:
			return in, invalidInput(in.Topic, "value and valueBytes: set only one")
		case in.Value == nil && in.ValueBytes == nil:
			return in, invalidInput(in.Topic, "value or valueBytes: required")
		}
		return in, nil
	}
	// The generated decoder reports every field's problem as a PayloadValidationError whose
	// details are the violations.
	var appErr *temporal.ApplicationError
	var violations []kafkaapi.Violation
	if errors.As(err, &appErr) && appErr.Details(&violations) == nil && len(violations) > 0 {
		reasons := make([]string, len(violations))
		for i, v := range violations {
			reasons[i] = truncate(v.String())
		}
		return in, invalidInput(in.Topic, strings.Join(reasons, "; "))
	}
	return in, invalidInput(in.Topic, "not a JSON object: "+truncate(err.Error()))
}

// truncate is s cut to at most maxReasonLen bytes, at the start of a character, so a multi-byte
// character is never split.
func truncate(s string) string {
	if len(s) <= maxReasonLen {
		return s
	}
	end := maxReasonLen
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end] + "..."
}

// validText reports whether data, JSON, is valid UTF-8 and every \u escape in it that is half of
// a surrogate pair is in a pair. json.Unmarshal turns an invalid byte and an unpaired surrogate
// into U+FFFD, so it would write other text than the caller sent, with no error. A backslash
// appears only in a string in valid JSON; anything else invalid is left to json.Unmarshal.
func validText(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			continue
		}
		r, ok := escape(data, i)
		switch {
		case !ok:
			i++ // \" and the like
		case utf16.IsSurrogate(r) && r < 0xdc00: // a high surrogate, which a low one must follow
			low, ok := escape(data, i+6)
			if !ok || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 11
		case utf16.IsSurrogate(r): // a low surrogate on its own
			return false
		default:
			i += 5
		}
	}
	return true
}

// escape is the code unit of the \uXXXX escape at data[i], if there is one.
func escape(data []byte, i int) (rune, bool) {
	if i+6 > len(data) || data[i] != '\\' || data[i+1] != 'u' {
		return 0, false
	}
	n, err := strconv.ParseUint(string(data[i+2:i+6]), 16, 16)
	return rune(n), err == nil
}
