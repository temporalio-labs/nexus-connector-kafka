package codec

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
)

// retryDelays are the waits between attempts to reach the remote codec server: a request that
// can't connect or gets a 5xx is tried len(retryDelays)+1 times in all, within requestTimeout.
var retryDelays = []time.Duration{200 * time.Millisecond, time.Second, 2 * time.Second}

// retryTransport retries a call to the remote codec server that fails to connect or gets a 5xx,
// so a codec server that restarts or stalls for a moment doesn't fail the task that needed it,
// which would make it run again (Temporal advises handling transient failures in the codec, with
// bounded retries). A 4xx, such as a wrong TEMPORAL_CODEC_AUTH, is not retried.
type retryTransport struct {
	next     http.RoundTripper
	endpoint string // for the log; never the auth header
}

func (t retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		resp, err := t.next.RoundTrip(req)
		if (err == nil && resp.StatusCode < 500) || attempt == len(retryDelays) || req.GetBody == nil {
			return resp, err
		}
		reason := ""
		if err != nil {
			reason = err.Error()
		} else {
			reason = resp.Status
		}
		delay := retryDelays[attempt]
		slog.Warn("The payload codec server failed; retrying in "+delay.String(),
			"endpoint", t.endpoint, "attempt", attempt+1, "error", reason)
		select {
		case <-req.Context().Done():
			return resp, err // out of time: this attempt's result is the answer
		case <-time.After(delay):
		}
		if resp != nil {
			_ = resp.Body.Close()
		}
		body, err := req.GetBody()
		if err != nil {
			return nil, err
		}
		req = req.Clone(req.Context())
		req.Body = body
	}
}

// Error is the remote codec server failing to encode or decode payloads, after retries.
type Error struct {
	Endpoint string // TEMPORAL_CODEC_ENDPOINT
	Op       string // "encode" or "decode"
	Err      error
}

func (e *Error) Error() string {
	return fmt.Sprintf("the payload codec server %s could not %s: %v", e.Endpoint, e.Op, e.Err)
}

func (e *Error) Unwrap() error { return e.Err }

// remoteCodec is the remote codec with its errors as *Error, naming the endpoint.
type remoteCodec struct {
	codec    converter.PayloadCodec
	endpoint string
}

func (c remoteCodec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out, err := c.codec.Encode(payloads)
	if err != nil {
		return out, &Error{Endpoint: c.endpoint, Op: "encode", Err: err}
	}
	return out, nil
}

func (c remoteCodec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out, err := c.codec.Decode(payloads)
	if err != nil {
		return out, &Error{Endpoint: c.endpoint, Op: "decode", Err: err}
	}
	return out, nil
}
