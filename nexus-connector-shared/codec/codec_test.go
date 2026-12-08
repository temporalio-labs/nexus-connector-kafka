package codec

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/encryption"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
)

// codecServer serves the demo codec as a remote codec server. It answers 503 to the first
// failFirst requests, and records the last X-Namespace and Authorization headers.
type codecServer struct {
	*httptest.Server
	failFirst          atomic.Int32
	calls              atomic.Int32
	mu                 sync.Mutex
	namespace, gotAuth string
}

func newCodecServer(t *testing.T, codecs ...converter.PayloadCodec) *codecServer {
	t.Helper()
	s := &codecServer{}
	handler := converter.NewPayloadCodecHTTPHandler(codecs...)
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.calls.Add(1) <= s.failFirst.Load() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		s.mu.Lock()
		s.namespace, s.gotAuth = r.Header.Get("X-Namespace"), r.Header.Get("Authorization")
		s.mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func demoCodec(t *testing.T) converter.PayloadCodec {
	t.Helper()
	c, err := encryption.NewCodec("demo passphrase")
	require.NoError(t, err)
	return c
}

// env is an environment with no profile file and vars set.
func env(t *testing.T, vars settings.Map) settings.Map {
	t.Helper()
	vars["TEMPORAL_CONFIG_FILE"] = t.TempDir() + "/none.toml"
	return vars
}

func TestLoad(t *testing.T) {
	s, err := Load(env(t, settings.Map{}))
	require.NoError(t, err)
	require.False(t, s.Enabled())
	require.Contains(t, s.String(), "unencrypted")

	s, err = Load(env(t, settings.Map{EndpointEnvVar: "https://codec.example.com", AuthEnvVar: "Bearer s3cr3t"}))
	require.NoError(t, err)
	require.True(t, s.Enabled())
	require.Equal(t, "encoded with the remote codec at https://codec.example.com (TEMPORAL_CODEC_AUTH set)", s.String())
	require.NotContains(t, s.String(), "s3cr3t")

	_, err = Load(env(t, settings.Map{EndpointEnvVar: "codec.example.com"}))
	require.EqualError(t, err, `TEMPORAL_CODEC_ENDPOINT must be an http or https URL, such as https://codec.example.com, not "codec.example.com"`)
}

// With TEMPORAL_CODEC_ENDPOINT set, every payload goes through the remote codec, which gets the
// namespace and the auth header, and what would go to Temporal is encrypted.
func TestApply_RemoteCodecEncryptsPayloads(t *testing.T) {
	server := newCodecServer(t, demoCodec(t))
	opts := client.Options{Namespace: "connectors"}
	s, err := Apply(env(t, settings.Map{EndpointEnvVar: server.URL + "/", AuthEnvVar: "Bearer s3cr3t"}), &opts)
	require.NoError(t, err)
	require.True(t, s.Enabled())

	payload, err := opts.DataConverter.ToPayload("card 4242")
	require.NoError(t, err)
	require.Equal(t, "binary/encrypted", string(payload.GetMetadata()["encoding"]))
	require.NotContains(t, string(payload.GetData()), "4242")
	var got string
	require.NoError(t, opts.DataConverter.FromPayload(payload, &got))
	require.Equal(t, "card 4242", got)

	require.NoError(t, Check(opts.DataConverter))
	server.mu.Lock()
	defer server.mu.Unlock()
	require.Equal(t, "connectors", server.namespace)
	require.Equal(t, "Bearer s3cr3t", server.gotAuth)
}

// With nothing set, the data converter is left alone.
func TestApply_NoCodec(t *testing.T) {
	opts := client.Options{}
	s, err := Apply(env(t, settings.Map{}), &opts)
	require.NoError(t, err)
	require.False(t, s.Enabled())
	require.Nil(t, opts.DataConverter)
}

// Codecs compiled in apply with no variable set.
func TestApply_CompiledCodecs(t *testing.T) {
	old := PayloadCodecs
	PayloadCodecs = []converter.PayloadCodec{demoCodec(t)}
	t.Cleanup(func() { PayloadCodecs = old })

	opts := client.Options{}
	s, err := Apply(env(t, settings.Map{}), &opts)
	require.NoError(t, err)
	require.Equal(t, "encoded with 1 codec(s) compiled in", s.String())
	payload, err := opts.DataConverter.ToPayload("x")
	require.NoError(t, err)
	require.Equal(t, "binary/encrypted", string(payload.GetMetadata()["encoding"]))
}

// A codec server that does nothing would let payloads reach Temporal as they are.
func TestCheck_Unchanged(t *testing.T) {
	server := newCodecServer(t) // no codecs: it returns payloads unchanged
	opts := client.Options{}
	_, err := Apply(env(t, settings.Map{EndpointEnvVar: server.URL}), &opts)
	require.NoError(t, err)
	require.ErrorIs(t, Check(opts.DataConverter), ErrUnchanged)
}

// A codec server that refuses the request, such as for a wrong TEMPORAL_CODEC_AUTH, fails Check.
func TestCheck_Refused(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer server.Close()
	opts := client.Options{}
	_, err := Apply(env(t, settings.Map{EndpointEnvVar: server.URL}), &opts)
	require.NoError(t, err)
	require.ErrorContains(t, Check(opts.DataConverter), "Unauthorized")
}

// At startup, a codec server that isn't up yet is waited for, with a warning per attempt.
func TestWaitAtStartup_RetriesUntilTheCodecWorks(t *testing.T) {
	old := retryDelay
	retryDelay = 10 * time.Millisecond
	t.Cleanup(func() { retryDelay = old })

	fastRetries(t)
	server := newCodecServer(t, demoCodec(t))
	server.failFirst.Store(int32(len(retryDelays)) + 2) // more than one Check's retries
	opts := client.Options{}
	e := env(t, settings.Map{EndpointEnvVar: server.URL})
	_, err := Apply(e, &opts)
	require.NoError(t, err)

	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	require.NoError(t, WaitAtStartup(context.Background(), e, opts.DataConverter, logger))
	require.Contains(t, buf.String(), "level=WARN msg=\"Can't use the payload codec yet")
	require.Contains(t, buf.String(), "level=INFO msg=\"Payload codec works")
}

func TestWaitAtStartup_StopsWithTheContext(t *testing.T) {
	fastRetries(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	opts := client.Options{}
	e := env(t, settings.Map{EndpointEnvVar: server.URL})
	_, err := Apply(e, &opts)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, WaitAtStartup(ctx, e, opts.DataConverter, slog.Default()), context.DeadlineExceeded)
}

// Errors go through the codec too: their details (which the SDK's default failure converter would
// send as they are), messages and stack traces. Their type and retryability stay readable, and the
// same converter reads them back.
func TestApply_ErrorsAreEncoded(t *testing.T) {
	server := newCodecServer(t, demoCodec(t))
	opts := client.Options{}
	_, err := Apply(env(t, settings.Map{EndpointEnvVar: server.URL}), &opts)
	require.NoError(t, err)
	require.NotNil(t, opts.FailureConverter)
	failure := opts.FailureConverter.ErrorToFailure(temporal.NewApplicationError("request for card 4242 failed", "HTTPError", "response body 4242"))
	details := failure.GetApplicationFailureInfo().GetDetails().GetPayloads()
	require.Len(t, details, 1)
	require.Equal(t, "binary/encrypted", string(details[0].GetMetadata()["encoding"]))
	require.NotContains(t, string(details[0].GetData()), "4242")
	require.Equal(t, "Encoded failure", failure.GetMessage())
	require.Equal(t, "binary/encrypted", string(failure.GetEncodedAttributes().GetMetadata()["encoding"]))
	require.NotContains(t, string(failure.GetEncodedAttributes().GetData()), "4242")
	require.Equal(t, "HTTPError", failure.GetApplicationFailureInfo().GetType(), "the type stays readable")

	var appErr *temporal.ApplicationError
	require.ErrorAs(t, opts.FailureConverter.FailureToError(failure), &appErr)
	require.Equal(t, "request for card 4242 failed", appErr.Message(), "the same converter reads the message back")
}

// fastRetries makes the remote codec's retries quick for a test.
func fastRetries(t *testing.T) {
	t.Helper()
	old := retryDelays
	retryDelays = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { retryDelays = old })
}

// captureLog sends slog's default logger to a buffer for a test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

// A codec server that fails to connect or answers 5xx is retried, a few times, each retry logged
// with the endpoint but never the auth header; then the error names the endpoint.
func TestRemoteCodec_RetriesTransientFailures(t *testing.T) {
	fastRetries(t)
	log := captureLog(t)
	server := newCodecServer(t, demoCodec(t))
	server.failFirst.Store(2)
	opts := client.Options{}
	_, err := Apply(env(t, settings.Map{EndpointEnvVar: server.URL, AuthEnvVar: "Bearer s3cr3t"}), &opts)
	require.NoError(t, err)
	payload, err := opts.DataConverter.ToPayload("x")
	require.NoError(t, err, "two 503s are retried")
	require.Equal(t, "binary/encrypted", string(payload.GetMetadata()["encoding"]))
	require.EqualValues(t, 3, server.calls.Load())
	require.Contains(t, log.String(), "The payload codec server failed; retrying")
	require.Contains(t, log.String(), "endpoint="+server.URL)
	require.NotContains(t, log.String(), "s3cr3t")

	server.calls.Store(0)
	server.failFirst.Store(100)
	_, err = opts.DataConverter.ToPayload("x")
	var codecErr *Error
	require.ErrorAs(t, err, &codecErr)
	require.Equal(t, "encode", codecErr.Op)
	require.ErrorContains(t, err, "the payload codec server "+server.URL+" could not encode: Service Unavailable")
	require.EqualValues(t, len(retryDelays)+1, server.calls.Load(), "bounded")

	server.Close()
	_, err = opts.DataConverter.ToPayload("x")
	require.ErrorContains(t, err, "the payload codec server "+server.URL+" could not encode: Post")
	require.ErrorContains(t, err, "connect")
}

// A 4xx, such as a wrong TEMPORAL_CODEC_AUTH, is not retried.
func TestRemoteCodec_DoesNotRetry4xx(t *testing.T) {
	fastRetries(t)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer server.Close()
	opts := client.Options{}
	_, err := Apply(env(t, settings.Map{EndpointEnvVar: server.URL}), &opts)
	require.NoError(t, err)
	_, err = opts.DataConverter.ToPayload("x")
	require.ErrorContains(t, err, "Unauthorized")
	require.EqualValues(t, 1, calls.Load())
}

// With the codec server down, the SDK's failure converter panics encoding an error (so a Nexus or
// activity worker drops the task unanswered); Apply's converter instead returns a retryable failure
// saying why, with nothing of the error it replaces, whose data the codec would have protected.
func TestApply_CodecDownErrorsDoNotPanic(t *testing.T) {
	fastRetries(t)
	server := newCodecServer(t, demoCodec(t))
	opts := client.Options{}
	_, err := Apply(env(t, settings.Map{EndpointEnvVar: server.URL}), &opts)
	require.NoError(t, err)
	server.Close()

	var failure *failurepb.Failure
	require.NotPanics(t, func() {
		failure = opts.FailureConverter.ErrorToFailure(temporal.NewNonRetryableApplicationError("request for card 4242 failed", "", nil, "body 4242"))
	})
	require.Contains(t, failure.GetMessage(), "an error could not be encoded with the payload codec, so it is not sent, and this attempt fails and is retried: the payload codec server "+server.URL+" could not encode")
	require.False(t, failure.GetApplicationFailureInfo().GetNonRetryable())
	require.Empty(t, failure.GetApplicationFailureInfo().GetDetails().GetPayloads())
	require.NotContains(t, failure.String(), "4242")

	// A Nexus handler error stays one, retryable, so the caller's server retries the task.
	require.NotPanics(t, func() {
		failure = opts.FailureConverter.ErrorToFailure(nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "bad card 4242"))
	})
	require.Equal(t, string(nexus.HandlerErrorTypeInternal), failure.GetNexusHandlerFailureInfo().GetType())
	require.NotContains(t, failure.String(), "4242")

	// A result the codec couldn't encode says so: the work was done, and will be again.
	require.NotPanics(t, func() {
		_, encErr := opts.DataConverter.ToPayloads("result")
		failure = opts.FailureConverter.ErrorToFailure(encErr)
	})
	require.Contains(t, failure.GetMessage(), "the result could not be encoded with the payload codec, so this attempt fails and is retried, doing its work again (such as sending a request): the payload codec server "+server.URL+" could not encode")
	require.False(t, failure.GetApplicationFailureInfo().GetNonRetryable())
}

// panicking is a failure converter whose ErrorToFailure panics with panicWith, or, if it is nil,
// dereferences a nil pointer.
type panicking struct {
	converter.FailureConverter
	panicWith error
}

func (p panicking) ErrorToFailure(error) *failurepb.Failure {
	if p.panicWith != nil {
		panic(p.panicWith)
	}
	var f *failurepb.Failure
	_ = f.Message // a nil pointer dereference: a runtime.Error
	return f
}

// Only the SDK's codec-error panic becomes a failure: a bug, such as a nil pointer, still panics,
// rather than being reported as the codec's.
func TestFailureConverter_RePanicsOnABug(t *testing.T) {
	var r any
	func() {
		defer func() { r = recover() }()
		failureConverter{panicking{}}.ErrorToFailure(errors.New("x"))
	}()
	var bug runtime.Error
	require.NotNil(t, r, "a runtime error must propagate")
	require.ErrorAs(t, r.(error), &bug)

	f := failureConverter{panicking{panicWith: errors.New("codec down")}}.ErrorToFailure(errors.New("x"))
	require.Contains(t, f.GetMessage(), "could not be encoded with the payload codec")
}
