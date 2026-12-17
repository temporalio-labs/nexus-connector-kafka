// Package livetest is for tests only: helpers for a connector's live tests, which run against the
// real system (a test account) rather than a fake, to find what a fake can't: the system changing
// its API, deprecating a URL, or refusing a login method. Live tests are in files built only with
// the live tag (//go:build live), named TestLive..., and run with make test-live: weekly, by hand,
// and on pushes to main, with the credentials in the CI's secrets.
package livetest

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// Environment is the value of each of names from the process's environment, where CI puts the test
// account's credentials. A live test never skips: it fails naming every variable that isn't set,
// so a run that lost its secrets doesn't pass by testing nothing.
func Environment(t *testing.T, names ...string) settings.Map {
	t.Helper()
	env := settings.Map{}
	var missing []string
	for _, name := range names {
		v, ok := settings.OS().LookupEnv(name)
		if !ok || v == "" {
			missing = append(missing, name)
		}
		env[name] = v
	}
	require.Empty(t, missing, "the live tests need the test account's settings: set %s", strings.Join(missing, ", "))
	return env
}

// DeprecationWatcher is an http.RoundTripper that records every response announcing that what was
// called is deprecated or going away: a Deprecation or Sunset header (RFC 9745, RFC 8594), or a
// Warning header. Give the system's client one in a live test, then RequireNoDeprecations.
type DeprecationWatcher struct {
	Next http.RoundTripper // nil for http.DefaultTransport

	mu      sync.Mutex
	notices []string
}

// RoundTrip sends req through Next and records any deprecation notice in the response.
func (w *DeprecationWatcher) RoundTrip(req *http.Request) (*http.Response, error) {
	next := w.Next
	if next == nil {
		next = http.DefaultTransport
	}
	resp, err := next.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	for _, header := range []string{"Deprecation", "Sunset", "Warning"} {
		for _, v := range resp.Header.Values(header) { // every one: a header can repeat
			w.mu.Lock()
			w.notices = append(w.notices, fmt.Sprintf("%s %s: %s: %s", req.Method, req.URL.Path, header, v))
			w.mu.Unlock()
		}
	}
	return resp, nil
}

// Notices is every deprecation notice recorded so far.
func (w *DeprecationWatcher) Notices() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.notices...)
}

// RequireNoDeprecations fails the test if any response w saw announced a deprecation.
func RequireNoDeprecations(t *testing.T, w *DeprecationWatcher) {
	t.Helper()
	require.Empty(t, w.Notices(), "the system says something the connector calls is deprecated or going away: update the connector before it stops working")
}
