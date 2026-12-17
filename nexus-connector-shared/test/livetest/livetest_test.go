package livetest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDeprecationWatcher(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/old" {
			w.Header().Set("Deprecation", "@1767225600")
			w.Header().Set("Sunset", "Thu, 01 Jul 2027 00:00:00 GMT")
		}
		if r.URL.Path == "/warned" { // a deprecation behind another warning
			w.Header().Add("Warning", `110 - "Response is Stale"`)
			w.Header().Add("Warning", `299 - "Deprecated API version"`)
		}
	}))
	defer server.Close()
	watcher := &DeprecationWatcher{}
	c := &http.Client{Transport: watcher}
	for _, path := range []string{"/current", "/old", "/warned"} {
		resp, err := c.Get(server.URL + path)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}
	require.Equal(t, []string{
		"GET /old: Deprecation: @1767225600",
		"GET /old: Sunset: Thu, 01 Jul 2027 00:00:00 GMT",
		`GET /warned: Warning: 110 - "Response is Stale"`,
		`GET /warned: Warning: 299 - "Deprecated API version"`,
	}, watcher.Notices())
}
