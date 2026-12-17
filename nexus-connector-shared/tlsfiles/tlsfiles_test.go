package tlsfiles

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/test/testcerts"
)

func TestLoad(t *testing.T) {
	certs := testcerts.New(t)
	cfg, err := Files{}.Load()
	require.NoError(t, err)
	require.Nil(t, cfg.RootCAs, "the system's CAs")
	require.Empty(t, cfg.Certificates)
	require.Equal(t, uint16(tls.VersionTLS12), cfg.MinVersion)

	_, err = Files{ClientCert: certs.ClientCert}.Load()
	require.EqualError(t, err, "a client certificate needs its private key too")
	_, err = Files{ClientKey: certs.ClientKey}.Load()
	require.EqualError(t, err, "a client private key needs its certificate too")

	notPEM := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(notPEM, []byte("not a certificate"), 0o600))
	_, err = Files{ServerCA: notPEM, ClientCert: certs.ClientCert, ClientKey: certs.ServerKey}.Load()
	require.ErrorContains(t, err, "has no PEM certificate in it")
	require.ErrorContains(t, err, "load the client certificate", "every problem at once")

	_, err = Files{ServerCA: filepath.Join(t.TempDir(), "missing.pem")}.Load()
	require.ErrorContains(t, err, "read the server CA certificate")
}

func TestIsZero(t *testing.T) {
	require.True(t, Files{}.IsZero())
	require.False(t, Files{ClientKey: "k"}.IsZero())
}

// TestLoad_ConnectsWithMTLS checks a loaded configuration is usable: it trusts a server the CA
// signed and shows the client certificate to a server that requires one.
func TestLoad_ConnectsWithMTLS(t *testing.T) {
	certs := testcerts.New(t)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	srv.TLS = certs.Server(t, true)
	srv.StartTLS()
	defer srv.Close()

	get := func(f Files) error {
		cfg, err := f.Load()
		require.NoError(t, err)
		resp, err := (&http.Client{Transport: &http.Transport{TLSClientConfig: cfg}}).Get(srv.URL)
		if err == nil {
			_ = resp.Body.Close()
		}
		return err
	}
	require.NoError(t, get(Files{ServerCA: certs.CA, ClientCert: certs.ClientCert, ClientKey: certs.ClientKey}))
	require.Error(t, get(Files{ServerCA: certs.CA}), "the server requires a client certificate")
	require.Error(t, get(Files{ClientCert: certs.ClientCert, ClientKey: certs.ClientKey}), "the system's CAs don't trust the test CA")
}
