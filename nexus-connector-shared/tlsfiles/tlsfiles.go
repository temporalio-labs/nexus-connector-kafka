// Package tlsfiles turns the files a connector is given for a TLS connection to its system (a
// private CA, a client certificate and its key for mTLS) into a *tls.Config, checking them all at
// once. A connector declares its own variables for the paths, such as KAFKA_TLS_SERVER_CA_CERT_PATH,
// and may have several sets, such as one per host; this package only reads the files.
package tlsfiles

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

// Files are the PEM files for a TLS connection. Every path is optional: with no ServerCA, the
// system's CAs check the server's certificate; with no client certificate, the client doesn't
// show one. ClientCert and ClientKey go together, for mTLS.
type Files struct {
	ServerCA   string
	ClientCert string
	ClientKey  string
}

// IsZero reports whether no path is set.
func (f Files) IsZero() bool { return f == Files{} }

// Load reads the files into a TLS configuration with TLS 1.2 or later, reporting every problem at
// once. Its errors name the paths, never the files' contents.
func (f Files) Load() (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	var errs []error
	if f.ServerCA != "" {
		pool, err := loadCA(f.ServerCA)
		if err != nil {
			errs = append(errs, err)
		}
		cfg.RootCAs = pool
	}
	switch {
	case f.ClientCert != "" && f.ClientKey != "":
		cert, err := tls.LoadX509KeyPair(f.ClientCert, f.ClientKey)
		if err != nil {
			errs = append(errs, fmt.Errorf("load the client certificate %s and its key %s: %w", f.ClientCert, f.ClientKey, err))
		}
		cfg.Certificates = []tls.Certificate{cert}
	case f.ClientCert != "":
		errs = append(errs, errors.New("a client certificate needs its private key too"))
	case f.ClientKey != "":
		errs = append(errs, errors.New("a client private key needs its certificate too"))
	default: // no client certificate
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return cfg, nil
}

func loadCA(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read the server CA certificate: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("the server CA certificate %s has no PEM certificate in it", path)
	}
	return pool, nil
}
