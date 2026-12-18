package kafka

import (
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Mechanism is how Kafka checks the username and password (the SASL mechanism).
type Mechanism string

const (
	ScramSHA256 Mechanism = "SCRAM-SHA-256"
	ScramSHA512 Mechanism = "SCRAM-SHA-512"
	// Plain sends the password as it is, so use it only over TLS. Confluent Cloud and Azure Event
	// Hubs use it.
	Plain Mechanism = "PLAIN"
)

// Mechanisms are the mechanisms the programs support, the default first.
var Mechanisms = []Mechanism{ScramSHA256, ScramSHA512, Plain}

func (c Config) authOpts() []kgo.Opt {
	var opts []kgo.Opt
	if c.TLS != nil {
		// kgo clones it and sets ServerName to each broker's host.
		opts = append(opts, kgo.DialTLSConfig(c.TLS))
	}
	if c.Username != "" {
		opts = append(opts, kgo.SASL(c.saslMechanism()))
	}
	return opts
}

// mechanism is c's Mechanism, ScramSHA256 if it isn't set.
func (c Config) mechanism() Mechanism {
	if c.Mechanism == "" {
		return ScramSHA256
	}
	return c.Mechanism
}

func (c Config) saslMechanism() sasl.Mechanism {
	switch c.mechanism() {
	case ScramSHA512:
		return scram.Auth{User: c.Username, Pass: c.Password}.AsSha512Mechanism()
	case Plain:
		return plain.Auth{User: c.Username, Pass: c.Password}.AsMechanism()
	default:
		return scram.Auth{User: c.Username, Pass: c.Password}.AsSha256Mechanism()
	}
}
