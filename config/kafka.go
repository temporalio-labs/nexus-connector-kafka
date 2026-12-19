package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"

	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/tlsfiles"
)

// This file lists the Kafka variables both programs read, as one section that Inbound and Outbound
// share. The programs load them with their Program and read them with Kafka; the setup page shows
// them and `make docs` generates docs/setup.md's tables from them. Add a new Kafka variable here
// only, with its help text and check, then run `make docs`.

// KafkaSection is the Kafka variables, in the order the setup page and the docs show them.
var KafkaSection = &settings.Section{Title: "Kafka", Variables: []*settings.Variable{
	brokersSetting.Variable, usernameSetting.Variable, passwordSetting.Variable,
	mechanismSetting.Variable, tlsSetting.Variable, tlsServerCASetting.Variable, tlsClientCertSetting.Variable,
	tlsClientKeySetting.Variable, clientLogLevelSetting.Variable,
}}

// KafkaChecks check the Kafka variables against each other. Both programs run them in their
// VerifyConfigurationValues (settings.RunChecks), and LoadKafka runs them.
var KafkaChecks = []func(settings.Env) error{loginCheck, mechanismCheck, tlsCheck}

var clientLogLevelSetting = settings.Define(settings.Variable{
	Name:    "KAFKA_CLIENT_LOG_LEVEL",
	Default: "warn",
	Help: "How much the Kafka client library (franz-go) logs, in the program's log; at `warn`, failed connections " +
		"to brokers, failed logins and consumer group errors, which show why the program stopped making progress: " +
		settings.LogLevelHelp + " `debug` lines show only with `LOG_LEVEL=debug`.",
}, settings.LogLevel("KAFKA_CLIENT_LOG_LEVEL"))

var brokersSetting = settings.Define(settings.Variable{
	Name:     "KAFKA_BROKERS",
	Required: "yes",
	Help: "The Kafka brokers to connect to, as a comma-separated list of `host:port`, such as " +
		"`broker1:9092,broker2:9092`. One reachable broker is enough to find the rest.",
}, func(v string) ([]string, error) {
	if strings.TrimSpace(v) == "" {
		return nil, settings.Required("KAFKA_BROKERS", "the Kafka brokers, as comma-separated host:port")
	}
	var brokers []string
	var errs []error
	for _, b := range strings.Split(v, ",") {
		b = strings.TrimSpace(b)
		if err := checkBroker(b); err != nil {
			errs = append(errs, err)
			continue
		}
		brokers = append(brokers, b)
	}
	return brokers, errors.Join(errs...)
})

// checkBroker checks one entry of KAFKA_BROKERS. franz-go would take an empty entry as
// localhost:9092 and fail to dial an entry with a scheme, so both would pass startup and then fail
// forever.
func checkBroker(b string) error {
	switch {
	case b == "":
		return errors.New("KAFKA_BROKERS has an empty entry: remove the extra comma")
	case strings.Contains(b, "://"):
		return fmt.Errorf("KAFKA_BROKERS entry %q has a scheme: give host:port only, such as broker1:9092", b)
	}
	host, port, err := net.SplitHostPort(b)
	if err != nil || host == "" {
		return fmt.Errorf("KAFKA_BROKERS entry %q must be host:port, such as broker1:9092", b)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("KAFKA_BROKERS entry %q: the port must be a number from 1 to 65535", b)
	}
	return nil
}

var usernameSetting = settings.Define(settings.Variable{
	Name:    "KAFKA_USERNAME",
	Default: "none: no login",
	Help:    "Your Kafka username, if Kafka needs a login. Leave it and `KAFKA_PASSWORD` unset if it doesn't.",
	Docs:    "See [Connecting to Kafka](#connecting-to-kafka).",
}, settings.Text)

var passwordSetting = settings.Define(settings.Variable{
	Name:    "KAFKA_PASSWORD",
	Default: "none",
	Secret:  true,
	Help:    "The password for `KAFKA_USERNAME`. The startup report shows only whether it is set.",
}, settings.Text)

var mechanismSetting = settings.Define(settings.Variable{
	Name:    "KAFKA_SASL_MECHANISM",
	Default: string(kafka.ScramSHA256),
	Help: "How Kafka checks `KAFKA_USERNAME` and `KAFKA_PASSWORD`: `SCRAM-SHA-256`, `SCRAM-SHA-512` (AWS MSK), or " +
		"`PLAIN` (Confluent Cloud, Azure Event Hubs). `PLAIN` sends the password as it is, so use it with TLS.",
}, func(v string) (kafka.Mechanism, error) {
	if v == "" {
		return kafka.ScramSHA256, nil
	}
	m := kafka.Mechanism(strings.ToUpper(v))
	if !slices.Contains(kafka.Mechanisms, m) {
		return "", fmt.Errorf("KAFKA_SASL_MECHANISM must be SCRAM-SHA-256, SCRAM-SHA-512 or PLAIN, not %q", v)
	}
	return m, nil
})

// loginCheck refuses half a login: with a username alone, Kafka would be sent an empty password; with
// a password alone, there would be no login and the password would be ignored.
func loginCheck(env settings.Env) error {
	user, password := settings.Get(env, usernameSetting.Name), settings.Get(env, passwordSetting.Name)
	switch {
	case user != "" && password == "":
		return errors.New("KAFKA_USERNAME is set but KAFKA_PASSWORD isn't: set both to log in, or neither")
	case user == "" && password != "":
		return errors.New("KAFKA_PASSWORD is set but KAFKA_USERNAME isn't: set both to log in, or neither")
	}
	return nil
}

// mechanismCheck refuses a mechanism with no username, which would otherwise be ignored silently.
// An invalid mechanism is reported by its own check alone.
func mechanismCheck(env settings.Env) error {
	if _, err := mechanismSetting.Get(env); err != nil {
		return nil
	}
	if settings.Get(env, mechanismSetting.Name) != "" && settings.Get(env, usernameSetting.Name) == "" {
		return errors.New("KAFKA_SASL_MECHANISM is set but KAFKA_USERNAME isn't: set the username and password, " +
			"or unset KAFKA_SASL_MECHANISM for no login")
	}
	return nil
}

var tlsSetting = settings.Define(settings.Variable{
	Name:    "KAFKA_TLS",
	Default: "on if any KAFKA_TLS_*_PATH is set, else off",
	Help: "`true` to connect to Kafka with TLS (encrypted), as most hosted Kafka services require. The system's " +
		"certificate authorities check the brokers' certificates unless `KAFKA_TLS_SERVER_CA_CERT_PATH` is set.",
}, settings.Bool("KAFKA_TLS"))

var tlsServerCASetting = settings.Define(settings.Variable{
	Name:    "KAFKA_TLS_SERVER_CA_CERT_PATH",
	Default: "the system's",
	Help:    "The path to the certificate (PEM) of the authority that signed the brokers' certificates, if it isn't a public one. Turns on TLS.",
}, settings.Text)

var tlsClientCertSetting = settings.Define(settings.Variable{
	Name:    "KAFKA_TLS_CLIENT_CERT_PATH",
	Default: "none",
	Help:    "For mTLS: the path to the client certificate (PEM) the program logs in with, with `KAFKA_TLS_CLIENT_KEY_PATH`. Turns on TLS.",
}, settings.Text)

var tlsClientKeySetting = settings.Define(settings.Variable{
	Name:    "KAFKA_TLS_CLIENT_KEY_PATH",
	Default: "none",
	Help:    "For mTLS: the path to the client certificate's private key (PEM), with `KAFKA_TLS_CLIENT_CERT_PATH`.",
}, settings.Text)

// tlsFiles are the TLS files in vals, and whether TLS is on.
func tlsFiles(vals *settings.Values) (tlsfiles.Files, bool) {
	f := tlsfiles.Files{
		ServerCA:   tlsServerCASetting.From(vals),
		ClientCert: tlsClientCertSetting.From(vals),
		ClientKey:  tlsClientKeySetting.From(vals),
	}
	return f, tlsSetting.From(vals) || !f.IsZero()
}

// tlsCheck checks the TLS variables together, and that their files load.
func tlsCheck(env settings.Env) error {
	files := tlsfiles.Files{
		ServerCA:   settings.Get(env, tlsServerCASetting.Name),
		ClientCert: settings.Get(env, tlsClientCertSetting.Name),
		ClientKey:  settings.Get(env, tlsClientKeySetting.Name),
	}
	tlsOn, tlsErr := tlsSetting.Get(env) // an invalid KAFKA_TLS is reported by its own check
	on := tlsOn || !files.IsZero()
	switch {
	case !files.IsZero() && settings.Get(env, tlsSetting.Name) != "" && tlsErr == nil && !tlsOn:
		return errors.New("KAFKA_TLS is false but a KAFKA_TLS_*_PATH is set: unset KAFKA_TLS, or the paths")
	case (files.ClientCert == "") != (files.ClientKey == ""):
		return errors.New("set KAFKA_TLS_CLIENT_CERT_PATH and KAFKA_TLS_CLIENT_KEY_PATH together, for mTLS")
	case on:
		if _, err := files.Load(); err != nil {
			return fmt.Errorf("Kafka TLS: %w", err)
		}
	default: // TLS off
	}
	return nil
}

// Kafka is the Kafka configuration in vals, which the Load of a program with KafkaSection made,
// once KafkaChecks passed. It reads the TLS
// files, so it fails if they changed since Load checked them.
func Kafka(vals *settings.Values) (kafka.Config, error) {
	cfg := kafka.Config{
		Brokers:        brokersSetting.From(vals),
		Username:       usernameSetting.From(vals),
		Password:       passwordSetting.From(vals),
		Mechanism:      mechanismSetting.From(vals),
		ClientLogLevel: clientLogLevelSetting.From(vals),
	}
	if files, on := tlsFiles(vals); on {
		tlsCfg, err := files.Load()
		if err != nil {
			return kafka.Config{}, fmt.Errorf("Kafka TLS: %w", err)
		}
		cfg.TLS = tlsCfg
	}
	if cfg.Username != "" && cfg.Mechanism == kafka.Plain && cfg.TLS == nil {
		// Allowed, for a network the user trusts, but never by accident.
		slog.Warn("KAFKA_SASL_MECHANISM is PLAIN without TLS, so the Kafka password is sent unencrypted: set KAFKA_TLS=true unless the network is trusted")
	}
	return cfg, nil
}

// LoadKafka checks the Kafka variables alone in env, every problem at once, and returns their
// configuration. A program loads them with the rest of its variables instead.
func LoadKafka(env settings.Env) (kafka.Config, error) {
	vals, err := (&settings.Program{Sections: []*settings.Section{KafkaSection}, Rules: KafkaChecks}).Load(env)
	if err != nil {
		return kafka.Config{}, err
	}
	return Kafka(vals)
}
