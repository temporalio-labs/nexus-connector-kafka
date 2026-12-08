package setup

import (
	"bytes"
	"log/slog"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/test/testcerts"
)

func TestLoadKafka(t *testing.T) {
	cfg, err := LoadKafka(settings.Map{"KAFKA_BROKERS": "a:9092,b:9092"})
	require.NoError(t, err)
	require.Equal(t, []string{"a:9092", "b:9092"}, cfg.Brokers)

	_, err = LoadKafka(settings.Map{})
	require.EqualError(t, err, "set KAFKA_BROKERS: the Kafka brokers, as comma-separated host:port")
}

func TestLoadKafka_ClientLogLevel(t *testing.T) {
	env := settings.Map{"KAFKA_BROKERS": "b:9092"}
	cfg, err := LoadKafka(env)
	require.NoError(t, err)
	require.Equal(t, slog.LevelWarn, cfg.ClientLogLevel.Level(), "unset is warn")

	env["KAFKA_CLIENT_LOG_LEVEL"] = "debug"
	cfg, err = LoadKafka(env)
	require.NoError(t, err)
	require.Equal(t, slog.LevelDebug, cfg.ClientLogLevel.Level())

	env["KAFKA_CLIENT_LOG_LEVEL"] = "loud"
	_, err = LoadKafka(env)
	require.EqualError(t, err, `KAFKA_CLIENT_LOG_LEVEL must be error, warn, info or debug, not "loud"`)
}

func TestLoadKafka_Mechanism(t *testing.T) {
	env := settings.Map{"KAFKA_BROKERS": "b:9092", "KAFKA_USERNAME": "u", "KAFKA_PASSWORD": "p"}
	cfg, err := LoadKafka(env)
	require.NoError(t, err)
	require.Equal(t, kafka.ScramSHA256, cfg.Mechanism, "unset is SCRAM-SHA-256")

	env["KAFKA_SASL_MECHANISM"] = "plain"
	cfg, err = LoadKafka(env)
	require.NoError(t, err)
	require.Equal(t, kafka.Plain, cfg.Mechanism, "any case")

	env["KAFKA_SASL_MECHANISM"] = "GSSAPI"
	_, err = LoadKafka(env)
	require.EqualError(t, err, `KAFKA_SASL_MECHANISM must be SCRAM-SHA-256, SCRAM-SHA-512 or PLAIN, not "GSSAPI"`)

	delete(env, "KAFKA_USERNAME")
	env["KAFKA_SASL_MECHANISM"] = "SCRAM-SHA-512"
	_, err = LoadKafka(env)
	require.ErrorContains(t, err, "KAFKA_SASL_MECHANISM is set but KAFKA_USERNAME isn't")
}

func TestLoadKafka_TLS(t *testing.T) {
	certs := testcerts.New(t)
	load := func(extra settings.Map) (kafka.Config, error) {
		env := settings.Map{"KAFKA_BROKERS": "b:9092"}
		maps.Copy(env, extra)
		return LoadKafka(env)
	}

	cfg, err := load(nil)
	require.NoError(t, err)
	require.Nil(t, cfg.TLS, "off by default")

	cfg, err = load(settings.Map{"KAFKA_TLS": "true"})
	require.NoError(t, err)
	require.NotNil(t, cfg.TLS)
	require.Nil(t, cfg.TLS.RootCAs, "the system's CAs")

	cfg, err = load(settings.Map{"KAFKA_TLS_SERVER_CA_CERT_PATH": certs.CA})
	require.NoError(t, err)
	require.NotNil(t, cfg.TLS.RootCAs, "a path turns TLS on")

	cfg, err = load(settings.Map{"KAFKA_TLS_CLIENT_CERT_PATH": certs.ClientCert, "KAFKA_TLS_CLIENT_KEY_PATH": certs.ClientKey})
	require.NoError(t, err)
	require.Len(t, cfg.TLS.Certificates, 1)

	_, err = load(settings.Map{"KAFKA_TLS_CLIENT_CERT_PATH": certs.ClientCert})
	require.EqualError(t, err, "set KAFKA_TLS_CLIENT_CERT_PATH and KAFKA_TLS_CLIENT_KEY_PATH together, for mTLS")

	_, err = load(settings.Map{"KAFKA_TLS": "false", "KAFKA_TLS_SERVER_CA_CERT_PATH": certs.CA})
	require.ErrorContains(t, err, "KAFKA_TLS is false but a KAFKA_TLS_*_PATH is set")

	_, err = load(settings.Map{"KAFKA_TLS_SERVER_CA_CERT_PATH": certs.ClientKey})
	require.ErrorContains(t, err, "has no PEM certificate in it")

	_, err = load(settings.Map{"KAFKA_TLS": "maybe"})
	require.EqualError(t, err, `KAFKA_TLS must be true or false, not "maybe"`)
	_, err = load(settings.Map{"KAFKA_TLS": "maybe", "KAFKA_TLS_SERVER_CA_CERT_PATH": certs.CA})
	require.EqualError(t, err, `KAFKA_TLS must be true or false, not "maybe"`, "not also called false")
}

// An invalid variable doesn't hide the rules' problems: one run reports both.
func TestLoad_FieldErrorsDontHideRules(t *testing.T) {
	env := settings.Map{"KAFKA_BROKERS": "kafka://b:9092", "KAFKA_USERNAME": "u",
		"INBOUND_CONFIG": `{"consumers": [{"topic": "t"}]}`}
	_, err := Inbound.Load(env)
	require.ErrorContains(t, err, `KAFKA_BROKERS entry "kafka://b:9092" has a scheme`)
	require.ErrorContains(t, err, "KAFKA_USERNAME is set but KAFKA_PASSWORD isn't")
	require.ErrorContains(t, err, "consumers[0] (t): set endpoint")
}

// A rule doesn't add a second, confusing error about a value that already failed its own check.
func TestLoad_RulesSkipInvalidValues(t *testing.T) {
	certs := testcerts.New(t)
	for _, tc := range []struct {
		env  settings.Map
		want string
	}{
		{settings.Map{"KAFKA_SASL_MECHANISM": "GSSAPI"}, `KAFKA_SASL_MECHANISM must be SCRAM-SHA-256, SCRAM-SHA-512 or PLAIN, not "GSSAPI"`},
		{settings.Map{"KAFKA_TLS": "maybe", "KAFKA_TLS_SERVER_CA_CERT_PATH": certs.CA}, `KAFKA_TLS must be true or false, not "maybe"`},
		{settings.Map{"KAFKA_BROKERS": "kafka://b:9092"}, `KAFKA_BROKERS entry "kafka://b:9092" has a scheme: give host:port only, such as broker1:9092`},
	} {
		env := settings.Map{"KAFKA_BROKERS": "b:9092"}
		maps.Copy(env, tc.env)
		_, err := LoadKafka(env)
		require.EqualError(t, err, tc.want)
	}
}

// Both programs check the Kafka rules at startup, not only LoadKafka.
func TestPrograms_HaveKafkaRules(t *testing.T) {
	env := settings.Map{"KAFKA_BROKERS": "b:9092", "KAFKA_SASL_MECHANISM": "PLAIN", "KAFKA_TOPICS": "t",
		"INBOUND_CONFIG": `{"consumers": [{"topic": "t", "endpoint": "e", "group": "g", "service": "S", "operation": "op", "deleteDeadLetters": true}]}`}
	outbound := &settings.Program{Name: "Outbound Connector", Sections: Outbound.Sections, Rules: Outbound.Rules}
	for _, p := range []*settings.Program{Inbound, outbound} {
		_, err := p.Load(env)
		require.ErrorContains(t, err, "KAFKA_SASL_MECHANISM is set but KAFKA_USERNAME isn't", p.Name)
	}
}

// KAFKA_BROKERS is trimmed and each entry checked as host:port, every bad entry reported: an empty
// entry or a scheme would otherwise pass startup and then fail forever.
func TestLoadKafka_Brokers(t *testing.T) {
	cfg, err := LoadKafka(settings.Map{"KAFKA_BROKERS": " a:9092 , [::1]:9093"})
	require.NoError(t, err)
	require.Equal(t, []string{"a:9092", "[::1]:9093"}, cfg.Brokers)

	_, err = LoadKafka(settings.Map{"KAFKA_BROKERS": "  "})
	require.EqualError(t, err, "set KAFKA_BROKERS: the Kafka brokers, as comma-separated host:port")

	_, err = LoadKafka(settings.Map{"KAFKA_BROKERS": "a:9092,,kafka://b:9092,c,d:x,:9092"})
	require.EqualError(t, err, "KAFKA_BROKERS has an empty entry: remove the extra comma\n"+
		`KAFKA_BROKERS entry "kafka://b:9092" has a scheme: give host:port only, such as broker1:9092`+"\n"+
		`KAFKA_BROKERS entry "c" must be host:port, such as broker1:9092`+"\n"+
		`KAFKA_BROKERS entry "d:x": the port must be a number from 1 to 65535`+"\n"+
		`KAFKA_BROKERS entry ":9092" must be host:port, such as broker1:9092`)

	_, err = LoadKafka(settings.Map{"KAFKA_BROKERS": "a:9092,"})
	require.EqualError(t, err, "KAFKA_BROKERS has an empty entry: remove the extra comma", "a trailing comma")
}

// A username without a password, or a password without a username, is refused.
func TestLoadKafka_HalfALogin(t *testing.T) {
	_, err := LoadKafka(settings.Map{"KAFKA_BROKERS": "b:9092", "KAFKA_USERNAME": "u"})
	require.EqualError(t, err, "KAFKA_USERNAME is set but KAFKA_PASSWORD isn't: set both to log in, or neither")
	_, err = LoadKafka(settings.Map{"KAFKA_BROKERS": "b:9092", "KAFKA_PASSWORD": "p"})
	require.EqualError(t, err, "KAFKA_PASSWORD is set but KAFKA_USERNAME isn't: set both to log in, or neither")
}

// PLAIN without TLS starts, with a warning: the password is sent unencrypted.
func TestLoadKafka_PlainWithoutTLSWarns(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	env := settings.Map{"KAFKA_BROKERS": "b:9092", "KAFKA_USERNAME": "u", "KAFKA_PASSWORD": "p", "KAFKA_SASL_MECHANISM": "PLAIN"}
	_, err := LoadKafka(env)
	require.NoError(t, err)
	require.Contains(t, buf.String(), `level=WARN msg="KAFKA_SASL_MECHANISM is PLAIN without TLS, so the Kafka password is sent unencrypted`)

	buf.Reset()
	env["KAFKA_TLS"] = "true"
	_, err = LoadKafka(env)
	require.NoError(t, err)
	require.Empty(t, buf.String())
}
