package temporalclient

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// The namespace comes from the variable or the profile file; any name, default included, is
// respected.
func TestOptions_Namespace(t *testing.T) {
	for _, tc := range []struct {
		name, env, file, want string
	}{
		{name: "env default", env: "default", want: "default"},
		{name: "file default", file: "[profile.default]\nnamespace = \"default\"\n", want: "default"},
		{name: "env overrides file", env: "mine", file: "[profile.default]\nnamespace = \"default\"\n", want: "mine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			configFile := filepath.Join(t.TempDir(), "temporal.toml")
			if tc.file != "" {
				require.NoError(t, os.WriteFile(configFile, []byte(tc.file), 0o600))
			}
			env := settings.Map{"TEMPORAL_CONFIG_FILE": configFile}
			if tc.env != "" {
				env["TEMPORAL_NAMESPACE"] = tc.env
			}
			opts, err := Options(env)
			require.NoError(t, err)
			require.Equal(t, tc.want, opts.Namespace)
		})
	}
}

// With neither the variable nor the profile file setting a namespace, there is no default: it is an
// error naming TEMPORAL_NAMESPACE.
func TestOptions_NamespaceRequired(t *testing.T) {
	_, err := Options(settings.Map{"TEMPORAL_CONFIG_FILE": filepath.Join(t.TempDir(), "none.toml")})
	require.EqualError(t, err, "set TEMPORAL_NAMESPACE: the namespace the program runs in (or set namespace in the Temporal profile file)")

	file := filepath.Join(t.TempDir(), "temporal.toml")
	require.NoError(t, os.WriteFile(file, []byte("[profile.default]\naddress = \"t.example:7233\"\n"), 0o600))
	_, err = Options(settings.Map{"TEMPORAL_CONFIG_FILE": file})
	require.ErrorContains(t, err, "set TEMPORAL_NAMESPACE", "a profile without a namespace doesn't supply one")
}

// The address comes from the environment; with no codec set, the SDK's converters apply.
func TestOptions_AddressAndNoCodec(t *testing.T) {
	opts, err := Options(settings.Map{"TEMPORAL_CONFIG_FILE": filepath.Join(t.TempDir(), "none.toml"), "TEMPORAL_NAMESPACE": "ns", "TEMPORAL_ADDRESS": "temporal.example:7233"})
	require.NoError(t, err)
	require.Equal(t, "temporal.example:7233", opts.HostPort)
	require.Nil(t, opts.DataConverter)
	require.Nil(t, opts.FailureConverter)
}

// With a codec set, payloads and errors go through it.
func TestOptions_AppliesTheCodec(t *testing.T) {
	opts, err := Options(settings.Map{"TEMPORAL_CONFIG_FILE": filepath.Join(t.TempDir(), "none.toml"), "TEMPORAL_NAMESPACE": "ns", "TEMPORAL_CODEC_ENDPOINT": "http://localhost:1"})
	require.NoError(t, err)
	require.NotNil(t, opts.DataConverter)
	require.NotNil(t, opts.FailureConverter)
}

// The report's Temporal section marks the default address and never shows the codec's credential.
func TestSection(t *testing.T) {
	none := filepath.Join(t.TempDir(), "none.toml")
	env := settings.Map{"TEMPORAL_CONFIG_FILE": none, "TEMPORAL_NAMESPACE": "ns", "TEMPORAL_CODEC_ENDPOINT": "http://codec.example", "TEMPORAL_CODEC_AUTH": "Bearer never_shown"}
	opts, err := Options(env)
	require.NoError(t, err)
	section := Section(env, opts, err)
	require.Equal(t, "Temporal", section.Title)
	require.Equal(t, report.Setting{Name: "namespace", Value: "ns"}, section.Settings[0])
	require.Equal(t, report.Setting{Name: "address", Value: "localhost:7233 (default)"}, section.Settings[1])
	require.Equal(t, "payload codec", section.Settings[2].Name)
	require.Contains(t, section.Settings[2].Value, "http://codec.example")
	require.NotContains(t, section.Settings[2].Value, "never_shown")

	env = settings.Map{"TEMPORAL_CONFIG_FILE": none, "TEMPORAL_NAMESPACE": "mine", "TEMPORAL_ADDRESS": "t.example:7233"}
	opts, err = Options(env)
	require.NoError(t, err)
	section = Section(env, opts, err)
	require.Equal(t, "mine", section.Settings[0].Value)
	require.Equal(t, "t.example:7233", section.Settings[1].Value)
}

// Options that didn't load are shown as the environment sets them, and the section is marked invalid.
func TestSection_Invalid(t *testing.T) {
	env := settings.Map{"TEMPORAL_CONFIG_FILE": filepath.Join(t.TempDir(), "none.toml"), "TEMPORAL_ADDRESS": "t.example:7233", "TEMPORAL_TLS": "yes"}
	opts, err := Options(env)
	require.Error(t, err)
	section := Section(env, opts, err)
	require.Equal(t, "Temporal (invalid: see below)", section.Title)
	require.Equal(t, report.Setting{Name: "namespace", Value: "not set"}, section.Settings[0])
	require.Equal(t, report.Setting{Name: "address", Value: "t.example:7233"}, section.Settings[1])
}

// A namespace of only whitespace, from the variable or the profile file, names nothing.
func TestOptions_NamespaceWhitespace(t *testing.T) {
	_, err := Options(settings.Map{"TEMPORAL_CONFIG_FILE": filepath.Join(t.TempDir(), "none.toml"), "TEMPORAL_NAMESPACE": "  "})
	require.EqualError(t, err, `the namespace (TEMPORAL_NAMESPACE, or namespace in the Temporal profile file) is only whitespace, "  ": set it to the namespace the program runs in`)

	file := filepath.Join(t.TempDir(), "temporal.toml")
	require.NoError(t, os.WriteFile(file, []byte("[profile.default]\nnamespace = \" \"\n"), 0o600))
	_, err = Options(settings.Map{"TEMPORAL_CONFIG_FILE": file})
	require.ErrorContains(t, err, "is only whitespace")
}

// envconfig ignores a TLS switch it can't read; Options refuses it, naming the variable and the
// values it takes.
func TestOptions_TLSSwitches(t *testing.T) {
	base := func(name, value string) settings.Map {
		return settings.Map{"TEMPORAL_CONFIG_FILE": filepath.Join(t.TempDir(), "none.toml"), "TEMPORAL_NAMESPACE": "ns", name: value}
	}
	for _, name := range []string{"TEMPORAL_TLS", "TEMPORAL_TLS_DISABLE_HOST_VERIFICATION"} {
		_, err := Options(base(name, "maybe"))
		require.EqualError(t, err, name+` must be true, false, 1 or 0, not "maybe"`)
		for _, ok := range []string{"", "true", "FALSE", "1", "0"} {
			_, err := Options(base(name, ok))
			require.NoError(t, err, "%s=%q", name, ok)
		}
	}
	opts, err := Options(base("TEMPORAL_TLS", "True"))
	require.NoError(t, err)
	require.NotNil(t, opts.ConnectionOptions.TLS)
}
