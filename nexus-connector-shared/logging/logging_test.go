package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// Each level logs itself and everything more severe, and nothing less severe; "" is info.
func TestNew_Levels(t *testing.T) {
	for _, tc := range []struct {
		level string
		want  []string
	}{
		{"debug", []string{"DEBUG", "INFO", "WARN", "ERROR"}},
		{"info", []string{"INFO", "WARN", "ERROR"}},
		{"", []string{"INFO", "WARN", "ERROR"}},
		{"warn", []string{"WARN", "ERROR"}},
		{"error", []string{"ERROR"}},
	} {
		var buf bytes.Buffer
		logger, err := New(tc.level, "text", &buf)
		require.NoError(t, err, tc.level)
		logger.Debug("m")
		logger.Info("m")
		logger.Warn("m")
		logger.Error("m")
		var got []string
		for line := range strings.Lines(buf.String()) {
			_, rest, _ := strings.Cut(line, "level=")
			lvl, _, _ := strings.Cut(rest, " ")
			got = append(got, lvl)
		}
		require.Equal(t, tc.want, got, "LOG_LEVEL=%q", tc.level)
	}
}

// text writes key=value lines, json one JSON object per line; "" is text.
func TestNew_Formats(t *testing.T) {
	for _, format := range []string{"text", ""} {
		var buf bytes.Buffer
		logger, err := New("info", format, &buf)
		require.NoError(t, err)
		logger.Info("hello", "topic", "orders")
		require.Contains(t, buf.String(), `level=INFO msg=hello topic=orders`, "LOG_FORMAT=%q", format)
	}

	var buf bytes.Buffer
	logger, err := New("info", "json", &buf)
	require.NoError(t, err)
	logger.Info("hello", "topic", "orders")
	var line map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &line), buf.String())
	require.Equal(t, "INFO", line["level"])
	require.Equal(t, "hello", line["msg"])
	require.Equal(t, "orders", line["topic"])
}

// An invalid level or format is an error naming the variable and the values it takes.
func TestNew_InvalidValues(t *testing.T) {
	_, err := New("verbose", "text", &bytes.Buffer{})
	require.EqualError(t, err, `LOG_LEVEL must be debug, info, warn or error, not "verbose"`)
	_, err = New("INFO", "text", &bytes.Buffer{})
	require.EqualError(t, err, `LOG_LEVEL must be debug, info, warn or error, not "INFO"`)
	_, err = New("info", "xml", &bytes.Buffer{})
	require.EqualError(t, err, `LOG_FORMAT must be text or json, not "xml"`)
}

// The section's variables check values as New does, so a program that lists it reports an invalid
// value with its other settings.
func TestSection_ChecksAsNewDoes(t *testing.T) {
	p := &settings.Program{Sections: []*settings.Section{Section()}}
	_, err := p.Load(settings.Map{LevelEnvVar: "verbose", FormatEnvVar: "xml"})
	require.ErrorContains(t, err, `LOG_LEVEL must be debug, info, warn or error, not "verbose"`)
	require.ErrorContains(t, err, `LOG_FORMAT must be text or json, not "xml"`)

	vals, err := p.Load(settings.Map{LevelEnvVar: "debug", FormatEnvVar: "json"})
	require.NoError(t, err)
	require.Equal(t, slog.LevelDebug, Level.From(vals))
	require.Equal(t, "json", Format.From(vals))
}

func TestReportSection(t *testing.T) {
	s := ReportSection(settings.Map{FormatEnvVar: "json"})
	require.Equal(t, "Logging", s.Title)
	require.Equal(t, "info (default)", s.Settings[0].Value)
	require.Equal(t, "json", s.Settings[1].Value)
}
