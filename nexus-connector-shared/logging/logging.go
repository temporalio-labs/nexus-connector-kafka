// Package logging sets up every connector program's log: its level (LOG_LEVEL) and format
// (LOG_FORMAT), with the same values as the temporal CLI's --log-level and --log-format. Each
// program lists Section with its settings, so an invalid value is reported with the other startup
// problems, and calls Install before anything logs.
package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// The variables that set the log's level and format.
const (
	LevelEnvVar  = "LOG_LEVEL"
	FormatEnvVar = "LOG_FORMAT"
)

// Level is the least severe level logged.
var Level = settings.Define(settings.Variable{
	Name:    LevelEnvVar,
	Default: "info",
	Help:    "The least severe log lines to write: `debug`, `info`, `warn` or `error`. `debug` is for chasing a problem.",
}, parseLevel)

// Format is how each log line is written: "text" or "json".
var Format = settings.Define(settings.Variable{
	Name:    FormatEnvVar,
	Default: "text",
	Help:    "`text` for `key=value` lines, or `json` for one JSON object per line, for a log collector.",
}, parseFormat)

// Section is the "Logging" section, with Level and Format, for a program's settings.
func Section() *settings.Section {
	return &settings.Section{Title: "Logging", Variables: []*settings.Variable{Level.Variable, Format.Variable}}
}

// ReportSection is the startup report's "Logging" section: the level and format from env, which
// the program loaded already.
func ReportSection(env settings.Env) report.Section {
	level, _ := Level.Get(env)
	format, _ := Format.Get(env)
	return report.Section{Title: "Logging", Settings: []report.Setting{
		report.Env(env, LevelEnvVar, strings.ToLower(level.String())),
		report.Env(env, FormatEnvVar, format),
	}}
}

// New returns a logger writing to w at level ("debug", "info", "warn" or "error"; "" for info) in
// format ("text" or "json"; "" for text).
func New(level, format string, w io.Writer) (*slog.Logger, error) {
	lvl, err := parseLevel(level)
	if err != nil {
		return nil, err
	}
	f, err := parseFormat(format)
	if err != nil {
		return nil, err
	}
	opts := &slog.HandlerOptions{Level: lvl}
	if f == "json" {
		return slog.New(slog.NewJSONHandler(w, opts)), nil
	}
	return slog.New(slog.NewTextHandler(w, opts)), nil
}

// Install makes the logger LOG_LEVEL and LOG_FORMAT in env describe, writing to stderr, the
// default (slog.SetDefault). Call it first in a program's main. If either is invalid it leaves the
// default as it is: Section's check reports the problem when the program loads its settings.
func Install(env settings.Env) {
	logger, err := New(settings.Get(env, LevelEnvVar), settings.Get(env, FormatEnvVar), os.Stderr)
	if err == nil {
		slog.SetDefault(logger)
	}
}

func parseLevel(value string) (slog.Level, error) {
	switch value {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("%s must be debug, info, warn or error, not %q", LevelEnvVar, value)
	}
}

func parseFormat(value string) (string, error) {
	switch value {
	case "", "text":
		return "text", nil
	case "json":
		return "json", nil
	default:
		return "", fmt.Errorf("%s must be text or json, not %q", FormatEnvVar, value)
	}
}
