package runner_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// The startup log is written even when the program can't start, so its configuration can be
// compared with a run that worked: each invalid value as given, marked, then the problems.
func TestStartupLogIsWrittenWhenTheProgramCantStart(t *testing.T) {
	env := settings.Map{
		"TEMPORAL_CONFIG_FILE": filepath.Join(t.TempDir(), "none.toml"),
		"TEMPORAL_ADDRESS":     "t.example:7233", // no namespace: the Temporal options don't load
		"LOG_LEVEL":            "loud",
	}
	var log bytes.Buffer
	err := runner.RunOutbound(context.Background(), runner.OutboundProgram{
		Program:      runner.Program{Settings: []*settings.Section{{Title: "Fake", Variables: []*settings.Variable{greeting.Variable}}}},
		NewConnector: func() runner.OutboundConnector { return &echoConnector{} },
	}, env, &log)

	require.ErrorContains(t, err, "The Outbound Connector can't start")
	require.Regexp(t, `NEXUS_TASK_QUEUE +not set \(invalid: see below\)`, log.String())
	require.Regexp(t, `FAKE_GREETING +not set \(invalid: see below\)`, log.String())
	require.Regexp(t, `LOG_LEVEL +loud \(invalid: see below\)`, log.String())
	require.Regexp(t, `LOG_FORMAT +text \(default\)\n`, log.String())
	require.Contains(t, log.String(), "Temporal (invalid: see below)")
	require.Regexp(t, `address +t\.example:7233`, log.String())
	require.Contains(t, log.String(), "Nothing: it can't start until the problems below are fixed.")
}

// The startup log is written before connecting to Temporal, so a program that can't reach Temporal
// still logs its whole configuration.
func TestStartupLogIsWrittenBeforeConnectingToTemporal(t *testing.T) {
	env := settings.Map{
		"TEMPORAL_CONFIG_FILE": filepath.Join(t.TempDir(), "none.toml"),
		"TEMPORAL_NAMESPACE":   "ns",
		"TEMPORAL_ADDRESS":     "127.0.0.1:1", // nothing listens here
		receiverEndpoint.Name:  "fake-receiver",
	}
	var log bytes.Buffer
	err := runner.RunInbound(context.Background(), runner.InboundProgram{
		Program:      runner.Program{Settings: []*settings.Section{{Title: "Fake", Variables: []*settings.Variable{receiverEndpoint.Variable}}}},
		NewConnector: func() runner.InboundConnector { return &inboxConnector{inbox: &inbox{}} },
	}, env, &log)

	require.ErrorContains(t, err, "Failed to connect to Temporal")
	require.Regexp(t, `FAKE_RECEIVER_ENDPOINT +fake-receiver\n`, log.String())
	require.Regexp(t, `address +127\.0\.0\.1:1\n`, log.String())
	require.Contains(t, log.String(), `on the Nexus endpoint "fake-receiver"`)
	require.NotContains(t, log.String(), "invalid")
}
