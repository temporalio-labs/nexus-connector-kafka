package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// An invalid LOG_LEVEL or LOG_FORMAT is reported with the other configuration problems.
func TestConfigFrom_InvalidLogSettings(t *testing.T) {
	_, err := configFrom(inboundEnv(settings.Map{"LOG_LEVEL": "verbose", "LOG_FORMAT": "xml"}))
	require.ErrorContains(t, err, `LOG_LEVEL must be debug, info, warn or error, not "verbose"`)
	require.ErrorContains(t, err, `LOG_FORMAT must be text or json, not "xml"`)
}

func TestConfigFrom_StatusInterval(t *testing.T) {
	cfg, err := configFrom(inboundEnv(settings.Map{"INBOUND_STATUS_INTERVAL": "0"}))
	require.NoError(t, err)
	require.Zero(t, cfg.statusInterval, "0 turns it off")
}
