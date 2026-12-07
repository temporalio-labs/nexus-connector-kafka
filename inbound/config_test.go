package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

func TestConfigFrom_StatusInterval(t *testing.T) {
	cfg, err := configFrom(inboundEnv(settings.Map{"INBOUND_STATUS_INTERVAL": "0"}))
	require.NoError(t, err)
	require.Zero(t, cfg.statusInterval, "0 turns it off")
}
