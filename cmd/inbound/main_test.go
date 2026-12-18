package main

import (
	"testing"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/connectortest"
)

func TestProgramHasNoSetupPage(t *testing.T) { connectortest.RequireProgramHasNoSetupPage(t) }
