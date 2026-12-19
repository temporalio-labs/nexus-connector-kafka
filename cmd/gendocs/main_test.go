package main

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// docs/setup.md's tables of variables must match the settings lists: run `make docs`.
func TestDocsUpToDate(t *testing.T) {
	doc, err := os.ReadFile("../../docs/setup.md")
	require.NoError(t, err)
	_, rest, ok := strings.Cut(string(doc), settings.StartMarker+"\n")
	require.True(t, ok, "no %s line", settings.StartMarker)
	current, _, ok := strings.Cut(rest, settings.EndMarker)
	require.True(t, ok, "no %s line", settings.EndMarker)
	require.Equal(t, settings.Markdown(programs...), current, "docs/setup.md is out of date: run make docs")
}

// docs/setup.md's table of consumer fields must match config.ConsumerFields: run `make docs`.
func TestConsumersDocsUpToDate(t *testing.T) {
	doc, err := os.ReadFile("../../docs/setup.md")
	require.NoError(t, err)
	updated, err := replaceConsumers(string(doc))
	require.NoError(t, err)
	require.Equal(t, updated, string(doc), "docs/setup.md is out of date: run make docs")
}
