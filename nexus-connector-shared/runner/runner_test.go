package runner

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
)

// TestSendToNexusRefusesConnectorBugs checks a message with no OperationID, or for a receiver the
// connector didn't list, is a plain error that stops the program, not ErrMessageCannotBeSent,
// which the connector would acknowledge, dropping every message.
func TestSendToNexusRefusesConnectorBugs(t *testing.T) {
	c, err := client.NewLazyClient(client.Options{HostPort: "localhost:1"})
	require.NoError(t, err)
	defer c.Close()
	listed := InboundNexusReceiver{Endpoint: "e", Service: "S", Operation: "o"}
	send, err := NewSendToNexus(c, nil, []InboundNexusReceiver{listed}, slog.Default())
	require.NoError(t, err)

	err = send(context.Background(), listed, MessageForNexus{Input: "x"})
	require.ErrorContains(t, err, "no OperationID")
	require.NotErrorIs(t, err, ErrMessageCannotBeSent)

	unlisted := InboundNexusReceiver{Endpoint: "other", Service: "S", Operation: "o"}
	err = send(context.Background(), unlisted, MessageForNexus{OperationID: "id", Input: "x"})
	require.ErrorContains(t, err, "didn't list")
	require.NotErrorIs(t, err, ErrMessageCannotBeSent)
}
