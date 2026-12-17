package setuppage

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
)

// fakeInbound is an Inbound Connector that lists the receivers it is given.
type fakeInbound struct {
	receivers []runner.InboundNexusReceiver
	released  bool
}

func (f *fakeInbound) ConfigureConnector(*settings.Values, settings.Env) error  { return nil }
func (f *fakeInbound) WaitUntilExternalSystemIsReachable(context.Context) error { return nil }
func (f *fakeInbound) ReleaseResources() error                                  { f.released = true; return nil }
func (f *fakeInbound) ListInboundNexusReceivers() []runner.InboundNexusReceiver { return f.receivers }
func (f *fakeInbound) ReadMessagesAndSendEachToNexus(context.Context, runner.SendToNexus) error {
	return nil
}

// TestSetupPageRefusesInvalidReceivers checks the setup page refuses the receivers the program
// refuses at startup, rather than passing a configuration the program won't run.
func TestSetupPageRefusesInvalidReceivers(t *testing.T) {
	for name, receivers := range map[string][]runner.InboundNexusReceiver{
		"none":        nil,
		"no endpoint": {{Service: "S", Operation: "o"}},
	} {
		t.Run(name, func(t *testing.T) {
			conn := &fakeInbound{receivers: receivers}
			p := runner.InboundProgram{NewConnector: func() runner.InboundConnector { return conn }}
			check := Programs(nil, &p, "")[0].Check
			c := check(context.Background(), settings.Map{"TEMPORAL_NAMESPACE": "ns"}, nil)
			require.Empty(t, c.Skipped)
			require.NotEmpty(t, c.Problems, "the setup page passed receivers the program refuses")
			require.Contains(t, c.Problems[0], "invalid Nexus receivers")
			require.True(t, conn.released, "ReleaseResources wasn't called")
		})
	}
}
