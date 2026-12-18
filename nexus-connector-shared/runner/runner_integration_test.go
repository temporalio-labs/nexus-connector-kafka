package runner_test

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/connectortest"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
)

// These tests run the built-in tests against the smallest connectors that pass them, so they test
// the runner end to end: startup, the worker, sending to Nexus, shutdown, the setup page, and that
// every payload and error reaches Temporal encrypted. With -short they are skipped: they start a
// Temporal dev server.

var greeting = settings.Define(settings.Variable{
	Name:     "FAKE_GREETING",
	Required: "yes",
	Help:     "What echo puts before its input.",
}, settings.RequiredText("FAKE_GREETING", "the greeting"))

var receiverEndpoint = settings.Define(settings.Variable{
	Name:     "FAKE_RECEIVER_ENDPOINT",
	Required: "yes",
	Help:     "The Nexus endpoint each message goes to.",
}, settings.RequiredText("FAKE_RECEIVER_ENDPOINT", "the receiver's endpoint"))

// echoConnector serves echo, which answers its input after the greeting, and refuse, which always
// fails with a message holding its input.
type echoConnector struct{ greeting string }

func (c *echoConnector) ConfigureConnector(values *settings.Values, _ settings.Env) error {
	c.greeting = greeting.From(values)
	return nil
}
func (c *echoConnector) WaitUntilExternalSystemIsReachable(context.Context) error { return nil }
func (c *echoConnector) ReleaseResources() error                                  { return nil }

func (c *echoConnector) RegisterNexusOperationHandlers(registry worker.Registry) {
	svc := nexus.NewService("Echo")
	svc.MustRegister(nexus.NewSyncOperation("echo", func(_ context.Context, in string, _ nexus.StartOperationOptions) (string, error) {
		return c.greeting + " " + in, nil
	}))
	svc.MustRegister(nexus.NewSyncOperation("refuse", func(_ context.Context, in string, _ nexus.StartOperationOptions) (string, error) {
		msg := "refused " + in
		return "", &nexus.HandlerError{
			Type:          nexus.HandlerErrorTypeBadRequest,
			Message:       msg,
			Cause:         temporal.NewNonRetryableApplicationError(msg, "Refused", nil),
			RetryBehavior: nexus.HandlerErrorRetryBehaviorNonRetryable,
		}
	}))
	registry.RegisterNexusService(svc)
}

func TestRunnerWithOutboundConnector(t *testing.T) {
	connectortest.TestOutboundConnector(t, connectortest.OutboundTest{
		Program: runner.OutboundProgram{
			Program:      runner.Program{Settings: []*settings.Section{{Title: "Fake", Variables: []*settings.Variable{greeting.Variable}}}},
			NewConnector: func() runner.OutboundConnector { return &echoConnector{} },
			EndpointName: "fake-endpoint",
		},
		Environment: func(*testing.T) settings.Map { return settings.Map{greeting.Name: "hello"} },
		Calls:       []connectortest.OperationCall{{Service: "Echo", Operation: "echo", Input: "a secret input"}},
		FailingCall: &connectortest.OperationCall{Service: "Echo", Operation: "refuse", Input: "a secret input"},
	})
}

// inbox is the fake system the inbound connector reads: messages until acknowledged.
type inbox struct {
	mu       sync.Mutex
	messages []string
	nextID   int
	ids      []int
}

func (b *inbox) put(text string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextID++
	b.messages = append(b.messages, text)
	b.ids = append(b.ids, b.nextID)
}

func (b *inbox) oldest() (id int, text string, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.messages) == 0 {
		return 0, "", false
	}
	return b.ids[0], b.messages[0], true
}

func (b *inbox) acknowledge() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.messages, b.ids = b.messages[1:], b.ids[1:]
}

// inboxConnector sends each message in its inbox to its receiver.
type inboxConnector struct {
	inbox    *inbox
	receiver runner.InboundNexusReceiver
}

func (c *inboxConnector) ConfigureConnector(values *settings.Values, _ settings.Env) error {
	c.receiver = runner.InboundNexusReceiver{Endpoint: receiverEndpoint.From(values), Service: "Receiver", Operation: "receive"}
	return nil
}
func (c *inboxConnector) WaitUntilExternalSystemIsReachable(context.Context) error { return nil }
func (c *inboxConnector) ReleaseResources() error                                  { return nil }
func (c *inboxConnector) ListInboundNexusReceivers() []runner.InboundNexusReceiver {
	return []runner.InboundNexusReceiver{c.receiver}
}

func (c *inboxConnector) ReadMessagesAndSendEachToNexus(ctx context.Context, sendToNexus runner.SendToNexus) error {
	for ctx.Err() == nil {
		id, text, ok := c.inbox.oldest()
		if !ok {
			select {
			case <-ctx.Done():
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}
		err := sendToNexus(ctx, c.receiver, runner.MessageForNexus{
			OperationID: "fake-" + strconv.Itoa(id),
			Input:       text,
			Summary:     "fake message",
		})
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		c.inbox.acknowledge()
	}
	return nil
}

func TestRunnerWithInboundConnector(t *testing.T) {
	b := &inbox{}
	connectortest.TestInboundConnector(t, connectortest.InboundTest{
		Program: runner.InboundProgram{
			Program:      runner.Program{Settings: []*settings.Section{{Title: "Fake", Variables: []*settings.Variable{receiverEndpoint.Variable}}}},
			NewConnector: func() runner.InboundConnector { return &inboxConnector{inbox: b} },
		},
		Environment: func(*testing.T) settings.Map { return settings.Map{receiverEndpoint.Name: "fake-receiver"} },
		PutTestMessage: func(*testing.T, settings.Map) any {
			b.put("a secret message")
			return "a secret message"
		},
	})
}
