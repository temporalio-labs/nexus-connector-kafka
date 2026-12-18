// Package runner runs a connector. A connector is the code about one system (Kafka, an HTTP API,
// Slack); the runner is everything about running it as a program: reading and checking settings,
// connecting to Temporal with payload encryption, startup checks, the startup log, the Temporal
// worker (Outbound Connector), sending each message to Nexus (Inbound Connector), shutdown, the
// generated docs, and what the setup page (package setuppage) runs.
//
// The runner knows a connector only through the interfaces in this file. A connector repo
// implements them in its connector package; its cmd/ programs only hand them to the runner:
//
//	func main() {
//		if err := runner.RunOutboundConnector(connector.OutboundProgram); err != nil {
//			fmt.Fprintln(os.Stderr, err)
//			os.Exit(1)
//		}
//	}
//
// See AGENTS.md in the SDK for the call order.
package runner

import (
	"context"
	"errors"
	"time"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"go.temporal.io/sdk/worker"
)

// Connector is what both kinds of connector implement. The runner calls the methods in this
// order: ConfigureConnector; ListInboundNexusReceivers (Inbound Connector); the startup log,
// Temporal and the codec check; WaitUntilExternalSystemIsReachable; RegisterNexusOperationHandlers
// (Outbound Connector) or ReadMessagesAndSendEachToNexus (Inbound Connector); ReleaseResources.
type Connector interface {
	// ConfigureConnector builds the connector from its settings: values holds every variable the
	// program's Settings declare, already parsed and checked; read each with its declaration, such
	// as MyURL.From(values). env is the environment, for anything read later, such as a secret named
	// by a request. It opens no network connection: that is WaitUntilExternalSystemIsReachable's
	// job, so the setup page can configure a connector without touching the system. An error stops
	// the program before it serves, listed with every other startup problem. If it returns an error
	// it must release whatever it opened itself: ReleaseResources isn't called.
	ConfigureConnector(values *settings.Values, env settings.Env) error

	// WaitUntilExternalSystemIsReachable returns once the system answers, such as a successful
	// login. It retries, logging each failure as a warning, until then. It changes nothing in the
	// system. It returns an error only for a problem waiting can't fix, or ctx's error. A
	// connector with nothing to check returns nil at once.
	WaitUntilExternalSystemIsReachable(ctx context.Context) error

	// ReleaseResources closes what ConfigureConnector opened. The runner calls it once, last, if
	// ConfigureConnector returned nil: for an Outbound Connector, after its handlers have finished,
	// or WorkerStopTimeout has passed.
	ReleaseResources() error
}

// OutboundConnector is a connector that serves Nexus operations: workflows call it to act on the
// system. The runner creates the Temporal worker; the connector registers its handlers on it.
type OutboundConnector interface {
	Connector

	// RegisterNexusOperationHandlers registers the connector's Nexus service, with the standard
	// Temporal SDK (nexus.NewService, nexus.NewSyncOperation or temporalnexus), and any activities
	// its operations start. Handlers return standard Temporal errors. The runner calls it once,
	// after WaitUntilExternalSystemIsReachable, then starts the worker.
	RegisterNexusOperationHandlers(registry worker.Registry)
}

// InboundConnector is a connector that reads from the system and starts one Nexus operation per
// message, on Nexus endpoints the user implements.
type InboundConnector interface {
	Connector

	// ListInboundNexusReceivers is every Nexus operation the connector sends messages to, from its
	// own settings. The runner checks each has an endpoint, service and operation, and the setup
	// page checks each endpoint exists. The runner calls it after ConfigureConnector.
	ListInboundNexusReceivers() []InboundNexusReceiver

	// ReadMessagesAndSendEachToNexus is the connector's read loop: read each message from the
	// system, call sendToNexus with it, and acknowledge it in the system once sendToNexus returns
	// nil, or once the connector has dealt with ErrMessageCannotBeSent (see SendToNexus). It returns
	// nil once ctx ends, without acknowledging a message whose send ctx ended. An error it returns
	// stops the program: retry what can be retried inside the loop. sendToNexus may be called from
	// several goroutines at once.
	ReadMessagesAndSendEachToNexus(ctx context.Context, sendToNexus SendToNexus) error
}

// SetupPageTester is optional: a connector that implements it adds its own live test to the setup
// page's Test button, such as sending one request through its real code. The setup page calls it
// after ConfigureConnector and WaitUntilExternalSystemIsReachable. fields are the values of the
// program's SetupPageTestFields.
type SetupPageTester interface {
	RunSetupPageTest(ctx context.Context, fields map[string]string) SetupPageTestResult
}

// SetupPageTestResult is what RunSetupPageTest found, one sentence per line: what passed, what is
// probably a mistake, and what would stop the program or its callers.
type SetupPageTestResult struct {
	Passed, Warnings, Problems []string
}

// SetupPageTestField is an extra input for the setup page's Test, which RunSetupPageTest gets by
// ID. Kind is "text", or "instance": a choice of a variable family's instances on the page (Family
// is its prefix), or none.
type SetupPageTestField struct {
	ID, Label, Help, Kind, Placeholder, Family string
}

// InboundNexusReceiver is one Nexus operation an Inbound Connector sends messages to. Every field
// but OperationTimeout is required, with no default: they say where messages go.
type InboundNexusReceiver struct {
	Endpoint  string // the Nexus endpoint's name
	Service   string // the service on it, such as the generated MyMessageReceiver.ServiceName
	Operation string // the operation, such as the generated MyMessageReceiver.Receive.Name()
	// OperationTimeout is how long each operation may run before it times out; 0 for the
	// namespace's longest.
	OperationTimeout time.Duration
}

// SendToNexus starts receiver's operation for message, the runner's part of sending a message. It
// returns:
//   - nil once the operation started, or had already started for message.OperationID: acknowledge
//     the message.
//   - an error wrapping ErrMessageCannotBeSent if no retry can send it, such as an input over
//     Temporal's payload limit, or one the data converter can't encode: the connector decides what to do, such as writing it to a
//     dead-letter destination or answering the sender with an error, then acknowledges it.
//   - ctx's error if ctx ended first: don't acknowledge the message, so it is read again.
//   - any other error for a bug in the connector: a receiver ListInboundNexusReceivers didn't list,
//     or no OperationID. Don't acknowledge; return it, which stops the program.
//
// It retries everything else, such as Temporal being unreachable, until the operation starts.
type SendToNexus func(ctx context.Context, receiver InboundNexusReceiver, message MessageForNexus) error

// MessageForNexus is one message to send.
type MessageForNexus struct {
	// OperationID is the same every time this message is read, such as its position in the
	// system. A second send with the same ID starts nothing, so a message read again after a crash
	// is never processed twice.
	OperationID string
	// Input is the operation's input, such as the generated ReceiveInput. The runner encodes it
	// with the client's data converter, encryption included.
	Input any
	// Summary is shown with the operation in the Temporal UI, such as where the message came from.
	Summary string
}

// ErrMessageCannotBeSent means a message can never be sent: see SendToNexus.
var ErrMessageCannotBeSent = errors.New("the message can't be sent to Nexus")

// Program is what both kinds of program declare besides their connector.
type Program struct {
	// Settings are the connector's own environment variables, in the order the docs, the setup
	// page and the startup log show them. The runner adds its own: logging, Temporal, and the
	// Outbound Connector's task queue.
	Settings []*settings.Section
	// VerifyConfigurationValues is optional: checks no single variable can make, such as two
	// variables that must be set together. It runs only once every variable is valid. Each problem
	// stops the program, each warning is logged; return every one found, not just the first
	// (errors.Join puts one per line).
	VerifyConfigurationValues func(values *settings.Values, env settings.Env) (warnings []string, problems error)
	// SetupPageTestFields are extra inputs for the setup page's Test, such as a URL to try, which
	// RunSetupPageTest gets. Optional.
	SetupPageTestFields []SetupPageTestField
}

// OutboundProgram is an Outbound Connector program.
type OutboundProgram struct {
	Program
	// NewConnector returns a new, unconfigured connector. The setup page and the tests make
	// several.
	NewConnector func() OutboundConnector
	// EndpointName is the Nexus endpoint name the setup page suggests creating, such as
	// "kafka-endpoint".
	EndpointName string
}

// InboundProgram is an Inbound Connector program.
type InboundProgram struct {
	Program
	// NewConnector returns a new, unconfigured connector.
	NewConnector func() InboundConnector
}

// The programs' names, in logs, errors and the setup page, and how to run them.
const (
	OutboundName    = "Outbound Connector"
	InboundName     = "Inbound Connector"
	OutboundCommand = "go run ./cmd/outbound"
	InboundCommand  = "go run ./cmd/inbound"
)
