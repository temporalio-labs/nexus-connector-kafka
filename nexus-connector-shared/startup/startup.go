// Package startup is how every connector program starts, so each program's main reads as its steps:
//
//	s := startup.New("Outbound Connector", env)
//	cfg, err := configFrom(env)
//	s.Config(err)                     // every problem is collected, not just the first
//	opts, err := s.TemporalOptions()  // client options (with the payload codec), no connection yet
//	fmt.Fprintln(os.Stderr, cfg.report(env, opts, err)) // the startup report, even if it can't start
//	c := s.Connect(ctx)               // the connection, and the namespace checked
//	if err := s.Problems(); err != nil {
//		return err                    // "The Outbound Connector can't start:" and every problem
//	}
//	defer c.Close()
//	err = s.Ready(ctx, connectToSystem) // waits for the payload codec, then the program's own system
//
// The payload codec (encryption) is handled here and in temporalclient: a program's own code never
// mentions it.
package startup

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/codec"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/temporalclient"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	sdklog "go.temporal.io/sdk/log"
)

// ErrStopped is what Ready returns when its context ends, as when the program is interrupted, before
// everything is ready. It is not a failure: the program should stop quietly.
var ErrStopped = errors.New("stopped while starting")

// Startup collects what a program finds wrong as it starts, so one run reports every problem
// rather than only the first.
type Startup struct {
	program  string // such as "Outbound Connector"
	env      settings.Env
	problems []string
	opts     client.Options
	loaded   bool // TemporalOptions loaded opts
	client   client.Client
	// Dial connects to Temporal: client.Dial, unless a test replaces it.
	Dial func(client.Options) (client.Client, error)
	// Logger logs Ready's waits, and is the Temporal client's logger: slog.Default(), unless a
	// test replaces it.
	Logger *slog.Logger
}

// New starts checking program (such as "Outbound Connector"), configured by env. An empty program
// is called "program".
func New(program string, env settings.Env) *Startup {
	if program == "" {
		program = "program"
	}
	return &Startup{program: program, env: env, Dial: client.Dial, Logger: slog.Default()}
}

// Add records err, if it isn't nil, as a problem under heading, such as "Failed to connect to
// Stripe". Each line of err (errors.Join puts one problem on each) is listed under it.
func (s *Startup) Add(heading string, err error) {
	if err != nil {
		s.problems = append(s.problems, heading+":\n  - "+strings.ReplaceAll(err.Error(), "\n", "\n  - "))
	}
}

// Config records err, if it isn't nil, as a problem with the program's own settings.
func (s *Startup) Config(err error) {
	s.Add("Invalid "+s.program+" configuration", err)
}

// TemporalOptions loads the Temporal client options from the environment (temporalclient.Options:
// the TEMPORAL_* variables, the profile file, which must set the namespace, and the payload codec),
// with Logger as the client's logger, recording any problem. It opens no connection, so the startup
// log can be written before Connect waits on Temporal.
func (s *Startup) TemporalOptions() (client.Options, error) {
	opts, err := temporalclient.Options(s.env)
	if err != nil {
		s.Add("Failed to load Temporal client configuration", err)
		return client.Options{}, err
	}
	opts.Logger = sdklog.NewStructuredLogger(s.Logger)
	s.opts, s.loaded = opts, true
	return opts, nil
}

// Connect connects to Temporal with the options TemporalOptions loaded, recording any problem,
// including a namespace Temporal says doesn't exist. It returns nil if the options didn't load or
// connecting failed. If ctx ends, it stops checking the namespace.
func (s *Startup) Connect(ctx context.Context) client.Client {
	if !s.loaded {
		return nil
	}
	c, err := s.Dial(s.opts)
	if err != nil {
		s.Add("Failed to connect to Temporal", err)
		return nil
	}
	s.client = c
	s.Add("Failed to connect to Temporal", namespaceExists(ctx, c, s.opts.Namespace))
	return c
}

// Temporal is TemporalOptions, then Connect. The client is nil if loading or dialing failed.
func (s *Startup) Temporal(ctx context.Context) (client.Options, client.Client) {
	opts, err := s.TemporalOptions()
	if err != nil {
		return opts, nil
	}
	return opts, s.Connect(ctx)
}

// HasProblems reports whether any problem has been recorded so far.
func (s *Startup) HasProblems() bool { return len(s.problems) > 0 }

// namespaceTimeout bounds asking Temporal whether the namespace exists.
const namespaceTimeout = 10 * time.Second

// namespaceExists returns an error if Temporal says namespace doesn't exist. Dialing doesn't check
// it, so a misspelled namespace would otherwise pass startup and then fail every call. Any other
// answer, such as an API key not allowed to describe the namespace, isn't a problem here: the
// program's own calls will say what is wrong.
func namespaceExists(ctx context.Context, c client.Client, namespace string) error {
	ctx, cancel := context.WithTimeout(ctx, namespaceTimeout)
	defer cancel()
	_, err := c.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
	var nsNotFound *serviceerror.NamespaceNotFound
	var notFound *serviceerror.NotFound
	if errors.As(err, &nsNotFound) || errors.As(err, &notFound) {
		return fmt.Errorf("namespace %q doesn't exist: create it, or set TEMPORAL_NAMESPACE to one that does", namespace)
	}
	return nil
}

// Problems is every problem recorded, as one error, or nil if there are none. If there are any, it
// closes the Temporal client Temporal opened: the program can't start.
func (s *Startup) Problems() error {
	if len(s.problems) == 0 {
		return nil
	}
	if s.client != nil {
		s.client.Close()
		s.client = nil
	}
	return problems{program: s.program, problems: s.problems}
}

// problems is Problems' error: "The Outbound Connector can't start:", then each problem.
type problems struct {
	program  string
	problems []string
}

func (p problems) Error() string {
	return "The " + p.program + " can't start:\n" + strings.Join(p.problems, "\n")
}

// Ready waits until the program can serve: first for the payload codec, if one is set, then for
// each of waits in turn, such as a connection to the program's own system. Each wait retries and
// logs until it works, or returns an error that stops the program. Call it after logging the
// startup report. It returns ErrStopped if ctx ends first.
func (s *Startup) Ready(ctx context.Context, waits ...func(context.Context) error) error {
	codecWait := func(ctx context.Context) error {
		return codec.WaitAtStartup(ctx, s.env, s.opts.DataConverter, s.Logger)
	}
	for _, wait := range append([]func(context.Context) error{codecWait}, waits...) {
		if err := wait(ctx); err != nil {
			if ctx.Err() != nil {
				return ErrStopped
			}
			return err
		}
	}
	if ctx.Err() != nil {
		return ErrStopped
	}
	return nil
}
