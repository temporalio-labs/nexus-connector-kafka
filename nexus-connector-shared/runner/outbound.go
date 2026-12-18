package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/logging"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/startup"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/temporalclient"
	"go.temporal.io/sdk/worker"
)

// RunOutboundConnector runs p as the Outbound Connector, with its settings from the process's
// environment, until the process is interrupted or terminated. It is a cmd/outbound main's whole
// work: main prints the error it returns and exits 1.
func RunOutboundConnector(p OutboundProgram) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	env := settings.OS()
	logging.Install(env)
	return RunOutbound(ctx, p, env, os.Stderr)
}

// RunOutbound runs p as the Outbound Connector with its settings from env until ctx ends, writing
// the startup log to startupLog. It returns an error listing every problem if it can't start, the
// worker's error if the worker fails, and nil once it stops after ctx ends.
//
// In order: check every variable, VerifyConfigurationValues, ConfigureConnector; load the Temporal
// client options (with payload encryption); write the startup log, even if a problem was found;
// connect to Temporal and check the namespace; stop with every problem found so far; check the
// encryption works; WaitUntilExternalSystemIsReachable; create the worker on the task queue;
// RegisterNexusOperationHandlers; run the worker until ctx ends; ReleaseResources.
func RunOutbound(ctx context.Context, p OutboundProgram, env settings.Env, startupLog io.Writer) error {
	s := startup.New(OutboundName, env)
	conn := p.NewConnector()
	all := OutboundSettings(p)
	warnings, configured, err := Configure(all, p.Program, conn, env)
	s.Config(err)
	opts, optsErr := s.TemporalOptions()

	taskQueue, _ := TaskQueue.Get(env)
	shown := append([]*settings.Section{{Title: "Nexus service", Variables: []*settings.Variable{TaskQueue.Variable}}}, p.Settings...)
	sections := append(settingsReport(append(shown, logging.Section()), env), temporalclient.Section(env, opts, optsErr))
	behavior := append([]string{fmt.Sprintf("Take Nexus requests on the task queue %q: point the %s's Nexus endpoint at it.",
		taskQueue, OutboundName)}, warningLines(warnings)...)
	if s.HasProblems() {
		behavior = []string{cantStart}
	}
	_, _ = fmt.Fprintln(startupLog, report.Format(OutboundName, sections, behavior))

	c := s.Connect(ctx)
	if err := s.Problems(); err != nil {
		if configured {
			_ = conn.ReleaseResources()
		}
		return err
	}
	defer c.Close()
	defer func() {
		if err := conn.ReleaseResources(); err != nil {
			slog.Error("Releasing the connector's resources failed", "error", err)
		}
	}()

	if err := s.Ready(ctx, conn.WaitUntilExternalSystemIsReachable); err != nil {
		if errors.Is(err, startup.ErrStopped) {
			slog.Info("Stopped while starting")
			return nil
		}
		return err
	}

	w := worker.New(c, taskQueue, worker.Options{WorkerStopTimeout: WorkerStopTimeout})
	conn.RegisterNexusOperationHandlers(w)
	slog.Info("Starting worker", "namespace", opts.Namespace, "taskQueue", taskQueue)
	ctx, cancel := context.WithCancel(ctx) // ended when this returns, so stopOn's goroutine ends too
	defer cancel()
	if err := w.Run(stopOn(ctx)); err != nil {
		return fmt.Errorf("worker stopped: %w", err)
	}
	return nil
}

// WorkerStopTimeout is how long the Outbound Connector waits, once stopped, for the Nexus handlers
// and activities still running to finish before ReleaseResources. The Temporal SDK's default is 0:
// it wouldn't wait at all, and ReleaseResources would close what running handlers use. 25 seconds
// fits within Kubernetes' default 30-second grace period.
const WorkerStopTimeout = 25 * time.Second

// stopOn is closed when ctx ends, for worker.Run.
func stopOn(ctx context.Context) <-chan any {
	ch := make(chan any)
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch
}
