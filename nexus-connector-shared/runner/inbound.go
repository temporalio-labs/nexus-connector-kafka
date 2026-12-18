package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/logging"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/report"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/startup"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/temporalclient"
)

// RunInboundConnector runs p as the Inbound Connector, with its settings from the process's
// environment, until the process is interrupted or terminated. It is a cmd/inbound main's whole
// work: main prints the error it returns and exits 1.
func RunInboundConnector(p InboundProgram) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	env := settings.OS()
	logging.Install(env)
	return RunInbound(ctx, p, env, os.Stderr)
}

// RunInbound runs p as the Inbound Connector with its settings from env until ctx ends, writing the
// startup log to startupLog. It returns an error listing every problem if it can't start, the read
// loop's error if it fails, and nil once it stops after ctx ends.
//
// In order: check every variable, VerifyConfigurationValues, ConfigureConnector,
// ListInboundNexusReceivers (each checked); load the Temporal client options (with payload
// encryption); write the startup log, even if a problem was found; connect to Temporal and check
// the namespace; stop with every problem found so far; check the encryption works;
// WaitUntilExternalSystemIsReachable; ReadMessagesAndSendEachToNexus until ctx ends;
// ReleaseResources.
func RunInbound(ctx context.Context, p InboundProgram, env settings.Env, startupLog io.Writer) error {
	s := startup.New(InboundName, env)
	conn := p.NewConnector()
	warnings, configured, err := Configure(InboundSettings(p), p.Program, conn, env)
	s.Config(err)
	var receivers []InboundNexusReceiver
	if configured {
		receivers = conn.ListInboundNexusReceivers()
		s.Add("Invalid Nexus receivers (ListInboundNexusReceivers)", CheckReceivers(receivers))
	}
	opts, optsErr := s.TemporalOptions()

	sections := append(settingsReport(append(append([]*settings.Section{}, p.Settings...), logging.Section()), env),
		temporalclient.Section(env, opts, optsErr))
	var behavior []string
	for _, r := range receivers {
		behavior = append(behavior, fmt.Sprintf("Send messages to the operation %s/%s on the Nexus endpoint %q, each allowed %s.",
			r.Service, r.Operation, r.Endpoint, timeoutText(r)))
	}
	behavior = append(behavior, warningLines(warnings)...)
	if s.HasProblems() {
		behavior = []string{cantStart}
	}
	_, _ = fmt.Fprintln(startupLog, report.Format(InboundName, sections, behavior))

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

	send, err := NewSendToNexus(c, opts.DataConverter, receivers, slog.Default())
	if err != nil {
		return err
	}
	slog.Info("Reading messages", "namespace", opts.Namespace)
	err = conn.ReadMessagesAndSendEachToNexus(ctx, send)
	if ctx.Err() != nil {
		return nil // stopping; whatever the loop returned is from ctx ending
	}
	if err == nil {
		err = errors.New("it returned before the program was stopped")
	}
	return fmt.Errorf("reading messages stopped: %w", err)
}

// CheckReceivers is every problem with receivers: none at all, or one missing a required field.
// The Inbound Connector and the setup page both check them with it.
func CheckReceivers(receivers []InboundNexusReceiver) error {
	if len(receivers) == 0 {
		return errors.New("there are none: the connector must send messages to at least one Nexus operation")
	}
	var errs []error
	for i, r := range receivers {
		var missing []string
		for _, f := range [][2]string{{"Endpoint", r.Endpoint}, {"Service", r.Service}, {"Operation", r.Operation}} {
			if strings.TrimSpace(f[1]) == "" {
				missing = append(missing, f[0])
			}
		}
		if len(missing) > 0 {
			errs = append(errs, fmt.Errorf("receiver %d has no %s", i+1, strings.Join(missing, ", ")))
		}
		if r.OperationTimeout < 0 {
			errs = append(errs, fmt.Errorf("receiver %d has a negative operation timeout", i+1))
		}
	}
	return errors.Join(errs...)
}

func timeoutText(r InboundNexusReceiver) string {
	if r.OperationTimeout == 0 {
		return "the namespace's longest operation timeout"
	}
	return report.Duration(r.OperationTimeout)
}
