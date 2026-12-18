// Package setuppage is the setup page's view of the programs: the same settings and the same
// connector methods the programs use, run as the page's Test instead of a program. Only
// cmd/configui imports it, so the programs never contain the setup page.
package setuppage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/codec"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/configui"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/temporalclient"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
)

// WaitTimeout bounds the Test's WaitUntilExternalSystemIsReachable.
const WaitTimeout = 20 * time.Second

// Programs are the setup page's programs: outbound and inbound, either nil if the repo
// doesn't have it. endpointDescriptionFile is the Outbound Connector's endpoint description, for the
// command the page suggests to create its endpoint.
//
// The page's Test checks every variable (the program's own checks), Temporal (the namespace, and
// that an endpoint targets the Outbound Connector's task queue), then the connector itself (see
// checkConnector).
func Programs(outbound *runner.OutboundProgram, inbound *runner.InboundProgram, endpointDescriptionFile string) []configui.Program {
	var programs []configui.Program
	if outbound != nil {
		p := *outbound
		programs = append(programs, configui.Program{
			Settings:      runner.OutboundSettings(p),
			ClientOptions: temporalclient.Options,
			TaskQueue: func(env settings.Env) string {
				q, _ := runner.TaskQueue.Get(env) // "" when unset: the settings check reports it
				return q
			},
			EndpointName:            p.EndpointName,
			EndpointDescriptionFile: endpointDescriptionFile,
			TestFields:              testFields(p.SetupPageTestFields),
			Check: func(ctx context.Context, env settings.Env, fields map[string]string) configui.Check {
				return checkConnector(ctx, env, fields, runner.OutboundSettings(p), p.Program, p.NewConnector(), nil)
			},
		})
	}
	if inbound != nil {
		p := *inbound
		programs = append(programs, configui.Program{
			Settings:      runner.InboundSettings(p),
			ClientOptions: temporalclient.Options,
			TestFields:    testFields(p.SetupPageTestFields),
			Check: func(ctx context.Context, env settings.Env, fields map[string]string) configui.Check {
				conn := p.NewConnector()
				return checkConnector(ctx, env, fields, runner.InboundSettings(p), p.Program, conn, func(c *configui.Check) bool {
					receivers := conn.ListInboundNexusReceivers()
					if err := runner.CheckReceivers(receivers); err != nil {
						c.Problems = append(c.Problems, splitLines(fmt.Errorf("invalid Nexus receivers (ListInboundNexusReceivers): %w", err))...)
						return false
					}
					checkReceiverEndpoints(ctx, env, receivers, c)
					return true
				})
			},
		})
	}
	return programs
}

// checkConnector is the Test's check of the connector, in the order the program starts it:
// VerifyConfigurationValues, ConfigureConnector, the payload codec, afterConfigure (if not nil),
// WaitUntilExternalSystemIsReachable (for at most WaitTimeout), then RunSetupPageTest if
// conn has it, and ReleaseResources. afterConfigure returns false to stop the check there. It is
// skipped while a variable is invalid: the page's settings check lists those.
func checkConnector(ctx context.Context, env settings.Env, fields map[string]string, all *settings.Program, p runner.Program,
	conn runner.Connector, afterConfigure func(*configui.Check) bool,
) (c configui.Check) { // named, so the deferred ReleaseResources can add a warning
	c.Title = "Connector"
	if _, err := all.Load(env); err != nil {
		c.Skipped = "Fix the settings first."
		return c
	}
	warnings, configured, err := runner.Configure(all, p, conn, env)
	c.Warnings = append(c.Warnings, warnings...)
	if !configured {
		c.Problems = append(c.Problems, splitLines(err)...)
		return c
	}
	defer func() {
		if err := conn.ReleaseResources(); err != nil {
			c.Warnings = append(c.Warnings, "ReleaseResources: "+err.Error())
		}
	}()
	c.Passed = append(c.Passed, "The connector accepts its settings (ConfigureConnector).")

	checkCodec(env, &c)
	if afterConfigure != nil && !afterConfigure(&c) {
		return c
	}

	waitCtx, cancel := context.WithTimeout(ctx, WaitTimeout)
	defer cancel()
	switch err := conn.WaitUntilExternalSystemIsReachable(waitCtx); {
	case err == nil:
		c.Passed = append(c.Passed, "The system answers (WaitUntilExternalSystemIsReachable).")
	case errors.Is(err, context.DeadlineExceeded):
		c.Problems = append(c.Problems, fmt.Sprintf("The system didn't answer within %s. The setup page's log has each attempt's error.", WaitTimeout))
		return c
	default:
		c.Problems = append(c.Problems, "The system can't be used: "+err.Error())
		return c
	}

	if t, ok := conn.(runner.SetupPageTester); ok {
		r := t.RunSetupPageTest(ctx, fields)
		c.Passed = append(c.Passed, r.Passed...)
		c.Warnings = append(c.Warnings, r.Warnings...)
		c.Problems = append(c.Problems, r.Problems...)
	}
	return c
}

// checkCodec adds to c whether the payload codec env sets works: what the program checks before it
// serves.
func checkCodec(env settings.Env, c *configui.Check) {
	setup, err := codec.Load(env)
	if err != nil || !setup.Enabled() {
		return // an invalid setting is the Temporal check's to report; no codec, nothing to check
	}
	opts, err := temporalclient.Options(env)
	if err != nil {
		return // the Temporal check reports it
	}
	switch err := codec.Check(opts.DataConverter); {
	case err == nil:
		c.Passed = append(c.Passed, "Payload encryption works: payloads are "+setup.String()+".")
	case errors.Is(err, codec.ErrUnchanged):
		c.Warnings = append(c.Warnings, err.Error())
	default:
		c.Problems = append(c.Problems, "Payload encryption doesn't work: "+err.Error())
	}
}

// checkReceiverEndpoints adds to c whether each receiver's Nexus endpoint exists.
func checkReceiverEndpoints(ctx context.Context, env settings.Env, receivers []runner.InboundNexusReceiver, c *configui.Check) {
	opts, err := temporalclient.Options(env)
	if err != nil {
		return // the Temporal check reports it
	}
	opts.Logger = log.NewStructuredLogger(slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cl, err := client.DialContext(ctx, opts)
	if err != nil {
		return // the Temporal check reports it
	}
	defer cl.Close()
	seen := map[string]bool{}
	for _, r := range receivers {
		if !seen[r.Endpoint] {
			seen[r.Endpoint] = true
			configui.CheckEndpointExists(ctx, cl, r.Endpoint, c)
		}
	}
}

// splitLines is err's message, one entry per line: errors.Join puts one problem on each.
func splitLines(err error) []string {
	return slices.DeleteFunc(strings.Split(err.Error(), "\n"), func(line string) bool { return line == "" })
}

// testFields are the program's SetupPageTestFields as the page's.
func testFields(fields []runner.SetupPageTestField) []configui.TestField {
	out := make([]configui.TestField, len(fields))
	for i, f := range fields {
		out[i] = configui.TestField(f)
	}
	return out
}
