// Package connectortest is the built-in tests every connector runs: the minimum that shows each
// method of the runner's interface is implemented and the connector runs. They can't know what an
// operation does, so they check that it can be called, succeeds, and is encrypted on the way, not
// that its answer is right: each connector adds its own tests for that.
//
// A new connector's stubs fail every test. Once every method is implemented and the test file
// gives working settings and example calls, every test passes:
//
//	func TestOutboundConnector(t *testing.T) {
//		connectortest.TestOutboundConnector(t, connectortest.OutboundTest{
//			Program:     connector.OutboundProgram,
//			Environment: func(t *testing.T) settings.Map { ... }, // settings that work in a test
//			Calls:       []connectortest.OperationCall{ ... },    // one example call per operation
//		})
//	}
//
// The tests that run a program start a Temporal dev server with the temporal CLI, which must be on
// the PATH. With -short they are skipped.
package connectortest

import (
	"context"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/configui"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/testsuite"
)

const (
	// connectorNamespace is where the connector program runs.
	connectorNamespace = "connectors"
	// testNamespace is where the test's own workers and workflows run.
	testNamespace = "connector-test"
	// waitTimeout bounds each wait for the system or for a delivery.
	waitTimeout = 30 * time.Second
)

// devServer is a Temporal dev server for one test.
type devServer struct {
	address   string
	connector client.Client // in connectorNamespace
	test      client.Client // in testNamespace
}

// startDevServer starts a dev server with both namespaces and standalone Nexus operations enabled.
// It fails the test if the temporal CLI isn't on the PATH, and skips it with -short.
func startDevServer(t *testing.T) *devServer {
	t.Helper()
	if testing.Short() {
		t.Skip("starts a Temporal dev server")
	}
	cli, err := exec.LookPath("temporal")
	require.NoError(t, err, "the built-in tests run a Temporal dev server: install the temporal CLI and put it on the PATH")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	server, err := testsuite.StartDevServer(ctx, testsuite.DevServerOptions{
		ExistingPath:  cli,
		ClientOptions: &client.Options{Namespace: connectorNamespace},
		ExtraArgs: []string{
			"--namespace", testNamespace,
			"--dynamic-config-value", "nexusoperation.enableStandalone=true",
			// For operations backed by a standalone activity (temporalnexus.StartActivity), which
			// the server completes through a callback.
			"--dynamic-config-value", "activity.enableCallbacks=true",
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Stop() })
	test, err := client.Dial(client.Options{HostPort: server.FrontendHostPort(), Namespace: testNamespace})
	require.NoError(t, err)
	t.Cleanup(test.Close)
	return &devServer{address: server.FrontendHostPort(), connector: server.Client(), test: test}
}

// endpoint creates the Nexus endpoint name, routing to taskQueue in namespace.
func (s *devServer) endpoint(t *testing.T, name, namespace, taskQueue string) {
	t.Helper()
	_, err := s.connector.OperatorService().CreateNexusEndpoint(context.Background(), &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexuspb.EndpointSpec{
			Name: name,
			Target: &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{
				Namespace: namespace, TaskQueue: taskQueue,
			}}},
		},
	})
	require.NoError(t, err)
}

// programEnv is env with Temporal's settings for the connector program on s added: its own
// namespace, and no profile file, so a developer's own doesn't change the test.
func (s *devServer) programEnv(t *testing.T, env settings.Map) settings.Map {
	out := settings.Map{}
	for k, v := range env {
		out[k] = v
	}
	out["TEMPORAL_ADDRESS"] = s.address
	out["TEMPORAL_NAMESPACE"] = connectorNamespace
	out["TEMPORAL_CONFIG_FILE"] = t.TempDir() + "/none.toml"
	return out
}

// environment is the test's settings, failing the test if it gives none.
func environment(t *testing.T, f func(t *testing.T) settings.Map) settings.Map {
	t.Helper()
	require.NotNil(t, f, "set Environment in the connector's test file: settings that make a working connector in a test")
	env := f(t)
	require.NotEmpty(t, env, "Environment in the connector's test file returns no settings: return settings that make a working connector in a test, such as the URL of a fake of the system the test starts")
	return env
}

// checkSettings is the settings tests both kinds share: the connector declares its variables,
// each required one is refused when unset, the test environment passes every check, and
// VerifyConfigurationValues finds no problem in it. all is every variable the program reads, with
// extra (the runner's own settings, such as the task queue) needed to load it.
func checkSettings(t *testing.T, p runner.Program, all *settings.Program, envFor func(*testing.T) settings.Map, extra settings.Map) {
	t.Run("SettingsAreDeclared", func(t *testing.T) {
		n := 0
		for _, s := range p.Settings {
			n += len(s.Variables) + len(s.Families)
		}
		require.NotZero(t, n, "the connector declares no settings: list its variables in connector/settings.go")
	})
	t.Run("RequiredSettingsAreRequired", func(t *testing.T) {
		required := 0
		for _, s := range p.Settings {
			for _, v := range s.Variables {
				if v.Required == "yes" {
					required++
					require.Error(t, v.Check(""), "%s is Required: \"yes\" but its check accepts it unset: use a required parse function, such as settings.RequiredText", v.Name)
				}
			}
		}
		require.NotZero(t, required, "no variable is required: a connector needs at least where its system is, with Required: \"yes\" and no default")
	})
	t.Run("TestEnvironmentIsValid", func(t *testing.T) {
		env := envFor(t)
		values, err := all.Load(merge(env, extra))
		require.NoError(t, err, "the test's Environment doesn't pass the settings' own checks")
		if p.VerifyConfigurationValues != nil {
			_, problems := p.VerifyConfigurationValues(values, merge(env, extra))
			require.NoError(t, problems, "VerifyConfigurationValues finds problems in the test's Environment")
		}
	})
}

// configureAndWait configures a new connector from env, as the runner does, and waits for its
// system. It fails the test if either fails.
func configureAndWait(t *testing.T, conn runner.Connector, all *settings.Program, env settings.Map) {
	t.Helper()
	values, err := all.Load(env)
	require.NoError(t, err, "the test's Environment doesn't pass the settings' own checks")
	require.NoError(t, conn.ConfigureConnector(values, env), "ConfigureConnector failed")
	t.Cleanup(func() { require.NoError(t, conn.ReleaseResources(), "ReleaseResources failed") })
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	require.NoError(t, conn.WaitUntilExternalSystemIsReachable(ctx), "WaitUntilExternalSystemIsReachable didn't return nil within %s", waitTimeout)
}

// requireSetupPagePasses fails the test unless the setup page's whole Test passes for p with env
// and fields: the settings, Temporal, and the connector, RunSetupPageTest included.
func requireSetupPagePasses(t *testing.T, p configui.Program, env settings.Env, fields map[string]string) {
	t.Helper()
	resp := configui.Test(context.Background(), p, env, fields)
	for _, c := range resp.Checks {
		require.Empty(t, c.Problems, "the setup page's %s check found problems", c.Title)
		require.Empty(t, c.Skipped, "the setup page's %s check was skipped", c.Title)
	}
	require.True(t, resp.OK, "the setup page's Test didn't pass")
}

// requireNoSecrets fails the test if log contains the value of any variable the program
// declares secret, as env sets it.
func requireNoSecrets(t *testing.T, all *settings.Program, env settings.Map, log string) {
	t.Helper()
	for name, value := range env {
		if value != "" && all.IsSecret(name) {
			require.NotContains(t, log, value, "the startup log shows the secret %s's value", name)
		}
	}
	require.NotEmpty(t, strings.TrimSpace(log), "the program wrote no startup log")
}

func merge(maps ...settings.Map) settings.Map {
	out := settings.Map{}
	for _, m := range maps {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

// runProgram runs run, a runner.RunOutbound or RunInbound bound to its settings, until the test
// stops it. It returns the startup log so far and a stop that cancels the program and fails the
// test unless it returns nil within waitTimeout.
func runProgram(t *testing.T, run func(ctx context.Context, startupLog *syncBuffer) error) (log *syncBuffer, stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	startupLog := &syncBuffer{}
	log = startupLog
	done := make(chan error, 1)
	go func() { done <- run(ctx, startupLog) }()
	stopped := false
	stop = func() {
		t.Helper()
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err, "the program returned an error; its startup log:\n%s", log.String())
		case <-time.After(waitTimeout):
			t.Fatalf("the program didn't stop within %s of being stopped: ReadMessagesAndSendEachToNexus must return once its ctx ends", waitTimeout)
		}
	}
	t.Cleanup(func() {
		if !stopped {
			cancel()
			if err := <-done; err != nil {
				t.Logf("the program returned: %v", err)
			}
		}
	})
	// A program that can't start returns at once: report why rather than waiting for a call to time out.
	select {
	case err := <-done:
		stopped = true
		t.Fatalf("the program stopped at once: %v\nIts startup log:\n%s", err, log.String())
	case <-time.After(500 * time.Millisecond):
	}
	return log, stop
}

// RequireProgramHasNoSetupPage fails the test if the program in the current directory (a cmd/
// program's own test) links the setup page: the programs run in production, and the page is only
// for working out their settings.
func RequireProgramHasNoSetupPage(t *testing.T) {
	t.Helper()
	out, err := exec.Command("go", "list", "-deps", ".").CombinedOutput()
	require.NoError(t, err, "go list: %s", out)
	for _, dep := range strings.Fields(string(out)) {
		require.False(t, strings.HasSuffix(dep, "/configui") || strings.HasSuffix(dep, "/setuppage"),
			"the program links %s, the setup page's code: only cmd/configui may import it", dep)
	}
}
