# nexus-connector-shared

Code every Go connector needs, whatever system it connects to. A connector's own code is about its
system (Kafka, Stripe, Slack, HTTP); everything here is about running as a connector: settings,
connecting to Temporal, encryption, startup, the setup page.

**This folder is the same in every Go connector repo**, apart from the module path in imports. It
will become a module of its own, `github.com/temporalio/nexus-connector-shared`; until then, each
repo has a copy. Moving to the module is then only a change of import path.

## What is here

| Package | What it does | Used by |
|---|---|---|
| `runner` | Runs a connector. The interface a connector implements (`OutboundConnector`, `InboundConnector`, the optional `SetupPageTester`) and its programs (`OutboundProgram`, `InboundProgram`); `RunOutboundConnector` and `RunInboundConnector`, each a program's whole `main`; `NEXUS_TASK_QUEUE`; the startup log; sending each message to Nexus. | Each program's `runnersteps.go` (`<system>/outbound`, `<system>/inbound`) and `cmd/` programs |
| `runner/setuppage` | The setup page's view of the programs: `Programs`, the same settings and connector methods, run as the page's Test. Only `cmd/configui` imports it, so the programs never contain the setup page. | Each repo's `cmd/configui` |
| `connectortest` | The built-in tests every connector runs: `TestOutboundConnector` and `TestInboundConnector`; `RequireProgramHasNoSetupPage` for each program's own test. | Each program package's built-in tests and the `cmd/` programs' tests |
| `settings` | Declaring and reading environment variables: `Program`, `Variable`, `Env`, and the parse functions most variables need (`Text`, `RequiredText`, `PositiveInt`, `Bool`, `Duration`, `Minutes`, ...), each returning its default when unset; `RunChecks`, a `VerifyConfigurationValues` that runs checks across variables. The only code that reads the process's environment. Generates the tables in `docs/setup.md`. | Each repo's `config/` package and `runnersteps.go`, `runner` |
| `temporalclient` | The Temporal client options every program connects with: `TEMPORAL_*` variables and the profile file, a namespace required (no default), and the payload codec. The startup log's Temporal section. | `runner` |
| `codec` | Encryption: adds the user's payload codec (`TEMPORAL_CODEC_ENDPOINT`, or compiled in) to the client, encrypting payloads and errors, and checks it works at startup. | `temporalclient`, `startup`, `runner/setuppage` |
| `startup` | How a program starts: collect every problem before exiting, connect to Temporal and check the namespace exists, then wait for the payload codec and the connector's system. | `runner` |
| `logging` | The log: `LOG_LEVEL` and `LOG_FORMAT` (`Section`, for a program's settings), `New` to build the logger, `Install` to make it the default, writing to stderr. | `runner` |
| `report` | The startup log's format: settings in sections, defaults marked, durations as people write them, then what the program will do. | `runner` |
| `callplugin` | The calling plugin: a worker plugin for callers that holds the Nexus endpoint for a connector's service, so workflows (`Endpoint`) and activities (`ActivityEndpoint`) needn't name it. Each connector wraps it in a typed caller package. | Each connector's caller package |
| `deadline` | How long an activity-backed operation may take: its limit, ending `CallbackMargin` before the caller's Nexus operation times out. | Outbound Connectors with activity-backed operations |
| `configui` | The setup page: `configui.go` serves it, `page.go` is what it shows, `check.go` is its Test, `redact.go` keeps secrets out of the Test's messages, `temporal.go` is the Temporal check. | `runner/setuppage`, each repo's `cmd/configui` |
| `tlsfiles` | A TLS connection's files (a private CA, a client certificate and key for mTLS) as a `*tls.Config`: `Files`, `Load`, every problem at once. Each connector declares its own variables for the paths, and may have several sets, such as one per host. | Connectors whose system needs a private CA or mTLS (Kafka, Outbound HTTP) |
| `test/encryption` | The demo payload codec (AES-256-GCM, `DEMO_ENCRYPTION_KEY`) and its codec server (`go run ./nexus-connector-shared/test/encryption/codecserver`). For demos and tests only. | Demo workers, tests |
| `test/codectest` | Test helpers: a codec server for the demo codec, a client using it, and a check that a payload is encrypted. | `connectortest`, end-to-end tests |
| `test/testcerts` | Test helpers: a CA and the server and client certificates it signs, as PEM files in a test's temporary directory, and a server TLS configuration that can require a client certificate. | `tlsfiles` tests, connectors' TLS and mTLS tests |
| `test/configuitest` | Test helpers for a setup page, through its API. | `configui` tests, each repo's setup page tests |
| `test/livetest` | Helpers for live tests against a real test account: `Environment` (the account's settings, failing on any unset) and `DeprecationWatcher`. | Each repo's live tests (`live_test.go`, build tag `live`) |

Each program's `main` hands the program's `Connector` (declared in its `runnersteps.go`) to the runner, which does every step
(settings, Temporal, encryption, the startup log, waiting for the system, the worker or the read
loop, shutdown):

```go
func main() {
	if err := runner.RunOutboundConnector(outbound.Connector); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

`cmd/inbound` is the same with `runner.RunInboundConnector(inbound.Connector)`. See
[AGENTS.md](../AGENTS.md) for the interface and the call order.

## Changing it

1. Change it in the SDK, with tests here using made-up programs, and run `make ci`.
2. Copy it to each connector repo, which rewrites the module path:

   ```bash
   scripts/sync-shared.sh <SDK> <connector repo>...
   ```

3. Run `make ci` in each. Check they are all the same with
   `scripts/sync-shared.sh --check <SDK> <repo>...`.

What goes here: anything a second connector would otherwise copy. What doesn't: anything about one
system, such as Kafka's client, Stripe's API key, or a connector's error types.
