# Encryption

Both programs can encrypt every payload they send to Temporal and decrypt every payload they read,
so your data reaches Temporal, and Temporal Cloud, only encrypted. They use a **payload codec**, the
standard Temporal mechanism: the same codec your own workers use, and the same codec server the
Temporal UI uses to show payloads decrypted.

```
 Kafka ──▶ Inbound Connector ──encrypt──▶ Temporal ──▶ your receiver ──decrypt──▶ your code
           (codec)                        (ciphertext)  (same codec)

 your workflow ──encrypt──▶ Temporal ──▶ Outbound Connector ──decrypt──▶ Kafka
 (codec)                    (ciphertext)  (same codec)
```

**Everything that reads or writes these payloads must use the same codec and keys**: the Inbound
Connector and your receiver's workers; your callers' workers and the Outbound Connector; and the
codec server behind the Temporal UI, if you want to read payloads there.

Messages in Kafka are not changed: the connectors need plaintext to read and write them. To keep
Kafka encrypted too, encrypt message values yourself before `write`.

## Turn it on

### With a codec server (no code)

Point each program at your codec server:

```bash
export TEMPORAL_CODEC_ENDPOINT=https://codec.example.com
export TEMPORAL_CODEC_AUTH="Bearer <token>"     # if the server wants an Authorization header
```

Or set them in the temporal CLI's profile file:

```toml
[profile.default.codec]
endpoint = "https://codec.example.com"
auth = "Bearer <token>"
```

The programs send the `X-Namespace` header as the UI and CLI do, so a codec server that picks keys by
namespace works unchanged. At startup each program checks the codec works and waits until it does.
Each payload is an HTTP round trip, so run the codec server close to the programs.

### With a codec compiled in

Add a file to the `codec` package, such as `nexus-connector-shared/codec/mycodec.go`:

```go
package codec

import "example.com/yourcompany/temporalcodec"

func init() { PayloadCodecs = append(PayloadCodecs, temporalcodec.New()) }
```

then build as usual (`go build -o bin/ ./inbound ./outbound`). You can combine both: the codec
server's encoding runs first, then the compiled-in codecs.

## Errors are encrypted too

With a codec set, each error's message, details and stack trace are encrypted; whether it is
retryable, and its handler error type, stay readable. To read the messages, your workers need the
same failure converter: `temporal.NewDefaultFailureConverter` with your data converter and
`EncodeCommonAttributes: true`, as the demo's ENCRYPTION blocks do. Without it, a worker sees
`Encoded failure`.

## Try it in the demo

The demo ([Testing](testing.md#demo)) can run encrypted end to end, with a demo codec (AES-256-GCM
with a key from a passphrase) and a demo codec server. They are for the demo only: a real codec gets
its keys from a key management service.

1. Pick a passphrase and use it in every terminal below:

   ```bash
   export DEMO_ENCRYPTION_KEY="correct horse battery staple"
   ```

2. Start the demo codec server (its own terminal):

   ```bash
   go run ./nexus-connector-shared/test/encryption/codecserver     # serves http://localhost:8089
   ```

3. Start Temporal with the UI using it (terminal 1 of the demo, instead of the command there):

   ```bash
   temporal server start-dev \
     --dynamic-config-value nexusoperation.enableStandalone=true \
     --namespace connectors --namespace kafka-test \
     --ui-codec-endpoint http://localhost:8089
   ```

4. Run the demo as written, with `DEMO_ENCRYPTION_KEY` set in the receiver's and the test caller's
   terminals, and with this in the Inbound Connector's and the Outbound Connector's:

   ```bash
   export TEMPORAL_CODEC_ENDPOINT=http://localhost:8089
   ```

5. See that Temporal holds only ciphertext. The UI shows payloads decrypted; the CLI shows what
   Temporal stores:

   ```bash
   temporal workflow show --namespace kafka-test --workflow-id <a ReceiveWorkflow's ID> --output json | grep -m3 encoding
   ```

   Each payload's `encoding` is `binary/encrypted` (base64 in the output).

The demo's receiver and caller encrypt in blocks marked `BEGIN ENCRYPTION (optional)` and
`END ENCRYPTION (optional)`, plus an import marked `ENCRYPTION (optional)`. To copy them without
encryption, delete those; to keep encryption, replace the demo codec with yours.

## Troubleshooting

- **`Can't use the payload codec yet`** at startup: the codec server isn't reachable, or refused the
  request (`Unauthorized`: check `TEMPORAL_CODEC_AUTH`). The program waits; fix it and it carries on.
- **A worker fails to decode payloads with encoding `binary/encrypted`**: that worker has no codec,
  or a different one. Give every worker the same codec and keys.
- **The UI shows `binary/encrypted` payloads**: start it with the codec server
  (`--ui-codec-endpoint` for the dev server; on Temporal Cloud, set the codec server in the UI's
  settings).
