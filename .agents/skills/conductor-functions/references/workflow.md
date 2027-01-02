# Register and invoke functions in Conductor v0.13.0

Run from the repository root. These examples use the general-purpose server,
not the dedicated scheduler. No external identity or connector service is
needed for the echo examples. Registration installs executable code: use a
gateway that authenticates and authorizes callers outside isolated loopback
tests. A workspace header is not proof of identity.

## Local setup

Use a clean shell without deployment settings. For WASM, configure the registry
described below **before** starting the process. In terminal 1:

```sh
unset CONDUCTOR_SERVICE_CONFIG
task_data_dir=$(mktemp -d) || exit 1
CONDUCTOR_WORKER_ID=local-skill-worker \
  go run ./cmd/conductor -db "$task_data_dir" -addr 127.0.0.1:18080
```

In terminal 2, set the workspace and define a reusable invocation. Use a fresh
workspace or data directory for each registration run.

```sh
workspace=local-skill
api="http://127.0.0.1:18080/v1/workspaces/$workspace"
smoke_sequence=0
invoke_smoke() {
  smoke_sequence=$((smoke_sequence + 1))
  request_id="smoke-$(date +%s)-$$-$smoke_sequence"
  curl --fail-with-body -i "$api/executions" \
    -H "X-Workspace-Id: $workspace" -H 'Content-Type: application/json' \
    --data-binary @- <<JSON
{
  "execution_request_id": "$request_id",
  "handler": "$1", "handler_version": "$2", "operation": "invoke",
  "idempotency_key": "$request_id", "input": {"ok":true}
}
JSON
}
```

The path sets the workspace. If present, `workspace_id` in the execution body
and `X-Workspace-Id` must match it. The header is required when
`CONDUCTOR_REQUIRE_WORKSPACE_HEADER=true`. Use `manifest.handler_key` and
`manifest.version` for registration. Execution accepts `handler` (also
`handler_key` or `function_id`) and `operation` (also `operation_key`).
Send one spelling per field. The version is a string.

## Starlark

```sh
curl --fail-with-body -i "$api/handlers" \
  -H "X-Workspace-Id: $workspace" -H 'Content-Type: application/json' \
  --data '{"kind":"starlark","manifest":{"handler_key":"example.star.echo","version":"1"},"source":"def run(input):\n    return input\n"}' &&
invoke_smoke example.star.echo 1
```

Starlark is the default kind. Define a top-level callable `run(input)` and
return a JSON-compatible value. Use the predeclared `json`, `math`, `base64`,
and `hex` modules. Call `connector.call(request)` inside the function, not
during top-level initialization. Registration checks initialization with
10,000 steps and a two-second timeout.

## DJS

```sh
curl --fail-with-body -i "$api/handlers" \
  -H "X-Workspace-Id: $workspace" -H 'Content-Type: application/json' \
  --data '{"kind":"djs","manifest":{"handler_key":"example.djs.echo","version":"1"},"source":"return input;"}' &&
invoke_smoke example.djs.echo 1
```

Supply a JavaScript or TypeScript async function **body**, not an exported
function. Its parameters are `input` and `connector`. Return a JSON-serializable
value. Use `await connector.call(request)` for a host-mediated call.

| Source engine | Top-level registration field | Default | Maximum |
| --- | --- | ---: | ---: |
| Starlark | `max_steps` | 1,000,000 | 10,000,000 |
| DJS | `max_fuel` | 2,000,000 | 50,000,000 |

Both cap source at 256 KiB and connector calls at 16 per execution. Both
default to 30 seconds. DJS limits input and output to 1 MiB each. The HTTP
execution limit is 1 MiB for the **whole** request. For effects, explicitly set
`manifest.idempotency` to `side_effecting`; do not rely on inference from source.

## WASM

Read the [deployment contract](../../../../docs/spec/2026-09-04-wasm-function-deployment.md)
for both ABIs, OCI media types, host calls, and failure handling. Build a core
WASM guest, not a WASI program. For a disposable registry, run the following
in terminal 1 before starting Conductor:

```sh
registry_id=$(docker run -d -p 127.0.0.1:5000:5000 registry:2) || exit 1
docker port "$registry_id"
export CONDUCTOR_WASM_REGISTRIES=127.0.0.1:5000
export CONDUCTOR_WASM_REGISTRY_PLAIN_HTTP=true
```

Verify the binding is loopback-only and omit registry credentials. Never use
plain HTTP on a remote or shared network. In terminal 2, follow the
[ORAS 1.3.0 and JSON registration example](../../../../docs/spec/2026-09-04-wasm-function-deployment.md#register-an-existing-artifact)
to extract the v1 echo fixture, push it, resolve its manifest digest and
register it. Check HTTP 201 and the returned `artifact`, `manifest_digest`,
`blob_digest`, `artifact_size`, and `abi`. Then invoke:

```sh
invoke_smoke example.wasm.pinned 1
```

Use the same invocation after restart. Do not substitute multipart upload:
the v0.13.0 live test returned HTTP 502 during the OCI push.
`TestWASMHandlerMultipartUploadAndLazyRestore` uses stubbed push and fetch
functions, so it does not verify that registry path.

## Verify and clean up

- Expect HTTP 201 on registration (source: manifest; WASM: metadata including
  manifest). HTTP 409 can mean the version already exists. Never overwrite it.
- Each echo invocation should return HTTP 200 with `status: "succeeded"` and
  `output: {"ok":true}`. A handler failure can also return HTTP 200.
  With `Prefer: respond-async`, expect 202 and poll
  `GET /v1/workspaces/{workspace}/executions/{id}` using the response's `id`.
- For stored source, use `GET /v1/workspaces/{workspace}/handlers/definition?handler_key=example.star.echo&version=1`.
  This lookup supports Starlark and DJS, not WASM.
- To verify persistence, stop with Ctrl-C, repeat only the server command
  with the same directory and settings, then rerun the relevant `invoke_smoke`
  line without registering. Keep the registry available for a cold WASM load.
- After verification, stop the server. In terminal 1, remove only this run's
  temporary directory and, if created, the disposable registry:

```sh
rm -rf -- "${task_data_dir:?}"
if [ -n "${registry_id:-}" ]; then docker rm -fv "$registry_id"; fi
```

## Repository checks

Run matching checks before the API smoke test. These names are from the
v0.13.0 test packages; they do not establish live registry or connector access.

```sh
go test ./internal/handlers ./internal/storage ./cmd/conductor
go test -race ./internal/handlers
```

- Source: `TestStarlarkHandlerCompilesAndRuns`,
  `TestStarlarkHandlerHostConnectorCall`, `TestDJSHandlerSyntaxAndLimits`,
  `TestDJSHandlerHTTPRegistrationPersistenceAndExecution`.
- HTTP and storage: `TestExecutionHTTPVerticalSlice`,
  `TestStarlarkHandlerDefinitionIsImmutableAndReloadable`,
  `TestWASMHandlerMultipartUploadAndLazyRestore`,
  `TestOCIWASMFetcherRequiresAllowlistedDigestReference`,
  `TestWASMHandlerMetadataIsImmutableAndContainsNoArtifactBytes`.
- WASM: `TestWASMHandlerExecutesJSONWithFreshInstances`,
  `TestWASMHandlerInterruptsInfiniteLoop`, `TestWASMHandlerKeepsPureRetryBoundary`.
