# Conductor

Conductor is a Go runtime for durable, versioned function and connector execution.
It persists execution requests in embedded [Rhiza](https://github.com/mrchypark/rhiza),
runs a pinned `handler@version`, retries retryable failures, and records terminal
results and runtime callbacks. Local and external workers share a lease and fencing
protocol. Connector support uses the AMP connectors catalog and an optional
Goauthy integration for delegated credential access.

Conductor owns execution. A workflow service owns workflow graphs, task completion,
and submissions; a business service owns business records, schemas, and mutations.
Those services may live in one application or separate applications. Conductor's
workspace-scoped events adapter accepts execution-linked workflow outbox events; it does
not interpret workflow graphs.

## Run from source

Prerequisites:

- **Go 1.27.1 or newer**, matching `go.mod` (CI targets Go 1.27.x).
- Git and network access to download Go modules; curl for the example below.
- Docker with BuildKit/buildx for container builds, if needed.

The current embedded database dependencies do not require a separately installed
native database library or database server. Normal builds can use `CGO_ENABLED=0`;
Go's race detector requires CGO and a supported C toolchain.

From a checkout of this repository:

```sh
go mod download
go build -o ./conductor ./cmd/conductor
./conductor -addr 127.0.0.1:8080 -db ./conductor-data
```

`-db` names a Rhiza **data directory**, not a SQLite file. Keep that directory across
restarts. Without flags or environment overrides, the source binary listens on
`:8080` and uses `conductor.db` as its data directory.

In another terminal, execute the built-in echo handler:

```sh
curl --fail-with-body http://127.0.0.1:8080/v1/workspaces/ws-local/executions \
  -H 'X-Workspace-Id: ws-local' \
  -H 'Content-Type: application/json' \
  --data '{"execution_request_id":"er-http","workspace_id":"ws-local","handler":"payload.echo","handler_version":"1","operation":"echo","actor":{"type":"service","id":"readme-client"},"idempotency_key":"readme:er-http","input":{"ok":true}}'

curl --fail-with-body http://127.0.0.1:8080/v1/workspaces/ws-local/executions/exec_er-http \
  -H 'X-Workspace-Id: ws-local'
```

The path supplies `workspace_id`; if supplied in the body it must match. The
synchronous POST returns HTTP 200 with
`id: "exec_er-http"`, `status: "succeeded"`, and the echoed
input in `output`; GET retrieves the persisted execution. Use a new
`execution_request_id` and `idempotency_key` for a different request.

For queued execution, add `Prefer: respond-async`. Set `CONDUCTOR_WORKER_ID` before
starting the server to enable its local lease worker, or use an external worker.
Queued submissions return HTTP 202 and need a worker to execute them.

## Docker

The self-contained multi-stage Dockerfile builds the binary from source; no
prebuilt `target/` binary is needed. Build and run a Linux amd64 image locally:

```sh
docker buildx build --platform linux/amd64 --load -t conductor:local .
docker volume create conductor-data
docker run --rm --name conductor --platform linux/amd64 \
  -p 127.0.0.1:8080:8080 \
  -v conductor-data:/data \
  -e CONDUCTOR_DB=/data/conductor.db \
  conductor:local
```

The container uses `/data/conductor.db` as its database directory within the `/data`
volume and port 8080 for HTTP. The named volume
preserves data when the container is removed; deleting the volume deletes that
stored state. The curl example above works with this container too.

The publication target is
`ghcr.io/mrchypark/conductor` for **linux/amd64 and linux/arm64**, tagged with the **full Git commit SHA**
on `main` and `v*` tag pushes and with the **version tag** (such as `v0.1.1`) on `v*` tag pushes
(no `latest` tag is published). Publication follows Go formatting, vet, tests, race
checks, and Docker build/smoke checks. Availability depends on a successful publish;
these tags are not a claim that an image has already been released.

Once published, replace `conductor:local` in the run command with a published version tag
or full commit SHA:

```sh
CONDUCTOR_IMAGE_TAG=v0.1.1
docker pull --platform linux/amd64 "ghcr.io/mrchypark/conductor:$CONDUCTOR_IMAGE_TAG"
```

## Configuration and security

Flags `-addr` and `-db` override their environment defaults. Optional integrations
are enabled through the following settings:

| Setting | Purpose / default |
| --- | --- |
| `CONDUCTOR_ADDR` | HTTP listen address; `:8080`. |
| `CONDUCTOR_DB` | Rhiza data directory; `conductor.db` from source, `/data/conductor.db` in the container. |
| `CONDUCTOR_REQUIRE_WORKSPACE_HEADER` | Require `X-Workspace-Id` on workspace routes when `true`; any supplied header must match the path. |
| `CONDUCTOR_WORKER_ID` | Enables the local execution worker when nonempty. |
| `CONDUCTOR_DELEGATED_CHECK`, `CONDUCTOR_DELEGATED_CLIENT_SECRET`, `CONDUCTOR_DELEGATED_APP_KEY` | Opt into [per-attempt execution authorization](docs/delegated-check.md) for a dedicated instance. Disables external polling. |
| `CONDUCTOR_CALLBACK_URL`, `CONDUCTOR_CALLBACK_TOKEN` | Durable callback destination and optional outgoing Bearer token. |
| `BUSINESS_SERVICE_BASE_URL`, `BUSINESS_SERVICE_TOKEN` | Enables the business connector and supplies its optional outgoing Bearer token. |
| `CONDUCTOR_GOAUTHY_BASE_URL`, `CONDUCTOR_GOAUTHY_ISSUER`, `CONDUCTOR_GOAUTHY_CLIENT_ID`, `CONDUCTOR_GOAUTHY_CLIENT_SECRET`, `CONDUCTOR_GOAUTHY_RESOURCE`, `CONDUCTOR_GOAUTHY_DPOP_KEY_FILE` | Configure Goauthy token exchange and delegated credential access. |
| `CONDUCTOR_ALLOW_INSECURE_CONNECTOR_HTTP`, `CONDUCTOR_ALLOW_INSECURE_CUSTOM_CONNECTORS` | Allow insecure Goauthy HTTP or custom connector destinations respectively when `true`; intended for controlled development. |
| `CONDUCTOR_WASM_REGISTRIES` | Comma-separated registry host allowlist for fetching WASM artifacts; `CONDUCTOR_WASM_REGISTRY` is also added when set. |
| `CONDUCTOR_WASM_REGISTRY` | OCI registry for WASM uploads; also added to the fetch allowlist. |
| `CONDUCTOR_WASM_REGISTRY_USERNAME`, `CONDUCTOR_WASM_REGISTRY_PASSWORD`, `CONDUCTOR_WASM_REGISTRY_TOKEN` | Optional host-side OCI credentials. |
| `CONDUCTOR_WASM_REGISTRY_PLAIN_HTTP` | Allows plain HTTP registry access when `true`; for controlled local development. |

**The HTTP server does not authenticate or authorize incoming API requests.** It
serves HTTP, and the workspace path and optional matching header do not establish
caller identity or access rights. Protect all routes, including worker and handler
registration routes, with an authenticated, authorized TLS gateway or a trusted
private network.

When Goauthy is configured, execution requests with `credential_ref` use the
submission Bearer token as a subject token for exchange; it is not general API authentication.
Connector credentials are used by host-side code and must not be exposed to guests.

## API and documentation

| API | Purpose |
| --- | --- |
| `POST /v1/workspaces/{workspace}/executions`, `GET /v1/workspaces/{workspace}/executions/{id}` | Submit and inspect execution. |
| `POST /v1/workspaces/{workspace}/executions/{id}/cancel`, `GET /v1/workspaces/{workspace}/executions/{id}/events` | Cancel and inspect runtime events. |
| `GET` or `POST /v1/workspaces/{workspace}/handlers` | List manifests and register dynamic handlers. |
| `GET /v1/workspaces/{workspace}/handlers/definition?handler_key=...&version=...` | Read one stored Starlark definition. |
| `GET` or `POST /v1/workspaces/{workspace}/functions` | List manifests or register a function. |
| `POST /v1/workspaces/{workspace}/functions/{id}/versions` | Register a function version. |
| `GET /v1/workspaces/{workspace}/functions/{id}` | List versions of a function. |
| `GET` or `DELETE /v1/workspaces/{workspace}/functions/{id}/versions/{version}` | Inspect or delete a function version. |
| `GET /v1/connectors`, `GET /v1/connectors/{provider}` | Discover global connector providers and manifests; workspace-scoped connector routes also support registration. |
| `POST /v1/worker/tasks:poll`, `tasks:heartbeat`, `tasks:complete`, `tasks:fail` | External worker lease protocol; all four use the `/v1/worker/` prefix. Short `/v1/worker/{poll,heartbeat,complete,fail}` aliases also work. |
| `POST /v1/workspaces/{workspace}/events` | Accept an `{"events":[...]}` envelope; each event needs a matching `data._execution.workspace_id` and `execution_request_id`. |

The definition endpoint requires exactly one URL-encoded `handler_key` and `version`.
It returns `kind`, `manifest`, `source`, and `max_steps`, with `Cache-Control: no-store`.
Invalid queries return 400. Missing definitions, including built-in and WASM handlers,
return 404. Unavailable storage returns 503; invalid stored definitions or storage errors return 500.
The serialized response is limited to 6 MiB plus 4 KiB; stored source is checked
against its SHA-256 hash before it is returned. The HTTP server's standard 1 MiB
header limit includes the request target and headers, and clients or proxies may
impose lower limits. Consequently, some previously registered long identifiers
cannot be retrieved through this GET endpoint. The application also caps the
encoded query at 3 MiB.

See the focused documents for full contracts and deployment details:

- [System boundaries](docs/spec/2026-08-29-workflow-execution-system-overview.md)
- [Execution service design](docs/spec/2026-08-29-conductor-service-design.md)
- [WASM function deployment](docs/spec/2026-09-04-wasm-function-deployment.md)

Design documents can describe earlier interfaces; the running implementation is
the authority for current routes and configuration.

Treat handler versions as immutable: create a new version when executable behavior,
input/output schemas, limits, pinned connector operations, or the WASM artifact digest
changes. This is an operational rule; deleting a version permits recreating the same
identifier, so deletion does not enforce immutability across recreation.
Pin connector execution to `connector.invoke@2`; older service-specific config,
provider/operation prefixes, and event metadata names have no compatibility aliases.
Update clients and outbox producers together and drain older executions as needed.

Dynamic handlers may use Starlark source (`kind: "starlark"`, the default) or
`kind: "wasm"`. Starlark has execution limits and a host connector interface.
WASM references must use an allowlisted OCI registry and a **SHA-256 manifest digest**,
not a mutable tag. Rhiza stores artifact identity and manifest metadata, never WASM
bytes. Each invocation uses a fresh wazero guest with a JSON ABI and
a 16 MiB memory ceiling. The v2 ABI permits host connector calls. See the deployment
document for the runtime constraints.

## Persistence, HA, and migration

For operator-managed HA, see the [Kiri Embedded GuardOnly profile](deploy/kiri/README.md).
With Rhiza v0.49.1 the Conductor process hosts managed SQL and answers operator
challenges on `/recovery/probe` on its application listener. Allow the operator
to reach this path directly; do not expose it through public ingress. The probe
uses Rhiza authentication and a fresh nonce, not application credentials or
`/readyz`. Standalone and remote SQL clients do not serve this probe.

Standalone operation uses embedded Rhiza without an external object store.
Multi-node HA requires an explicit shared S3-compatible store. Give each process
its own data directory, `CONDUCTOR_RHIZA_NODE_ID`, `CONDUCTOR_RHIZA_PEER_ADDR`, and
`CONDUCTOR_RHIZA_PEER_TOKEN`; use the same `CONDUCTOR_RHIZA_CLUSTER_ID` and
`CONDUCTOR_RHIZA_MEMBERS` JSON across the cluster.

Membership entries contain `node_id`, `peer_url` (`quic://host:port`), and
`public_key` (standard base64 of a 32-byte Ed25519 public key), generated with
Rhiza's `PeerPublicKey(clusterID, nodeID, peerToken)`. Each node receives only its
own peer secret. The old per-member `token` field is unsupported.

`CONDUCTOR_RHIZA_BIND_ADDR` and `CONDUCTOR_RHIZA_PEER_ADDR` default to
`127.0.0.1:0`; cluster/node IDs default to `conductor`/`n1`.
`CONDUCTOR_RHIZA_ADMIN_TOKEN` configures Rhiza's admin token. Shared object-store
settings are `CONDUCTOR_RHIZA_S3_PROVIDER`, `_ENDPOINT`, `_BUCKET`, `_PREFIX`,
`_REGION`, `_ACCESS_KEY`, `_SECRET_KEY`, `_SESSION_TOKEN`, and `_INSECURE` (each
suffix uses the `CONDUCTOR_RHIZA_S3` prefix). An endpoint without a provider selects
`s3`. These map to Rhiza's `ObjStore*` configuration.

**Rhiza v0.12.0 → v0.18.0 migration warning:** never open an existing v0.12.0
store directly with v0.18.0. SQL execution policy and WAL formats changed.
Standalone and HA deployments both require logical application-data migration to
new data directories and a separate cluster/object-store namespace. Preserve the
old binary and store, and reconcile in-flight executions and callback results
before migration. Copying old checkpoints/WALs and mixed-version HA rolling
upgrades are unsupported. Follow the
[Rhiza migration procedure](https://github.com/mrchypark/rhiza/blob/v0.18.0/docs/sql-execution-policy.md).

## Development

```sh
gofmt -w ./cmd ./internal
go vet ./...
go test ./...
go test -race ./...
```

The optional three-process HA test needs a running S3-compatible service and an
already-created bucket. Without `CONDUCTOR_HA_E2E_S3_ENDPOINT`, it skips:

```sh
CONDUCTOR_HA_E2E_S3_ENDPOINT=127.0.0.1:9000 \
CONDUCTOR_HA_E2E_S3_BUCKET=conductor-ha-e2e \
CONDUCTOR_HA_E2E_S3_ACCESS_KEY=minioadmin \
CONDUCTOR_HA_E2E_S3_SECRET_KEY=minioadmin \
go test -run '^TestThreeProcessRhizaHA$' -count=1 ./internal/storage
```

The current implementation is Go. The previous Rust implementation is retained
on the [`legacy-rust` branch](../../tree/legacy-rust).

## License

Conductor is licensed under the [MIT License](LICENSE).
