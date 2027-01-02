# Conductor

Conductor is a Go runtime for durable, versioned function and connector execution.
Submit JSON to a workspace, pin a `handler@version`, and read the result by
execution ID. Conductor stores requests and results in [Rhiza](https://github.com/mrchypark/rhiza),
leases queued work to workers, retries retryable failures, and delivers callbacks.

**Scope of v0.13.0:** Conductor runs individual executions. It does not interpret
workflow graphs, generate recurring schedules, manage user login or consent, or
own your application's records. A caller can submit work directly or send an
execution-linked event. An external scheduler must submit each occurrence.

## Quick start

Choose **one** server below, then run the same [echo test](#run-and-read-an-execution)
in another terminal. Both examples enable a local worker for queued work.
No external database, credentials, registry, or object store is needed at runtime.

Start from the repository root. For a new checkout:

```sh
git clone https://github.com/mrchypark/conductor.git
cd conductor
```

**Keep the default HTTP server private.** It does not authenticate callers or
authorize workspace access. The path, `X-Workspace-Id`, and request `actor` are
not proof of identity. Before allowing remote access, put all routes (including
registration, source retrieval, and workers) behind an authenticated, authorized
TLS gateway and block direct access. The [service listener](#scheduled-service-execution)
is a separate, opt-in mTLS server.

### Run from source

Use Go 1.27.5 or newer (see [go.mod](go.mod)), with network access for modules.
The default build also works with `CGO_ENABLED=0`.

```sh
go mod download
go build -o ./conductor ./cmd/conductor
CONDUCTOR_WORKER_ID=local ./conductor -addr 127.0.0.1:8080 -db ./conductor-data
```

`-addr` and `-db` override `CONDUCTOR_ADDR` (default `:8080`) and `CONDUCTOR_DB`
(default `conductor.db`). The database path is a **directory**. Stop with Ctrl+C
and reuse the directory to retain state.

### Docker

Use Docker with BuildKit/buildx. The [Dockerfile](Dockerfile) builds from source
for the local platform; no host Go installation is needed.

```sh
docker buildx build --load -t conductor:local .
docker volume create conductor-data
docker run --rm --name conductor -p 127.0.0.1:8080:8080 \
  -v conductor-data:/data -e CONDUCTOR_WORKER_ID=local conductor:local
```

Run `docker stop conductor` from another terminal to stop it. The named volume
retains `/data/conductor.db` after container removal.

### Run and read an execution

Use curl 7.76 or newer. Wait for `/readyz` to return 200 before submitting.

```sh
base=http://127.0.0.1:8080
ws=$base/v1/workspaces/ws-local
curl --fail-with-body -i "$base/readyz"

curl --fail-with-body "$ws/executions" \
  -H 'X-Workspace-Id: ws-local' -H 'Content-Type: application/json' \
  --data '{
    "execution_request_id":"er-http",
    "handler":"payload.echo","handler_version":"1","operation":"echo",
    "actor":{"type":"service","id":"readme-client"},
    "idempotency_key":"readme:er-http","input":{"ok":true}
  }'

curl --fail-with-body "$ws/executions/exec_er-http" -H 'X-Workspace-Id: ws-local'
```

On a fresh database, both calls return HTTP 200 with `"id":"exec_er-http"`,
`"status":"succeeded"`, and `"output":{"ok":true}`. **Check the status, not
just HTTP 200**: the response can describe a failed execution. Use the returned
`id` for reads, events, and cancellation. Reuse the same request ID and
idempotency key when resending the same work. For new work, change both;
an idempotency conflict returns 409.

The general API accepts `handler` and `operation` as well as `handler_key` and
`operation_key`; responses use the latter names. The path supplies `workspace_id`.
If present, the body workspace and `X-Workspace-Id` must match the path.
Set `CONDUCTOR_REQUIRE_WORKSPACE_HEADER=true` to require the header.

### Queue work or send an event

For asynchronous submission, repeat the POST with new IDs and
`-H 'Prefer: respond-async'`. HTTP 202 means accepted, not completed. Poll the
returned ID. If it stays queued, check that `CONDUCTOR_WORKER_ID` is nonempty
or that an external worker is polling. Synchronous execution needs neither.

Alternatively, send an event. This is a **Conductor-specific** envelope, not a
subscription or a general event bus. Each event needs a nonempty `name` and
the two IDs below. Here the name defaults the handler and operation, and the
version defaults to `1`.

```sh
curl --fail-with-body "$ws/events" \
  -H 'X-Workspace-Id: ws-local' -H 'Content-Type: application/json' \
  --data '{"events":[{"name":"payload.echo","data":{"_execution":{"workspace_id":"ws-local","execution_request_id":"er-event"},"ok":true}}]}'
curl --fail-with-body "$ws/executions/exec_er-event" -H 'X-Workspace-Id: ws-local'
```

The first call returns 202 with `events[0].execution_id`. Repeat the GET until
the worker finishes. A successful run echoes `{"ok":true}`.

## General HTTP API

Paths in this table are relative to `/v1/workspaces/{workspace}`. See the
[router](cmd/conductor/server.go) and [execution adapter](cmd/conductor/http_executions.go).

| Method and path | Purpose |
| --- | --- |
| `POST /executions`, `GET /executions/{id}` | Submit work or fetch its state and result. |
| `POST /executions/{id}/cancel`, `GET /executions/{id}/events` | Request cancellation or inspect runtime events. |
| `POST /events` | Queue execution-linked events, distinct from reading runtime events. |
| `GET` or `POST /handlers`, `GET` or `POST /functions` | List manifests or register a dynamic handler. |
| `POST /handlers/wasm` | Multipart upload endpoint. For v0.13.0, use digest-based registration instead (see below). |
| `GET /handlers/definition?handler_key=...&version=...` | Fetch stored Starlark or DJS source and limits. |
| `GET /functions/{id}`, `POST /functions/{id}/versions` | List versions or add one. |
| `GET` or `DELETE /functions/{id}/versions/{version}` | Inspect or delete one version. |
| `GET` or `POST /connectors`, `GET /connectors/{provider}` | List providers, register a custom provider, or inspect its manifest. |

Outside the workspace prefix:

- `GET /healthz` checks liveness; `GET /readyz` checks storage readiness.
  `GET /v1/persistence/diagnostics` is hidden unless `CONDUCTOR_ADMIN_TOKEN`
  is set and then requires `Authorization: Bearer <admin-token>`. This does
  not protect other routes.
- `GET /v1/connectors` and `GET /v1/connectors/{provider}` expose the global catalog.
- External workers POST to `/v1/worker/tasks:poll`, `/v1/worker/tasks:heartbeat`,
  `/v1/worker/tasks:complete`, and `/v1/worker/tasks:fail`. Short forms such as
  `/v1/worker/poll` also work. Follow the [lease protocol](cmd/conductor/http_worker.go);
  a stale worker cannot commit a newer lease's result.

Use `retry_policy.max_attempts` as an upper bound. Conductor limits
`side_effecting` handlers to one attempt. For `connector.invoke`, only operation
names ending in the segment `get`, `read`, `list`, `search`, or `schema` are
eligible for retries. A `raw` operation still runs at most once even if its
HTTP method is GET. Make external side effects
idempotent: a retry can repeat an operation. Set `CONDUCTOR_CALLBACK_URL` for
durable JSON POST callbacks and optionally `CONDUCTOR_CALLBACK_TOKEN` for outgoing
Bearer authentication. Deduplicate by `Idempotency-Key`. The callback adapter
forwards `X-Causation-Event-ID` and `X-Attempt-ID` when available.

## Functions and connectors

Start with the [function registration and execution examples](.agents/skills/conductor-functions/references/workflow.md).
Use a new version when code, schemas, limits, pinned operations, or artifact
digests change. Deleting and recreating a version can reuse its identifier;
deletion does not enforce immutability.

| Registration `kind` | Code and limits |
| --- | --- |
| `starlark` (default) | Starlark `source` with a `max_steps` budget. |
| `djs` | JavaScript/TypeScript async function body with `max_fuel` (default 2,000,000; maximum 50,000,000). See the [HTTP example](cmd/conductor/djs_http_test.go). |
| `wasm` | OCI artifact pinned by SHA-256 manifest digest, not a mutable tag. A fresh wazero guest uses the JSON ABI; `conductor:function/v2` adds host connector calls to `conductor:function/v1`. Artifact bytes are not stored in Rhiza. |

For source retrieval, URL-encode exactly one `handler_key` and one `version`.
The response includes `kind`, `manifest`, `source`, and either `max_steps` or
`max_fuel`, with `Cache-Control: no-store`. Built-ins and WASM return 404.
The [definition reader](cmd/conductor/http_handlers.go) checks the source hash
and limits the encoded query to 3 MiB and response to 6 MiB + 4 KiB. HTTP
request-target and header limits can be lower.

Set `CONDUCTOR_WASM_REGISTRIES` to comma-separated registry hosts.
`CONDUCTOR_WASM_REGISTRY` selects the upload registry and also allows fetches
from it. Configure host credentials with `CONDUCTOR_WASM_REGISTRY_USERNAME`
and `CONDUCTOR_WASM_REGISTRY_PASSWORD` or `CONDUCTOR_WASM_REGISTRY_TOKEN`.

**WASM on v0.13.0:** [Publish to OCI and register the manifest digest](docs/spec/2026-09-04-wasm-function-deployment.md#register-an-existing-artifact)
with JSON via `POST /handlers`. This path works across restarts. Direct
multipart upload returned HTTP 502 (`Resolve` on the source digest failed)
in a local registry test, before the artifact reached the registry.

For a connector, inspect the provider manifest first. Submit to `/executions`
with `handler: "connector.invoke"`, `handler_version: "2"`, a pinned `operation`,
and `input.provider`. If supplied, `input.operation` must match. The
connector catalog describes providers; listing one does not provision credentials or guarantee support for
every operation. Starlark, DJS, and WASM v2 can call connectors through the host.
Keep credentials out of guest code, manifests, and execution input.

### Optional build features

The `bento` build tag adds
`transform.bloblang@1` and `bento.invoke@1`. Build with `go build -tags bento ./cmd/conductor`
or add `--build-arg GO_TAGS=bento` to the Docker build. Add component tags as
needed, e.g. `bento,bento_sql`; see the [component list](internal/connectors/bento/bento.go).

## Choosing an integration

See the [integration selection guide](docs/integrations.md). OAuth 2.0 mechanisms
do not standardize the endpoint paths, permission names, headers, or response
schemas below. These are **adapter contracts**, not prerequisites for echo.

### Connector credentials on the general server

See [choosing a connection](docs/connection-profiles.md) and
[running a connector with an external credential](docs/credential-provider-execution.md).
The [fixed GET API-key adapter](docs/api-key-delivery.md) is a separate Go
integration, not an HTTP handler.

For a connection grant, pass its ID as `credential_ref` and the caller's access
token as `Authorization: Bearer <subject-token>` on submission. This is token
exchange input, not API authentication. Configure all six settings:

- `CONDUCTOR_GOAUTHY_BASE_URL`, `CONDUCTOR_GOAUTHY_ISSUER` (HTTPS issuer)
- `CONDUCTOR_GOAUTHY_CLIENT_ID`, `CONDUCTOR_GOAUTHY_CLIENT_SECRET`
- `CONDUCTOR_GOAUTHY_RESOURCE`, `CONDUCTOR_GOAUTHY_DPOP_KEY_FILE` (private EC P-256 JWK)

The [adapter](internal/connectors/goauthy.go) uses HTTP Basic at `POST /oidc/token`,
OAuth token exchange (RFC 8693), a resource indicator (RFC 8707), scope
`goauthy.connections.use`, and DPoP (RFC 9449). The execution store retains
the exchanged token and expiry, not the original Bearer. Protect the database.
The host sends `Authorization: DPoP <token>` and a `DPoP` proof to
`POST /auth/v1/connection-grants/{grant_id}/credential`. The same nonstandard
API supports `GET .../credential-status` and `POST .../refresh` for credential
recovery. Refreshing a provider credential does not extend the execution token.

The separate [business connector](internal/connectors/business.go) uses
`BUSINESS_SERVICE_BASE_URL` and optional outgoing Bearer `BUSINESS_SERVICE_TOKEN`.
Its record and operation endpoints and `X-Conductor-*` headers are not standard.

For isolated development only, `CONDUCTOR_ALLOW_INSECURE_CONNECTOR_HTTP=true`,
`CONDUCTOR_ALLOW_INSECURE_CUSTOM_CONNECTORS=true`, and
`CONDUCTOR_WASM_REGISTRY_PLAIN_HTTP=true` relax transport or destination checks
for the credential adapter, custom connectors, and OCI registry respectively.

### Per-attempt delegated authorization

On a dedicated general server, set `CONDUCTOR_DELEGATED_CHECK` to the binding
JSON, plus `CONDUCTOR_DELEGATED_CLIENT_SECRET` and `CONDUCTOR_DELEGATED_APP_KEY`.
Submit `"subject_ref":{"delegationId":"..."}` without a Bearer or `credential_ref`.
Only the opaque delegation reference is queued for authorization. External polling
is disabled. Before each attempt, the [adapter](internal/executions/delegated_check.go)
uses Basic-authenticated OAuth `client_credentials` at `TokenURL` and POSTs
`delegationId`, `action`, and `resource` to `CheckURL` with a service Bearer,
`X-Organization-ID`, and `X-Grant-App-Auth-Key`. Only HTTP 200 with
`allowed: true` permits execution. Audience enforcement and RFC 7662 introspection
belong to the external services. Revocation cannot stop an already started call.
See the [binding and revocation example](docs/delegated-check.md).

### Scheduled service execution

Setting `CONDUCTOR_SERVICE_CONFIG` to a JSON file **replaces** the general server.
Use a separate database and TLS 1.3 mutual authentication with a mapped client
certificate URI SAN. The [service listener](cmd/conductor/service_http.go) exposes
only `GET /readyz` and workspace execution submission, lookup, events, and cancellation.
The default mode is `off`. Configure signed bindings and enable an appropriate
mode before submitting work.
Submit each occurrence with exactly one `Prefer: respond-async`, **no**
`Authorization` header, and a `service_execution` object containing `schedule_id`,
`scheduled_at`, `binding_ref`, and `binding_revision`. This is not a
`delegationId` or a way to extend a user session.

The service worker runs bound `connector.invoke@2` or Starlark work. Two distinct
confidential clients use Basic authentication and `client_credentials` at
`POST /oidc/token` with separate resources and scopes:

1. The [authorization client](internal/executions/service_grant.go) uses the binding's
   `grant_scope` and calls `POST /api/v2/providers/{providerId}/authz/batch-check`
   with a Bearer, `X-Organization-ID`, and `X-Grant-App-Auth-Key`. It needs an
   explicit allow for the function version, not just a token. The action is
   `function.execute` or `{providerId}.function.execute`.
2. The [credential client](internal/connectors/service_goauthy.go) uses
   `goauthy.connections.use` and Bearer authentication at the connection-grant
   credential endpoint. This path requires approved workload access and delivers
   OAuth credentials, not API keys.

See the [service configuration and submission guide](docs/service-execution.md).

## Storage and recovery

Standalone operation uses embedded Rhiza. For remote SQL, configure
`CONDUCTOR_RHIZA_SQL_URL` and `CONDUCTOR_RHIZA_SQL_TOKEN` instead. Do not share
one local data directory between processes.

For embedded HA, configure shared object storage and distinct node directories,
`CONDUCTOR_RHIZA_NODE_ID`, `CONDUCTOR_RHIZA_PEER_ADDR`, and
`CONDUCTOR_RHIZA_PEER_TOKEN`. Share `CONDUCTOR_RHIZA_CLUSTER_ID` and
`CONDUCTOR_RHIZA_MEMBERS` JSON. Each member has `node_id`, a `quic://host:port`
`peer_url`, and `public_key` (standard base64 of the 32-byte Ed25519 key from
`PeerPublicKey(clusterID, nodeID, peerToken)`). Give each node only its own secret.

See the [storage settings](cmd/conductor/main.go) for `CONDUCTOR_RHIZA_BIND_ADDR`,
`CONDUCTOR_RHIZA_ADMIN_TOKEN`, and the `CONDUCTOR_RHIZA_S3_` settings:
`PROVIDER`, `ENDPOINT`, `BUCKET`, `PREFIX`, `REGION`, `ACCESS_KEY`, `SECRET_KEY`,
`SESSION_TOKEN`, and `INSECURE`. Build tags `s3`, `gcs`, and `azure` opt into
the corresponding SDKs. The image publication target is
`ghcr.io/mrchypark/conductor` for Linux amd64 and arm64. Use a published version
or full commit SHA, with suffix `-s3`, `-gcs`, or `-az` for those variants;
the unsuffixed build excludes them. There is no `latest` tag.

For operator-managed recovery, see the [deployment profile](deploy/kiri/README.md)
and the [fresh-disk recovery test contract](docs/fresh-disk-recovery.md).
Recovery from an object archive alone is unverified. Keep the authenticated
`/recovery/probe` private; it is not `/readyz`. Live handoff requires explicit
`CONDUCTOR_LIVE_HANDOFF=true` and a compatible operator.

## Background and development

For current interfaces, see the [integration guide](docs/integrations.md)
and [WASM deployment contract](docs/spec/2026-09-04-wasm-function-deployment.md).
For design history rather than setup instructions, see
[system boundaries](docs/spec/2026-08-29-workflow-execution-system-overview.md)
and [execution service](docs/spec/2026-08-29-conductor-service-design.md).

```sh
go vet ./...
go test ./...
go test -race ./...
```

Race tests require CGO and a supported C toolchain. The optional three-process
HA test needs an isolated S3-compatible endpoint and an existing test bucket;
without `CONDUCTOR_HA_E2E_S3_ENDPOINT` it skips. Set that variable,
`CONDUCTOR_HA_E2E_S3_BUCKET`, `CONDUCTOR_HA_E2E_S3_ACCESS_KEY`, and
`CONDUCTOR_HA_E2E_S3_SECRET_KEY` for the test environment, then run:

```sh
go test -tags s3 -run '^TestThreeProcessRhizaHA$' -count=1 ./internal/storage
```

The previous Rust implementation is on the [legacy-rust branch](https://github.com/mrchypark/conductor/tree/legacy-rust).

## License

Conductor is licensed under the [MIT License](LICENSE).
