# WASM function deployment in Conductor v0.13.0

Conductor runs core WebAssembly in-process with wazero. Choose
`conductor:function/v1` for a pure JSON transform or `conductor:function/v2`
for a guest that may call a connector through the host. Both use the same
OCI packaging, exports, and invocation protocol. For source-defined functions,
see the [Starlark and DJS workflow](../../.agents/skills/conductor-functions/references/workflow.md).

## Guest contract

Export exactly one memory named `memory` and the following functions:

```text
alloc(length: i32) -> pointer: i32
invoke(pointer: i32, length: i32) -> packed_output: i64
dealloc(pointer: i32, length: i32) -> ()
```

1. The host calls `alloc` and writes the input as UTF-8 JSON. Lengths count
   bytes, without a terminating NUL. Missing input becomes JSON `null`.
2. The host calls `invoke`. Return an unsigned byte offset in the high 32 bits
   and a byte length in the low 32 bits: `(uint64(ptr) << 32) | uint64(len)`.
   The range must lie in guest memory and contain valid JSON.
3. The host copies the result. On normal completion it calls `dealloc` for
   the output if its pointer differs from the input pointer, then for the
   input. Returning the input unchanged is valid. Do not free it in `invoke`.
   Do not rely on cleanup callbacks after cancellation.

Neither ABI permits imported memory or WASI. Other unresolved imports prevent
instantiation. Guests have no direct filesystem, network, environment, clock,
randomness, or credential access through these ABIs.

| ABI | Function imports | Manifest `idempotency` |
| --- | --- | --- |
| v1 (default if `abi` is omitted) | None | Only `pure` (default) |
| v2 | Zero or one: `conductor.connector_call(i32, i32) -> i64` | `side_effecting` (default), `idempotent`, or `pure` |

The manifest declares behavior; it does not disable the v2 import. Use
`side_effecting` for non-repeatable writes. Conductor limits a resolved
`side_effecting` handler to one attempt even if more were requested.

### v2 connector calls

Import module `conductor`, name `connector_call`. During `invoke`, pass the
pointer and byte length of a JSON connector request, not an execution envelope.
The host resolves the provider in the execution workspace and uses the
execution's credential context. Never pass raw credentials to the guest.
For example, the request shape for a provider that supports a raw read is:

```json
{"provider":"example","operation":"raw","method":"GET","path":"/items"}
```

Use a configured provider and a supported operation. The proxy requires
`provider` and either `operation` or a `path` (which defaults to raw).
The host calls the guest's `alloc` for the reply and returns the same packed
pointer/length format as `invoke`. A successful reply is the connector's
JSON directly, or `null` for an empty reply. A packed zero signals a memory
or allocation failure, not JSON `null`. Release intermediate reply buffers
in the guest; keep a buffer returned as the final output alive for the host.

A connector failure is returned **to the guest** as JSON, for example:

```json
{"error":{"class":"connector_unavailable","message":"connector host proxy is unavailable for this execution","retryable":false}}
```

Inspect the reply before proceeding. Returning that object from `invoke`
is valid output, not an automatic execution failure or retry. Calls beyond
the sixteenth return `limit_exceeded`; oversized requests return
`validation_failed` and oversized connector replies return `output_too_large`.

## Limits

| Boundary | Limit |
| --- | --- |
| WASM layer or uploaded file | 1 byte to 4 MiB |
| Multipart request including fields | 5 MiB |
| Linear memory | 256 pages (16 MiB); initial size and any declared maximum must fit |
| Guest input | 1 MiB; HTTP execution body including its envelope is also capped at 1 MiB |
| Final guest output | 64 KiB, including JSON encoding |
| v2 calls during `invoke` | 16; 1 MiB per request and per connector response |
| Registration registry fetch or push | 30 seconds per operation |
| Compilation | 5 seconds per compile, separate from registry I/O |
| Execution | 30-second default; positive `timeout_seconds` overrides manifest `default_timeout_seconds` |

Each invocation gets a fresh instance. Context cancellation terminates the
guest. This is not a hard per-tenant CPU quota or process crash boundary.
Use separate process or container isolation for hostile code or strict resource
accounting. Do not expand the guest import surface to work around limits.

## Registry and registration

Use an OCI image manifest (`application/vnd.oci.image.manifest.v1+json`)
with artifact type `application/vnd.conductor.function.v1` and exactly one
layer of type `application/vnd.conductor.function.wasm.v1+wasm`. These media
types stay the same for ABI v2. Pin the **manifest** digest, not the layer
digest or a tag.

Before starting the general-purpose server, set `CONDUCTOR_WASM_REGISTRIES`
to a comma-separated allowlist of exact registry hosts (including any port).
The JSON path needs no server-side push destination. Use HTTPS.
Supply registry credentials via
`CONDUCTOR_WASM_REGISTRY_USERNAME` and `CONDUCTOR_WASM_REGISTRY_PASSWORD`
or `CONDUCTOR_WASM_REGISTRY_TOKEN`. Reserve
`CONDUCTOR_WASM_REGISTRY_PLAIN_HTTP=true` for an unauthenticated registry
bound to local loopback only.

Registration changes executable code. Outside isolated loopback tests, put
the API behind a gateway that authenticates callers and authorizes workspace
access and registration. Treat `handler_key@version` as immutable within a
workspace. Use a new version for changes to code, ABI, digest, schema, limits,
or other manifest fields.

### Register an existing artifact

For the [local setup](../../.agents/skills/conductor-functions/references/workflow.md#local-setup),
allowlist `127.0.0.1:5000` and enable local plain HTTP as above. The v0.13.0
loopback test verified ORAS 1.3.0 push and resolve, JSON registration,
execution, and a second execution after restart.

To reproduce the v1 echo guest, run from the repository root with no existing
`function.wasm`. Skip extraction and push if the artifact is already present.

```sh
awk -F'"' '/^const echoWASMBase64/{printf "%s",$2}' internal/handlers/wasm_test.go |
  openssl base64 -d -A > ./function.wasm
```

Push to the disposable loopback registry. Remove the local `function.wasm`
after the push only if you created it for this test.

```sh
oras push --plain-http 127.0.0.1:5000/conductor-functions/echo:v1 \
  --artifact-type application/vnd.conductor.function.v1 \
  ./function.wasm:application/vnd.conductor.function.wasm.v1+wasm
```

Resolve the tag once and register the digest:

```sh
repository=127.0.0.1:5000/conductor-functions/echo
digest=$(oras resolve --plain-http "$repository:v1") &&
curl --fail-with-body -i http://127.0.0.1:18080/v1/workspaces/local-skill/handlers \
  -H 'X-Workspace-Id: local-skill' -H 'Content-Type: application/json' \
  --data-binary @- <<JSON
{
  "kind": "wasm",
  "manifest": {"handler_key":"example.wasm.pinned","version":"1","idempotency":"pure"},
  "artifact": "$repository@$digest",
  "abi": "conductor:function/v1"
}
JSON
```

For v2, use a matching guest, set `abi` to `conductor:function/v2`, choose
the correct idempotency, and register a distinct identity.

### Multipart upload limitation in v0.13.0

The live test of `POST /v1/workspaces/{workspace}/handlers/wasm` returned
HTTP 502: `push wasm OCI artifact: failed to perform "Resolve" on source: sha256:…: not found`.
Multipart requests to the workspace's `/handlers` endpoint use the same
server-side push implementation. Switching routes does not bypass it.
Use [ORAS and digest-pinned JSON registration](#register-an-existing-artifact)
instead. That path requires only registry read access for Conductor.

## Verify and recover

JSON registration compiles and instantiates before saving metadata. Expect HTTP 201
with `kind`, `workspace_id`, `manifest`, `artifact`, `manifest_digest`,
`blob_digest`, `artifact_size`, and `abi`. Verify the identity, then run
`invoke_smoke example.wasm.pinned 1` from the workflow for the pinned echo
example. Check `status` and `output`, not just HTTP success.

Rhiza's `wasm_handlers` stores the workspace, manifest, reference, digests,
size, and ABI, never guest bytes. After restart, the first invocation
fetches the artifact, checks both digests and size, and compiles it. Subsequent
invocations reuse that handler's process-local compiled module. Keep the OCI
artifact available even when warm workers succeed.

| Symptom | Interpretation |
| --- | --- |
| Registration HTTP 400 / 409 | Check the request, registry fetch and ABI / check for a conflicting version. |
| Upload HTTP 503 / 502 | Upload runtime or destination not configured / registry push failed. |
| `wasm_artifact_unavailable` | Cold fetch failed; retryable subject to execution policy. |
| `wasm_invalid` | Stored identity mismatch or failed lazy compilation; verify artifact and ABI. |
| `wasm_runtime` | Trap, invalid memory range, or malformed result. Inspect the guest. |
| `output_too_large` | Reduce final output to at most 64 KiB, even for a larger v2 reply. |

Implementation: [HTTP admission](../../cmd/conductor/http_handlers.go),
[OCI transport](../../cmd/conductor/wasm_artifact.go),
[runtime and host bridge](../../internal/handlers/wasm.go), and
[execution policy](../../internal/executions/executions.go).
