---
name: conductor-functions
description: Define, register, and verify Conductor dynamic functions using Starlark, DJS (JavaScript/TypeScript), or OCI-backed WebAssembly. Use for engine selection, function authoring, handler registration, deployment smoke tests, and ABI validation.
---

# Conductor functions (v0.13.0)

Read [the workflow](references/workflow.md) before defining, registering, or
testing a function. Reuse the existing `Handler` boundary. Register at
`POST /v1/workspaces/{workspace}/handlers` and invoke through
`POST /v1/workspaces/{workspace}/executions`. Do not build a parallel runner.

## Choose the engine

- Use Starlark for a small transform expressed as `def run(input):`.
- Use DJS for a JavaScript or TypeScript async function body that returns JSON.
- Use core WebAssembly for compiled guests. Prefer ABI v1 for pure transforms.
  Choose v2 when the guest needs the host connector bridge.
- Do not convert an existing function between engines unless asked.

## Preserve these boundaries

- Treat each workspace's `handler_key@version` as immutable. Change the version
  for new behavior, source, manifest, schemas, limits, ABI, or artifact digest.
- Default to an isolated loopback server with a temporary data directory.
  For shared or production registration, require an explicit target and scope.
  Outside isolated loopback tests, use a gateway that authenticates callers
  and authorizes access to the workspace and operation.
- Use an allowlisted OCI registry and pin the manifest by SHA-256. Never
  deploy a tag or store guest bytes in Rhiza. Use HTTPS; allow plain HTTP
  only for an unauthenticated registry bound to local loopback.
- Follow the [verified WASM workflow](references/workflow.md#wasm): push and
  resolve with ORAS 1.3.0, then register the digest via JSON. Do not recommend
  multipart upload on v0.13.0: the live registry test returned HTTP 502.
- Do not expose WASI, filesystem, network, environment, clock, randomness,
  or secrets to guests. ABI v1 has no imports. In v2 allow only the specified
  connector import. Keep credentials on the host for all engines.
- Keep tokens out of source, request JSON, fixtures, logs, and documentation.
  Supply required secrets through the environment. Never label a write as pure.

## Verification gate

1. Run the relevant engine, HTTP, and storage checks in the workflow.
2. Confirm HTTP 201 and check the registered identity and, for WASM, digests.
3. Invoke that exact version. Check terminal status and JSON output, not just HTTP.
4. For persistence changes, restart with the same data directory and invoke
   again with fresh request and idempotency keys.
5. Report engine, workspace, immutable version, applicable artifact digest,
   commands, results, and any untested registry or live-environment steps.
   Stop test processes and remove only the disposable resources you created.
