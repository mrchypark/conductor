# Choosing a Conductor integration

Start with the [local echo example](../README.md#run-from-source). It needs no
identity provider, external worker, scheduler, registry or separate database
server. Add an integration only when the execution needs it.

## Which request should I send?

All rows below use `POST /v1/workspaces/{workspace}/executions`. The
**listener configuration** decides which contract applies. The caller cannot
switch the server into a different mode by adding a header.

| What you need | How to submit | What Conductor does |
| --- | --- | --- |
| Run a function without external credentials | Use the ordinary listener and pin `handler`, `handler_version` and `operation`. | Runs it synchronously by default. For a queued request use `Prefer: respond-async` and arrange a worker. |
| Use a user's existing connection | On the ordinary listener with token exchange configured, supply `credential_ref` and a subject access token in the Bearer header. | Exchanges the subject token. The [host connector](credential-provider-execution.md) uses the resulting delegation to obtain a credential when calling the provider. |
| Check an existing delegation before each execution attempt | Configure a dedicated listener with `CONDUCTOR_DELEGATED_CHECK`. Supply only `{"delegationId":"…"}` in `subject_ref`, without a user Bearer or `credential_ref`. | Checks the configured action and resource. The [decision](delegated-check.md) is permission to run, **not** a connector credential. |
| Submit a scheduled occurrence without a user session | Start a separate instance with `CONDUCTOR_SERVICE_CONFIG`. Use an authorized client certificate, a signed binding reference and `Prefer: respond-async`. Omit `Authorization`. | Checks function execution permission and separately requests the bound connection credential. The [service listener](service-execution.md) accepts occurrences; it does not calculate the next run. |

On the ordinary listener, authenticate the caller and authorize the workspace
and route **before** forwarding a request. Neither the workspace header nor
the body’s `actor` proves identity. A Bearer token supplied for exchange is
not a login to Conductor. Keep worker and registration routes private.

## What must an adapter implement?

OAuth describes how the host gets a token. It does not specify which
function may run, how to look up a connection or what credential to return.
Check both columns before connecting an existing endpoint.

| Purpose | Standard mechanism used | Additional HTTP contract |
| --- | --- | --- |
| User token exchange | OAuth 2.0 token exchange (RFC 8693), resource indicator (RFC 8707) and proof of possession (RFC 9449) | `POST /oidc/token`, client authentication with HTTP Basic, the literal scope `goauthy.connections.use`, and a DPoP-bound access token. The exchange response needs `access_token` and positive `expires_in`. |
| Per-attempt delegated decision | OAuth 2.0 client credentials (RFC 6749 §4.4) | The configured check URL receives a delegation ID, action and resource. Require HTTP 200 and top-level `allowed: true`. |
| Scheduled function decision | Client credentials with a resource indicator | The batch endpoint receives **one** function check. Return HTTP 200 with `{"results":[{"allowed":true}]}`. Omit `error` at both levels: even `"error":null` is rejected. A top-level `allowed` does not substitute for this response. |
| Connection credential delivery | DPoP for the user path; a separate client-credentials Bearer for the scheduled path | `POST /auth/v1/connection-grants/{grant_id}/credential` and its response fields are application-specific. The two paths have different validation rules. |

The exact path, scope, header and environment-variable names in these guides
are interface literals, not a list of products to install. A generic OAuth
server alone does not provide the decision or delivery endpoints. If an
existing service uses another JSON shape, translate it at the integration
boundary rather than putting access tokens in the function input.

## How do I receive a result?

For the ordinary listener, read the synchronous response or poll
`GET /v1/workspaces/{workspace}/executions/{id}` with the **returned** ID.
HTTP 202 means accepted, not succeeded. Execution events are available at
the same path with `/events` appended.

Outbound callbacks are available only on the ordinary listener, not the
scheduled service listener. Set `CONDUCTOR_CALLBACK_URL`. The
[delivery loop](../internal/callbacks/callbacks.go) sends JSON by HTTP POST
with an `Idempotency-Key` for the delivery and, if configured,
`CONDUCTOR_CALLBACK_TOKEN` as an outgoing Bearer. Deduplicate on the
delivery key and acknowledge with a 2xx response. A lost response can cause
another delivery. This is independent of the caller’s execution
`idempotency_key` and does not grant access to the execution API.
