# Run a connector with an external credential

Use `connector.invoke@2` on the standard server when a user has already authorized
access to an external account. Your application handles sign-in, consent and
account selection. Conductor exchanges the user's access token, retrieves the
credential for the selected grant and calls the destination API from the host.

**Check compatibility first.** OAuth token exchange (RFC 8693), resource
indicators (RFC 8707) and DPoP proofs (RFC 9449) are standard mechanisms.
The endpoint paths, scope and credential responses below are application
contracts. An OAuth or OIDC login endpoint alone is not sufficient.

## Configure the standard server

Leave `CONDUCTOR_SERVICE_CONFIG` and `CONDUCTOR_DELEGATED_CHECK` unset.
[Scheduled service jobs](service-execution.md) and
[function authorization by reference](delegated-check.md) are separate modes.
Protect submission and result access with an authenticated gateway that checks
the workspace, selected grant and allowed operation. Forward the subject access
token to Conductor over TLS; do not log it.

Set these exact environment names on the server and any executing workers.
The names are part of the [built-in client configuration](../cmd/conductor/main.go).

| Variable | Value |
| --- | --- |
| `CONDUCTOR_GOAUTHY_BASE_URL` | HTTPS base URL for outbound requests. Setting this enables the client. |
| `CONDUCTOR_GOAUTHY_ISSUER` | HTTPS issuer used to construct the DPoP target URI (`htu`). The verifier must agree on this URI. |
| `CONDUCTOR_GOAUTHY_CLIENT_ID`, `CONDUCTOR_GOAUTHY_CLIENT_SECRET` | Confidential client registered for token exchange with HTTP Basic authentication. Inject the secret privately. |
| `CONDUCTOR_GOAUTHY_RESOURCE` | Registered resource for credential access, sent as `resource`. |
| `CONDUCTOR_GOAUTHY_DPOP_KEY_FILE` | Protected file containing an EC P-256 private JWK (`kty`, `crv`, `x`, `y`, `d`). The worker must use the key to which the token is bound. |

## Submit one request

Choose a connector with `GET /v1/workspaces/{workspace}/connectors`. Obtain a
grant ID from your credential provider, not from the catalog. It must be a
single nonempty segment, not `.` or `..`, with no slash, question mark, hash,
CR or LF. See [connection profiles](connection-profiles.md) for the distinction
between a grant and a local connection ID.

Send the following request to Conductor. Replace the placeholders, including
the path with one supported by the connector's raw HTTP client. Use a relative
path starting with `/`, not an absolute URL. The header contains a **user access
token**, not an ID token or the destination API key.

```http
POST /v1/workspaces/team/executions HTTP/1.1
Content-Type: application/json
X-Workspace-Id: team
Authorization: Bearer <subject-access-token>

{
  "execution_request_id": "account-read-001",
  "handler": "connector.invoke",
  "handler_version": "2",
  "operation": "raw",
  "credential_ref": "REPLACE_WITH_GRANT_ID",
  "input": {
    "provider": "REPLACE_WITH_PROVIDER_ID",
    "method": "GET",
    "path": "/REPLACE_WITH_SUPPORTED_PATH"
  }
}
```

Keep `operation` at the top level. If also supplied in `input`, it must match.
Do not put credentials in the body. For raw requests, authorize the method and
path as well as the operation: `raw` alone does not restrict the destination
to one approved action.

By default, inspect `status`, `output` and `error` in the HTTP 200 response.
For queued work, configure an internal worker with `CONDUCTOR_WORKER_ID` and
add `Prefer: respond-async`. HTTP 202 means accepted, not completed. Use the
returned `id` in `GET /v1/workspaces/team/executions/{id}`.

## What the credential provider must implement

1. **Exchange at submission.** The [client](../internal/connectors/goauthy.go)
   sends a form POST to `/oidc/token` with Basic client authentication and a
   `DPoP` proof. It sends `grant_type=urn:ietf:params:oauth:grant-type:token-exchange`,
   the caller's `subject_token`, both `subject_token_type` and
   `requested_token_type` set to `urn:ietf:params:oauth:token-type:access_token`,
   the configured `resource` and the literal scope `goauthy.connections.use`.
   Return HTTP 200 with a DPoP-bound `access_token` and positive `expires_in`
   in seconds. This is not a client-credentials grant.
2. **Deliver at execution.** The host sends a bodyless
   `POST /auth/v1/connection-grants/{grant_id}/credential` with
   `Authorization: DPoP <exchanged-token>` and a separate `DPoP` proof.
   Validate the caller's authority and current grant before returning HTTP 200
   JSON. Use `kind: "oauth2"` with `access_token` and `token_type`, or
   `kind: "api_key"` with `api_key`. Match the connector authentication type.
   The [host](../internal/connectors/operations.go) checks `provider_id` when
   supplied and rejects elapsed positive `consent_expires_at_unix_ms` and
   OAuth `token_expires_at_unix_ms` timestamps.
3. **Recover a missing OAuth credential.** On delivery HTTP 404, the host
   checks `GET /auth/v1/connection-grants/{grant_id}/credential-status`.
   For `state: "ready"` it retries delivery. If still missing and
   `allow_refresh: true`, it POSTs `{"credential_version": N}` to
   `/auth/v1/connection-grants/{grant_id}/refresh`, using the status response's
   `version`, then fetches again after HTTP 200. A `refreshing` state yields
   a retryable error. An API-key connector stops on 404 without refreshing.

Refreshing a destination credential does **not** extend the exchanged token.
The handle defaults to five minutes when `expires_at` is omitted and is capped
by the exchanged token's lifetime. Inline execution omits the exchanged token
from storage; queued work stores it for dispatch, not the original user token.
Protect the execution store accordingly. For jobs that must outlive this
authority, use a separately authorized service binding.

## Local checks

These Go tests exercise the exchange, recovery and proxy routing with test
doubles. They do not provision a grant or verify an external API.

```sh
go test -count=1 ./internal/connectors -run '^Test(Goauthy|InvokeHandlerRoutesCredentialRefThroughHostProxy)'
```

The [fixed API-key adapter](api-key-delivery.md) is a different, internal
integration. Its Bearer delivery example is not the server's DPoP protocol.
