# API-key delivery for a fixed GET request

**Using the standard server?** Follow [Run a connector with an external
credential](credential-provider-execution.md) for API-key connectors. The server
uses a grant reference and a DPoP-bound token. It does not load the binding
below or expose this adapter as an HTTP handler.

This page describes a narrower option for developers working inside the
Conductor Go module. The [delivery adapter](../internal/connectors/delivery.go)
retrieves a key for one approved request. It uses the catalog entry `gowid` and
sends only `GET https://openapi.gowid.com/v2/expense-statements` with the raw
key in `Authorization`. Neither the destination nor the header is configurable
for another API.

## Prepare a trusted binding

Obtain the grant and reviewed values from your credential provider. The example
shows the shape of a Go `DeliveryBinding`, not a consent request. Keep any query
parameters in the reviewed URL, outside execution input.

```json
{
  "grant_id": "approved-grant",
  "provider_id": "registered-provider-id",
  "connection_generation": "opaque-generation",
  "credential_version": 1,
  "connector_digest": "reviewed-digest",
  "header": "Authorization",
  "prefix": "",
  "url": "https://openapi.gowid.com/v2/expense-statements",
  "consent_expires_at_unix_ms": 1900000000000
}
```

Use the registered provider ID, not a name inferred from the catalog.
`connection_generation` is an opaque string. `credential_version` is a positive
signed 64-bit integer; preserve it without floating-point conversion.
`prefix` must be present and empty. A binding for a Bearer-prefixed key does
not match. The consent expiry must be in the future.

## What happens on each call

Construct `connectors.NewAPIKeyDelivery(issuer, binding, tokenSource,
authorityClient, providerClient)` and call `Invoke(ctx)`. Use an HTTPS origin
without a tenant path as the issuer. The two HTTP clients contact the credential
provider and the destination respectively.

1. The token source, `func(context.Context) (string, error)`, supplies the
   consumer's current user access token for credential use, without the
   `Bearer ` prefix. Your application obtains and renews this token.
2. The adapter sends a bodyless
   `POST /auth/v1/connection-grants/{escaped-grant-id}/credential` with
   `Authorization: Bearer <user-access-token>`. This path and response are
   a custom contract, not an OAuth endpoint. The provider must check the
   consumer, user and current consent.
3. Return HTTP 200 JSON containing all binding fields **except** `url`, plus
   `"kind": "api_key"` and a nonempty `api_key`. All eight shared fields must
   match exactly. Missing or null required fields and duplicate names fail;
   additional fields are ignored. Key rotation requires a new reviewed binding.
4. Only after validation does the adapter send the fixed GET. It expects HTTP
   200 JSON. The delivery and destination response limits are 64 KiB and 1 MiB
   respectively. The adapter rejects literal key or token echoes, not every
   possible encoding of a secret. Do not log credentials in custom transports.

There is no cached-key fallback or redirect following. Revoking consent can
block the next retrieval, but cannot undo a request already sent.

## Test without a live destination

From the repository root, run the self-contained TLS tests:

```sh
CONDUCTOR_DELIVERY_LIVE=0 go test -count=1 ./internal/connectors -run '^TestAPIKeyDelivery'
```

The optional [fixture bridge](../internal/connectors/delivery_live_test.go)
requires a separately provisioned, disposable HTTPS credential provider. It
does not create consent or contact the real destination. Have a test harness
supply these variables privately to the test process:

- `CONDUCTOR_DELIVERY_LIVE=1`, `CONDUCTOR_DELIVERY_ISSUER` (HTTPS origin) and
  `CONDUCTOR_DELIVERY_CA_FILE` (PEM CA file).
- `CONDUCTOR_DELIVERY_BINDING` (binding JSON), `CONDUCTOR_DELIVERY_HUMAN_TOKEN`
  (disposable user token) and `CONDUCTOR_DELIVERY_EXPECTED_API_KEY` (test key).

```sh
go test -count=1 -v ./internal/connectors -run '^TestAPIKeyDeliveryCredentialProviderFixture$'
```

The normal run checks two GETs against a local TLS server. With
`CONDUCTOR_DELIVERY_EXPECT_DENIED=1`, it expects an error, empty output and
zero GETs. That alone does not distinguish revocation from a network failure.
Without opt-in the bridge skips. These variables are for tests only.
