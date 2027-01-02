# Choosing a connection for a connector

To use an account with the standard Conductor server, obtain a grant for that
account from your credential provider. Send the **grant ID** as
`credential_ref` on a [connector execution](credential-provider-execution.md).
The connector catalog tells you which providers are available, not which accounts
a user may access. There is no default account or profile picker.

For example, if a user has personal and team accounts with the same provider,
have your application show the authorized accounts and select the corresponding
grant before submitting work. Check workspace membership and permission to use
that account for the requested operation. A workspace path, an `actor` value or
a caller-supplied ID does not establish that permission.

## Which reference do I need?

| Purpose | What to supply | Where it works |
| --- | --- | --- |
| Retrieve a connector credential on behalf of a user | `credential_ref` and a user access token for exchange | Standard server with the [credential client](credential-provider-execution.md) configured |
| Check permission to run a function | `subject_ref.delegationId` | Dedicated [delegated-check instance](delegated-check.md); does not supply a connector credential |
| Run a scheduled job as a service account | A preconfigured service binding and revision | Separate [scheduled execution mode](service-execution.md), not a user grant |
| Pin an account in a local profile store | `connection_id` and `credential_revision` | Custom Go integration with a profile resolver, not the standard server |

These references are not interchangeable. In particular, accepting a field in
an execution request does not mean Conductor has looked up a credential.

## Local profiles in a custom build

The [server entry point](../cmd/conductor/main.go) registers `connector.invoke@2`
with a nil local resolver. It does not expose profile creation or OAuth callback
routes. Sending only `connection_id` does not load a saved token. On the local
resolution path, a nonzero revision without a resolver yields `connection_error`.

For developers working inside the Conductor module, the
[local store](../internal/connections/oauth.go) and
[scoped resolver](../internal/connectors/operations.go) provide separate building
blocks. They are not an external SDK or a server configuration switch.

- Select an explicit ID per account. Once saved, the ID is bound to its workspace
  and provider. The resolver must check both before using the credential.
- For OAuth, `Begin` and `Complete` bind the callback to an expiring, single-use
  state and use PKCE. The application still authenticates the user and decides
  who can use the resulting profile.
- Pin the current positive revision when submitting work. The execution API
  rejects negative revisions and positive revisions without an ID. Zero is
  unpinned. Changing the ID or revision on a replay conflicts with the original
  request.
- Load the pinned revision and check it again before sending. Replacement
  advances the revision; revocation blocks reuse. Submit a new request with
  a new request ID for a replacement. A token refresh can update the separate
  token version without changing the account revision. Neither operation can
  recall a request already sent.

To check storage, rotation and callback behavior locally, run from the repository
root. These tests do not register a resolver in the server or call a live account.

```sh
go test -count=1 ./internal/connections -run 'Test(ConnectionProfile|OAuthCallback)'
```
