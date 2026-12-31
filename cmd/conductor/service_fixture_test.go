package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	strict "github.com/go-json-experiment/json"
	"github.com/golang-jwt/jwt/v5"
	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/storage"
)

const scheduledBatchPath = "/api/v2/providers/conductor/authz/batch-check"

func fixtureWrite(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func fixtureCert(s *httptest.Server) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
}

func liveScheduledFixture(t *testing.T, dir, mode string) (scheduledConfig, *scheduledProbe) {
	t.Helper()
	return scheduledFixture(t, dir, "conductor.function.execute", mode)
}

func scheduledFixture(t *testing.T, dir, action, mode string) (scheduledConfig, *scheduledProbe) {
	t.Helper()
	path := func(name string) string { return filepath.Join(dir, name) }
	read := func(name string) string {
		t.Helper()
		v, err := scheduledSecret(path(name))
		if err != nil {
			t.Fatalf("missing or invalid fixture file %s", name)
		}
		return v
	}
	number := func(name string) int64 {
		n, err := strconv.ParseInt(read(name), 10, 64)
		if err != nil {
			t.Fatalf("invalid integer in %s", name)
		}
		return n
	}
	work := t.TempDir()
	base, ok := strings.CutSuffix(read("grant/url"), scheduledBatchPath)
	if !ok {
		t.Fatal("expected full conductor batch-check URL")
	}
	var roots []byte
	for _, file := range []string{"auth/ca.crt", "grant/ca.crt"} {
		raw, err := os.ReadFile(path(file))
		if err != nil {
			t.Fatal(err)
		}
		roots = append(append(roots, raw...), '\n')
	}
	expected := []byte("Bearer " + read("auth/provider_token"))
	var revoke func(context.Context) bool
	if mode == "role_revoke" {
		revoke = scheduledRevoker(t, dir)
	}
	probe := &scheduledProbe{mode: mode}
	provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := probe.calls.Add(1)
		if r.Method != "GET" || r.RequestURI != "/report" || len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), expected) != 1 || r.Header.Get("X-Grant-App-Auth-Key") != "" || r.Header.Get("X-Organization-ID") != "" {
			t.Error("invalid provider request or unexpected credential")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if mode == "provider_denied" {
			probe.record("provider_403")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if revoke != nil {
			switch n {
			case 1:
				if !revoke(r.Context()) {
					t.Error("role revocation not acknowledged with 204")
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				probe.record("revoke_204")
			case 2:
				probe.record("provider_503")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			default:
				t.Error("unexpected provider call after revocation")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		if mode != "normal" {
			probe.record("provider_200")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(provider.Close)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	a, b := read("auth/a_id"), read("auth/b_id")
	cfg := scheduledConfig{
		Deployment: "e37b", SnapshotIssuer: "fixture", SnapshotKeyID: "fixture-1", SnapshotKey: base64.RawURLEncoding.EncodeToString(pub),
		Issuer: strings.TrimRight(read("auth/issuer"), "/"), JWKS: path("auth/jwks.json"),
		AuthorityCA: fixtureWrite(t, work, "authorities.pem", roots), ProviderCA: fixtureWrite(t, work, "provider.pem", fixtureCert(provider)),
		GrantURL: base, GrantAction: action, GrantProvider: "conductor", GrantAudience: read("auth/a_aud"), PEPFile: path("grant/pep_key"),
		GrantClients: map[string]string{a: path("auth/a_secret")}, Consumers: map[string]string{b: path("auth/b_secret")},
	}
	rawScopes := read("auth/scopes")
	var scopes []string
	if strings.HasPrefix(rawScopes, "[") {
		if json.Unmarshal([]byte(rawScopes), &scopes) != nil {
			t.Fatal("invalid auth/scopes")
		}
	} else {
		scopes = strings.Fields(strings.ReplaceAll(rawScopes, ",", " "))
	}
	consumer := connectors.ServiceOAuth{Issuer: cfg.Issuer, ClientID: b, Subject: read("auth/b_sub"), Audience: read("auth/b_aud"), Scope: read("auth/b_scope")}
	delivery := connectors.OAuthDeliveryBinding{
		GrantID: read("auth/grant_id"), ProviderID: read("auth/provider_id"), AccountID: read("auth/account_id"),
		ConnectionGeneration: read("auth/connection_generation"), Resource: consumer.Audience, ConsumerClientID: b,
		OwnerSubject: read("auth/owner_subject"), Endpoint: provider.URL + "/report", Scopes: scopes,
		CredentialVersion: number("auth/credential_version"), ConsentExpiresAtUnixMS: number("auth/consent_expires_at_unix_ms"),
	}
	conn := connectors.ServiceConnection{Ref: "report", Revision: 1, Kind: "oauth2", Consumer: consumer, Delivery: delivery}
	rules := []connectors.ServiceRule{{Operation: "read", ConnectionRef: conn.Ref, ProviderID: delivery.ProviderID, AccountID: delivery.AccountID, Method: "GET", Endpoint: delivery.Endpoint, ResponseFields: []string{"ok"}}}
	now := time.Now().UTC()
	snap := executions.ServiceSnapshot{Issuer: cfg.SnapshotIssuer, Audience: cfg.Deployment, Generation: 1, IssuedAt: now, ExpiresAt: now.Add(time.Hour)}
	subject, org, scope := read("auth/a_sub"), read("grant/org"), read("auth/a_scope")
	for _, name := range []string{"connector.invoke", "daily-report", "denied-report"} {
		binding := executions.ServiceBinding{
			GrantIssuer: cfg.Issuer, GrantClientID: a, GrantSubject: subject, GrantScope: scope, GrantAudience: cfg.GrantAudience,
			OrganizationID: org, Workspace: "ws", Submitter: "scheduler", ServiceAccount: subject, ScheduleID: name, Ref: name, Revision: 1,
			ExpiresAt: snap.ExpiresAt, MaxAgeSeconds: 3600, Handler: name, HandlerVersion: "2", Operation: "read", Input: json.RawMessage(`{"operation":"read"}`),
			FunctionRules: rules, Rules: rules, Connection: conn,
		}
		if name != "connector.invoke" {
			binding.HandlerVersion = "3"
			binding.Source = `def run(input):
    first = connector.call(input)
    second = connector.call(input)
    return {"first": first, "second": second}
`
		}
		binding.ResourceID = name + "@" + binding.HandlerVersion
		binding.FunctionHash = binding.ContentHash()
		snap.Bindings = append(snap.Bindings, binding)
	}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.EdDSA, Key: key}, new(jose.SignerOptions).WithHeader("kid", cfg.SnapshotKeyID))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := signer.Sign(payload)
	if err != nil {
		t.Fatal(err)
	}
	compact, err := signed.CompactSerialize()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Snapshot = fixtureWrite(t, work, "snapshot.jws", []byte(compact))
	probe.a, probe.b = a, b
	probe.token = cfg.Issuer + "/oidc/token"
	probe.batch = cfg.GrantURL + scheduledBatchPath
	probe.delivery = cfg.Issuer + "/auth/v1/connection-grants/" + url.PathEscape(delivery.GrantID) + "/credential"
	return cfg, probe
}

func scheduledRevoker(t *testing.T, dir string) func(context.Context) bool {
	t.Helper()
	path := func(name string) string { return filepath.Join(dir, "revoke", name) }
	endpoint, err := scheduledSecret(path("url"))
	u, parseErr := url.Parse(endpoint)
	if err != nil || parseErr != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		t.Fatal("invalid revoke URL")
	}
	key, err := scheduledSecret(path("key"))
	if err != nil {
		t.Fatal("invalid revoke credential")
	}
	// scheduledClient uses only this CA, no proxy and no redirects.
	client, err := scheduledClient(path("ca.crt"))
	if err != nil {
		t.Fatal("invalid revoke trust root")
	}
	client.Timeout = 35 * time.Second
	t.Cleanup(client.CloseIdleConnections)
	return func(ctx context.Context) bool {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
		if err != nil {
			return false
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusNoContent
	}
}

func mockScheduledFixture(t *testing.T, dir, fault string) (scheduledConfig, *scheduledProbe) {
	t.Helper()
	for _, name := range []string{"auth", "grant"} {
		if err := os.Mkdir(filepath.Join(dir, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	authMux, grantMux := http.NewServeMux(), http.NewServeMux()
	var revoked atomic.Bool
	if fault == "role_revoke" {
		if err := os.Mkdir(filepath.Join(dir, "revoke"), 0700); err != nil {
			t.Fatal(err)
		}
		key := rand.Text()
		signal := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "POST" || r.RequestURI != "/revoke" || r.ContentLength != 0 || r.Header.Get("Authorization") != "Bearer "+key || revoked.Swap(true) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}))
		t.Cleanup(signal.Close)
		fixtureWrite(t, dir, "revoke/url", []byte(signal.URL+"/revoke"))
		fixtureWrite(t, dir, "revoke/key", []byte(key))
		fixtureWrite(t, dir, "revoke/ca.crt", fixtureCert(signal))
	}
	auth := httptest.NewTLSServer(authMux)
	t.Cleanup(auth.Close)
	grant := httptest.NewTLSServer(grantMux)
	t.Cleanup(grant.Close)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: pub, KeyID: "mock", Algorithm: "EdDSA", Use: "sig"}}})
	if err != nil {
		t.Fatal(err)
	}
	fixtureWrite(t, dir, "auth/jwks.json", keys)
	fixtureWrite(t, dir, "auth/ca.crt", fixtureCert(auth))
	fixtureWrite(t, dir, "grant/ca.crt", fixtureCert(grant))
	expiry := time.Now().Add(time.Hour).UnixMilli()
	files := map[string]string{
		"grant/url": grant.URL + scheduledBatchPath, "grant/org": "org", "grant/pep_key": rand.Text(),
		"auth/issuer": auth.URL, "auth/grant_id": "report-grant", "auth/provider_token": rand.Text(),
		"auth/provider_id": "reports", "auth/account_id": "account", "auth/connection_generation": "generation-1",
		"auth/owner_subject": "owner", "auth/scopes": "read", "auth/credential_version": "1", "auth/consent_expires_at_unix_ms": strconv.FormatInt(expiry, 10),
		"auth/a_id": "client-a", "auth/a_secret": rand.Text(), "auth/a_sub": "service-a", "auth/a_aud": grant.URL, "auth/a_scope": "function.execute",
		"auth/b_id": "client-b", "auth/b_secret": rand.Text(), "auth/b_sub": "consumer-b", "auth/b_aud": auth.URL, "auth/b_scope": "goauthy.connections.use",
	}
	for name, value := range files {
		fixtureWrite(t, dir, name, []byte(value))
	}
	tokens := map[string]string{}
	for _, role := range []string{"a", "b"} {
		prefix := "auth/" + role + "_"
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
			"iss": auth.URL, "sub": files[prefix+"sub"], "azp": files[prefix+"id"], "aud": []string{files[prefix+"aud"]},
			"scope": files[prefix+"scope"], "exp": expiry / 1000, "grant_type": "client_credentials",
		})
		token.Header["kid"] = "mock"
		tokens[role], err = token.SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
	}
	authMux.HandleFunc("POST /oidc/token", func(w http.ResponseWriter, r *http.Request) {
		id, secret, ok := r.BasicAuth()
		if ok && r.ParseForm() == nil && len(r.Form) == 3 && r.Form.Get("grant_type") == "client_credentials" && r.Header.Get("X-Grant-App-Auth-Key") == "" {
			for role, access := range tokens {
				prefix := "auth/" + role + "_"
				if id == files[prefix+"id"] && secret == files[prefix+"secret"] && r.Form.Get("scope") == files[prefix+"scope"] && r.Form.Get("resource") == files[prefix+"aud"] {
					if role == "b" && fault == "consumer_disabled" {
						w.WriteHeader(http.StatusUnauthorized)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					json.NewEncoder(w).Encode(map[string]string{"access_token": access, "token_type": "Bearer"})
					return
				}
			}
		}
		t.Error("invalid mock token request")
		w.WriteHeader(http.StatusUnauthorized)
	})
	authMux.HandleFunc("POST /auth/v1/connection-grants/report-grant/credential", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+tokens["b"] || r.Header.Get("X-Grant-App-Auth-Key") != "" || r.Header.Get("X-Organization-ID") != "" || r.ContentLength != 0 {
			t.Error("invalid mock credential request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch fault {
		case "delivery_denied":
			w.WriteHeader(http.StatusForbidden)
			return
		case "delivery_unauthorized":
			w.WriteHeader(http.StatusUnauthorized)
			return
		case "connector_unavailable":
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"kind": "oauth2", "access_token": files["auth/provider_token"], "token_type": "Bearer", "grant_id": files["auth/grant_id"],
			"provider_id": files["auth/provider_id"], "account_id": files["auth/account_id"], "connection_generation": files["auth/connection_generation"],
			"credential_version": 1, "scopes": []string{"read"}, "token_expires_at_unix_ms": expiry - 1, "consent_expires_at_unix_ms": expiry,
		})
	})
	grantMux.HandleFunc("POST "+scheduledBatchPath, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Checks []struct {
				Action   string
				Resource struct{ Provider, Type, ID string }
			}
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if r.Header.Get("Authorization") != "Bearer "+tokens["a"] || r.Header.Get("X-Grant-App-Auth-Key") != files["grant/pep_key"] || r.Header.Get("X-Organization-ID") != files["grant/org"] || dec.Decode(&body) != nil || len(body.Checks) != 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		check := body.Checks[0]
		resource := check.Resource
		if check.Action != "function.execute" || resource.Provider != "conductor" || resource.Type != "function" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if fault == "grant_unavailable" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		allowed := !revoked.Load() && fault != "grant_denied" && (resource.ID == "connector.invoke@2" || resource.ID == "daily-report@3")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"results": []map[string]bool{{"allowed": allowed}}})
	})
	cfg, probe := scheduledFixture(t, dir, "function.execute", fault)
	// Close only the selected loopback listener. Live tests never change
	// authority endpoints or synthesize transport errors.
	switch fault {
	case "issuer_disconnected":
		auth.Close()
	case "grant_disconnected":
		grant.Close()
	}
	return cfg, probe
}

// Observe the actual authority exchanges, not just the worker's error class:
// token failures, malformed replies and timeouts can produce the same class.
// Keep only stage and status; never retain credentials, URLs or request bodies.
type scheduledProbe struct {
	calls                  atomic.Int32
	next                   http.RoundTripper
	mode                   string
	a, b                   string
	token, batch, delivery string
	mu                     sync.Mutex
	steps                  []string
}

func (p *scheduledProbe) tokenStep(r *http.Request, code int) string {
	id, _, ok := r.BasicAuth()
	switch {
	case ok && id == p.a && code == 200:
		return "A"
	case ok && id == p.b && code == 200:
		return "B"
	case ok && id == p.b && (code == 400 || code == 401 || code == 403):
		return "B_denied"
	}
	return "unexpected"
}

func (p *scheduledProbe) RoundTrip(r *http.Request) (*http.Response, error) {
	// A dropped SYN can exhaust the client timeout before Dial returns.
	// Never count a response timeout, TLS failure or cancellation as a dial failure.
	var dialing, connected atomic.Bool
	if p.mode == "issuer_disconnected" || p.mode == "grant_disconnected" {
		trace := &httptrace.ClientTrace{
			ConnectStart: func(_, _ string) { dialing.Store(true) },
			ConnectDone: func(_, _ string, err error) {
				if err == nil {
					connected.Store(true)
				}
			},
		}
		r = r.WithContext(httptrace.WithClientTrace(r.Context(), trace))
	}
	resp, err := p.next.RoundTrip(r)
	step := "unexpected"
	if err != nil && resp == nil && r.Method == http.MethodPost && !connected.Load() && !errors.Is(err, context.Canceled) {
		var op *net.OpError
		if (errors.As(err, &op) && op.Op == "dial") || (dialing.Load() && errors.Is(err, context.DeadlineExceeded)) {
			switch r.URL.String() {
			case p.token:
				if id, _, ok := r.BasicAuth(); ok && id == p.a {
					step = "A_disconnected"
				}
			case p.batch:
				step = "batch_disconnected"
			}
		}
	}
	if err == nil && r.Method == http.MethodPost {
		code := resp.StatusCode
		switch r.URL.String() {
		case p.token:
			step = p.tokenStep(r, code)
		case p.batch:
			if code >= 500 && code < 600 {
				step = "grant_5xx"
			} else if code == 200 {
				raw, readErr := io.ReadAll(io.LimitReader(resp.Body, (64<<10)+1))
				resp.Body.Close()
				if readErr != nil {
					p.record("unexpected")
					return nil, readErr
				}
				resp.Body = io.NopCloser(bytes.NewReader(raw))
				var result struct {
					Error   json.RawMessage `json:"error"`
					Results []struct {
						Allowed *bool           `json:"allowed"`
						Error   json.RawMessage `json:"error"`
					} `json:"results"`
				}
				if strict.Unmarshal(raw, &result) == nil && result.Error == nil && len(result.Results) == 1 && result.Results[0].Error == nil && result.Results[0].Allowed != nil {
					step = "grant_" + strconv.FormatBool(*result.Results[0].Allowed)
				}
			}
		case p.delivery:
			switch {
			case code == 200:
				step = "delivery_ok"
			case code == http.StatusUnauthorized:
				step = "delivery_401"
			case code == 403 || code == 404 || code == 410:
				step = "delivery_denied"
			case code >= 500 && code < 600:
				step = "delivery_5xx"
			}
		}
	}
	p.record(step)
	return resp, err
}

func (p *scheduledProbe) record(step string) {
	p.mu.Lock()
	p.steps = append(p.steps, step)
	p.mu.Unlock()
}

func (p *scheduledProbe) take() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	steps := strings.Join(p.steps, " ")
	p.steps = nil
	return steps
}

// Only negative scenarios need a transport observer. Use the runtime's own
// queue, signed bindings, worker, mTLS handler and server loop; default runs
// still exercise scheduledContext including config decoding.
func (p *scheduledProbe) serve(ctx context.Context, addr, general, path string, c scheduledConfig, raw []byte) error {
	files, err := c.staticInputs(path, raw)
	if err != nil {
		return err
	}
	roots, err := scheduledCA(c.ClientCA)
	if err != nil {
		return err
	}
	key, err := base64.RawURLEncoding.DecodeString(c.SnapshotKey)
	if err != nil {
		return err
	}
	q, err := storage.OpenService(ctx, c.Database, general, c.Deployment)
	if err != nil {
		return err
	}
	defer q.Close()
	signed := &executions.SignedServiceBindings{Path: c.Snapshot, Issuer: c.SnapshotIssuer, Audience: c.Deployment, KeyID: c.SnapshotKeyID, PublicKey: key, Observe: q.AcceptSnapshot, PersistPins: q.AcceptPins}
	b := &runtimeBindings{ServiceBindings: signed, config: c, files: files}
	if err := b.Ready(ctx); err != nil {
		return err
	}
	worker, err := c.worker(q, b)
	if err != nil {
		return err
	}
	// Grant and the B caller share this client. Delegate unchanged to its
	// pinned TLS transport, including the existing no-proxy policy.
	auth := worker.Authorizer.(*executions.ServiceGrant).HTTP
	p.next = auth.Transport
	auth.Transport = p
	if p.mode == "role_revoke" {
		caller := worker.Caller
		worker.Caller = func(binding executions.ServiceBinding) (*connectors.ServiceCaller, error) {
			c, err := caller(binding)
			if err != nil {
				return nil, err
			}
			provider := *c.Provider
			provider.Timeout = 40 * time.Second
			c.Provider = &provider
			return c, nil
		}
	}
	if err := scheduledMode(ctx, q, c.ModeFile); err != nil {
		return err
	}
	srv := &http.Server{Addr: addr, Handler: serviceHTTP(q, b, c.Submitters), TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}}
	return serveScheduled(ctx, srv, c, worker)
}

func TestScheduledRevokerRequiresDirect204(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "revoke"), 0700); err != nil {
		t.Fatal(err)
	}
	var redirected atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/target", http.StatusTemporaryRedirect)
		case "/target":
			redirected.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(server.Close)
	fixtureWrite(t, dir, "revoke/key", []byte(rand.Text()))
	fixtureWrite(t, dir, "revoke/ca.crt", fixtureCert(server))
	for _, path := range []string{"/redirect", "/wrong-status"} {
		fixtureWrite(t, dir, "revoke/url", []byte(server.URL+path))
		if scheduledRevoker(t, dir)(t.Context()) || redirected.Load() {
			t.Fatal("accepted non-204 acknowledgment or followed redirect")
		}
	}
}

func TestScheduledConsumerDisabledStatus(t *testing.T) {
	p := scheduledProbe{a: "a", b: "b"}
	for _, id := range []string{p.a, p.b} {
		r := httptest.NewRequest(http.MethodPost, "https://example.invalid/oidc/token", nil)
		r.SetBasicAuth(id, rand.Text())
		for _, code := range []int{200, 400, 401, 403, 404, 408, 410, 429, 500, 503} {
			want := id == p.b && (code == 400 || code == 401 || code == 403)
			if (p.tokenStep(r, code) == "B_denied") != want {
				t.Errorf("wrong consumer rejection classification for %s HTTP %d", id, code)
			}
		}
	}
}
