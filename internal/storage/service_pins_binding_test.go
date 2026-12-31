package storage_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/storage"
)

// A fresh process has no verifier history. A newly signed snapshot alone
// must not redefine a deleted function or its Grant resource.
func TestServicePinsSignedRecreation(t *testing.T) {
	ctx := t.Context()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.jws")
	now := time.Now().UTC()
	expiry := now.Add(time.Hour)
	rule := connectors.ServiceRule{Operation: "read", ConnectionRef: "c", ProviderID: "reports", AccountID: "acct", Method: "GET", Endpoint: "https://example.invalid/report", ResponseFields: []string{"count"}}
	original := executions.ServiceBinding{
		OrganizationID: "org", Workspace: "ws", Submitter: "scheduler", ServiceAccount: "robot", ScheduleID: "daily", Ref: "ref", Revision: 1, ExpiresAt: expiry, MaxAgeSeconds: 120,
		Handler: "report", HandlerVersion: "3", Operation: "run", Input: json.RawMessage(`{}`), Source: "def run(input): return input", ResourceID: "report@3",
		FunctionRules: []connectors.ServiceRule{rule}, Rules: []connectors.ServiceRule{rule},
		Connection: connectors.ServiceConnection{Ref: "c", Revision: 1, Kind: "oauth2",
			Consumer: connectors.ServiceOAuth{Issuer: "https://issuer.invalid", ClientID: "consumer", Audience: "delivery", Subject: "subject-b", Scope: "goauthy.connections.use"},
			Delivery: connectors.OAuthDeliveryBinding{GrantID: "consent", ProviderID: rule.ProviderID, AccountID: rule.AccountID, ConnectionGeneration: "gen1", Resource: "delivery", ConsumerClientID: "consumer", OwnerSubject: "owner", Endpoint: rule.Endpoint, Scopes: []string{"read"}, CredentialVersion: 1, ConsentExpiresAtUnixMS: expiry.UnixMilli()}},
		GrantIssuer: "https://issuer.invalid", GrantClientID: "principal", GrantSubject: "subject-a", GrantAudience: "grant", GrantScope: "goauthy.read",
	}
	publish := func(g int64, entries []executions.ServiceBinding, want error) {
		t.Helper()
		for i := range entries {
			entries[i].FunctionHash = entries[i].ContentHash()
		}
		snap := executions.ServiceSnapshot{Issuer: "operator", Audience: "deployment", Generation: g, IssuedAt: now, ExpiresAt: expiry, Bindings: entries}
		raw, err := json.Marshal(snap)
		if err != nil {
			t.Fatal(err)
		}
		enc := base64.RawURLEncoding.EncodeToString
		input := enc([]byte(`{"alg":"EdDSA","kid":"test"}`)) + "." + enc(raw)
		if err = os.WriteFile(path, []byte(input+"."+enc(ed25519.Sign(key, []byte(input)))), 0600); err != nil {
			t.Fatal(err)
		}
		q, err := storage.OpenService(ctx, filepath.Join(dir, "service"), filepath.Join(dir, "general"), "deployment")
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := q.Close(); err != nil {
				t.Error(err)
			}
		}()
		registry := executions.SignedServiceBindings{Issuer: snap.Issuer, Audience: snap.Audience, Path: path, PublicKey: pub, KeyID: "test", Observe: q.AcceptSnapshot, PersistPins: q.AcceptPins}
		if err := registry.Ready(ctx); !errors.Is(err, want) {
			t.Fatalf("generation %d: got %v, want %v", g, err, want)
		}
	}
	publish(1, []executions.ServiceBinding{original}, nil)
	publish(2, []executions.ServiceBinding{}, nil)
	changed := original
	changed.Revision++
	changed.Source = "def run(input): return 42"
	changed.ResourceID = "different"
	publish(3, []executions.ServiceBinding{changed}, executions.ErrServiceUnavailable)
	changed.HandlerVersion = "4"
	changed.ResourceID = original.ResourceID
	publish(3, []executions.ServiceBinding{changed}, executions.ErrServiceUnavailable)
	changed.ResourceID = "report@4"
	publish(3, []executions.ServiceBinding{changed}, nil)
}
