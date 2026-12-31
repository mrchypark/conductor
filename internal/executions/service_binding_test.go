package executions

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/connectors"
)

func signedTestBinding() ServiceBinding {
	expiry := time.Now().UTC().Add(time.Hour)
	rule := connectors.ServiceRule{Operation: "fetch", ConnectionRef: "connection", ProviderID: "reports", AccountID: "account", Method: "GET", Endpoint: "https://example.invalid/report", ResponseFields: []string{"count"}}
	b := ServiceBinding{
		OrganizationID: "org", Workspace: "workspace", Submitter: "scheduler", ServiceAccount: "robot", ScheduleID: "daily", Ref: "ref", Revision: 1, ExpiresAt: expiry, MaxAgeSeconds: 120,
		Handler: "report", HandlerVersion: "3", Operation: "run", Input: json.RawMessage(`{"day":1}`), Source: "def main(input): return input", ResourceID: "report@3",
		FunctionRules: []connectors.ServiceRule{rule}, Rules: []connectors.ServiceRule{rule},
		Connection: connectors.ServiceConnection{Ref: rule.ConnectionRef, Revision: 1, Kind: "oauth2",
			Consumer: connectors.ServiceOAuth{Issuer: "https://issuer.invalid", ClientID: "consumer", Audience: "delivery", Subject: "subject-b", Scope: "goauthy.connections.use"},
			Delivery: connectors.OAuthDeliveryBinding{GrantID: "consent", ProviderID: rule.ProviderID, AccountID: rule.AccountID, ConnectionGeneration: "gen1", Resource: "delivery", ConsumerClientID: "consumer", OwnerSubject: "owner", Endpoint: rule.Endpoint, Scopes: []string{"read"}, CredentialVersion: 1, ConsentExpiresAtUnixMS: expiry.UnixMilli()}},
		GrantIssuer: "https://issuer.invalid", GrantClientID: "principal", GrantSubject: "subject-a", GrantAudience: "grant", GrantScope: "goauthy.read",
	}
	b.FunctionHash = b.ContentHash()
	return b
}

func TestSignedServiceBindings(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var high int64
	var hash string
	registry := &SignedServiceBindings{Path: filepath.Join(t.TempDir(), "bindings.jws"), Issuer: "operator", Audience: "cluster", KeyID: "key", PublicKey: pub,
		Observe: func(_ context.Context, g int64, h string) error {
			if g < high || g == high && hash != h {
				return ErrServiceUnavailable
			}
			high, hash = g, h
			return nil
		}}
	b := signedTestBinding()
	expired := signedTestBinding()
	expired.Ref = "expired"
	expired.Handler, expired.ResourceID = "archived", "archived@3"
	expired.Connection.Ref = "archived-connection"
	expired.Connection.Delivery.GrantID = "archived-consent"
	expired.Connection.Delivery.ConsentExpiresAtUnixMS = time.Now().UnixMilli()
	expired.Rules[0].ConnectionRef = expired.Connection.Ref
	expired.FunctionRules[0].ConnectionRef = expired.Connection.Ref
	expired.FunctionHash = expired.ContentHash()
	snap := ServiceSnapshot{Issuer: "operator", Audience: "cluster", Generation: 2, IssuedAt: time.Now().Add(-time.Minute), ExpiresAt: b.ExpiresAt, Bindings: []ServiceBinding{expired, b}}
	const hdr = `{"alg":"EdDSA","kid":"key"}`
	write := func(header string, s ServiceSnapshot) {
		t.Helper()
		raw, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		enc := base64.RawURLEncoding.EncodeToString
		input := enc([]byte(header)) + "." + enc(raw)
		wire := input + "." + enc(ed25519.Sign(priv, []byte(input)))
		if err := os.WriteFile(registry.Path, []byte(wire), 0600); err != nil {
			t.Fatal(err)
		}
	}
	lookup := func() (ServiceBinding, error) { return registry.Lookup(ctx, "org", "workspace", "scheduler", "ref", 1) }
	write(hdr, snap)
	t.Run("consent expiry is local to the binding", func(t *testing.T) {
		if err := registry.Ready(ctx); err != nil {
			t.Fatalf("expired consent disabled snapshot: %v", err)
		}
		if _, err := registry.Lookup(ctx, "org", "workspace", "scheduler", expired.Ref, 1); err != ErrServiceDenied {
			t.Fatalf("expired consent: %v", err)
		}
		if _, err := lookup(); err != nil {
			t.Fatalf("unrelated active binding: %v", err)
		}
	})
	got, err := lookup()
	if err != nil || got.SnapshotGeneration != 2 || got.Digest() != b.Digest() {
		t.Fatalf("initial lookup: %v", err)
	}
	for _, p := range [][3]string{{"other", "workspace", "scheduler"}, {"org", "other", "scheduler"}, {"org", "workspace", "other"}} {
		if _, err := registry.Lookup(ctx, p[0], p[1], p[2], "ref", 1); err != ErrServiceDenied {
			t.Fatal("accepted wrong identity")
		}
	}
	if _, err := registry.Lookup(ctx, "org", "workspace", "scheduler", "ref", 2); err != ErrServiceDenied {
		t.Fatal("revision mismatch")
	}
	for _, h := range []string{`{"alg":"EdDSA","kid":"other"}`, `{"alg":"none","kid":"key"}`, `{"alg":"EdDSA","kid":"key","jku":"https://example.invalid"}`, `{"alg":"none","alg":"EdDSA","kid":"key"}`} {
		write(h, snap)
		if registry.Ready(ctx) == nil {
			t.Fatal("accepted invalid header")
		}
	}
	for name, change := range map[string]func(*ServiceSnapshot){
		"rollback":     func(s *ServiceSnapshot) { s.Generation = 1 },
		"equivocation": func(s *ServiceSnapshot) { s.Generation = 2; s.Bindings = []ServiceBinding{} },
		"expired":      func(s *ServiceSnapshot) { s.ExpiresAt = time.Now().Add(-time.Second) },
		"duplicate":    func(s *ServiceSnapshot) { s.Bindings = append(s.Bindings, b) },
		"replacement": func(s *ServiceSnapshot) {
			x := &s.Bindings[0]
			x.Revision++
			x.Source += " # changed"
			x.FunctionHash = x.ContentHash()
		},
		"wider": func(s *ServiceSnapshot) {
			x := &s.Bindings[0]
			x.Revision++
			x.Rules = append([]connectors.ServiceRule(nil), x.Rules...)
			x.Rules[0].Method = "DELETE"
		},
		"other org": func(s *ServiceSnapshot) {
			s.Bindings[0].OrganizationID = "other"
			s.Bindings[0].GrantClientID = "other-client"
		},
		"connection reused": func(s *ServiceSnapshot) {
			s.Bindings[0].Revision++
			s.Bindings[0].Connection.Delivery.GrantID = "other"
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := snap
			s.Generation++
			s.Bindings = []ServiceBinding{b}
			change(&s)
			write(hdr, s)
			if registry.Ready(ctx) == nil || high != 2 {
				t.Fatal("invalid publication advanced snapshot")
			}
		})
	}
	write(hdr, snap)
	raw, err := os.ReadFile(registry.Path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)/2] ^= 1
	if os.WriteFile(registry.Path, raw, 0600) != nil || registry.Ready(ctx) == nil {
		t.Fatal("tamper")
	}
	if os.Remove(registry.Path) != nil || registry.Ready(ctx) == nil {
		t.Fatal("missing file")
	}
	snap.Generation++
	snap.Bindings = []ServiceBinding{}
	write(hdr, snap)
	if _, err := lookup(); err != ErrServiceDenied {
		t.Fatal("revocation")
	}
	snap.Generation++
	b.Revision++
	b.Connection.Revision++
	snap.Bindings = []ServiceBinding{b}
	write(hdr, snap)
	if _, err := lookup(); err != ErrServiceDenied {
		t.Fatal("old revision accepted")
	}
	snap.Generation++
	b.Revision++
	b.Connection.Revision--
	snap.Bindings = []ServiceBinding{b}
	write(hdr, snap)
	if registry.Ready(ctx) == nil {
		t.Fatal("connection rollback")
	}
}

func TestInvokeBindingOperation(t *testing.T) {
	b := signedTestBinding()
	b.Handler, b.HandlerVersion, b.ResourceID = "connector.invoke", "2", "connector.invoke@2"
	b.Source, b.Operation = "", "fetch"
	b.FunctionHash = b.ContentHash()
	b.Input = json.RawMessage(`{"operation":"fetch"}`)
	if !b.valid() {
		t.Fatal("matching invoke binding rejected")
	}
	for _, input := range []string{
		`{"operation":"other"}`, `{"operation":"fetch","extra":1}`,
		`{"operation":"other","operation":"fetch"}`, `{"operation":null}`, `{}`,
	} {
		b.Input = json.RawMessage(input)
		if b.valid() {
			t.Errorf("accepted invalid invoke input %s", input)
		}
	}
}
