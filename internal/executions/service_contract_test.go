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
)

func TestServiceContractHistoricalPins(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	registry := SignedServiceBindings{Issuer: "operator", Audience: "cluster", KeyID: "test", PublicKey: pub, Path: filepath.Join(t.TempDir(), "bindings.jws"),
		Observe: func(context.Context, int64, string) error { return nil }}
	var generation int64
	publish := func(t *testing.T, want error, entries ...ServiceBinding) {
		t.Helper()
		generation++
		now := time.Now().UTC()
		snap := ServiceSnapshot{Issuer: registry.Issuer, Audience: registry.Audience, Generation: generation, IssuedAt: now, ExpiresAt: now.Add(time.Hour), Bindings: entries}
		raw, err := json.Marshal(snap)
		if err != nil {
			t.Fatal(err)
		}
		enc := base64.RawURLEncoding.EncodeToString
		input := enc([]byte(`{"alg":"EdDSA","kid":"test"}`)) + "." + enc(raw)
		if err := os.WriteFile(registry.Path, []byte(input+"."+enc(ed25519.Sign(key, []byte(input)))), 0600); err != nil {
			t.Fatal(err)
		}
		if got := registry.Ready(t.Context()); got != want {
			t.Fatalf("generation %d: got %v, want %v", generation, got, want)
		}
	}

	b := signedTestBinding()
	other := b
	other.OrganizationID = "other"
	other.GrantClientID = "other-a"
	other.GrantSubject = "other-sub-a"
	other.Connection.Delivery.GrantID = "other-consent"
	// Only B is shared. Test both within one publication and after removal.
	publish(t, ErrServiceUnavailable, b, other)
	publish(t, nil, b)
	publish(t, nil, []ServiceBinding{}...)
	publish(t, ErrServiceUnavailable, other)
	other.Connection.Consumer.ClientID = "other-b"
	other.Connection.Consumer.Subject = "other-sub-b"
	other.Connection.Delivery.ConsumerClientID = other.Connection.Consumer.ClientID
	publish(t, nil, other)

	next := b
	next.Revision++
	next.Connection.Revision++
	next.Connection.Delivery.ConnectionGeneration = "gen2"
	for name, change := range map[string]func(*ServiceBinding){
		"A subject": func(x *ServiceBinding) { x.GrantSubject = x.GrantClientID },
		"B subject": func(x *ServiceBinding) { x.Connection.Consumer.Subject = x.Connection.Consumer.ClientID },
		"B moved to another account": func(x *ServiceBinding) {
			x.ServiceAccount = "another"
			x.GrantClientID = "new-a"
			x.GrantSubject = "new-sub-a"
		},
		"B reused as A": func(x *ServiceBinding) {
			x.GrantClientID = x.Connection.Consumer.ClientID
			x.GrantSubject = x.Connection.Consumer.Subject
			x.Connection.Consumer.ClientID = "new-b"
			x.Connection.Delivery.ConsumerClientID = "new-b"
			x.Connection.Consumer.Subject = "new-sub-b"
		},
		"generation changed without revision": func(x *ServiceBinding) { x.Connection.Revision = b.Connection.Revision },
	} {
		t.Run(name, func(t *testing.T) {
			x := next
			change(&x)
			if !x.valid() {
				t.Fatal("invalid fixture before pin checks")
			}
			publish(t, ErrServiceUnavailable, x)
		})
	}
	publish(t, nil, next)
	stale := next
	stale.Revision++
	stale.Connection = b.Connection
	publish(t, ErrServiceUnavailable, stale)
	publish(t, nil, next)
}
