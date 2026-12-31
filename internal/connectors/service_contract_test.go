package connectors

import (
	"net/http"
	"testing"
	"time"
)

func TestServiceContractConsumerSubject(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		registeredID, issuedID bool
	}{
		{"MAP_SUB true", true, true}, {"MAP_SUB false", false, false},
		{"unexpected client ID", false, true}, {"unexpected account subject", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newServiceFixture(t)
			c := &f.caller.Connection.Consumer
			if tc.registeredID {
				c.Subject = c.ClientID
			}
			if tc.issuedID {
				f.claims["sub"] = c.ClientID
			}
			if tc.registeredID != tc.issuedID {
				f.expect(t, ErrServiceDelivery, "T")
				return
			}
			if _, err := f.caller.Call(t.Context(), []byte(serviceInput)); err != nil || f.trace != "TDIPC" {
				t.Fatalf("consumer rejected, trace %s", f.trace)
			}
		})
	}
}

func TestServiceContractDeliveryBoundary(t *testing.T) {
	for _, kind := range []string{"api_key", "credential-status", "refresh"} {
		t.Run(kind, func(t *testing.T) {
			f := newServiceFixture(t)
			f.caller.Connection.Kind = kind
			f.expect(t, ErrServiceUnsupported, "")
		})
	}
	for name, change := range map[string]func(*ServiceConnection){
		"Grant target":   func(c *ServiceConnection) { c.Consumer.Audience = "grant" },
		"Grant scope":    func(c *ServiceConnection) { c.Consumer.Scope = "goauthy.read" },
		"other consumer": func(c *ServiceConnection) { c.Consumer.ClientID = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			f := newServiceFixture(t)
			change(&f.caller.Connection)
			f.expect(t, ErrServiceDenied, "")
		})
	}

	// Synthetic denials, not a mapping of GoAuthy policy to HTTP status.
	// The fixture rejects any extra endpoint, including status and manual refresh.
	for _, tc := range []struct {
		name              string
		status            int
		priorUse, expired bool
	}{
		{"allow_workload absent", http.StatusForbidden, false, false},
		{"consumer disabled", http.StatusUnauthorized, true, false},
		{"consent revoked", http.StatusGone, true, false},
		{"refresh not allowed", http.StatusForbidden, true, true},
		{"expired credential after prior use", http.StatusOK, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newServiceFixture(t)
			if tc.priorUse {
				if _, err := f.caller.Call(t.Context(), []byte(serviceInput)); err != nil || f.trace != "TDIPC" {
					t.Fatal("initial delivery failed")
				}
				f.trace = ""
			}
			if tc.expired {
				f.envelope["token_expires_at_unix_ms"] = time.Now().Add(-time.Minute).UnixMilli()
			}
			f.deliveryStatus = tc.status
			f.expect(t, ErrServiceDelivery, "TD")
		})
	}
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run("provider "+http.StatusText(status), func(t *testing.T) {
			f := newServiceFixture(t)
			f.status = status
			f.expect(t, ErrServiceProvider, "TDIP")
		})
	}
}
