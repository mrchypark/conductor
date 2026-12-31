package executions

import (
	"net/http"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/connectors"
)

// Inject failures at the HTTP boundary, retaining the fixture's signed B
// tokens, real credential checks, Starlark execution and persistent queue.
type revocationTransport struct {
	*scheduledFixture
	tokens         int
	failPath       string
	failAt, status int
	afterFirstRead func()
}

func (r *revocationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.scheduledFixture.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	var n int
	switch req.URL.Path {
	case "/oidc/token":
		r.tokens++
		n = r.tokens
	case "/auth/v1/connection-grants/g/credential":
		n = r.deliveries
	case "/data":
		n = r.sends
		if n == 1 && r.afterFirstRead != nil {
			r.afterFirstRead()
		}
	}
	if req.URL.Path == r.failPath && n == r.failAt {
		resp.StatusCode = r.status
		resp.Body.Close()
		resp.Body = http.NoBody
	}
	return resp, nil
}

func newRevocationTransport(t *testing.T) *revocationTransport {
	t.Helper()
	f := newScheduledFixture(t, scheduledReads, false)
	r := &revocationTransport{scheduledFixture: f}
	caller := f.Caller
	f.Caller = func(b ServiceBinding) (*connectors.ServiceCaller, error) {
		c, err := caller(b)
		if err == nil {
			c.Authority = &http.Client{Transport: r}
			c.Provider = c.Authority
		}
		return c, err
	}
	return r
}

func (r *revocationTransport) check(t *testing.T, attempt int, decision string, tokens, deliveries, sends int) {
	t.Helper()
	r.counts(t, attempt, deliveries, sends)
	if r.tokens != tokens {
		t.Fatalf("B token requests: got %d, want %d", r.tokens, tokens)
	}
	events, err := r.Queue.Events(t.Context(), "w", "o", "u", r.id)
	scheduledOK(t, err)
	var grants, starts, calls int
	for _, e := range events {
		if e.Attempt != attempt {
			continue
		}
		switch e.Stage {
		case "grant":
			grants++
			if e.Outcome != decision {
				t.Fatalf("attempt %d: Grant outcome %s, want %s", attempt, e.Outcome, decision)
			}
		case "function":
			if e.Outcome == "start" {
				starts++
			}
		case "connector":
			calls++
		}
	}
	wantStarts, wantCalls := 0, 0
	if decision == "allowed" {
		wantStarts, wantCalls = 1, 2
	}
	if grants != 1 || starts != wantStarts || calls != wantCalls {
		t.Fatalf("attempt %d: grants/starts/calls %d/%d/%d, want 1/%d/%d", attempt, grants, starts, calls, wantStarts, wantCalls)
	}
}

func TestScheduledRoleRevocation(t *testing.T) {
	for _, tc := range []struct {
		name         string
		nextDecision error
		retry        bool
		outcome      string
	}{
		{"current attempt completes", ErrServiceDenied, false, ""},
		{"retry denied", ErrServiceDenied, true, "denied"},
		{"Grant unavailable on retry", ErrServiceUnavailable, true, "unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRevocationTransport(t)
			r.afterFirstRead = func() { r.decision = tc.nextDecision }
			if !tc.retry {
				r.attempt(t, 0, "succeeded", "")
				r.check(t, 1, "allowed", 2, 2, 2)
				return
			}
			r.failPath, r.failAt, r.status = "/data", 2, http.StatusServiceUnavailable
			r.attempt(t, 0, "retry_wait", "connector_unavailable")
			r.check(t, 1, "allowed", 2, 2, 2)
			r.attempt(t, 2*time.Second, "failed", "grant_"+tc.outcome)
			// Counts are cumulative: not even a B token request on retry.
			r.check(t, 2, tc.outcome, 2, 2, 2)
		})
	}
}

func TestScheduledSecondReadCredentialFailure(t *testing.T) {
	const credential = "/auth/v1/connection-grants/g/credential"
	// GoAuthy owns refresh. Conductor observes only the delivery refusal.
	for _, tc := range []struct {
		name, path         string
		status, deliveries int
		state, class       string
	}{
		{"consumer disabled", "/oidc/token", 401, 1, "failed", "delivery_denied"},
		{"delivery forbidden", credential, 403, 2, "failed", "delivery_denied"},
		{"token service unavailable", "/oidc/token", 503, 1, "retry_wait", "connector_unavailable"},
		{"delivery unavailable", credential, 503, 2, "retry_wait", "connector_unavailable"},
		{"provider rejected delivery", "/data", 403, 2, "failed", "provider_denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRevocationTransport(t)
			r.failPath, r.failAt, r.status = tc.path, 2, tc.status
			r.attempt(t, 0, tc.state, tc.class)
			sends := 1
			if tc.path == "/data" {
				sends++
			}
			r.check(t, 1, "allowed", 2, tc.deliveries, sends)
		})
	}
}

// Replay the GoAuthy Kiri refresh race at Conductor's HTTP boundary.
func TestScheduledRefreshRevocation(t *testing.T) {
	r := newRevocationTransport(t)
	r.failPath = "/auth/v1/connection-grants/g/credential"
	r.failAt, r.status = 1, http.StatusBadGateway
	r.attempt(t, 0, "retry_wait", "connector_unavailable")
	r.counts(t, 1, 1, 0)
	r.failAt, r.status = 2, http.StatusUnauthorized
	r.attempt(t, 2*time.Second, "failed", "delivery_denied")
	r.counts(t, 2, 2, 0)
	if r.tokens != 2 {
		t.Fatalf("B token requests: got %d, want 2", r.tokens)
	}
}
