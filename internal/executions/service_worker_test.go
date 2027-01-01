package executions

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/storage"
)

type scheduledFixture struct {
	ScheduledWorker
	b                         ServiceBinding
	id                        string
	decision                  error
	grants, deliveries, sends int
	afterGrant                func()
	onDelivery                func(context.Context)
	onSend                    func() int
	token                     string
}

func (f *scheduledFixture) Ready(context.Context) error { return nil }
func (f *scheduledFixture) Lookup(_ context.Context, org, w, u, ref string, rev int64) (ServiceBinding, error) {
	if org != "o" || w != "w" || u != "u" || ref != "ref" || rev != 1 {
		return ServiceBinding{}, ErrServiceDenied
	}
	return f.b, nil
}
func (f *scheduledFixture) Authorize(context.Context, ServiceBinding) error {
	f.grants++
	if f.afterGrant != nil {
		f.afterGrant()
	}
	return f.decision
}

// No network transport: exercise the real client-credentials, delivery and
// provider code with an ephemeral signing key and synthetic HTTP responses.
func (f *scheduledFixture) RoundTrip(req *http.Request) (*http.Response, error) {
	d := f.b.Connection.Delivery
	status := 200
	var body any
	switch req.URL.Path {
	case "/oidc/token":
		body = map[string]any{"token_type": "Bearer", "access_token": f.token}
	case "/auth/v1/connection-grants/g/credential":
		f.deliveries++
		if f.onDelivery != nil {
			f.onDelivery(req.Context())
		}
		body = map[string]any{
			"kind": "oauth2", "access_token": "synthetic-provider", "token_type": "Bearer", "grant_id": d.GrantID,
			"provider_id": d.ProviderID, "account_id": d.AccountID, "connection_generation": d.ConnectionGeneration,
			"credential_version": d.CredentialVersion, "scopes": d.Scopes,
			"token_expires_at_unix_ms": d.ConsentExpiresAtUnixMS, "consent_expires_at_unix_ms": d.ConsentExpiresAtUnixMS,
		}
	case "/data":
		f.sends++
		if f.onSend != nil {
			status = f.onSend()
		}
		body = map[string]any{"count": 1}
	default:
		return nil, errors.New("unexpected request")
	}
	raw, err := json.Marshal(body)
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(string(raw)))}, err
}

func scheduledOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newScheduledFixture(t *testing.T, source string, write bool) *scheduledFixture {
	t.Helper()
	ctx := t.Context()
	q, err := storage.OpenService(ctx, t.TempDir(), t.TempDir(), "worker-test")
	scheduledOK(t, err)
	t.Cleanup(func() { scheduledOK(t, q.Close()) })
	now := time.Now()
	until := now.Add(time.Hour)
	scheduledOK(t, q.AcceptSnapshot(ctx, 1, "snapshot"))
	scheduledOK(t, q.SetMode(ctx, 0, "enabled", now))
	oauth := connectors.ServiceOAuth{Issuer: "https://issuer.invalid", ClientID: "consumer", Subject: "workload", Audience: "delivery", Scope: "goauthy.connections.use"}
	delivery := connectors.OAuthDeliveryBinding{
		GrantID: "g", ProviderID: "p", AccountID: "a", ConnectionGeneration: "v1",
		Resource: oauth.Audience, ConsumerClientID: oauth.ClientID, OwnerSubject: "owner",
		Endpoint: "https://provider.invalid/data", Scopes: []string{"read"}, CredentialVersion: 1, ConsentExpiresAtUnixMS: until.UnixMilli(),
	}
	rule := connectors.ServiceRule{Operation: "read", ConnectionRef: "c", ProviderID: "p", AccountID: "a", Method: "GET", Endpoint: delivery.Endpoint, ResponseFields: []string{"count"}}
	b := ServiceBinding{
		SnapshotGeneration: 1, OrganizationID: "o", Workspace: "w", Submitter: "u", ScheduleID: "daily",
		Ref: "ref", Revision: 1, ExpiresAt: until, Handler: "connector.invoke", HandlerVersion: "2", Operation: "read",
		Input: json.RawMessage(`{"operation":"read"}`), Rules: []connectors.ServiceRule{rule},
		Connection: connectors.ServiceConnection{Ref: "c", Revision: 2, Kind: "oauth2", Consumer: oauth, Delivery: delivery},
	}
	if source != "" {
		b.Handler = "example"
		b.Source = source
	}
	if write {
		rule.Operation = "write"
		rule.Method = "POST"
		rule.Body = json.RawMessage("{}")
		b.Rules = append(b.Rules, rule)
	}
	sub := storage.ServiceSubmission{
		WorkspaceID: "w", OrganizationID: "o", Submitter: "u", ScheduleID: "daily",
		ExecutionRequestID: "r", IdempotencyKey: "k", BindingRef: "ref", Fingerprint: "fp",
		BindingRevision: 1, ScheduledAt: now, DeadlineAt: until, MaxAttempts: 2, Write: write,
		Payload: []byte(ServiceBindingFingerprint(b)),
	}
	e, err := q.Submit(ctx, sub, 1, now)
	scheduledOK(t, err)
	f := &scheduledFixture{b: b, id: e.ID}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	scheduledOK(t, err)
	f.token, err = jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{"iss": oauth.Issuer, "aud": oauth.Audience, "azp": oauth.ClientID, "sub": oauth.Subject, "exp": until.Unix()}).SignedString(priv)
	scheduledOK(t, err)
	client := &http.Client{Transport: f}
	f.ScheduledWorker = ScheduledWorker{Queue: q, Bindings: f, Authorizer: f, Caller: func(ServiceBinding) (*connectors.ServiceCaller, error) {
		return &connectors.ServiceCaller{Authority: client, Provider: client, Secret: "synthetic-client", KeyFunc: func(*jwt.Token) (any, error) { return pub, nil }}, nil
	}}
	return f
}

func (f *scheduledFixture) attempt(t *testing.T, delay time.Duration, status, class string) {
	t.Helper()
	ctx := t.Context()
	e, err := f.Queue.ClaimNext(ctx, time.Now().Add(delay), time.Minute)
	scheduledOK(t, err)
	a := scheduledAttempt{worker: &f.ScheduledWorker, execution: e}
	a.run(ctx, 20*time.Millisecond)
	got, err := f.Queue.Get(ctx, "w", "o", "u", e.ID)
	scheduledOK(t, err)
	if got.Status != status || got.ErrorClass != class {
		t.Fatalf("got %s/%s, want %s/%s", got.Status, got.ErrorClass, status, class)
	}
}
func (f *scheduledFixture) counts(t *testing.T, g, d, s int) {
	t.Helper()
	if f.grants != g || f.deliveries != d || f.sends != s {
		t.Fatalf("grants/deliveries/sends: %d/%d/%d, want %d/%d/%d", f.grants, f.deliveries, f.sends, g, d, s)
	}
}

const scheduledReads = `def run(input):
    connector.call(input)
    return connector.call(input)
`
const scheduledWrite = `def run(input):
    connector.call({"operation":"write"})
    return connector.call(input)
`

func TestScheduledCalls(t *testing.T) {
	for _, tc := range []struct {
		name, source string
		n            int
	}{{"invoke", "", 1}, {"starlark", scheduledReads, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newScheduledFixture(t, tc.source, false)
			f.attempt(t, 0, "succeeded", "")
			f.counts(t, 1, tc.n, tc.n)
			events, err := f.Queue.Events(t.Context(), "w", "o", "u", f.id)
			scheduledOK(t, err)
			seq := 0
			for _, v := range events {
				if v.Stage == "connector" {
					seq++
					if v.CallSeq != seq || v.Attempt != 1 || v.Generation != 1 || v.ConnectionRevision != 2 || v.Outcome != "success" {
						t.Fatal("wrong audit correlation")
					}
				}
			}
			if seq != tc.n {
				t.Fatal("missing connector audit")
			}
		})
	}
}

func TestScheduledReauthorize(t *testing.T) {
	f := newScheduledFixture(t, "", false)
	f.decision = ErrServiceUnavailable
	f.attempt(t, 0, "retry_wait", "grant_unavailable")
	f.counts(t, 1, 0, 0)
	f.decision = ErrServiceDenied
	f.attempt(t, 2*time.Second, "failed", "grant_denied")
	f.counts(t, 2, 0, 0)
}

func TestScheduledReadRetry(t *testing.T) {
	f := newScheduledFixture(t, scheduledReads, false)
	f.onSend = func() int {
		if f.sends == 2 {
			return 503
		}
		return 200
	}
	f.attempt(t, 0, "retry_wait", "connector_unavailable")
	f.counts(t, 1, 2, 2)
	f.attempt(t, 2*time.Second, "succeeded", "")
	f.counts(t, 2, 4, 4)
}

func TestScheduledWrites(t *testing.T) {
	for _, lost := range []bool{true, false} {
		f := newScheduledFixture(t, scheduledWrite, true)
		f.onSend = func() int {
			if lost || f.sends == 2 {
				return 503
			}
			return 200
		}
		if lost {
			f.attempt(t, 0, "failed", "outcome_unknown")
			f.counts(t, 1, 1, 1)
		} else {
			f.attempt(t, 0, "failed", "connector_unavailable")
			f.counts(t, 1, 2, 2)
		}
		if _, err := f.Queue.ClaimNext(t.Context(), time.Now().Add(time.Minute), time.Minute); !errors.Is(err, storage.ErrNotFound) {
			t.Fatal("write was not retired")
		}
	}
}

func TestScheduledFingerprint(t *testing.T) {
	for _, phase := range []string{"queued", "grant", "delivery", "between_calls"} {
		t.Run(phase, func(t *testing.T) {
			f := newScheduledFixture(t, scheduledReads, false)
			change := func() { f.b.Source += "\n" }
			switch phase {
			case "queued":
				change()
			case "grant":
				f.afterGrant = change
			case "delivery":
				f.onDelivery = func(context.Context) { change() }
			case "between_calls":
				f.onSend = func() int { change(); return 200 }
			}
			switch phase {
			case "queued":
				f.attempt(t, 0, "failed", "binding_denied")
				f.counts(t, 0, 0, 0)
			case "grant":
				f.attempt(t, 0, "failed", "binding_denied")
				f.counts(t, 1, 0, 0)
			case "delivery":
				f.attempt(t, 0, "failed", "connector_denied")
				f.counts(t, 1, 1, 0)
			case "between_calls":
				f.attempt(t, 0, "failed", "connector_denied")
				f.counts(t, 1, 1, 1)
			}
		})
	}
}

func TestScheduledCancelInFlight(t *testing.T) {
	f := newScheduledFixture(t, "", false)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f.onDelivery = func(req context.Context) {
		scheduledOK(t, f.Queue.Cancel(ctx, "w", "o", "u", f.id, time.Now()))
		<-req.Done()
		cancel()
	}
	if !errors.Is(f.Run(ctx, 20*time.Millisecond), context.Canceled) {
		t.Fatal("worker did not interrupt delivery")
	}
	f.counts(t, 1, 1, 0)
	got, err := f.Queue.Get(t.Context(), "w", "o", "u", f.id)
	scheduledOK(t, err)
	if got.Status != "canceled" {
		t.Fatal("cancellation overwritten")
	}
}

func TestScheduledDrain(t *testing.T) {
	f := newScheduledFixture(t, scheduledReads, false)
	f.onDelivery = func(context.Context) {
		// Draining cancels the delivery, not the independent admin request.
		ctx := t.Context()
		control, err := f.Queue.Control(ctx)
		scheduledOK(t, err)
		scheduledOK(t, f.Queue.SetMode(ctx, control.Generation, "draining", time.Now()))
	}
	f.attempt(t, 0, "canceled", "canceled")
	f.counts(t, 1, 1, 0)
}

func TestScheduledNoGuestLogging(t *testing.T) {
	f := newScheduledFixture(t, `emit = print
def run(input):
    emit(input)
    return connector.call(input)
`, false)
	f.attempt(t, 0, "failed", "function_failed")
	f.counts(t, 1, 0, 0)
}

func TestScheduledAttemptBudget(t *testing.T) {
	f := newScheduledFixture(t, "", false)
	f.decision = context.DeadlineExceeded
	f.attempt(t, 0, "retry_wait", "grant_unavailable")
	f.attempt(t, 2*time.Second, "failed", "grant_unavailable")
	f.counts(t, 2, 0, 0)
}

func TestScheduledInvokeMismatchBeforeGrant(t *testing.T) {
	f := newScheduledFixture(t, "", true)
	ctx := t.Context()
	e, err := f.Queue.ClaimNext(ctx, time.Now(), time.Minute)
	scheduledOK(t, err)
	// Both operations are allowed. Pin the mismatch so fingerprint checks
	// alone cannot reject the attempt.
	f.b.Input = json.RawMessage(`{"operation":"write"}`)
	e.Payload = []byte(ServiceBindingFingerprint(f.b))
	a := scheduledAttempt{worker: &f.ScheduledWorker, execution: e}
	if got := a.execute(ctx); got != "binding_denied" {
		t.Fatalf("got %q, want binding_denied", got)
	}
	f.counts(t, 0, 0, 0)
}
