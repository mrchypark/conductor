package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/storage"
)

const serviceHTTPPath = "/v1/workspaces/ws/executions"
const serviceHTTPBody = `{"execution_request_id":"ws-r","idempotency_key":"ws-k",
"handler":"read","handler_version":"1","operation":"list","input":{"b":2,"a":1},
"deadline_at":"2099-01-01T01:00:00Z","retry_policy":{"max_attempts":2},
"service_execution":{"schedule_id":"daily","scheduled_at":"2099-01-01T00:00:00Z","binding_ref":"pin","binding_revision":1}}`

type httpTestBindings struct {
	binding executions.ServiceBinding
	err     error
}

func (b *httpTestBindings) Ready(context.Context) error { return b.err }
func (b *httpTestBindings) Lookup(_ context.Context, org, ws, user, ref string, rev int64) (executions.ServiceBinding, error) {
	if org != "org" || ws != "ws" || user != "scheduler" || ref != "pin" || rev != 1 {
		return executions.ServiceBinding{}, executions.ErrServiceDenied
	}
	return b.binding, nil
}

func serviceHTTPFixture(t *testing.T) (http.Handler, *storage.ServiceStore, *httpTestBindings) {
	t.Helper()
	ctx := t.Context()
	q, err := storage.OpenService(ctx, t.TempDir(), t.TempDir(), "http-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := q.AcceptSnapshot(ctx, 4, "snapshot"); err != nil {
		t.Fatal(err)
	}
	if err := q.SetMode(ctx, 0, "read_only", time.Now()); err != nil {
		t.Fatal(err)
	}
	b := &httpTestBindings{binding: executions.ServiceBinding{
		OrganizationID: "org", Workspace: "ws", Submitter: "scheduler", ServiceAccount: "service", ScheduleID: "daily",
		Ref: "pin", Revision: 1, SnapshotGeneration: 4, ExpiresAt: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC), MaxAgeSeconds: 600,
		Handler: "read", HandlerVersion: "1", Operation: "list", FunctionHash: "content", Input: json.RawMessage(`{"a":1,"b":2}`),
		Rules: []connectors.ServiceRule{{Method: "GET"}},
	}}
	return serviceHTTP(q, b, map[string]ServiceSubmitter{
		"spiffe://test/main":  {Organization: "org", Submitter: "scheduler"},
		"spiffe://test/other": {Organization: "other", Submitter: "scheduler"},
		"spiffe://test/peer":  {Organization: "org", Submitter: "peer"},
	}), q, b
}

func serviceHTTPCall(t *testing.T, h http.Handler, method, path, body, user string, want int, modify ...func(*http.Request)) string {
	t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	uri := &url.URL{Scheme: "spiffe", Host: "test", Path: "/" + user}
	r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{NotAfter: time.Now().Add(time.Hour), URIs: []*url.URL{uri}}}}}
	r.Header.Set("Prefer", "respond-async")
	r.Header.Set("X-Organization-ID", "org")
	r.Header.Set("X-Submitter", "scheduler")
	for _, f := range modify {
		f(r)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != want {
		t.Fatalf("%s %s: got %d, want %d", method, path, w.Code, want)
	}
	return w.Body.String()
}

func TestServiceHTTPQueue(t *testing.T) {
	h, q, b := serviceHTTPFixture(t)
	ctx := t.Context()
	serviceHTTPCall(t, h, "GET", "/readyz", "", "main", 200)
	submit := func(body string, want int) string {
		raw := serviceHTTPCall(t, h, "POST", serviceHTTPPath, body, "main", want)
		if want != 202 {
			return ""
		}
		var result struct {
			ID string `json:"id"`
		}
		if json.Unmarshal([]byte(raw), &result) != nil || result.ID == "" {
			t.Fatal("missing execution ID")
		}
		return result.ID
	}
	id := submit(serviceHTTPBody, 202)
	equiv := strings.NewReplacer(`"b":2,"a":1`, `"a":1.0,"b":2e0`, "00:00:00Z", "09:00:00+09:00", "01:00:00Z", "10:00:00+09:00", `"handler"`, `"handler_key"`, `"operation"`, `"operation_key"`).Replace(serviceHTTPBody)
	if submit(equiv, 202) != id {
		t.Fatal("changed occurrence ID")
	}
	for _, pair := range [][2]string{{"ws-r", "ws-new"}, {"ws-k", "ws-new"}, {"01:00:00Z", "02:00:00Z"}, {"max_attempts\":2", "max_attempts\":3"}} {
		submit(strings.Replace(serviceHTTPBody, pair[0], pair[1], 1), 409)
	}
	at := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	e, err := q.Get(ctx, "ws", "org", "scheduler", id)
	if err != nil || !e.DeadlineAt.Equal(at.Add(10*time.Minute)) || string(e.Payload) != executions.ServiceBindingFingerprint(b.binding) || e.MaxAttempts != 2 {
		t.Fatal("unexpected stored occurrence", err)
	}
	if _, err = q.ClaimNext(ctx, at.Add(-time.Second), time.Minute); !errors.Is(err, storage.ErrNotFound) {
		t.Fatal("early claim", err)
	}
	if claimed, err := q.ClaimNext(ctx, at, time.Minute); err != nil || claimed.ID != id {
		t.Fatal("due claim", err)
	}
	path := serviceHTTPPath + "/" + id
	for _, u := range []string{"other", "peer"} {
		serviceHTTPCall(t, h, "GET", path, "", u, 404)
		serviceHTTPCall(t, h, "GET", path+"/events", "", u, 404)
		serviceHTTPCall(t, h, "POST", path+"/cancel", "", u, 404)
	}
	if !strings.Contains(serviceHTTPCall(t, h, "GET", path, "", "main", 200), "running") {
		t.Fatal("unauthorized cancellation")
	}
	b.err = executions.ErrServiceUnavailable
	serviceHTTPCall(t, h, "GET", "/readyz", "", "main", 503)
	submit(serviceHTTPBody, 503)
	if !strings.Contains(serviceHTTPCall(t, h, "POST", path+"/cancel", "", "main", 200), "canceled") {
		t.Fatal("cancel failed")
	}
	events := serviceHTTPCall(t, h, "GET", path+"/events", "", "main", 200)
	if !strings.Contains(events, "cancel") || strings.Contains(events, string(e.Payload)) {
		t.Fatal("unexpected audit output")
	}
}

func TestServiceHTTPInputConflict(t *testing.T) {
	h, q, _ := serviceHTTPFixture(t)
	changed := strings.Replace(serviceHTTPBody, `"a":1`, `"a":3`, 1)
	post := func(body, user string, status int) string {
		return serviceHTTPCall(t, h, "POST", serviceHTTPPath, body, user, status)
	}
	post(changed, "main", 403)
	first := post(serviceHTTPBody, "main", 202)
	post(changed, "main", 409)
	post(strings.Replace(changed, "00:00:00Z", "09:00:00+09:00", 1), "main", 409)
	post(strings.Replace(changed, "00:00:00Z", "00:00:01Z", 1), "main", 403)
	post(strings.Replace(changed, "pin", "unregistered", 1), "main", 403)
	post(changed, "peer", 403)
	post(changed, "other", 403)
	if post(serviceHTTPBody, "main", 202) != first {
		t.Fatal("rejected input changed the original occurrence")
	}

	// Even a valid registration for a different scope must not reveal it.
	at, _ := serviceTime("2099-01-01T00:00:00Z")
	for _, scope := range []storage.ServiceSubmission{
		{WorkspaceID: "ws", OrganizationID: "other", Submitter: "scheduler", ScheduleID: "daily"},
		{WorkspaceID: "ws", OrganizationID: "org", Submitter: "peer", ScheduleID: "daily"},
		{WorkspaceID: "other", OrganizationID: "org", Submitter: "scheduler", ScheduleID: "daily"},
		{WorkspaceID: "ws", OrganizationID: "org", Submitter: "scheduler", ScheduleID: "other"},
	} {
		scope.ScheduledAt = at
		if exists, err := q.HasServiceOccurrence(t.Context(), scope); err != nil || exists {
			t.Fatal("occurrence escaped its scope", err)
		}
	}
}

func TestServiceHTTPReject(t *testing.T) {
	h, q, b := serviceHTTPFixture(t)
	call := func(body string, want int, modify ...func(*http.Request)) {
		serviceHTTPCall(t, h, "POST", serviceHTTPPath, body, "main", want, modify...)
	}
	serviceHTTPCall(t, h, "POST", serviceHTTPPath, serviceHTTPBody, "unknown", 401)
	call(serviceHTTPBody, 401, func(r *http.Request) { r.TLS = nil })
	call(serviceHTTPBody, 401, func(r *http.Request) {
		r.TLS.VerifiedChains[0][0].URIs = append(r.TLS.VerifiedChains[0][0].URIs, &url.URL{})
	})
	call(serviceHTTPBody, 400, func(r *http.Request) { r.Header.Del("Prefer") })
	call(serviceHTTPBody, 400, func(r *http.Request) { r.Header.Set("Authorization", "Bearer synthetic") })
	for _, extra := range []string{`"handler":"read"`, `"handler_key":"read"`, `"operation_key":"list"`, `"actor":{}`, `"subject_ref":{}`, `"delegationId":"x"`, `"subject_token":"x"`, `"connection_id":"x"`, `"INPUT":{}`, `"retry":{}`, `"workspace_id":"other"`} {
		call("{"+extra+","+serviceHTTPBody[1:], 400)
	}
	call(serviceHTTPBody+"{}", 400)
	for _, v := range []string{`1,"\u0061":1`, "1.00000000000000001", "9007199254740993", "1e999", "NaN"} {
		call(strings.Replace(serviceHTTPBody, `"a":1`, `"a":`+v, 1), 400)
	}
	for _, v := range []string{"2099-01-01T00:00:00.1234567890Z", "2099-01-01T00:00:00+24:00", "2000-01-01T00:00:00Z"} {
		call(strings.Replace(serviceHTTPBody, "2099-01-01T00:00:00Z", v, 1), 400)
	}
	for _, v := range []string{"pin", "daily", "list", "read", `"a":1`} {
		call(strings.Replace(serviceHTTPBody, v, v+"0", 1), 403)
	}
	serviceHTTPCall(t, h, "POST", "/v1/workspaces/ws/events", serviceHTTPBody, "main", 404)
	b.binding.Rules[0].Method = "POST"
	call(serviceHTTPBody, 503)
	b.binding.Rules[0].Method = "GET"
	if _, err := q.ClaimNext(t.Context(), time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC), time.Minute); !errors.Is(err, storage.ErrNotFound) {
		t.Fatal("unexpected queue entry", err)
	}
	if err := q.SetMode(t.Context(), 1, "draining", time.Now()); err != nil {
		t.Fatal(err)
	}
	call(serviceHTTPBody, 503)
	serviceHTTPCall(t, h, "GET", "/readyz", "", "main", 503)
}

func TestServiceHTTPBindingAndMode(t *testing.T) {
	h, q, b := serviceHTTPFixture(t)
	submit := func(want int) { serviceHTTPCall(t, h, "POST", serviceHTTPPath, serviceHTTPBody, "main", want) }
	if err := q.SetMode(t.Context(), 1, "off", time.Now()); err != nil {
		t.Fatal(err)
	}
	submit(503)
	if err := q.SetMode(t.Context(), 2, "enabled", time.Now()); err != nil {
		t.Fatal(err)
	}
	b.binding.Rules[0].Method = "POST"
	submit(202)
	original := b.binding
	for name, change := range map[string]func(*executions.ServiceBinding){
		"service account": func(v *executions.ServiceBinding) { v.ServiceAccount = "another" },
		"function":        func(v *executions.ServiceBinding) { v.FunctionHash = "different" },
		"connection":      func(v *executions.ServiceBinding) { v.Connection.Revision++ },
	} {
		t.Run(name, func(t *testing.T) {
			b.binding = original
			change(&b.binding)
			serviceHTTPCall(t, h, "POST", serviceHTTPPath, serviceHTTPBody, "main", 409)
		})
	}
	b.binding = original
	b.binding.SnapshotGeneration++
	submit(503)
	if err := q.AcceptSnapshot(t.Context(), 5, "next"); err != nil {
		t.Fatal(err)
	}
	submit(202)
}

func TestServiceHTTPExpiredReplay(t *testing.T) {
	h, q, b := serviceHTTPFixture(t)
	ctx := t.Context()
	body := strings.ReplaceAll(serviceHTTPBody, "2099-", "2000-")
	post := func(raw, user string, want int) string {
		return serviceHTTPCall(t, h, "POST", serviceHTTPPath, raw, user, want)
	}
	var req serviceRequest
	if !req.decode([]byte(body), "ws") {
		t.Fatal("invalid fixture")
	}
	sub, ok := req.submission(b.binding)
	if !ok {
		t.Fatal("invalid submission")
	}
	post(body, "main", 400)
	if exists, err := q.HasServiceOccurrence(ctx, sub); err != nil || exists {
		t.Fatal("expired submission reserved an occurrence", err)
	}
	// Seed the original acceptance before the effective deadline without sleeping.
	first, err := q.Submit(ctx, sub, b.binding.SnapshotGeneration, sub.ScheduledAt)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		ID string `json:"id"`
	}
	if json.Unmarshal([]byte(post(body, "main", 202)), &result) != nil || result.ID != first.ID {
		t.Fatal("expired replay did not return the original ID")
	}
	post(body, "unknown", 401)
	post(body, "peer", 403)
	for _, edit := range [][2]string{{"ws-r", "ws-next"}, {"ws-k", "ws-next"}, {`"a":1`, `"a":3`}, {"01:00:00Z", "02:00:00Z"}, {"00:00:00Z", "00:00:01Z"}} {
		post(strings.Replace(body, edit[0], edit[1], 1), "main", 409)
	}
	if events, err := q.Events(ctx, "ws", "org", "scheduler", first.ID); err != nil || len(events) != 1 {
		t.Fatal("replay changed event history", err)
	}
	b.binding.ExpiresAt = sub.DeadlineAt
	post(body, "main", 403)
}
