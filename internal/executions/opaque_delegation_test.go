package executions

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/handlers"
)

func TestOpaqueDelegation(t *testing.T) {
	ctx := t.Context()
	svc, store, reg := newDelegationTestService(t)
	var ran int
	err := reg.Register(stubProxyHandler{manifest: handlers.Manifest{Key: "probe", Version: "1", Idempotency: "idempotent"}, fn: func(_ context.Context, r handlers.Request) (handlers.Result, error) {
		ran++
		if len(r.SubjectRef) != 0 {
			t.Error("guest received reference")
		}
		return handlers.Result{Output: json.RawMessage(`{}`)}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	const ref = "opaque-fixture"
	const access = "synthetic-machine"
	type status struct {
		Active bool     `json:"active"`
		Aud    []string `json:"aud"`
		Client string   `json:"client_id"`
	}
	var state atomic.Pointer[status]
	var calls atomic.Int32
	mux := http.NewServeMux()
	issuer := httptest.NewTLSServer(mux)
	defer issuer.Close()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		id, pw, ok := r.BasicAuth()
		if !ok || id != "worker" || pw != "fixture" || r.PostFormValue("grant_type") != "client_credentials" || len(r.PostForm) != 1 {
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"access_token": access, "token_type": "Bearer"})
	})
	mux.HandleFunc("POST /introspect", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		id, pw, ok := r.BasicAuth()
		if !ok || id != "checker" || pw != "separate" || r.PostFormValue("token") != access || len(r.PostForm) != 1 {
			w.WriteHeader(401)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(state.Load())
	})
	const path = "/api/v2/providers/provider/authz/delegated-check"
	var revoked atomic.Bool
	mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
		var b struct {
			DelegationID, Action string
			Resource             map[string]string
		}
		if r.Header.Get("Authorization") != "Bearer "+access || r.Header.Get("X-Grant-App-Auth-Key") != "fixture-pep" || r.Header.Get("X-Organization-ID") != "org" || json.NewDecoder(r.Body).Decode(&b) != nil || b.DelegationID != ref || b.Action != "execute" || b.Resource["provider"] != "provider" || b.Resource["type"] != "function" || b.Resource["id"] != "probe@1" {
			w.WriteHeader(403)
			return
		}
		req, _ := http.NewRequestWithContext(r.Context(), "POST", issuer.URL+"/introspect", strings.NewReader(url.Values{"token": {access}}.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.SetBasicAuth("checker", "separate")
		resp, err := issuer.Client().Do(req)
		if err != nil {
			w.WriteHeader(503)
			return
		}
		defer resp.Body.Close()
		var s status
		allowed := resp.StatusCode == 200 && json.NewDecoder(resp.Body).Decode(&s) == nil && s.Active && s.Client == "worker" && slices.Equal(s.Aud, []string{"policy"}) && !revoked.Load()
		json.NewEncoder(w).Encode(map[string]bool{"allowed": allowed})
	})
	cfg := DelegatedCheckConfig{TokenURL: issuer.URL + "/token", CheckURL: issuer.URL + path, ClientID: "worker", OrganizationID: "org", Workspace: "ws", Handler: "probe", Version: "1", Action: "execute"}
	cfg.Resource.Provider, cfg.Resource.Type, cfg.Resource.ID = "provider", "function", "probe@1"
	r := ExecutionRequest{ExecutionRequestID: "sync", WorkspaceID: "ws", HandlerKey: "probe", HandlerVersion: "1", SubjectRef: json.RawMessage(`{"delegationId":"opaque-fixture"}`), Input: json.RawMessage(`{}`)}
	if _, err := svc.Submit(ctx, r); err == nil {
		t.Fatal("disabled policy accepted reference")
	}
	if err := svc.EnableDelegatedCheck(cfg, "fixture", "fixture-pep"); err != nil {
		t.Fatal(err)
	}
	svc.check.http.Transport = issuer.Client().Transport
	for _, bad := range []func(*ExecutionRequest){func(q *ExecutionRequest) { q.SubjectToken = "synthetic-user" }, func(q *ExecutionRequest) { q.SubjectRef = nil }, func(q *ExecutionRequest) { q.WorkspaceID = "other" }, func(q *ExecutionRequest) { q.CredentialRef = "other" }} {
		q := r
		bad(&q)
		if _, err := svc.Submit(ctx, q); err == nil {
			t.Fatal("invalid binding accepted")
		}
	}
	active := &status{true, []string{"policy"}, "worker"}
	state.Store(active)
	e, err := svc.SubmitAndExecute(ctx, r)
	if err != nil || e.Status != "succeeded" || ran != 1 || calls.Load() != 1 {
		t.Fatalf("sync: %v %s", err, e.Status)
	}
	r.ExecutionRequestID = "queued"
	_, err = svc.Submit(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Poll(ctx, "external", time.Minute); err == nil {
		t.Fatal("external poll accepted")
	}
	row, lease, err := store.ClaimNext(ctx, "worker", time.Minute)
	if err != nil || len(row.DelegationToken) != 0 || string(row.SubjectRef) != string(r.SubjectRef) || calls.Load() != 1 {
		t.Fatal("unexpected queue state")
	}
	revoked.Store(true)
	if err := svc.executeClaim(ctx, fromRecord(row), lease, time.Minute); err != nil {
		t.Fatal(err)
	}
	e, err = svc.Get(ctx, lease.ExecutionID)
	if err != nil || e.Status != "failed" || ran != 1 || calls.Load() != 2 {
		t.Fatalf("revoked: %v %s", err, e.Status)
	}
	revoked.Store(false)
	for id, s := range map[string]*status{"inactive": {false, []string{"policy"}, "worker"}, "multi": {true, []string{"policy", "extra"}, "worker"}, "wrong": {true, []string{"policy"}, "another"}} {
		state.Store(s)
		r.ExecutionRequestID = id
		e, err = svc.SubmitAndExecute(ctx, r)
		if err != nil || e.Status != "failed" || ran != 1 {
			t.Fatal("unexpected decision", id)
		}
	}
	if calls.Load() != 5 {
		t.Fatal("missing introspection")
	}
}
