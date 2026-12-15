package executions

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"testing"

	"github.com/mrchypark/conductor/internal/handlers"
)

type localDecisionProbe struct {
	endpoint     string
	explicitDeny bool
}

func (p *localDecisionProbe) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err != nil || r.URL.String() != p.endpoint || resp.StatusCode != 200 {
		return resp, err
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	resp.Body.Close()
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	var decision map[string]json.RawMessage
	p.explicitDeny = len(data) <= 65536 && json.Unmarshal(data, &decision) == nil && string(decision["allowed"]) == "false"
	return resp, nil
}

// No listening socket, user token, or administrative access. Only contact
// explicitly configured local endpoints and use a fresh store per invocation.
func TestDelegatedLocalHTTP(t *testing.T) {
	want := os.Getenv("CONDUCTOR_LOCAL_EXPECT")
	if want == "" {
		t.Skip("local issuer and decision service not requested")
	}
	if want != "allow" && want != "deny" {
		t.Fatal("expect allow or deny")
	}
	var c DelegatedCheckConfig
	if json.Unmarshal([]byte(os.Getenv("CONDUCTOR_DELEGATED_CHECK")), &c) != nil {
		t.Fatal("invalid binding")
	}
	for _, raw := range []string{c.TokenURL, c.CheckURL} {
		u, err := url.Parse(raw)
		if err != nil || !net.ParseIP(u.Hostname()).IsLoopback() {
			t.Fatal("numeric loopback endpoints required")
		}
	}
	svc, _, reg := newDelegationTestService(t)
	if err := svc.EnableDelegatedCheck(c, os.Getenv("CONDUCTOR_DELEGATED_CLIENT_SECRET"), os.Getenv("CONDUCTOR_DELEGATED_APP_KEY")); err != nil {
		t.Fatal(err)
	}
	probe := &localDecisionProbe{endpoint: c.CheckURL}
	svc.check.http.Transport = probe
	ran := false
	err := reg.Register(stubProxyHandler{manifest: handlers.Manifest{Key: c.Handler, Version: c.Version, Idempotency: "pure"}, fn: func(_ context.Context, r handlers.Request) (handlers.Result, error) {
		ran = true
		if len(r.SubjectRef) != 0 {
			t.Fatal("reference reached guest")
		}
		return handlers.Result{Output: r.Input}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	ref, _ := json.Marshal(map[string]string{"delegationId": os.Getenv("CONDUCTOR_LOCAL_DELEGATION_ID")})
	e, err := svc.SubmitAndExecute(t.Context(), ExecutionRequest{ExecutionRequestID: "local-check", WorkspaceID: c.Workspace, HandlerKey: c.Handler, HandlerVersion: c.Version, OperationKey: c.Operation, SubjectRef: ref, Input: json.RawMessage(`{"probe":true}`)})
	if err != nil {
		t.Fatal("submission failed")
	}
	if want == "allow" {
		if !ran || e.Status != "succeeded" {
			t.Fatal("expected successful invocation")
		}
	} else if ran || !probe.explicitDeny || e.Status != "failed" || e.Error == nil || e.Error.Class != "authorization_denied" {
		t.Fatal("expected blocked invocation")
	}
}
