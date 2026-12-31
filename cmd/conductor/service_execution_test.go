package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/executions"
)

func TestScheduledGeneralBoundary(t *testing.T) {
	if unmarshalEventContext(map[string]json.RawMessage{"service_execution": json.RawMessage("{}")}, &eventExecutionContext{}) == nil {
		t.Fatal("event accepted service execution")
	}
	for _, data := range []string{`{"service_execution":{}}`, `{"service_execution":null}`, `{"SERVICE_EXECUTION":{}}`} {
		var r executions.ExecutionRequest
		if json.Unmarshal([]byte(data), &r) == nil {
			t.Fatal("service request accepted by general endpoint")
		}
	}
}

func TestScheduledEndToEnd(t *testing.T) {
	dir := t.TempDir()
	cfg, probe := mockScheduledFixture(t, dir, "normal")
	exerciseScheduled(t, cfg, probe, dir)
}

var scheduledFailureModes = []string{
	"delivery_denied", "delivery_unauthorized", "grant_denied", "provider_denied", "grant_unavailable",
	"connector_unavailable", "role_revoke", "consumer_disabled", "grant_disconnected", "issuer_disconnected",
}

// These use local HTTPS doubles for both authorities and the provider.
func TestScheduledMockFailures(t *testing.T) {
	for _, mode := range scheduledFailureModes {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cfg, probe := mockScheduledFixture(t, dir, mode)
			exerciseScheduled(t, cfg, probe, dir)
		})
	}
}

// TestScheduledGrant isolates the real Grant service from an explicitly
// synthetic OAuth issuer. Never count this as live GoAuthy evidence.
func TestScheduledGrant(t *testing.T) {
	dir := os.Getenv("CONDUCTOR_GRANT_FIXTURE_DIR")
	if dir == "" {
		t.Skip("requires isolated Grant and synthetic issuer mounts")
	}
	mode := "normal"
	if os.Getenv("CONDUCTOR_GRANT_REVOKED") == "1" {
		mode = "grant_denied"
	}
	cfg, probe := liveScheduledFixture(t, dir, mode)
	if !strings.HasPrefix(cfg.Issuer, "https://mock-issuer.") {
		t.Fatal("expected synthetic issuer")
	}
	exerciseScheduled(t, cfg, probe, dir)
}

// The live variant never installs mock authorization or identity services.
func TestScheduledLive(t *testing.T) {
	dir := os.Getenv("CONDUCTOR_LIVE_DIR")
	if dir == "" {
		t.Skip("requires isolated GoAuthy and Grant secret mounts")
	}
	mode, set := os.LookupEnv("CONDUCTOR_LIVE_MODE")
	if !set {
		mode = "normal"
	}
	if mode != "normal" && !slices.Contains(scheduledFailureModes, mode) {
		t.Fatal("invalid live test mode")
	}
	t.Logf("live authorities, local HTTPS provider double: mode=%s", mode)
	cfg, probe := liveScheduledFixture(t, dir, mode)
	if strings.HasPrefix(cfg.Issuer, "https://mock-issuer.") {
		t.Fatal("mock issuer cannot be used for live evidence")
	}
	exerciseScheduled(t, cfg, probe, dir)
}

func scheduledTestPKI(t *testing.T, c *scheduledConfig, dir string) *http.Client {
	t.Helper()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	cert := func(n int64) *x509.Certificate {
		return &x509.Certificate{SerialNumber: big.NewInt(n), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, BasicConstraintsValid: true}
	}
	root := cert(1)
	root.IsCA = true
	root.KeyUsage |= x509.KeyUsageCertSign
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	issue := func(leaf *x509.Certificate, p ed25519.PublicKey) []byte {
		der, err := x509.CreateCertificate(rand.Reader, leaf, root, p, key)
		if err != nil {
			t.Fatal(err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	}
	ca := issue(root, pub)
	c.ClientCA = write("ca.pem", ca)
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(ca)
	server := cert(2)
	server.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
	server.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	sp, sk, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	c.Certificate = write("tls.pem", issue(server, sp))
	pemKey := func(k ed25519.PrivateKey) []byte {
		der, err := x509.MarshalPKCS8PrivateKey(k)
		if err != nil {
			t.Fatal(err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	}
	c.PrivateKey = write("tls.key", pemKey(sk))
	client := cert(3)
	client.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	uri, _ := url.Parse("spiffe://test/scheduler")
	client.URIs = []*url.URL{uri}
	cp, ck, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(issue(client, cp), pemKey(ck))
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{pair}}}}
}

func exerciseScheduled(t *testing.T, c scheduledConfig, probe *scheduledProbe, dir string) {
	work := t.TempDir()
	org, err := scheduledSecret(filepath.Join(dir, "grant", "org"))
	if err != nil {
		t.Fatal(err)
	}
	c.Submitters = map[string]ServiceSubmitter{"spiffe://test/scheduler": {Organization: org, Submitter: "scheduler"}}
	client := scheduledTestPKI(t, &c, work)
	defer client.CloseIdleConnections()
	c.Database = filepath.Join(work, "queue")
	c.ModeFile = filepath.Join(work, "mode")
	if err := os.WriteFile(c.ModeFile, []byte("read_only"), 0600); err != nil {
		t.Fatal(err)
	}
	conf := filepath.Join(work, "config.json")
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(conf, raw, 0600); err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	general := filepath.Join(work, "general")
	mode := probe.mode
	go func() {
		defer close(done)
		if mode == "normal" {
			done <- scheduledContext(ctx, addr, general, conf)
		} else {
			done <- probe.serve(ctx, addr, general, conf, c, raw)
		}
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("shutdown: %v", err)
		}
	}()
	base := "https://" + addr
	deadline := time.Now().Add(40 * time.Second)
	for {
		select {
		case err := <-done:
			t.Fatalf("startup: %v", err)
		default:
		}
		resp, err := client.Get(base + "/readyz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("readiness: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	anonymousTLS := client.Transport.(*http.Transport).TLSClientConfig.Clone()
	anonymousTLS.Certificates = nil
	anonymous := &http.Client{Transport: &http.Transport{TLSClientConfig: anonymousTLS}, Timeout: 5 * time.Second}
	if resp, err := anonymous.Get(base + "/readyz"); err == nil {
		resp.Body.Close()
		t.Fatal("client certificate not required")
	}
	anonymous.CloseIdleConnections()
	endpoint := base + "/v1/workspaces/ws/executions"
	type result struct {
		ID, Status string
		Class      string `json:"error_class"`
		Attempt    int
		Deadline   time.Time `json:"deadline_at"`
	}
	request := func(method, path string, body []byte, want int, dst any) {
		t.Helper()
		req, err := http.NewRequest(method, endpoint+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Prefer", "respond-async")
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s: HTTP %d, want %d", method, resp.StatusCode, want)
		}
		if err = json.NewDecoder(io.LimitReader(resp.Body, 65536)).Decode(dst); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		handler, version string
	}{{"connector.invoke", "2"}, {"daily-report", "3"}, {"denied-report", "3"}} {
		if mode == "role_revoke" && tc.handler != "daily-report" {
			continue
		}
		want := scheduledExpectation(mode, tc.handler)
		before := probe.calls.Load()
		at := time.Now().UTC().Add(1300 * time.Millisecond)
		until := at.Add(90 * time.Second)
		payload := map[string]any{
			"execution_request_id": tc.handler, "idempotency_key": tc.handler,
			"handler": tc.handler, "handler_version": tc.version, "operation": "read",
			"input":             map[string]string{"operation": "read"},
			"service_execution": map[string]any{"schedule_id": tc.handler, "scheduled_at": at, "binding_ref": tc.handler, "binding_revision": 1},
		}
		if mode == "role_revoke" {
			until = at.Add(120 * time.Second)
			payload["retry_policy"] = map[string]int{"max_attempts": 2}
		}
		payload["deadline_at"] = until
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		var first, repeat, final result
		request("POST", "", body, 202, &first)
		request("POST", "", body, 202, &repeat)
		if first.ID == "" || repeat.ID != first.ID || probe.calls.Load() != before {
			t.Fatal("invalid replay or premature dispatch")
		}
		for {
			request("GET", "/"+first.ID, nil, 200, &final)
			if final.Status == "succeeded" || final.Status == "failed" {
				break
			}
			if time.Now().After(until) {
				t.Fatalf("timeout: %s", final.Status)
			}
			time.Sleep(150 * time.Millisecond)
		}
		if final.ID != first.ID || !final.Deadline.Equal(until) {
			t.Fatal("execution ID or deadline mismatch")
		}
		var events []struct {
			Stage, Outcome string
			At             time.Time
			Attempt        int
			Seq            int `json:"call_seq"`
		}
		request("GET", "/"+first.ID+"/events", nil, 200, &events)
		var audit []string
		seq := 0
		attempt := 0
		for i, e := range events {
			if e.Stage == "claim" {
				attempt++
			}
			audit = append(audit, e.Stage+":"+e.Outcome)
			if e.Attempt != attempt || i > 0 && (e.At.Before(at) || !e.At.Before(until)) {
				t.Fatal("unexpected attempt or premature dispatch")
			}
			if (e.Stage == "send" || e.Stage == "response" || e.Stage == "connector") && e.Seq != seq+1 {
				t.Fatal("invalid connector call sequence")
			}
			if e.Stage == "connector" {
				seq++
			}
		}
		steps := probe.take()
		count := probe.calls.Load() - before
		t.Logf("%s@%s status=%s class=%s attempt=%d audit=%v exchanges=%q provider=%d", tc.handler, tc.version, final.Status, final.Class, final.Attempt, audit, steps, count)
		if final.Attempt != want.attempt || !want.matches(final.Status, final.Class, audit, steps, count) {
			t.Fatalf("unexpected schedule outcome; want %+v", want)
		}
	}
}

func TestScheduledRuntimeDependencies(t *testing.T) {
	cfg, _ := mockScheduledFixture(t, t.TempDir(), "normal")
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	files, err := cfg.staticInputs(path, []byte("{}"))
	if err != nil {
		t.Fatal(err)
	}
	var principal, consumer string
	for k := range cfg.GrantClients {
		principal = k
	}
	for k := range cfg.Consumers {
		consumer = k
	}
	b := &httpTestBindings{}
	b.binding.GrantIssuer = cfg.Issuer
	b.binding.GrantAudience = cfg.GrantAudience
	b.binding.GrantClientID = principal
	b.binding.Connection.Consumer.Issuer = cfg.Issuer
	b.binding.Connection.Consumer.ClientID = consumer
	b.binding.OrganizationID = "org"
	b.binding.Ref = "pin"
	b.binding.Revision = 1
	b.binding.Rules = []connectors.ServiceRule{{Method: http.MethodPost}}
	cfg.Reconciled = map[string]bool{b.binding.Digest(): true}
	reg := runtimeBindings{ServiceBindings: b, files: files, config: cfg}
	lookup := func() error { _, err := reg.Lookup(t.Context(), "org", "ws", "scheduler", "pin", 1); return err }
	if err := lookup(); err != nil {
		t.Fatal(err)
	}
	b.binding.OrganizationID = "other"
	if !errors.Is(lookup(), executions.ErrServiceDenied) {
		t.Fatal("write approval reused across organizations")
	}
	if err := os.Remove(cfg.Consumers[consumer]); err != nil {
		t.Fatal(err)
	}
	if reg.Ready(t.Context()) == nil || !errors.Is(lookup(), executions.ErrServiceUnavailable) {
		t.Fatal("missing credential did not disable service")
	}
}

type scheduledWant struct {
	status, class string
	attempt       int
	audit         []string
	authority     string
	provider      int32
}

func (w scheduledWant) matches(status, class string, audit []string, authority string, provider int32) bool {
	return w.status == status && w.class == class && slices.Equal(w.audit, audit) && w.authority == authority && w.provider == provider
}

func scheduledExpectation(mode, handler string) scheduledWant {
	w := scheduledWant{status: "failed", attempt: 1, audit: []string{"submit:queued", "claim:running"}}
	// An outage affects every batch-check. Otherwise denied-report remains
	// the negative control and cannot stand in for revoking an allowed role.
	switch mode {
	case "grant_unavailable":
		w.authority = "A grant_5xx"
	case "grant_disconnected":
		w.authority = "A batch_disconnected"
	case "issuer_disconnected":
		w.authority = "A_disconnected"
	}
	if w.authority != "" {
		w.class = "grant_unavailable"
		w.audit = append(w.audit, "grant:unavailable", "finish:grant_unavailable")
		return w
	}
	if mode == "grant_denied" || handler == "denied-report" {
		w.class = "grant_denied"
		if mode != "normal" {
			w.authority = "A grant_false"
		}
		w.audit = append(w.audit, "grant:denied", "finish:grant_denied")
		return w
	}
	w.audit = append(w.audit, "grant:allowed", "function:start")
	w.class = mode
	switch mode {
	case "normal":
		w.class = ""
		w.status = "succeeded"
		w.provider = 1
		w.audit = append(w.audit, "send:intent", "response:success", "connector:success")
		if handler == "daily-report" {
			w.provider++
			w.audit = append(w.audit, "send:intent", "response:success", "connector:success")
		}
		w.audit = append(w.audit, "finish:succeeded")
		return w
	case "role_revoke":
		w.class, w.attempt, w.provider = "grant_denied", 2, 2
		w.authority = "A grant_true B delivery_ok revoke_204 provider_200 B delivery_ok provider_503 A grant_false"
		w.audit = append(w.audit, "send:intent", "response:success", "connector:success",
			"send:intent", "response:no_effect", "connector:connector_unavailable", "finish:connector_unavailable",
			"claim:running", "grant:denied", "finish:grant_denied")
		return w
	case "provider_denied":
		w.authority, w.provider = "A grant_true B delivery_ok provider_403", 1
		w.audit = append(w.audit, "send:intent", "response:no_effect")
	case "delivery_denied":
		w.authority = "A grant_true B delivery_denied"
	case "delivery_unauthorized":
		w.class, w.authority = "delivery_denied", "A grant_true B delivery_401"
	case "consumer_disabled":
		w.class, w.authority = "delivery_denied", "A grant_true B_denied"
	case "connector_unavailable":
		w.authority = "A grant_true B delivery_5xx"
	default:
		panic("unexpected scheduled test mode")
	}
	w.audit = append(w.audit, "connector:"+w.class, "finish:"+w.class)
	return w
}

func TestScheduledFailureControls(t *testing.T) {
	for _, mode := range scheduledFailureModes {
		want := scheduledExpectation(mode, "daily-report")
		normal := scheduledExpectation("normal", "daily-report")
		if want.matches(normal.status, normal.class, normal.audit, "A grant_true B delivery_ok provider_200 B delivery_ok provider_200", normal.provider) {
			t.Errorf("%s accepted normal execution", mode)
		}
		// A token endpoint outage or successful delivery must not count as
		// a failure at the expected authority, even with a matching audit.
		for _, steps := range []string{"unexpected", "A grant_true unexpected", "A grant_true B delivery_ok"} {
			if want.matches(want.status, want.class, want.audit, steps, want.provider) {
				t.Errorf("%s accepted wrong exchange sequence", mode)
			}
		}
		for _, other := range scheduledFailureModes {
			if other != mode && want.matches(want.status, want.class, want.audit, scheduledExpectation(other, "daily-report").authority, want.provider) {
				t.Errorf("%s accepted %s exchanges", mode, other)
			}
		}
	}
}
