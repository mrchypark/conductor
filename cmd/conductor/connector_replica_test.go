package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ampconnectors "github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/storage"
)

func TestCustomConnectorReplicas(t *testing.T) {
	store, err := storage.Open(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	replica := func() *server {
		c, err := ampconnectors.LoadCatalog()
		if err != nil {
			t.Fatal(err)
		}
		if err := loadCustomConnectors(t.Context(), store, c, true); err != nil {
			t.Fatal(err)
		}
		return &server{catalog: c, store: store, requireWorkspaceHeader: true, allowInsecureCustom: true}
	}
	a, b := replica(), replica()
	const path = "/v1/workspaces/one/connectors"
	request := func(s *server, method, url, workspace, body string, status int) string {
		t.Helper()
		req := httptest.NewRequest(method, url, strings.NewReader(body))
		req.Header.Set("X-Workspace-Id", workspace)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s %s: %d %s", method, url, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	for i, writer := range []*server{a, b} {
		reader := []*server{b, a}[i]
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"host":"` + r.Host + `"}`))
		}))
		defer upstream.Close()
		request(writer, "POST", path, "one", `{"name":"replica-crm","base_url":"`+upstream.URL+`"}`, 201)
		if !strings.Contains(request(reader, "GET", path, "one", "", 200), `"replica-crm"`) {
			t.Fatal("missing connector")
		}
		if !strings.Contains(request(reader, "GET", path+"/replica-crm", "one", "", 200), upstream.URL) {
			t.Fatal("stale connector")
		}
		out, err := reader.catalog.ExecuteProxyCall(t.Context(), "one", "", "", time.Time{}, nil, upstream.Client(), json.RawMessage(`{"provider":"replica-crm","path":"/check"}`))
		if err != nil || !strings.Contains(string(out), upstream.Listener.Addr().String()) {
			t.Fatalf("proxy: %s %v", out, err)
		}
	}
	request(b, "GET", path+"/replica-crm", "two", "", 400)
	request(b, "GET", "/v1/workspaces/two/connectors/replica-crm", "two", "", 404)
	request(b, "GET", "/v1/connectors/replica-crm", "", "", 404)
	if _, err := b.catalog.NewWithModuleForWorkspace(t.Context(), "two", "replica-crm", "", nil, "two", nil, ampconnectors.Credentials{}); err == nil {
		t.Fatal("cross-workspace connector")
	}
	if err := store.SaveCustomConnector(t.Context(), "one", "replica-crm", []byte("invalid")); err != nil {
		t.Fatal(err)
	}
	// Neither replica may fall back to its previously registered endpoint.
	for _, s := range []*server{a, b} {
		request(s, "GET", path+"/replica-crm", "one", "", 503)
		if _, err := s.catalog.NewWithModuleForWorkspace(t.Context(), "one", "replica-crm", "", nil, "one", nil, ampconnectors.Credentials{}); err == nil {
			t.Fatal("used stale connector")
		}
	}
}
