package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/storage"
)

func TestStarlarkRawFileReference(t *testing.T) {
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]string
		if r.Method != "POST" || r.URL.RequestURI() != "/convert" || json.NewDecoder(r.Body).Decode(&payload) != nil || len(payload) != 1 || payload["input_id"] != "0123456789abcdef0123456789abcdef" {
			t.Error("unexpected conversion request")
			w.WriteHeader(400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"output_id": "fedcba9876543210fedcba9876543210"})
	}))
	defer api.Close()
	store, err := storage.Open(t.Context(), "file:"+t.TempDir()+"/conductor.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	registry := handlers.NewRegistry()
	service, err := executions.NewService(store, registry)
	if err != nil {
		t.Fatal(err)
	}
	catalog := new(connectors.Catalog)
	catalog.SetCustomLookup(customLookup(store), false)
	client := connectors.NewSSRFSafeHTTPClient(api.Client(), false)
	service.SetHostProxy(func(ws, ref, token string, expires time.Time) handlers.HostConnectorFunc {
		return func(ctx context.Context, call json.RawMessage) (json.RawMessage, error) {
			return catalog.ExecuteProxyCall(ctx, ws, ref, token, expires, nil, client, call)
		}
	})
	server := newServer(service, registry, catalog)
	server.store = store
	register := func(path string, body any) {
		t.Helper()
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/v1/workspaces/ws/"+path, bytes.NewReader(data))
		server.ServeHTTP(rec, req)
		if rec.Code != 201 {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
	}
	register("connectors", map[string]string{"name": "user-transform", "base_url": api.URL})
	source := `def run(input):
    result = connector.call({"provider":"user-transform","operation":"raw","method":"POST","path":"/convert","body":{"input_id":input["input_id"]}})
    return {"output_id":result["output_id"]}
`
	register("handlers", map[string]any{"manifest": map[string]string{"handler_key": "test.transform", "version": "1"}, "source": source})
	execution, err := service.SubmitAndExecute(t.Context(), executions.ExecutionRequest{WorkspaceID: "ws", ExecutionRequestID: "file-roundtrip", HandlerKey: "test.transform", HandlerVersion: "1", Input: json.RawMessage(`{"input_id":"0123456789abcdef0123456789abcdef"}`)})
	if err != nil || execution.Status != "succeeded" || string(execution.Output) != `{"output_id":"fedcba9876543210fedcba9876543210"}` {
		t.Fatalf("execution: %#v %v", execution, err)
	}
}
