package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/storage"
)

func TestDJSHandlerHTTPRegistrationPersistenceAndExecution(t *testing.T) {
	ctx := context.Background()
	store, err := storage.Open(ctx, "file:"+t.TempDir()+"/db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	djsRT, err := handlers.NewDJSRuntime(ctx)
	if err != nil {
		t.Fatalf("NewDJSRuntime: %v", err)
	}
	defer djsRT.Close(ctx)

	reg := handlers.NewRegistry()
	svc, err := executions.NewService(store, reg)
	if err != nil {
		t.Fatal(err)
	}
	svc.SetHostProxy(func(workspaceID, _, _ string, _ time.Time) handlers.HostConnectorFunc {
		return func(_ context.Context, callInput json.RawMessage) (json.RawMessage, error) {
			return json.RawMessage(`{"ws":"` + workspaceID + `","ok":true}`), nil
		}
	})

	srv := newServer(svc, reg, nil)
	srv.store = store
	srv.djsRuntime = djsRT

	// 1. Register TypeScript djs handler via HTTP
	body := map[string]any{
		"kind": "djs",
		"manifest": map[string]any{
			"handler_key": "transform.ts",
			"version":     "1",
		},
		"source":   `const res: { ws: string; ok: boolean } = await connector.call({ provider: "openai", operation: "raw", method: "GET", path: "/models" }); return { name: input.name, remote: res };`,
		"max_fuel": 500000,
	}
	rawBody, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/v1/workspaces/ws-1/handlers", bytes.NewReader(rawBody))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("register djs status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. Definition lookup in ws-1 succeeds and ws-2 returns 404
	defReq := httptest.NewRequest(http.MethodGet, "/v1/workspaces/ws-1/handlers/definition?handler_key=transform.ts&version=1", nil)
	defRec := httptest.NewRecorder()
	srv.ServeHTTP(defRec, defReq)
	if defRec.Code != http.StatusOK {
		t.Fatalf("get definition ws-1 status=%d body=%s", defRec.Code, defRec.Body.String())
	}
	var def map[string]any
	if err := json.Unmarshal(defRec.Body.Bytes(), &def); err != nil || def["kind"] != "djs" {
		t.Fatalf("unexpected definition: %s err=%v", defRec.Body.String(), err)
	}

	otherReq := httptest.NewRequest(http.MethodGet, "/v1/workspaces/ws-2/handlers/definition?handler_key=transform.ts&version=1", nil)
	otherRec := httptest.NewRecorder()
	srv.ServeHTTP(otherRec, otherReq)
	if otherRec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for ws-2, got %d", otherRec.Code)
	}

	// 3. Execute handler through executions.Service
	exec, err := svc.SubmitAndExecute(ctx, executions.ExecutionRequest{
		WorkspaceID:        "ws-1",
		ExecutionRequestID: "djs-exec-1",
		HandlerKey:         "transform.ts",
		HandlerVersion:     "1",
		Input:              json.RawMessage(`{"name":"n8n"}`),
	})
	if err != nil || exec.Status != "succeeded" {
		t.Fatalf("djs execution failed: exec=%+v err=%v", exec, err)
	}
	var out struct {
		Name   string         `json:"name"`
		Remote map[string]any `json:"remote"`
	}
	if err := json.Unmarshal(exec.Output, &out); err != nil || out.Name != "n8n" || out.Remote["ws"] != "ws-1" {
		t.Fatalf("unexpected execution output: %s err=%v", exec.Output, err)
	}

	// 4. Reload persisted djs handler into a fresh registry (restart simulation)
	restoredReg := handlers.NewRegistry()
	if err := loadDJSHandlers(ctx, store, restoredReg, djsRT); err != nil {
		t.Fatalf("loadDJSHandlers: %v", err)
	}
	if !restoredReg.HasScoped("ws-1", "transform.ts", "1") {
		t.Fatal("restored registry missing transform.ts@1")
	}

	// 5. Delete function version removes both registry and store record
	delReq := httptest.NewRequest(http.MethodDelete, "/v1/workspaces/ws-1/functions/transform.ts/versions/1", nil)
	delRec := httptest.NewRecorder()
	srv.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("delete djs status=%d body=%s", delRec.Code, delRec.Body.String())
	}
	if _, err := store.GetDJSHandler(ctx, "ws-1", "transform.ts", "1"); err != storage.ErrNotFound {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}
