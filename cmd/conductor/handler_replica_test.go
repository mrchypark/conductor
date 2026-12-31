package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/storage"
)

func TestHandlerMultiReplicaLazyLoadAndDeleteSync(t *testing.T) {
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

	newReplica := func() (*server, *handlers.Registry, *executions.Service) {
		reg := handlers.NewRegistry()
		reg.SetScopedLoader(scopedHandlerLoader(store, djsRT, nil, nil))
		svc, err := executions.NewService(store, reg)
		if err != nil {
			t.Fatal(err)
		}
		srv := newServer(svc, reg, nil)
		srv.store = store
		srv.djsRuntime = djsRT
		return srv, reg, svc
	}

	replicaA, regA, _ := newReplica()
	replicaB, regB, svcB := newReplica()

	// 1. Register Starlark + DJS handlers on Replica A only.
	for _, payload := range []map[string]any{
		{
			"kind":     "starlark",
			"manifest": map[string]any{"handler_key": "calc.star", "version": "1"},
			"source":   "def run(input):\n    return {\"v\": input[\"n\"] + 1}\n",
		},
		{
			"kind":     "djs",
			"manifest": map[string]any{"handler_key": "calc.ts", "version": "1"},
			"source":   "const n: number = input.n; return { v: n * 2 };",
		},
	} {
		raw, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/v1/workspaces/ws-1/handlers", bytes.NewReader(raw))
		rec := httptest.NewRecorder()
		replicaA.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("register on replicaA failed: status=%d body=%s", rec.Code, rec.Body.String())
		}
	}

	// Replica B's local cache does NOT have them yet.
	if regB.HasScoped("ws-1", "calc.star", "1") || regB.HasScoped("ws-1", "calc.ts", "1") {
		t.Fatal("replicaB unexpectedly pre-populated local cache")
	}

	// 2. Replica B executes both handlers immediately via lazy DB load on cache miss.
	starExec, err := svcB.SubmitAndExecute(ctx, executions.ExecutionRequest{
		WorkspaceID:        "ws-1",
		ExecutionRequestID: "ha-star-1",
		HandlerKey:         "calc.star",
		HandlerVersion:     "1",
		Input:              json.RawMessage(`{"n":41}`),
	})
	if err != nil || starExec.Status != "succeeded" || string(starExec.Output) != `{"v":42}` {
		t.Fatalf("replicaB starlark exec failed: exec=%+v err=%v", starExec, err)
	}

	djsExec, err := svcB.SubmitAndExecute(ctx, executions.ExecutionRequest{
		WorkspaceID:        "ws-1",
		ExecutionRequestID: "ha-djs-1",
		HandlerKey:         "calc.ts",
		HandlerVersion:     "1",
		Input:              json.RawMessage(`{"n":21}`),
	})
	if err != nil || djsExec.Status != "succeeded" || string(djsExec.Output) != `{"v":42}` {
		t.Fatalf("replicaB djs exec failed: exec=%+v err=%v", djsExec, err)
	}

	// 2b. Replica B HTTP version list and get also see handlers registered on Replica A.
	listReq := httptest.NewRequest(http.MethodGet, "/v1/workspaces/ws-1/functions/calc.ts", nil)
	listRec := httptest.NewRecorder()
	replicaB.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list versions on replicaB failed: status=%d body=%s", listRec.Code, listRec.Body.String())
	}

	// 3. Replica C (fresh empty cache) deletes calc.star@1 via HTTP.
	replicaC, _, _ := newReplica()
	delReq := httptest.NewRequest(http.MethodDelete, "/v1/workspaces/ws-1/functions/calc.star/versions/1", nil)
	delRec := httptest.NewRecorder()
	replicaC.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("delete on replicaC failed: status=%d body=%s", delRec.Code, delRec.Body.String())
	}

	// 4. Sync on Replica A (as triggered by WatchTables) prunes deleted calc.star@1 while keeping calc.ts@1.
	if err := syncDynamicHandlers(ctx, store, regA, djsRT, nil, nil); err != nil {
		t.Fatalf("syncDynamicHandlers on replicaA: %v", err)
	}
	if regA.HasScoped("ws-1", "calc.star", "1") {
		t.Fatal("replicaA retained deleted calc.star@1 after sync")
	}
	if !regA.HasScoped("ws-1", "calc.ts", "1") {
		t.Fatal("replicaA dropped live calc.ts@1 after sync")
	}
	if _, err := regA.ResolveScopedContext(ctx, "ws-1", "calc.star", "1"); err == nil {
		t.Fatal("expected deleted calc.star@1 to fail resolution")
	}
}
