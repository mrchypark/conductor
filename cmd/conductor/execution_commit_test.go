package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/storage"
	"github.com/mrchypark/rhiza"
)

func TestSealedArchiveHTTP(t *testing.T) {
	rec := httptest.NewRecorder()
	writeExecutionError(rec, fmt.Errorf("sealed archive: %w", rhiza.ErrDurabilityUnavailable))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "storage unavailable") || strings.Contains(rec.Body.String(), "sealed archive") {
		t.Fatalf("unexpected storage response: %d %s", rec.Code, rec.Body.String())
	}
}

func TestExecutionQuorumHTTP(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		status  int
		message string
	}{
		{"direct", rhiza.ErrQuorumUnavailable, http.StatusServiceUnavailable, "storage unavailable"},
		{"wrapped", fmt.Errorf("submission: %w", rhiza.ErrQuorumUnavailable), http.StatusServiceUnavailable, "storage unavailable"},
		{"invalid input", errors.New("invalid input"), http.StatusBadRequest, "invalid input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			writeExecutionError(rec, tc.err)
			var body struct{ Error string }
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != tc.status || body.Error != tc.message {
				t.Fatalf("unexpected response: %d %s", rec.Code, rec.Body.String())
			}
		})
	}

	t.Run("commit unknown takes precedence", func(t *testing.T) {
		rec := httptest.NewRecorder()
		writeExecutionError(rec, errors.Join(rhiza.ErrQuorumUnavailable, rhiza.ErrCommitUnknown))
		var body struct {
			Error struct {
				Class     string
				Retryable *bool
			}
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusServiceUnavailable ||
			body.Error.Class != "commit_unknown" || body.Error.Retryable == nil || *body.Error.Retryable {
			t.Fatalf("unexpected response: %d %s", rec.Code, rec.Body.String())
		}
	})
}

func TestBatchSubmissionHTTP(t *testing.T) {
	const events = `{"events":[{"name":"demo","data":{"_execution":{"workspace_id":"ws","execution_request_id":"r"}}}]}`
	for _, tc := range []struct {
		name    string
		err     error
		status  int
		message string
	}{
		{"quorum", fmt.Errorf("submission: %w", rhiza.ErrQuorumUnavailable), http.StatusServiceUnavailable, "storage unavailable"},
		{"conflict", errors.New("duplicate request"), http.StatusConflict, "duplicate request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/workspaces/ws/events", strings.NewReader(events))
			rec := httptest.NewRecorder()
			ingestEvents(rec, req, "ws", func(context.Context, executions.ExecutionRequest) (executions.Execution, error) {
				return executions.Execution{}, tc.err
			})
			var body struct{ Error string }
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != tc.status || body.Error != tc.message {
				t.Fatalf("unexpected response: %d %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestExecutionUnknownHTTP(t *testing.T) {
	const submission = `{"execution_request_id":"r","idempotency_key":"key","handler":"demo","handler_version":"1","operation":"demo","input":{},"retry_policy":{"max_attempts":3}}`
	const events = `{"events":[{"id":"evt","name":"demo","idempotency_key":"key","data":{"_execution":{"workspace_id":"ws","execution_request_id":"r","task_id":"task"}}}]}`
	for _, tc := range []struct {
		name, path, body       string
		failCompletion, commit bool
	}{
		{"sync", "executions", submission, false, false},
		{"batch", "events", events, false, false},
		{"completion_not_applied", "executions", submission, true, false},
		{"completion_applied", "executions", submission, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			local, err := storage.Open(ctx, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer local.Close()
			// Forward SQL to a disposable store, losing the selected write response.
			var lost atomic.Bool
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if lost.Load() {
					t.Errorf("unexpected follow-up %s after uncertain write", r.URL.Path)
					w.WriteHeader(503)
					return
				}
				switch r.URL.Path {
				case "/readyz":
					w.WriteHeader(204)
				case "/query":
					var q rhiza.QueryRequest
					if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
						t.Error(err)
						w.WriteHeader(400)
						return
					}
					rows, err := local.Persistence().Query(r.Context(), q.SQL, q.Args...)
					if err != nil {
						t.Error(err)
						w.WriteHeader(400)
						return
					}
					width := 1
					if len(rows) > 0 {
						width = len(rows[0])
					}
					json.NewEncoder(w).Encode(map[string]any{"columns": make([]string, width), "rows": rows})
				case "/execute":
					var q rhiza.ExecuteRequest
					if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
						t.Error(err)
						w.WriteHeader(400)
						return
					}
					target := "INSERT OR IGNORE INTO submission_claims"
					if tc.failCompletion {
						target = "INSERT OR IGNORE INTO terminal_claims"
					}
					fail := strings.HasPrefix(q.Statements[0].SQL, target)
					if !fail || tc.commit {
						if _, err := local.Persistence().Mutate(r.Context(), q.RequestID, q.Statements...); err != nil {
							t.Error(err)
							w.WriteHeader(400)
							return
						}
					}
					if fail {
						lost.Store(true)
						w.WriteHeader(502)
						return
					}
					fmt.Fprint(w, `{"status":"committed","slot":1}`)
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer host.Close()
			store, err := storage.OpenRemote(ctx, host.URL, "kiri-dr-test-execution", true)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			reg := handlers.NewRegistry()
			handler, err := handlers.NewFuncHandler(handlers.Manifest{Key: "demo", Version: "1"}, func(context.Context, handlers.Request) (handlers.Result, error) {
				return handlers.Result{Output: json.RawMessage(`{}`)}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := reg.Register(handler); err != nil {
				t.Fatal(err)
			}
			svc, err := executions.NewService(store, reg)
			if err != nil {
				t.Fatal(err)
			}
			h := newServer(svc, reg, nil)
			req := httptest.NewRequest("POST", "/v1/workspaces/ws/"+tc.path, strings.NewReader(tc.body))
			req.Header.Set("X-Workspace-Id", "ws")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			var got struct {
				Error struct {
					Class     string
					Retryable *bool
				}
			}
			if !lost.Load() || w.Code != 503 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Error.Class != "commit_unknown" || got.Error.Retryable == nil || *got.Error.Retryable {
				t.Fatalf("response %d: %s", w.Code, w.Body.String())
			}
			if !tc.failCompletion {
				return
			}
			_, err = local.ActiveLease(ctx, "exec_r")
			if tc.commit {
				if !errors.Is(err, storage.ErrNotFound) {
					t.Fatalf("terminal lease: %v", err)
				}
				rec, err := local.GetExecution(ctx, "exec_r")
				if err != nil || rec.Status != "succeeded" {
					t.Fatalf("committed execution: %+v %v", rec, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := local.RecoverExpiredInlineLeases(ctx, time.Now().Add(time.Hour)); err != nil {
				t.Fatal(err)
			}
			rec, err := local.GetExecution(ctx, "exec_r")
			if err != nil || rec.Status != "failed" || rec.ErrorClass != "outcome_unknown" || rec.ErrorRetryable {
				t.Fatalf("recovery: %+v %v", rec, err)
			}
		})
	}
}

func TestWorkerlessInlineExpiry(t *testing.T) {
	store, err := storage.Open(t.Context(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	req := storage.ExecutionRequestRecord{ID: "inline", HandlerKey: "demo", HandlerVersion: "1", Input: []byte("{}"), MaxAttempts: 3}
	created, _, err := store.CreateInlineExecution(t.Context(), req, "exec_inline", time.Millisecond)
	if err != nil || !created {
		t.Fatalf("create: %v %v", created, err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	done := startExecutionProcessing(ctx, nil, store, "", 10*time.Millisecond)
	defer func() { stop(); <-done }()
	for {
		rec, err := store.GetExecution(ctx, "exec_inline")
		if err != nil {
			t.Fatal(err)
		}
		if rec.Status != "running" {
			if rec.Status != "failed" || rec.ErrorClass != "outcome_unknown" {
				t.Fatalf("unexpected inline recovery: %+v", rec)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("inline lease not recovered")
		case <-time.After(10 * time.Millisecond):
		}
	}
}
