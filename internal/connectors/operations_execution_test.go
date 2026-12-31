package connectors_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/storage"
)

func TestBusinessConnectorProviderErrorsUseExecutionRetryPolicy(t *testing.T) {
	tests := []struct {
		name           string
		operation      string
		firstStatus    int
		secondStatus   int
		wantCalls      int32
		wantStatus     string
		wantErrorClass string
	}{
		{name: "server error retries", firstStatus: http.StatusInternalServerError, secondStatus: http.StatusOK, wantCalls: 2, wantStatus: "succeeded"},
		{name: "client error does not retry", firstStatus: http.StatusBadRequest, secondStatus: http.StatusOK, wantCalls: 1, wantStatus: "failed", wantErrorClass: "business_connector_error"},
		{name: "unknown operation is terminal", operation: "not_registered", firstStatus: http.StatusNotFound, secondStatus: http.StatusOK, wantCalls: 1, wantStatus: "failed", wantErrorClass: "business_connector_error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				status := tc.firstStatus
				if calls.Add(1) > 1 {
					status = tc.secondStatus
				}
				w.WriteHeader(status)
				if status == http.StatusOK {
					_, _ = w.Write([]byte(`{"ok":true}`))
				}
			}))
			defer provider.Close()

			catalog, err := connectors.LoadCatalog()
			if err != nil {
				t.Fatal(err)
			}
			catalog.SetBusinessClient(&connectors.BusinessClient{BaseURL: provider.URL, Client: provider.Client()})
			handler, err := catalog.NewInvokeHandlerScoped("1", nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			registry := handlers.NewRegistry()
			if err := registry.Register(handler); err != nil {
				t.Fatal(err)
			}
			store, err := storage.Open(context.Background(), "file:"+t.TempDir()+"/db")
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			service, err := executions.NewService(store, registry)
			if err != nil {
				t.Fatal(err)
			}
			operation := tc.operation
			if operation == "" {
				operation = "records.get"
			}
			input, err := json.Marshal(map[string]any{"provider": "business", "operation": operation, "object_name": "orders", "record_id": "o1"})
			if err != nil {
				t.Fatal(err)
			}
			execution, err := service.SubmitAndExecute(context.Background(), executions.ExecutionRequest{
				ExecutionRequestID: "provider-" + tc.name, WorkspaceID: "ws-provider",
				HandlerKey: "connector.invoke", HandlerVersion: "1", OperationKey: operation,
				Input: input,
				Retry: executions.RetryPolicy{MaxAttempts: 2, Backoff: 1},
			})
			if err != nil {
				t.Fatal(err)
			}
			if execution.Status != tc.wantStatus || calls.Load() != tc.wantCalls {
				t.Fatalf("unexpected provider execution: calls=%d execution=%+v", calls.Load(), execution)
			}
			if tc.wantErrorClass != "" && (execution.Error == nil || execution.Error.Class != tc.wantErrorClass) {
				t.Fatalf("unexpected provider error: %+v", execution.Error)
			}
		})
	}
}
