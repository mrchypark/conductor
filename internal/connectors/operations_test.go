package connectors

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/amp-labs/connectors/common"
	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/storage"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

func TestConnectorErrorPreservesAmpClassification(t *testing.T) {
	checks := []struct {
		err       error
		class     string
		retryable bool
	}{
		{common.ErrAccessToken, "auth_expired", false},
		{common.ErrForbidden, "permission_denied", false},
		{common.ErrLimitExceeded, "rate_limited", true},
		{common.ErrNotFound, "not_found", false},
		{common.ErrConflict, "conflict", false},
		{common.ErrServer, "retryable", true},
	}
	for _, check := range checks {
		got := connectorError(check.err)
		if got.Class != check.class || got.Retryable != check.retryable {
			t.Errorf("connectorError(%v) = %+v, want class=%q retryable=%t", check.err, got, check.class, check.retryable)
		}
	}
	wrapped := connectorError(errors.New("provider failure"))
	if wrapped.Class != "connector_error" || wrapped.Retryable {
		t.Fatalf("unexpected unknown error classification: %+v", wrapped)
	}
}

func TestConnectorRejectsInputOperationThatDiffersFromPinnedOperation(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	handler, err := catalog.NewInvokeHandlerScoped("1", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = handler.Execute(context.Background(), handlers.Request{
		OperationKey: "records.get",
		Input:        json.RawMessage(`{"provider":"business","operation":"records.delete","object_name":"orders","record_id":"o1"}`),
	})
	var failure *handlers.Error
	if !errors.As(err, &failure) || failure.Class != "invalid_input" {
		t.Fatalf("operation mismatch was not rejected: %v", err)
	}
}

func TestGowidConnectorCallsV2API(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.String() != "https://openapi.gowid.com/v2/expense-statements?startDate=20260101&endDate=20260131" {
			t.Fatalf("unexpected URL %s", request.URL)
		}
		if request.Header.Get("Authorization") != "secret" {
			t.Fatalf("unexpected authorization header %q", request.Header.Get("Authorization"))
		}
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewBufferString(`{"data":[]}`))}, nil
	})}
	handler, err := catalog.NewInvokeHandlerScoped("1", client, func(context.Context, string, string, string, int64) (Credentials, error) {
		return Credentials{APIKey: "secret"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := handler.Execute(context.Background(), handlers.Request{
		OperationKey: "http",
		Input:        json.RawMessage(`{"provider":"gowid","operation":"http","path":"/v2/expense-statements?startDate=20260101&endDate=20260131"}`),
	})
	if err != nil || string(result.Output) != `{"data":[]}` {
		t.Fatalf("unexpected result=%s err=%v", result.Output, err)
	}
}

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

			catalog, err := LoadCatalog()
			if err != nil {
				t.Fatal(err)
			}
			catalog.SetBusinessClient(&BusinessClient{BaseURL: provider.URL, Client: provider.Client()})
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

func TestRawHeadersValidationAndForwarding(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Custom-Trace") != "trace-123" {
			t.Fatalf("missing custom header, got %q", r.Header.Get("X-Custom-Trace"))
		}
		if r.Header.Get("DD-API-KEY") != "secret-dd" {
			t.Fatalf("missing provider auth header, got %q", r.Header.Get("DD-API-KEY"))
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(bytes.NewBufferString(`{"ok":true}`))}, nil
	})}
	handler, err := catalog.NewInvokeHandlerScoped("2", client, func(context.Context, string, string, string, int64) (Credentials, error) {
		return Credentials{APIKey: "secret-dd"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := handler.Execute(context.Background(), handlers.Request{
		OperationKey: "raw",
		Input:        json.RawMessage(`{"provider":"datadog","operation":"raw","method":"GET","path":"/v1/validate","headers":{"X-Custom-Trace":"trace-123"}}`),
	})
	if err != nil || string(res.Output) != `{"ok":true}` {
		t.Fatalf("safe header call failed: res=%s err=%v", res.Output, err)
	}

	for _, badHeader := range []string{"Authorization", "Host", "Cookie", "X-Forwarded-For", "DD-API-KEY"} {
		payload, _ := json.Marshal(map[string]any{
			"provider":  "datadog",
			"operation": "raw",
			"method":    "GET",
			"path":      "/v1/validate",
			"headers":   map[string]string{badHeader: "evil"},
		})
		_, err := handler.Execute(context.Background(), handlers.Request{OperationKey: "raw", Input: payload})
		var hErr *handlers.Error
		if !errors.As(err, &hErr) || hErr.Class != "invalid_input" {
			t.Fatalf("expected invalid_input for forbidden header %q, got %v", badHeader, err)
		}
	}
}

func TestRawFormMultipartAndNonJSONResponses(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	pdfBytes := []byte{0x25, 0x50, 0x44, 0x46, 0x00, 0xff}
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/v1/form":
			if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/x-www-form-urlencoded") {
				t.Fatalf("unexpected form Content-Type %q", r.Header.Get("Content-Type"))
			}
			raw, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(raw), "a=1") || !strings.Contains(string(raw), "b=two") {
				t.Fatalf("unexpected form body %q", raw)
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/csv; charset=utf-8"}},
				Body:       io.NopCloser(strings.NewReader("id,name\n1,alice\n")),
			}, nil
		case "/v1/upload":
			mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || mediaType != "multipart/form-data" {
				t.Fatalf("unexpected multipart Content-Type %q", r.Header.Get("Content-Type"))
			}
			mr := multipart.NewReader(r.Body, params["boundary"])
			var gotPurpose, gotFilename string
			var gotFile []byte
			for {
				p, err := mr.NextPart()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				b, _ := io.ReadAll(p)
				if p.FormName() == "purpose" {
					gotPurpose = string(b)
				} else if p.FormName() == "file" {
					gotFilename = p.FileName()
					gotFile = b
				}
			}
			if gotPurpose != "assistants" || gotFilename != "doc.pdf" || !bytes.Equal(gotFile, pdfBytes) {
				t.Fatalf("unexpected multipart payload: purpose=%q file=%q len=%d", gotPurpose, gotFilename, len(gotFile))
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/pdf"}},
				Body:       io.NopCloser(bytes.NewReader(pdfBytes)),
			}, nil
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
			return nil, nil
		}
	})}
	handler, err := catalog.NewInvokeHandlerScoped("2", client, func(context.Context, string, string, string, int64) (Credentials, error) {
		return Credentials{APIKey: "sk-test1234567890123456"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Form request + text/csv response
	formRes, err := handler.Execute(context.Background(), handlers.Request{
		OperationKey: "raw",
		Input:        json.RawMessage(`{"provider":"openai","operation":"raw","method":"POST","path":"/form","form":{"a":"1","b":"two"}}`),
	})
	if err != nil {
		t.Fatalf("form call failed: %v", err)
	}
	var csvEnv map[string]any
	if err := json.Unmarshal(formRes.Output, &csvEnv); err != nil {
		t.Fatalf("unmarshal csv envelope: %v", err)
	}
	if csvEnv["body_text"] != "id,name\n1,alice\n" {
		t.Fatalf("unexpected csv envelope: %+v", csvEnv)
	}

	// 2. Multipart upload + binary PDF response
	mpInput, _ := json.Marshal(map[string]any{
		"provider":  "openai",
		"operation": "raw",
		"method":    "POST",
		"path":      "/upload",
		"multipart": []map[string]any{
			{"field": "purpose", "value": "assistants"},
			{"field": "file", "filename": "doc.pdf", "content_type": "application/pdf", "base64": base64.StdEncoding.EncodeToString(pdfBytes)},
		},
	})
	mpRes, err := handler.Execute(context.Background(), handlers.Request{
		OperationKey: "raw",
		Input:        mpInput,
	})
	if err != nil {
		t.Fatalf("multipart call failed: %v", err)
	}
	var pdfEnv map[string]any
	if err := json.Unmarshal(mpRes.Output, &pdfEnv); err != nil {
		t.Fatalf("unmarshal pdf envelope: %v", err)
	}
	if pdfEnv["body_base64"] != base64.StdEncoding.EncodeToString(pdfBytes) {
		t.Fatalf("unexpected pdf envelope: %+v", pdfEnv)
	}

	// 3. Mutually exclusive body sources rejected
	_, err = handler.Execute(context.Background(), handlers.Request{
		OperationKey: "raw",
		Input:        json.RawMessage(`{"provider":"openai","operation":"raw","method":"POST","path":"/form","body":{"a":1},"form":{"a":"1"}}`),
	})
	var hErr *handlers.Error
	if !errors.As(err, &hErr) || hErr.Class != "invalid_input" {
		t.Fatalf("expected invalid_input for dual body sources, got %v", err)
	}
}

func TestInvokeHandlerRoutesCredentialRefThroughHostProxy(t *testing.T) {
	catalog, err := LoadCatalog()
	if err != nil {
		t.Fatal(err)
	}
	handler, err := catalog.NewInvokeHandlerScoped("2", nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	// Without host proxy in context, CredentialRef must fail with goauthy_misconfigured.
	_, err = handler.Execute(context.Background(), handlers.Request{
		OperationKey:  "raw",
		CredentialRef: "grant-123",
		Input:         json.RawMessage(`{"provider":"openai","operation":"raw","method":"GET","path":"/models"}`),
	})
	var hErr *handlers.Error
	if !errors.As(err, &hErr) || hErr.Class != "goauthy_misconfigured" {
		t.Fatalf("expected goauthy_misconfigured without host proxy, got %v", err)
	}

	// With host proxy attached, CredentialRef routes directly through it.
	var proxyCalled bool
	ctx := handlers.WithHostConnector(context.Background(), func(_ context.Context, callInput json.RawMessage) (json.RawMessage, error) {
		proxyCalled = true
		var got invokeInput
		if err := json.Unmarshal(callInput, &got); err != nil {
			t.Fatal(err)
		}
		if got.Provider != "openai" || got.Operation != "raw" || got.Path != "/models" {
			t.Fatalf("unexpected forwarded callInput: %+v", got)
		}
		return json.RawMessage(`{"data":["gpt-4o"]}`), nil
	})
	res, err := handler.Execute(ctx, handlers.Request{
		OperationKey:  "raw",
		CredentialRef: "grant-123",
		Input:         json.RawMessage(`{"provider":"openai","operation":"raw","method":"GET","path":"/models"}`),
	})
	if err != nil || !proxyCalled || string(res.Output) != `{"data":["gpt-4o"]}` {
		t.Fatalf("unexpected host proxy invoke result: called=%v res=%s err=%v", proxyCalled, res.Output, err)
	}
}
