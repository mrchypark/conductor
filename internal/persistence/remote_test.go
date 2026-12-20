package persistence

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

	"github.com/mrchypark/rhiza"
)

func TestRemoteSQLConfig(t *testing.T) {
	for _, input := range []struct{ origin, token string }{
		{"", "token"}, {"http://host", "token"}, {"https://user:pass@host", "token"}, {"https://host/admin", "token"}, {"https://host?debug", "token"}, {"https://host#secret", "token"}, {"https://host", ""}, {"https://host", "bad\ntoken"},
	} {
		if _, err := OpenRemote(input.origin, input.token, false); err == nil {
			t.Errorf("accepted invalid origin or credential: %q", input.origin)
		}
	}
}

func TestRemoteSQLContract(t *testing.T) {
	const secret = "kiri-dr-test-private-token"
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer "+secret {
			t.Error("missing bearer")
		}
		if r.URL.Path == "/readyz" && r.Method == http.MethodGet {
			w.WriteHeader(204)
			return
		}
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("invalid request")
		}
		switch r.URL.Path {
		case "/query":
			var req rhiza.QueryRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Consistency != rhiza.ConsistencyLinearizable {
				t.Errorf("query: %+v %v", req, err)
			}
			fmt.Fprint(w, `{"columns":["n"],"rows":[[9007199254740993]],"applied_slot":7,"consensus_tip":7}`)
		case "/execute":
			var req rhiza.ExecuteRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.RequestID) != 64 || len(req.Statements) != 1 {
				t.Errorf("invalid mutation: %+v %v", req, err)
			}
			fmt.Fprint(w, `{"status":"committed","slot":8}`)
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
		}
	}))
	defer server.Close()
	db, err := OpenRemote(server.URL, secret, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(t.Context(), "SELECT n FROM t")
	if err != nil || rows[0][0] != json.Number("9007199254740993") {
		t.Fatalf("rows=%v error=%v", rows, err)
	}
	receipt, err := db.Mutate(t.Context(), "test", Statement{SQL: "INSERT INTO t(n) VALUES(1)"})
	if err != nil || receipt.Slot != 8 || calls.Load() != 4 {
		t.Fatalf("receipt=%v calls=%d err=%v", receipt, calls.Load(), err)
	}
}

func TestRemoteSQLNeverReplaysAmbiguousMutation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		unknown bool
	}{
		{"lost response", 0, "", true}, {"redirect", 307, "", true}, {"unavailable", 503, "", true},
		{"truncated", 200, `{"slot":8`, true}, {"empty", 200, `{}`, true}, {"missing slot", 200, `{"status":"committed"}`, true},
		{"unexpected status", 200, `{"slot":5,"status":"pending"}`, true}, {"trailing data", 200, `{"status":"committed","slot":8} {}`, true},
		{"unauthorized", 401, "", false}, {"rejected", 200, `{"status":"rejected","slot":8,"error_code":"execution_failed"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.URL.Path != "/execute" {
					t.Errorf("unexpected request to %s", r.URL.Path)
				}
				if tc.status == 0 {
					c, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					c.Close()
					return
				}
				if tc.status == 307 {
					w.Header().Set("Location", "/recover-pending")
				}
				w.WriteHeader(tc.status)
				if tc.status >= 400 {
					fmt.Fprint(w, r.Header.Get("Authorization"))
				} else {
					fmt.Fprint(w, tc.body)
				}
			}))
			defer server.Close()
			db, err := OpenRemote(server.URL, "kiri-dr-test-private-canary", true)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err = db.Mutate(ctx, "test", Statement{SQL: "INSERT INTO t(n) VALUES(1)"})
			if err == nil || errors.Is(err, rhiza.ErrCommitUnknown) != tc.unknown || calls.Load() != 1 || strings.Contains(err.Error(), "kiri-dr-test-private-canary") {
				t.Fatalf("error=%v calls=%d", err, calls.Load())
			}
			if tc.name == "rejected" {
				var rejected *RejectedError
				if !errors.As(err, &rejected) || rejected.Code != "execution_failed" {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestSQLPlaintextOnlyForDisposableLoopback(t *testing.T) {
	for _, tc := range []struct {
		url, token     string
		optIn, allowed bool
	}{
		{"http://127.0.0.1:18080", "kiri-dr-test-only", true, true},
		{"http://[::1]:18080", "kiri-dr-test-only", true, true},
		{"http://127.0.0.1:18080", "kiri-dr-test-only", false, false},
		{"http://127.0.0.1:18080", "real-credential", true, false},
		{"http://localhost:18080", "kiri-dr-test-only", true, false},
		{"http://rhiza-sql:8080", "kiri-dr-test-only", true, false},
		{"http://127.0.0.1.example.org:8080", "kiri-dr-test-only", true, false},
		{"https://rhiza.example", "real-credential", false, true},
	} {
		db, err := OpenRemote(tc.url, tc.token, tc.optIn)
		if db != nil {
			db.Close()
		}
		if (err == nil) != tc.allowed {
			t.Errorf("%s: allowed=%v err=%v", tc.url, tc.allowed, err)
		}
	}
}
