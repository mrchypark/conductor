package persistence

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
)

type probeHost struct {
	engine
	auth, nonce string
	err         error
}

func (h *probeHost) GuardProbe(_ context.Context, auth, nonce string) (network.RecoveryProbe, error) {
	h.auth, h.nonce = auth, nonce
	return network.RecoveryProbe{Nonce: nonce}, h.err
}

func TestGuardProbe(t *testing.T) {
	nonce := strings.Repeat("ab", 32)
	path := "/recovery/probe?nonce=" + nonce
	const auth = "Bearer fixture"
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for _, tc := range []struct {
		name, path, auth string
		err              error
		status           int
		called           bool
	}{
		{"challenge", path, auth, nil, 200, true},
		{"missing auth", path, "", nil, 403, false},
		{"duplicate nonce", path + "&nonce=" + nonce, auth, nil, 403, false},
		{"forbidden", path, auth, managedsql.ErrGuardProbeForbidden, 403, true},
		{"no quorum", path, auth, rhiza.ErrQuorumUnavailable, 503, true},
		{"application", "/readyz", "", nil, 204, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := &probeHost{err: tc.err}
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			w := httptest.NewRecorder()
			(&DB{db: host}).WithGuardProbe(next, false).ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d", w.Code, tc.status)
			}
			if tc.called {
				if host.auth != auth || host.nonce != nonce {
					t.Fatal("challenge not forwarded intact")
				}
			} else if host.auth != "" || host.nonce != "" {
				t.Fatal("unexpected probe")
			}
			if tc.status == 200 {
				var result network.RecoveryProbe
				if json.NewDecoder(w.Body).Decode(&result) != nil || result.Nonce != nonce || w.Header().Get("Cache-Control") != "no-store" {
					t.Fatal("invalid probe response")
				}
			}
		})
	}
	w := httptest.NewRecorder()
	(&DB{}).WithGuardProbe(next, false).ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	if w.Code != 204 {
		t.Fatal("non-managed listener intercepted probe")
	}
}

func TestManagedLiveHandoffRoutes(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		db                       *DB
		enabled                  bool
		adminStatus, probeStatus int
	}{
		{"managed default", &DB{db: &managedsql.Host{}}, false, 204, 403},
		{"managed opt-in", &DB{db: &managedsql.Host{}}, true, 403, 403},
		{"unmanaged opt-in", &DB{}, true, 204, 204},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls++
				w.WriteHeader(http.StatusNoContent)
			})
			handler := tc.db.WithGuardProbe(next, tc.enabled)
			check := func(method, path string, want int) {
				t.Helper()
				before := calls
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, httptest.NewRequest(method, path, nil))
				if w.Code != want || (calls != before) != (want == http.StatusNoContent) {
					t.Errorf("%s %s: status %d, application calls %d; want status %d", method, path, w.Code, calls-before, want)
				}
			}
			for _, action := range []string{"drain", "drain-abort", "handoff"} {
				check(http.MethodPost, "/recovery/"+action, tc.adminStatus)
			}
			check(http.MethodGet, "/recovery/probe?nonce="+strings.Repeat("ab", 32), tc.probeStatus)
			check(http.MethodGet, "/readyz", http.StatusNoContent)
			check(http.MethodPost, "/v1/workspaces/ws-local/executions", http.StatusNoContent)
		})
	}
}

func TestLiveHandoffLimits(t *testing.T) {
	opts := liveHandoffOptions()
	if opts.MaxBodyBytes != handlers.MaxWASMArtifactBytes+(1<<20) || opts.MaxPending != 32 ||
		opts.MaxBodyBytes*32 != 160<<20 || opts.Wait != 90*time.Second {
		t.Fatal("handoff limits no longer match the upload and pending body budgets")
	}
}

func TestLiveHandoffAdminLog(t *testing.T) {
	var buf bytes.Buffer
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := w.(http.Flusher); !ok {
			t.Error("lost Flusher")
		}
		w.WriteHeader(http.StatusForbidden)
	})
	handler := logHandoffAdmin(next, log.New(&buf, "", 0))
	for _, path := range []string{"/recovery/probe", "/v1/workspaces/ws-local/executions", "/recovery/drain", "/recovery/drain-abort", "/recovery/handoff"} {
		buf.Reset()
		req := httptest.NewRequest(http.MethodPost, path+"?q=private", strings.NewReader("private"))
		req.Header.Set("Authorization", "Bearer private")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusForbidden {
			t.Fatal("response status changed")
		}
		if path == "/recovery/probe" || path == "/v1/workspaces/ws-local/executions" {
			if buf.Len() != 0 {
				t.Error("unexpected non-admin log")
			}
			continue
		}
		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 2 || !strings.HasPrefix(lines[0], path+" start=") || !strings.HasPrefix(lines[1], path+" end=") || !strings.HasSuffix(lines[1], " status=403") || strings.Contains(buf.String(), "private") {
			t.Errorf("unexpected admin log for %s", path)
		}
	}
}
