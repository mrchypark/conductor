package persistence

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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
			(&DB{db: host}).WithGuardProbe(next).ServeHTTP(w, req)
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
	(&DB{}).WithGuardProbe(next).ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	if w.Code != 204 {
		t.Fatal("non-managed listener intercepted probe")
	}
}
