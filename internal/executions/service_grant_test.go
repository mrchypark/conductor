package executions

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestServiceGrantAttempt(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	const allow = `{"results":[{"allowed":true,"reason":"role"}],"pepPolicyRevision":3}`
	for _, tc := range []struct {
		name, action, subject string
		aud                   any
		status                int
		response              string
		want                  error
		tokens, checks        int32
	}{
		{"default", "", "subject-a", "grant", 200, allow, nil, 1, 1},
		{"qualified", "conductor.function.execute", "principal", "grant", 200, allow, nil, 1, 1},
		{"other provider", "other.function.execute", "subject-a", "grant", 200, allow, ErrServiceDenied, 0, 0},
		{"other action", "conductor.connection.use", "subject-a", "grant", 200, allow, ErrServiceDenied, 0, 0},
		{"worker", "", "worker", "grant", 200, allow, ErrServiceDenied, 1, 0},
		{"wrong audience", "", "subject-a", "delivery", 200, allow, ErrServiceDenied, 1, 0},
		{"multiple audiences", "", "subject-a", []string{"grant", "delivery"}, 200, allow, ErrServiceDenied, 1, 0},
		{"unavailable", "", "subject-a", "grant", 503, allow, ErrServiceUnavailable, 1, 1},
		{"forbidden", "", "subject-a", "grant", 403, allow, ErrServiceDenied, 1, 1},
		{"redirect", "", "subject-a", "grant", 307, allow, ErrServiceDenied, 1, 1},
		{"denied", "", "subject-a", "grant", 200, `{"results":[{"allowed":false}]}`, ErrServiceDenied, 1, 1},
		{"missing", "", "subject-a", "grant", 200, `{"results":[]}`, ErrServiceDenied, 1, 1},
		{"duplicate", "", "subject-a", "grant", 200, `{"results":[{"allowed":false,"allowed":true}]}`, ErrServiceDenied, 1, 1},
		{"extra", "", "subject-a", "grant", 200, `{"results":[{"allowed":true},{"allowed":true}]}`, ErrServiceDenied, 1, 1},
		{"error", "", "subject-a", "grant", 200, `{"results":[{"allowed":true,"error":"failed"}]}`, ErrServiceDenied, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := signedTestBinding()
			if tc.name == "qualified" {
				b.GrantSubject = b.GrantClientID
			}
			var tokens, checks atomic.Int32
			var srv *httptest.Server
			srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.RawQuery != "" || r.Header.Get("Cookie") != "" {
					t.Error("unexpected request")
				}
				switch r.URL.Path {
				case "/oidc/token":
					tokens.Add(1)
					id, secret, ok := r.BasicAuth()
					if !ok || id != b.GrantClientID || secret != "fixture" || r.Header.Get("X-Grant-App-Auth-Key") != "" || r.ParseForm() != nil || r.PostForm.Encode() != "grant_type=client_credentials&resource=grant&scope=goauthy.read" {
						t.Error("invalid OAuth request")
					}
					token, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{"iss": srv.URL, "azp": b.GrantClientID, "aud": tc.aud, "sub": tc.subject, "exp": time.Now().Add(time.Minute).Unix()}).SignedString(priv)
					if err != nil {
						t.Error("sign")
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]string{"token_type": "Bearer", "access_token": token})
				case "/api/v2/providers/conductor/authz/batch-check":
					checks.Add(1)
					if r.Header.Get("X-Grant-App-Auth-Key") != "test-pep" || r.Header.Get("X-Organization-ID") != "org" || len(r.Header.Get("Authorization")) <= len("Bearer ") {
						t.Error("missing authentication")
					}
					action := tc.action
					if action == "" {
						action = "function.execute"
					}
					var got, want any
					if json.NewDecoder(r.Body).Decode(&got) != nil || json.Unmarshal([]byte(`{"checks":[{"action":"`+action+`","resource":{"provider":"conductor","type":"function","id":"report@3"}}]}`), &want) != nil || !reflect.DeepEqual(got, want) {
						t.Error("unexpected checks")
					}
					w.Header().Set("Location", "/blocked")
					w.WriteHeader(tc.status)
					_, _ = io.WriteString(w, tc.response)
				default:
					t.Error("unexpected endpoint")
				}
			}))
			defer srv.Close()
			b.GrantIssuer = srv.URL
			g := ServiceGrant{ActionID: tc.action, Issuer: srv.URL, Audience: "grant", ProviderID: "conductor", BaseURL: srv.URL, PEPKey: "test-pep", ClientSecrets: map[string]string{b.GrantClientID: "fixture"}, HTTP: srv.Client(), KeyFunc: func(*jwt.Token) (any, error) { return pub, nil }}
			for range 2 {
				if err := g.Authorize(context.Background(), b); err != tc.want {
					t.Fatalf("decision %v, want %v", err, tc.want)
				}
			}
			if tokens.Load() != 2*tc.tokens || checks.Load() != 2*tc.checks {
				t.Fatalf("unexpected token/check counts: %d/%d", tokens.Load(), checks.Load())
			}
		})
	}
}
