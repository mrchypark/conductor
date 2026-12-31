package connectors

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/mrchypark/conductor/internal/handlers"
)

type serviceTransport func(*http.Request) (*http.Response, error)

func (f serviceTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type serviceFixture struct {
	caller         ServiceCaller
	claims         jwt.MapClaims
	envelope       map[string]any
	trace          string
	providerBody   string
	status         int
	deliveryStatus int
}

const serviceInput = `{"operation":"profile"}`

func newServiceFixture(t *testing.T) *serviceFixture {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal("key generation failed")
	}
	b := oauthBinding(time.Now())
	cfg := ServiceOAuth{Issuer: "https://issuer.invalid", ClientID: b.ConsumerClientID, Subject: "mapped-b", Audience: b.Resource, Scope: "goauthy.connections.use"}
	rule := ServiceRule{Operation: "profile", ConnectionRef: "primary", ProviderID: b.ProviderID, AccountID: b.AccountID, Method: "GET", Endpoint: b.Endpoint, ResponseFields: []string{"name"}}
	f := &serviceFixture{
		claims:       jwt.MapClaims{"azp": cfg.ClientID, "sub": cfg.Subject, "aud": []string{cfg.Audience}, "iss": cfg.Issuer, "scope": cfg.Scope, "exp": time.Now().Add(time.Minute).Unix()},
		envelope:     oauthDeliveryMap(b, "synthetic-provider", b.CredentialVersion),
		providerBody: `{"name":"Ada","unlisted":"synthetic-provider"}`, status: 200, deliveryStatus: 200,
	}
	f.caller = ServiceCaller{Connection: ServiceConnection{Ref: rule.ConnectionRef, Revision: 3, Kind: "oauth2", Consumer: cfg, Delivery: b}, Rules: []ServiceRule{rule}, Secret: "synthetic-client",
		KeyFunc: func(*jwt.Token) (any, error) { return pub, nil },
		Check:   func(context.Context, ServiceRule) error { return nil },
		Intent:  func(context.Context, ServiceRule) (string, error) { f.trace += "I"; return "call", nil },
		Complete: func(_ context.Context, id string) error {
			if id != "call" {
				t.Error("wrong call ID")
			}
			f.trace += "C"
			return nil
		},
	}
	var access string
	jar, _ := cookiejar.New(nil)
	client := &http.Client{Jar: jar, Transport: serviceTransport(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("Cookie") != "" || r.Header.Get("X-Grant-App-Auth-Key") != "" || r.Header.Get("X-Organization-ID") != "" {
			t.Fatal("unexpected ambient authentication")
		}
		status := 200
		var body []byte
		switch r.URL.String() {
		case cfg.Issuer + "/oidc/token":
			f.trace += "T"
			user, pass, ok := r.BasicAuth()
			if !ok || user != cfg.ClientID || pass != f.caller.Secret || r.Method != "POST" || r.ParseForm() != nil || r.Form.Get("grant_type") != "client_credentials" || r.Form.Get("scope") != cfg.Scope || r.Form.Get("resource") != cfg.Audience || len(r.Form) != 3 {
				t.Fatal("bad token request")
			}
			var err error
			access, err = jwt.NewWithClaims(jwt.SigningMethodEdDSA, f.claims).SignedString(priv)
			if err != nil {
				t.Fatal("sign failed")
			}
			body, _ = json.Marshal(map[string]string{"access_token": access, "token_type": "Bearer"})
		case cfg.Issuer + "/auth/v1/connection-grants/" + b.GrantID + "/credential":
			f.trace += "D"
			if r.Method != "POST" || r.ContentLength != 0 || r.Header.Get("Authorization") != "Bearer "+access {
				t.Fatal("bad credential request")
			}
			body, _ = json.Marshal(f.envelope)
			status = f.deliveryStatus
		case b.Endpoint:
			f.trace += "P"
			if r.Method != f.caller.Rules[0].Method || r.Header.Get("Authorization") != "Bearer "+f.envelope["access_token"].(string) {
				t.Fatal("bad provider request")
			}
			if r.Body != nil {
				got, _ := io.ReadAll(r.Body)
				if string(got) != string(f.caller.Rules[0].Body) {
					t.Fatal("body changed")
				}
			}
			status = f.status
			if status == 0 {
				return nil, io.ErrUnexpectedEOF
			}
			body = []byte(f.providerBody)
		default:
			t.Fatal("unexpected destination")
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(string(body))), Header: http.Header{"Set-Cookie": {"state=private; Path=/"}, "Location": {"https://other.invalid"}}}, nil
	})}
	f.caller.Authority, f.caller.Provider = client, client
	return f
}

func TestServiceBothRunners(t *testing.T) {
	f := newServiceFixture(t)
	out, err := f.caller.Invoke(t.Context(), handlers.Request{HandlerKey: "connector.invoke", HandlerVersion: "2", OperationKey: "profile", Input: json.RawMessage(serviceInput)})
	if err != nil || string(out.Output) != `{"name":"Ada"}` || f.trace != "TDIPC" {
		t.Fatal("invoke failed", err, f.trace)
	}
	h, err := handlers.NewStarlarkHandler(handlers.StarlarkSpec{Manifest: handlers.Manifest{Key: "example", Version: "1"}, Source: []byte(`def run(input):
    return [connector.call(input), connector.call(input)]
`)})
	if err != nil {
		t.Fatal(err)
	}
	ctx := handlers.WithHostConnector(t.Context(), f.caller.Call)
	out, err = h.Execute(ctx, handlers.Request{Input: json.RawMessage(serviceInput)})
	if err != nil || string(out.Output) != `[{"name":"Ada"},{"name":"Ada"}]` || f.trace != "TDIPCTDIPCTDIPC" {
		t.Fatal("starlark failed", err, f.trace)
	}
}

func TestServiceMismatch(t *testing.T) {
	for key, bad := range map[string]any{"iss": "other", "sub": "other", "azp": "other", "client_id": "other", "scope": "other", "aud": []string{"other"}, "exp": 1, "resource": "grant"} {
		t.Run(key, func(t *testing.T) {
			f := newServiceFixture(t)
			f.claims[key] = bad
			f.expect(t, ErrServiceDelivery, "T")
		})
	}
	f := newServiceFixture(t)
	f.claims["aud"] = []string{f.caller.Connection.Consumer.Audience, "grant"}
	f.expect(t, ErrServiceDelivery, "T")
	f = newServiceFixture(t)
	f.caller.KeyFunc = func(*jwt.Token) (any, error) { return make(ed25519.PublicKey, ed25519.PublicKeySize), nil }
	f.expect(t, ErrServiceDelivery, "T")
	for key, bad := range map[string]any{"kind": "api_key", "grant_id": "other", "provider_id": "other", "account_id": "other", "connection_generation": "other", "credential_version": 1, "scopes": []string{"extra"}, "token_expires_at_unix_ms": 1, "consent_expires_at_unix_ms": 1, "refresh_token": "unexpected"} {
		t.Run(key, func(t *testing.T) {
			f := newServiceFixture(t)
			f.envelope[key] = bad
			f.expect(t, ErrServiceDelivery, "TD")
		})
	}
}

func (f *serviceFixture) expect(t *testing.T, want error, trace string) {
	t.Helper()
	got, err := f.caller.Call(t.Context(), json.RawMessage(serviceInput))
	if !errors.Is(err, want) || got != nil || f.trace != trace || strings.Contains(err.Error(), "synthetic") {
		t.Fatalf("unexpected outcome, trace %s", f.trace)
	}
}

func TestServiceRejectOverrides(t *testing.T) {
	f := newServiceFixture(t)
	for _, input := range []string{`{"operation":"raw"}`, `{"operation":"profile","operation":"profile"}`, `{"Operation":"profile"}`, `{"operation":"profile","headers":{}}`, `{"operation":"profile","url":"https://other.invalid"}`, `{"operation":"profile","body":{}}`, `{"operation":"profile","method":"POST"}`, `{"operation":"profile","account_id":"other"}`} {
		if _, err := f.caller.Call(t.Context(), []byte(input)); !errors.Is(err, ErrServiceDenied) || f.trace != "" {
			t.Fatal("accepted unregistered input")
		}
	}
	f.caller.Connection.Kind = "proxy"
	f.expect(t, ErrServiceUnsupported, "")
	f = newServiceFixture(t)
	f.caller.Connection.Delivery.ConsumerClientID = "other"
	f.expect(t, ErrServiceDenied, "")
	f = newServiceFixture(t)
	f.caller.Rules[0].Endpoint = "https://other.invalid"
	f.expect(t, ErrServiceDenied, "")
	f = newServiceFixture(t)
	f.caller.Rules[0].Body = json.RawMessage("{}")
	f.expect(t, ErrServiceDenied, "")
}

func TestServiceFencing(t *testing.T) {
	for _, trace := range []string{"", "T", "TD", "TDI", "TDIPC"} {
		f := newServiceFixture(t)
		f.caller.Check = func(context.Context, ServiceRule) error {
			if trace == f.trace {
				return ErrServiceDenied
			}
			return nil
		}
		if trace == "TDIPC" {
			if _, err := f.caller.Call(t.Context(), []byte(serviceInput)); err != nil {
				t.Fatal(err)
			}
		}
		f.expect(t, ErrServiceDenied, trace)
	}
	f := newServiceFixture(t)
	f.deliveryStatus = 403
	f.expect(t, ErrServiceDelivery, "TD")
	f = newServiceFixture(t)
	f.status = 307
	f.expect(t, ErrServiceProvider, "TDIP")
	f = newServiceFixture(t)
	f.status = 503
	f.expect(t, ErrServiceTemporary, "TDIP")
	f = newServiceFixture(t)
	f.providerBody = `{"name":"Bearer synthetic\u002dprovider"}`
	f.expect(t, ErrServiceProvider, "TDIPC")
	f = newServiceFixture(t)
	f.caller.Rules[0].Method = "POST"
	f.caller.Rules[0].Body = json.RawMessage(`{"pinned":true}`)
	f.status = 0
	f.expect(t, ErrServiceUnknown, "TDIP")
}

func TestServiceAccountIsolation(t *testing.T) {
	f := newServiceFixture(t)
	for _, account := range []string{"first", "second"} {
		f.caller.Connection.Delivery.AccountID = account
		f.caller.Rules[0].AccountID = account
		f.envelope["account_id"] = account
		f.envelope["access_token"] = "synthetic-" + account
		if _, err := f.caller.Call(t.Context(), []byte(serviceInput)); err != nil {
			t.Fatal("account call failed", err)
		}
	}
	if f.trace != "TDIPCTDIPC" {
		t.Fatal("authority was reused")
	}
}

func TestServiceConsentExpiry(t *testing.T) {
	f := newServiceFixture(t)
	c := &f.caller.Connection
	c.Delivery.ConsentExpiresAtUnixMS = time.Now().Add(-time.Minute).UnixMilli()
	if err := ValidateServiceConnection(*c, f.caller.Rules); err != nil {
		t.Fatal("expired consent invalidated registration structure")
	}
	f.expect(t, ErrServiceDelivery, "")
	for _, expiry := range []int64{0, -1} {
		c.Delivery.ConsentExpiresAtUnixMS = expiry
		if !errors.Is(ValidateServiceConnection(*c, f.caller.Rules), ErrServiceDenied) {
			t.Fatal("accepted missing or invalid consent expiry")
		}
	}
}

func TestServiceResponseBodyFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		body  io.Reader
		want  error
		trace string
	}{
		{"read interrupted", iotest.ErrReader(io.ErrUnexpectedEOF), ErrServiceTemporary, "TDIP"},
		{"write interrupted", iotest.ErrReader(io.ErrUnexpectedEOF), ErrServiceUnknown, "TDIP"},
		{"oversized", strings.NewReader(strings.Repeat("x", 1<<20)), ErrServiceProvider, "TDIP"},
		{"malformed", strings.NewReader(""), ErrServiceProvider, "TDIPC"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newServiceFixture(t)
			if tc.want == ErrServiceUnknown {
				f.caller.Rules[0].Method = http.MethodPost
				f.caller.Rules[0].Body = json.RawMessage("{}")
			}
			f.caller.Provider = &http.Client{Transport: serviceTransport(func(*http.Request) (*http.Response, error) {
				f.trace += "P"
				body := io.MultiReader(strings.NewReader("{"), tc.body)
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body)}, nil
			})}
			out, err := f.caller.Call(t.Context(), []byte(serviceInput))
			if out != nil || !errors.Is(err, tc.want) || errors.Is(err, ErrServiceTemporary) != (tc.want == ErrServiceTemporary) || f.trace != tc.trace {
				t.Fatalf("unexpected body failure classification, trace %s", f.trace)
			}
		})
	}
}

func TestServiceCancelAndExpiry(t *testing.T) {
	f := newServiceFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.caller.Check = func(context.Context, ServiceRule) error {
		if f.trace == "TD" {
			cancel()
		}
		return nil
	}
	if _, err := f.caller.Call(ctx, []byte(serviceInput)); !errors.Is(err, context.Canceled) || f.trace != "TD" {
		t.Fatal("cancel did not fence delivery")
	}
	f = newServiceFixture(t)
	until := time.Now().Add(150 * time.Millisecond)
	f.envelope["token_expires_at_unix_ms"] = until.UnixMilli()
	f.caller.Intent = func(context.Context, ServiceRule) (string, error) {
		f.trace += "I"
		time.Sleep(time.Until(until))
		return "call", nil
	}
	f.expect(t, ErrServiceDelivery, "TDI")
}

func TestServiceWriteFences(t *testing.T) {
	for _, stage := range []string{"mode", "intent", "complete", "success"} {
		t.Run(stage, func(t *testing.T) {
			f := newServiceFixture(t)
			f.caller.Rules[0].Method = "POST"
			f.caller.Rules[0].Body = json.RawMessage(`{"pinned":true}`)
			switch stage {
			case "mode":
				f.caller.Check = func(_ context.Context, r ServiceRule) error {
					if r.Write() {
						return ErrServiceDenied
					}
					return nil
				}
				f.expect(t, ErrServiceDenied, "")
			case "intent":
				f.caller.Intent = func(context.Context, ServiceRule) (string, error) { return "", ErrServiceDenied }
				f.expect(t, ErrServiceDenied, "TD")
			case "complete":
				f.caller.Complete = func(context.Context, string) error { return ErrServiceDenied }
				f.expect(t, ErrServiceUnknown, "TDIP")
			case "success":
				if _, err := f.caller.Call(t.Context(), []byte(serviceInput)); err != nil || f.trace != "TDIPC" {
					t.Fatal("write not confirmed")
				}
			}
		})
	}
}

func TestServiceInvokeRejectsOperationMismatch(t *testing.T) {
	f := newServiceFixture(t)
	_, err := f.caller.Invoke(t.Context(), handlers.Request{
		HandlerKey: "connector.invoke", HandlerVersion: "2",
		OperationKey: "other", Input: json.RawMessage(serviceInput),
	})
	if err != ErrServiceDenied || f.trace != "" {
		t.Fatalf("expected denial before external calls, got %v trace=%q", err, f.trace)
	}
}
