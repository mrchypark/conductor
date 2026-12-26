package connectors

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBuiltinDeclarativeProvidersLoaded(t *testing.T) {
	cat, err := LoadCatalog()
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}
	for _, name := range []string{"openai", "gemini", "supabase", "vercel", "cloudflare", "resend", "kakao", "tosspayments", "cafe24"} {
		info, err := cat.Info(name)
		if err != nil {
			t.Fatalf("expected builtin provider %q in catalog: %v", name, err)
		}
		if info.BaseURL == "" {
			t.Fatalf("provider %q has empty BaseURL", name)
		}
		if _, ok := cat.DeclarativeMeta(name); !ok {
			t.Fatalf("provider %q missing DeclarativeMeta", name)
		}
	}
}

func TestDeclarativeCredentialValidation(t *testing.T) {
	spec := builtinDeclarative["openai"]
	if err := spec.ValidateCredentials(Credentials{}); err == nil {
		t.Fatal("expected error for missing api_key")
	}
	if err := spec.ValidateCredentials(Credentials{APIKey: "bad-key"}); err == nil {
		t.Fatal("expected pattern mismatch error for bad openai key")
	}
	if err := spec.ValidateCredentials(Credentials{APIKey: "sk-1234567890abcdefghij"}); err != nil {
		t.Fatalf("unexpected error for valid openai key: %v", err)
	}
}

func TestVerifyConnection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/models" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") == "Bearer sk-valid1234567890123456" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"data":[]}`))
			return
		}
		w.Header().Set("Retry-After", "12")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	orig := builtinDeclarative["openai"]
	testSpec := orig
	testSpec.BaseURL = srv.URL
	builtinDeclarative["openai"] = testSpec
	defer func() { builtinDeclarative["openai"] = orig }()

	cat, err := LoadCatalog()
	if err != nil {
		t.Fatalf("LoadCatalog: %v", err)
	}

	res, err := cat.VerifyConnection(context.Background(), "ws1", "openai", Credentials{APIKey: "sk-valid1234567890123456"}, srv.Client())
	if err != nil {
		t.Fatalf("VerifyConnection valid: %v", err)
	}
	if !res.Valid || res.StatusCode != http.StatusOK {
		t.Fatalf("got %+v, want Valid=true 200", res)
	}

	res, err = cat.VerifyConnection(context.Background(), "ws1", "openai", Credentials{APIKey: "sk-other1234567890123456"}, srv.Client())
	if err != nil {
		t.Fatalf("VerifyConnection 429: %v", err)
	}
	if res.Valid || res.StatusCode != http.StatusTooManyRequests || res.RetryAfter != 12*time.Second {
		t.Fatalf("got %+v, want Valid=false 429 RetryAfter=12s", res)
	}
}

func TestExpandTemplateURL(t *testing.T) {
	got, err := expandTemplateURL("https://${mall_id}.cafe24api.com/api/v2", map[string]string{"mall_id": "shop01"})
	if err != nil {
		t.Fatalf("expandTemplateURL: %v", err)
	}
	if got != "https://shop01.cafe24api.com/api/v2" {
		t.Fatalf("got %q", got)
	}
	if _, err := expandTemplateURL("https://${mall_id}.cafe24api.com/api/v2", nil); err == nil || !strings.Contains(err.Error(), "mall_id") {
		t.Fatalf("expected missing mall_id error, got %v", err)
	}
	for _, bad := range []string{"evil.com@attacker", "a.b", "bad/path", "-leading"} {
		if _, err := expandTemplateURL("https://${mall_id}.cafe24api.com/api/v2", map[string]string{"mall_id": bad}); err == nil {
			t.Fatalf("expected hostname injection rejection for %q", bad)
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	if d, ok := ParseRetryAfter("45", now); !ok || d != 45*time.Second {
		t.Fatalf("seconds: got (%v, %v)", d, ok)
	}
	httpDate := now.Add(90 * time.Second).Format(http.TimeFormat)
	if d, ok := ParseRetryAfter(httpDate, now); !ok || d != 90*time.Second {
		t.Fatalf("http-date: got (%v, %v)", d, ok)
	}
	if _, ok := ParseRetryAfter("invalid", now); ok {
		t.Fatal("expected false for invalid Retry-After")
	}
}
