package connectors

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/go-json-experiment/json/jsontext"
	"github.com/golang-jwt/jwt/v5"
)

// Decode exact field names. In particular a repeated operation or JWT claim
// must never be resolved by choosing the last occurrence.
func serviceObject(raw []byte) (map[string]json.RawMessage, bool) {
	var m map[string]json.RawMessage
	if !jsontext.Value(raw).IsValid() || json.Unmarshal(raw, &m) != nil || m == nil {
		return nil, false
	}
	return m, true
}

func serviceHTTP(client *http.Client) (*http.Client, error) {
	c, err := oauthHTTPClient(client)
	if err != nil {
		return nil, ErrServiceDenied
	}
	if t, ok := c.Transport.(*http.Transport); ok {
		t.DisableKeepAlives = true
		t.TLSClientConfig.ClientSessionCache = nil
		t.Proxy = nil
	}
	return c, nil
}

func serviceResponse(client *http.Client, req *http.Request, rejected error, limit int64) ([]byte, error) {
	resp, err := client.Do(req)
	if err != nil {
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		return nil, errors.Join(rejected, ErrServiceTemporary)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 || resp.StatusCode == 429 || resp.StatusCode == 408 {
		return nil, errors.Join(rejected, ErrServiceTemporary)
	}
	if resp.StatusCode != 200 && !(rejected == ErrServiceProvider && (resp.StatusCode == 201 || resp.StatusCode == 204)) {
		return nil, rejected
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if int64(len(b)) > limit {
		return nil, rejected
	}
	if err != nil {
		if req.Context().Err() != nil {
			return nil, req.Context().Err()
		}
		return nil, errors.Join(rejected, ErrServiceTemporary)
	}
	return b, nil
}

func validServiceOAuth(cfg ServiceOAuth) bool {
	_, err := oauthHTTPS(cfg.Issuer)
	return err == nil && oauthBearer(cfg.Subject) && oauthBearer(cfg.ClientID) && !strings.Contains(cfg.ClientID, ":") && oauthBearer(cfg.Audience) && oauthBearer(cfg.Scope)
}

// ServiceClientCredentials obtains a fresh, single-resource token. keyFunc
// must resolve keys from the operator-pinned issuer, never from JWT URLs.
func ServiceClientCredentials(ctx context.Context, cfg ServiceOAuth, secret string, client *http.Client, keyFunc jwt.Keyfunc) (string, error) {
	if !validServiceOAuth(cfg) || secret == "" || keyFunc == nil {
		return "", ErrServiceDenied
	}
	c, err := serviceHTTP(client)
	if err != nil {
		return "", err
	}
	form := url.Values{"grant_type": {"client_credentials"}, "resource": {cfg.Audience}, "scope": {cfg.Scope}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(cfg.Issuer, "/")+"/oidc/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", ErrServiceDenied
	}
	req.SetBasicAuth(cfg.ClientID, secret)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	body, err := serviceResponse(c, req, ErrServiceDelivery, 64<<10)
	if err != nil {
		return "", err
	}
	data, ok := serviceObject(body)
	var access, typ, scope string
	if !ok || json.Unmarshal(data["access_token"], &access) != nil || !oauthBearer(access) || json.Unmarshal(data["token_type"], &typ) != nil || !strings.EqualFold(typ, "Bearer") || data["refresh_token"] != nil {
		return "", ErrServiceDelivery
	}
	if raw := data["scope"]; raw != nil && (json.Unmarshal(raw, &scope) != nil || scope != cfg.Scope) {
		return "", ErrServiceDelivery
	}
	parts := strings.Split(access, ".")
	if len(parts) != 3 {
		return "", ErrServiceDelivery
	}
	for _, part := range parts[:2] {
		raw, err := base64.RawURLEncoding.DecodeString(part)
		if _, ok := serviceObject(raw); err != nil || !ok {
			return "", ErrServiceDelivery
		}
	}
	tok, err := jwt.Parse(access, keyFunc, jwt.WithValidMethods([]string{"RS256", "ES256", "EdDSA", "PS256"}), jwt.WithExpirationRequired(), jwt.WithIssuer(cfg.Issuer), jwt.WithSubject(cfg.Subject), jwt.WithAudience(cfg.Audience))
	if err != nil || !tok.Valid {
		return "", ErrServiceDelivery
	}
	claims := tok.Claims.(jwt.MapClaims)
	aud, err := claims.GetAudience()
	if err != nil || len(aud) != 1 || claims["azp"] != cfg.ClientID {
		return "", ErrServiceDelivery
	}
	for key, want := range map[string]string{"scope": cfg.Scope, "client_id": cfg.ClientID, "resource": cfg.Audience, "grant_type": "client_credentials"} {
		if v, present := claims[key]; present && v != want {
			return "", ErrServiceDelivery
		}
	}
	return access, nil
}

// B is authenticated by the signed token and the consumer-specific grant.
// The delivery wire format has no subject or consumer echo.
func (s ServiceCaller) credential(ctx context.Context, r ServiceRule) (deliveredOAuth, string, error) {
	var empty deliveredOAuth
	b := s.Connection.Delivery
	cfg := s.Connection.Consumer
	client, err := serviceHTTP(s.Authority)
	if err != nil {
		return empty, "", err
	}
	bearer, err := ServiceClientCredentials(ctx, cfg, s.Secret, s.Authority, s.KeyFunc)
	if err != nil {
		return empty, "", err
	}
	endpoint := strings.TrimRight(cfg.Issuer, "/") + "/auth/v1/connection-grants/" + url.PathEscape(b.GrantID) + "/credential"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return empty, "", ErrServiceDenied
	}
	req.Header.Set("Authorization", "Bearer "+bearer)
	if err := s.check(ctx, r); err != nil {
		return empty, "", err
	}
	body, err := serviceResponse(client, req, ErrServiceDelivery, 64<<10)
	if err != nil {
		return empty, "", err
	}
	v, err := decodeDeliveredOAuth(body)
	scopes, ok := oauthScopes(v.Scopes)
	want, _ := oauthScopes(b.Scopes)
	if err != nil || !ok || !slices.Equal(scopes, want) || v.Kind != "oauth2" || v.TokenType != "Bearer" || !oauthBearer(v.AccessToken) || v.AccessToken == bearer || v.AccessToken == s.Secret || v.GrantID != b.GrantID || v.ProviderID != b.ProviderID || v.AccountID != b.AccountID || v.Generation != b.ConnectionGeneration || v.Version < b.CredentialVersion || v.ConsentExpiry != b.ConsentExpiresAtUnixMS || !serviceLive(v) {
		return empty, "", ErrServiceDelivery
	}
	return v, bearer, nil
}

func serviceLive(v deliveredOAuth) bool {
	now := time.Now().UnixMilli()
	return v.TokenExpiry > now && v.ConsentExpiry > now
}
