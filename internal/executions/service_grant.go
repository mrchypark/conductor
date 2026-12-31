package executions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	strict "github.com/go-json-experiment/json"
	"github.com/golang-jwt/jwt/v5"
	"github.com/mrchypark/conductor/internal/connectors"
)

// ServiceGrant is configured by the host. KeyFunc must use only the pinned
// issuer's keys. TokenURL, if set, must be the issuer's /oidc/token endpoint.
type ServiceGrant struct {
	ActionID                                        string
	TokenURL, BaseURL, ProviderID, Audience, Issuer string
	PEPKey                                          string            `json:"-"`
	ClientSecrets                                   map[string]string `json:"-"`
	KeyFunc                                         jwt.Keyfunc       `json:"-"`
	HTTP                                            *http.Client      `json:"-"`
}

var _ ServiceAuthorizer = ServiceGrant{}

func (g ServiceGrant) Authorize(ctx context.Context, b ServiceBinding) error {
	action := g.ActionID
	if action == "" {
		action = "function.execute"
	}
	if action != "function.execute" && action != g.ProviderID+".function.execute" {
		return ErrServiceDenied
	}
	base, err := url.Parse(g.BaseURL)
	if err != nil || base.Scheme != "https" || base.Hostname() == "" || base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" ||
		!serviceNames(g.ProviderID, g.PEPKey, g.Issuer, g.Audience, b.ResourceID, b.OrganizationID, b.GrantClientID, b.GrantSubject, b.GrantScope) ||
		strings.ContainsAny(g.ProviderID, "/\\?#%") || g.ProviderID == "." || g.ProviderID == ".." ||
		g.TokenURL != "" && g.TokenURL != strings.TrimRight(g.Issuer, "/")+"/oidc/token" ||
		b.GrantIssuer != g.Issuer || b.GrantAudience != g.Audience || b.GrantClientID == b.Connection.Consumer.ClientID || b.GrantAudience == b.Connection.Consumer.Audience ||
		!time.Now().Before(b.ExpiresAt) {
		return ErrServiceDenied
	}

	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cfg := connectors.ServiceOAuth{Issuer: g.Issuer, ClientID: b.GrantClientID, Subject: b.GrantSubject, Audience: g.Audience, Scope: b.GrantScope}
	token, err := connectors.ServiceClientCredentials(ctx, cfg, g.ClientSecrets[b.GrantClientID], g.HTTP, g.KeyFunc)
	if err != nil {
		if errors.Is(err, connectors.ErrServiceTemporary) || ctx.Err() != nil {
			return ErrServiceUnavailable
		}
		return ErrServiceDenied
	}

	body, err := json.Marshal(map[string]any{"checks": []any{map[string]any{
		"action": action, "resource": map[string]string{"provider": g.ProviderID, "type": "function", "id": b.ResourceID},
	}}})
	if err != nil || !time.Now().Before(b.ExpiresAt) {
		return ErrServiceDenied
	}
	endpoint := strings.TrimRight(g.BaseURL, "/") + "/api/v2/providers/" + url.PathEscape(g.ProviderID) + "/authz/batch-check"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return ErrServiceDenied
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("X-Organization-ID", b.OrganizationID)
	req.Header.Set("X-Grant-App-Auth-Key", g.PEPKey)
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if g.HTTP != nil {
		client.Transport = g.HTTP.Transport
		client.Timeout = g.HTTP.Timeout
	}
	resp, err := client.Do(req)
	if err != nil {
		return ErrServiceUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 || resp.StatusCode == 429 || resp.StatusCode == 408 {
		return ErrServiceUnavailable
	}
	if resp.StatusCode != http.StatusOK {
		return ErrServiceDenied
	}

	const limit = 64 << 10
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || ctx.Err() != nil {
		return ErrServiceUnavailable
	}
	if len(raw) > limit || !serviceAllowed(raw) || !time.Now().Before(b.ExpiresAt) {
		return ErrServiceDenied
	}
	return nil
}

func serviceAllowed(raw []byte) bool {
	var decision struct {
		Error   json.RawMessage `json:"error"`
		Results []struct {
			Allowed bool            `json:"allowed"`
			Error   json.RawMessage `json:"error"`
		} `json:"results"`
	}
	return strict.Unmarshal(raw, &decision) == nil && decision.Error == nil && len(decision.Results) == 1 &&
		decision.Results[0].Error == nil && decision.Results[0].Allowed
}
