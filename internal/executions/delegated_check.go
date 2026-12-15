package executions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mrchypark/conductor/internal/handlers"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// One trusted deployment binding, never derived from guest input.
type DelegatedCheckConfig struct {
	TokenURL, CheckURL, ClientID, OrganizationID   string
	Workspace, Handler, Version, Operation, Action string
	Resource                                       struct {
		Provider string `json:"provider"`
		Type     string `json:"type"`
		ID       string `json:"id"`
	}
}

type delegatedCheck struct {
	cfg   DelegatedCheckConfig
	oauth clientcredentials.Config
	key   string
	http  http.Client
}

func (s *Service) EnableDelegatedCheck(c DelegatedCheckConfig, secret, key string) error {
	for _, v := range []string{c.ClientID, c.OrganizationID, c.Workspace, c.Handler, c.Version, c.Action, c.Resource.Provider, c.Resource.Type, c.Resource.ID, secret, key} {
		if strings.TrimSpace(v) == "" {
			return errors.New("incomplete delegated check configuration")
		}
	}
	for _, raw := range []string{c.TokenURL, c.CheckURL} {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || !(u.Scheme == "https" || u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()) {
			return errors.New("delegated endpoints require HTTPS or loopback HTTP")
		}
	}
	s.check = &delegatedCheck{cfg: c, key: key, oauth: clientcredentials.Config{ClientID: c.ClientID, ClientSecret: secret, TokenURL: c.TokenURL, AuthStyle: oauth2.AuthStyleInHeader}, http: http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	return nil
}

func delegatedRef(raw json.RawMessage) (string, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return "", false
	}
	v, marked := fields["delegationId"]
	var id string
	if len(fields) != 1 || json.Unmarshal(v, &id) != nil || len(id) > 512 || strings.ContainsAny(id, " \t\n\r") {
		return "", marked
	}
	return id, marked
}

func (s *Service) validBinding(r ExecutionRequest) bool {
	id, marked := delegatedRef(r.SubjectRef)
	if s.check == nil {
		return !marked
	}
	c := s.check.cfg
	return id != "" && r.WorkspaceID == c.Workspace && r.HandlerKey == c.Handler && r.HandlerVersion == c.Version && r.OperationKey == c.Operation && r.SubjectToken == "" && r.DelegationToken == "" && r.CredentialRef == ""
}

// Keep the reference outside the guest request across all attempts.
func (s *Service) attemptGuard(r *ExecutionRequest) func(context.Context) *handlers.Error {
	valid := s.validBinding(*r)
	id, marked := delegatedRef(r.SubjectRef)
	if marked {
		r.SubjectRef = nil
	}
	return func(ctx context.Context) *handlers.Error {
		if !valid || marked && !s.check.allow(ctx, id) {
			return &handlers.Error{Class: "authorization_denied", Message: "delegated execution not authorized"}
		}
		return nil
	}
}

func (d *delegatedCheck) allow(ctx context.Context, id string) bool {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	token, err := d.oauth.Token(context.WithValue(ctx, oauth2.HTTPClient, &d.http))
	if err != nil || !strings.EqualFold(token.TokenType, "Bearer") || !token.Valid() {
		return false
	}
	body, _ := json.Marshal(map[string]any{"delegationId": id, "action": d.cfg.Action, "resource": d.cfg.Resource})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.cfg.CheckURL, bytes.NewReader(body))
	if err != nil {
		return false
	}
	token.SetAuthHeader(req)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Grant-App-Auth-Key", d.key)
	req.Header.Set("X-Organization-ID", d.cfg.OrganizationID)
	resp, err := d.http.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	var result map[string]json.RawMessage
	return err == nil && len(data) <= 65536 && json.Unmarshal(data, &result) == nil && string(result["allowed"]) == "true" && ctx.Err() == nil
}

func (s *Service) bindReference(r *ExecutionRequest) error {
	if !s.validBinding(*r) {
		return &handlers.Error{Class: "validation_failed", Message: "invalid delegated execution binding"}
	}
	if s.check != nil {
		id, _ := delegatedRef(r.SubjectRef)
		r.SubjectRef, _ = json.Marshal(map[string]string{"delegationId": id})
	}
	return nil
}
