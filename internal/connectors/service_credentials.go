package connectors

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/mrchypark/conductor/internal/handlers"
)

// ValidateServiceConnection checks registration structure only. An expired
// consent blocks its own calls, not the rest of the signed snapshot.
func ValidateServiceConnection(c ServiceConnection, rules []ServiceRule) error {
	if c.Kind != "oauth2" {
		return ErrServiceUnsupported
	}
	b := c.Delivery
	if !validServiceOAuth(c.Consumer) || c.Consumer.Scope != "goauthy.connections.use" || c.Consumer.ClientID != b.ConsumerClientID || c.Consumer.Audience != b.Resource || c.Revision < 1 || b.CredentialVersion < 1 || b.ConsentExpiresAtUnixMS <= 0 || len(rules) == 0 {
		return ErrServiceDenied
	}
	for _, id := range []string{c.Ref, b.GrantID, b.ProviderID, b.AccountID, b.ConnectionGeneration, b.OwnerSubject} {
		if !oauthBearer(id) {
			return ErrServiceDenied
		}
	}
	if _, ok := oauthScopes(b.Scopes); !ok || b.GrantID == "." || b.GrantID == ".." || strings.ContainsAny(b.GrantID, "/%\\") {
		return ErrServiceDenied
	}
	endpoint, err := oauthHTTPS(b.Endpoint)
	if err != nil || endpoint.Hostname() == "" || strings.ContainsAny(endpoint.Path, "\\%") || path.Clean(endpoint.Path+"/") != strings.TrimSuffix(endpoint.Path, "/") && endpoint.Path != "/" && endpoint.Path != "" {
		return ErrServiceDenied
	}
	seen := map[string]bool{}
	for _, r := range rules {
		if !oauthBearer(r.Operation) || seen[r.Operation] || r.ConnectionRef != c.Ref || r.ProviderID != b.ProviderID || r.AccountID != b.AccountID || r.Endpoint != b.Endpoint {
			return ErrServiceDenied
		}
		seen[r.Operation] = true
		switch r.Method {
		case http.MethodGet, http.MethodDelete:
			if len(r.Body) != 0 {
				return ErrServiceDenied
			}
		case http.MethodPost, http.MethodPut, http.MethodPatch:
			if _, ok := serviceObject(r.Body); !ok {
				return ErrServiceDenied
			}
		default:
			return ErrServiceDenied
		}
		fields := map[string]bool{}
		for _, name := range r.ResponseFields {
			if !oauthBearer(name) || fields[name] {
				return ErrServiceDenied
			}
			fields[name] = true
		}
	}
	return nil
}

func (s ServiceCaller) check(ctx context.Context, r ServiceRule) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.Check(ctx, r); err != nil {
		return err
	}
	if s.Connection.Delivery.ConsentExpiresAtUnixMS <= time.Now().UnixMilli() {
		return ErrServiceDelivery
	}
	return ctx.Err()
}

// ParseServiceOperation accepts only a single, nonempty operation field.
func ParseServiceOperation(input json.RawMessage) (string, error) {
	fields, ok := serviceObject(input)
	var op string
	if !ok || len(fields) != 1 || json.Unmarshal(fields["operation"], &op) != nil || op == "" {
		return "", ErrServiceDenied
	}
	return op, nil
}

// Call is the service-only entry for both connector.invoke@2 and
// handlers.WithHostConnector. No guest-provided URL, body or credentials.
func (s ServiceCaller) Call(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	if s.Check == nil || s.Intent == nil || s.Complete == nil {
		return nil, ErrServiceDenied
	}
	if err := ValidateServiceConnection(s.Connection, s.Rules); err != nil {
		return nil, err
	}
	op, err := ParseServiceOperation(input)
	if err != nil {
		return nil, err
	}
	for _, r := range s.Rules {
		if r.Operation == op {
			r.Body = bytes.Clone(r.Body)
			r.ResponseFields = slices.Clone(r.ResponseFields)
			return s.invoke(ctx, r)
		}
	}
	return nil, ErrServiceDenied
}

func (s ServiceCaller) invoke(ctx context.Context, r ServiceRule) (json.RawMessage, error) {
	client, err := serviceHTTP(s.Provider)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, r.Endpoint, bytes.NewReader(r.Body))
	if err != nil {
		return nil, ErrServiceDenied
	}
	req.GetBody = nil
	if len(r.Body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	if err := s.check(ctx, r); err != nil {
		return nil, err
	}
	v, bearer, err := s.credential(ctx, r)
	if err != nil {
		return nil, err
	}
	if err := s.check(ctx, r); err != nil {
		return nil, err
	}
	if !serviceLive(v) {
		return nil, ErrServiceDelivery
	}
	id, err := s.Intent(ctx, r)
	if err != nil {
		return nil, err
	}
	if id == "" {
		return nil, ErrServiceDenied
	}
	req.Header.Set("Authorization", "Bearer "+v.AccessToken)
	if err := s.check(ctx, r); err != nil {
		return nil, err
	}
	if !serviceLive(v) {
		return nil, ErrServiceDelivery
	}
	body, err := serviceResponse(client, req, ErrServiceProvider, 1<<20)
	if err != nil {
		if r.Write() {
			return nil, ErrServiceUnknown
		}
		return nil, err
	}
	if err := s.Complete(ctx, id); err != nil {
		if r.Write() {
			return nil, ErrServiceUnknown
		}
		return nil, err
	}
	return serviceProjection(body, r.ResponseFields, v.AccessToken, bearer, s.Secret)
}

func serviceProjection(raw []byte, names []string, secrets ...string) (json.RawMessage, error) {
	if len(names) == 0 {
		return json.RawMessage("{}"), nil
	}
	fields, ok := serviceObject(raw)
	if !ok {
		return nil, ErrServiceProvider
	}
	result := map[string]json.RawMessage{}
	for _, name := range names {
		val := fields[name]
		if len(val) == 0 || val[0] == '{' || val[0] == '[' {
			return nil, ErrServiceProvider
		}
		decoded := string(val)
		if val[0] == '"' && json.Unmarshal(val, &decoded) != nil {
			return nil, ErrServiceProvider
		}
		for _, secret := range secrets {
			if strings.Contains(decoded, secret) {
				return nil, ErrServiceProvider
			}
		}
		result[name] = val
	}
	return json.Marshal(result)
}

// Invoke binds the normal handler signature without using the general catalog.
func (s ServiceCaller) Invoke(ctx context.Context, req handlers.Request) (handlers.Result, error) {
	if req.HandlerKey != "connector.invoke" || req.HandlerVersion != "2" || req.ConnectionID != "" || req.CredentialRef != "" || req.CredentialRevision != 0 {
		return handlers.Result{}, ErrServiceDenied
	}
	op, err := ParseServiceOperation(req.Input)
	if err != nil || op != req.OperationKey {
		return handlers.Result{}, ErrServiceDenied
	}
	out, err := s.Call(ctx, req.Input)
	return handlers.Result{Output: out}, err
}
