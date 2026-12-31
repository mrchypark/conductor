package executions

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	strict "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
	"github.com/mrchypark/conductor/internal/connectors"
)

type ServiceBinding struct {
	SnapshotGeneration int64                        `json:"-"`
	GrantAudience      string                       `json:"grant_audience"`
	GrantScope         string                       `json:"grant_scope"`
	OrganizationID     string                       `json:"organization_id"`
	Workspace          string                       `json:"workspace"`
	Submitter          string                       `json:"submitter"`
	ServiceAccount     string                       `json:"service_account"`
	ScheduleID         string                       `json:"schedule_id"`
	Ref                string                       `json:"binding_ref"`
	Revision           int64                        `json:"binding_revision"`
	ExpiresAt          time.Time                    `json:"expires_at"`
	MaxAgeSeconds      int64                        `json:"max_age_seconds"`
	Handler            string                       `json:"handler"`
	HandlerVersion     string                       `json:"handler_version"`
	Operation          string                       `json:"operation"`
	Input              json.RawMessage              `json:"input"`
	Source             string                       `json:"source,omitempty"`
	FunctionHash       string                       `json:"function_hash"`
	ResourceID         string                       `json:"resource_id"`
	FunctionRules      []connectors.ServiceRule     `json:"function_rules"`
	Rules              []connectors.ServiceRule     `json:"rules"`
	Connection         connectors.ServiceConnection `json:"connection"`
	GrantIssuer        string                       `json:"grant_issuer"`
	GrantClientID      string                       `json:"grant_client_id"`
	GrantSubject       string                       `json:"grant_subject"`
}

type ServiceBindings interface {
	Ready(context.Context) error
	Lookup(context.Context, string, string, string, string, int64) (ServiceBinding, error) // org, workspace, submitter, ref, revision
}

type ServiceSnapshot struct {
	Issuer     string           `json:"iss"`
	Audience   string           `json:"aud"`
	Generation int64            `json:"generation"`
	IssuedAt   time.Time        `json:"issued_at"`
	ExpiresAt  time.Time        `json:"expires_at"`
	Bindings   []ServiceBinding `json:"bindings"`
}

type SignedServiceBindings struct {
	mu                            sync.Mutex
	pins                          map[servicePin]pinValue
	Path, Issuer, Audience, KeyID string
	PublicKey                     ed25519.PublicKey
	Observe                       func(context.Context, int64, string) error
	// PersistPins atomically fences the publication and its historical pins
	// before Observe checks the shared high-water mark.
	PersistPins func(context.Context, int64, string, map[string]string) error
}

// ContentHash commits to the immutable function, including its maximum request
// policy. Schedule-specific input and narrowed rules are pinned by Digest.
func (b ServiceBinding) ContentHash() string {
	return serviceHash([]any{b.Handler, b.HandlerVersion, b.Source, b.Operation, b.FunctionRules})
}

func (b ServiceBinding) Digest() string { return serviceHash(b) }

func serviceHash(value any) string {
	raw, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	return serviceSHA(raw)
}

func serviceSHA(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func serviceNames(names ...string) bool {
	for _, v := range names {
		if v == "" || strings.TrimSpace(v) != v || strings.ContainsAny(v, "\x00\r\n") {
			return false
		}
	}
	return true
}

func (b ServiceBinding) validHandlerInput() bool {
	if b.Handler != "connector.invoke" {
		return true
	}
	op, err := connectors.ParseServiceOperation(b.Input)
	return b.HandlerVersion == "2" && b.Source == "" && err == nil && op == b.Operation
}

func (b ServiceBinding) valid() bool {
	c := b.Connection
	if !serviceNames(b.OrganizationID, b.Workspace, b.Submitter, b.ServiceAccount, b.ScheduleID, b.Ref, b.Handler, b.HandlerVersion, b.Operation, b.ResourceID, b.FunctionHash, b.GrantIssuer, b.GrantClientID, b.GrantSubject, b.GrantAudience, b.GrantScope) ||
		b.Revision <= 0 || b.MaxAgeSeconds <= 0 || b.MaxAgeSeconds > int64((1<<63-1)/time.Second) || b.ExpiresAt.IsZero() ||
		c.Consumer.ClientID == b.GrantClientID || c.Consumer.Audience == b.GrantAudience || connectors.ValidateServiceConnection(c, b.Rules) != nil ||
		b.FunctionHash != b.ContentHash() || !jsontext.Value(b.Input).IsValid() || !strings.HasPrefix(strings.TrimSpace(string(b.Input)), "{") {
		return false
	}
	if !b.validHandlerInput() || (b.Handler != "connector.invoke" && strings.TrimSpace(b.Source) == "") {
		return false
	}
	// An exact subset only: a changed path, body, account or output mask
	// constitutes a different rule, even for the same operation.
	allowed := make(map[string]bool)
	for _, r := range b.FunctionRules {
		if !serviceNames(r.Operation, r.ConnectionRef, r.ProviderID, r.AccountID, r.Method, r.Endpoint) {
			return false
		}
		allowed[serviceHash(r)] = true
	}
	for _, r := range b.Rules {
		if !allowed[serviceHash(r)] {
			return false
		}
		delete(allowed, serviceHash(r))
	}
	return true
}

// Pins survive removal. Only hashed identities and revision/digest pairs
// leave the verifier, never signed source, account names or input.
type servicePin struct {
	kind, org, name, version string
}
type pinValue struct {
	Digest   string `json:"digest"`
	Revision int64  `json:"revision"`
}

func (s *SignedServiceBindings) Ready(ctx context.Context) error {
	_, err := s.read(ctx)
	return err
}

func (s *SignedServiceBindings) Lookup(ctx context.Context, org, workspace, submitter, ref string, revision int64) (ServiceBinding, error) {
	snap, err := s.read(ctx)
	if err != nil {
		return ServiceBinding{}, err
	}
	for _, b := range snap.Bindings {
		if b.OrganizationID != org || b.Workspace != workspace || b.Submitter != submitter || b.Ref != ref || b.Revision != revision {
			continue
		}
		// Consent expiry affects only this registration, not snapshot readiness.
		now := time.Now()
		if !now.Before(b.ExpiresAt) || now.UnixMilli() >= b.Connection.Delivery.ConsentExpiresAtUnixMS {
			return ServiceBinding{}, ErrServiceDenied
		}
		b.SnapshotGeneration = snap.Generation
		return b, nil
	}
	return ServiceBinding{}, ErrServiceDenied
}

func (s *SignedServiceBindings) read(ctx context.Context) (ServiceSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var empty ServiceSnapshot
	if ctx.Err() != nil || s.Observe == nil || !serviceNames(s.Issuer, s.Audience, s.KeyID) || len(s.PublicKey) != ed25519.PublicKeySize {
		return empty, ErrServiceUnavailable
	}
	f, err := os.Open(s.Path)
	if err != nil {
		return empty, ErrServiceUnavailable
	}
	defer f.Close()
	const limit = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || len(raw) > limit {
		return empty, ErrServiceUnavailable
	}
	payload, ok := s.verify(strings.TrimSpace(string(raw)))
	var snap ServiceSnapshot
	if !ok || strict.Unmarshal(payload, &snap, strict.RejectUnknownMembers(true)) != nil || snap.Issuer != s.Issuer || snap.Audience != s.Audience ||
		snap.Generation <= 0 || snap.Bindings == nil || snap.IssuedAt.IsZero() || snap.IssuedAt.After(time.Now()) || !time.Now().Before(snap.ExpiresAt) {
		return empty, ErrServiceUnavailable
	}

	pending := make(map[servicePin]pinValue)
	pin := func(k servicePin, revision int64, digest string) bool {
		v := pinValue{digest, revision}
		if prior, ok := s.pins[k]; ok && (prior.Revision > revision || prior.Revision == revision && prior != v) {
			return false
		}
		if prior, ok := pending[k]; ok && prior != v {
			return false
		}
		pending[k] = v
		return true
	}
	seen := make(map[[2]string]bool)
	for _, b := range snap.Bindings {
		key := [2]string{b.OrganizationID, b.Ref}
		c := b.Connection
		owner := serviceHash([]string{b.OrganizationID, b.ServiceAccount})
		if seen[key] || !b.valid() ||
			!pin(servicePin{"binding", b.OrganizationID, b.Ref, ""}, b.Revision, b.Digest()) ||
			!pin(servicePin{"function", b.OrganizationID, b.Handler, b.HandlerVersion}, 0, b.FunctionHash) ||
			!pin(servicePin{"resource", b.OrganizationID, b.ResourceID, ""}, 0, b.FunctionHash) ||
			!pin(servicePin{"connection", b.OrganizationID, c.Ref, ""}, c.Revision, serviceHash(c)) ||
			!pin(servicePin{"client", c.Consumer.Issuer, c.Consumer.ClientID, ""}, 0, serviceHash([]string{"B", owner, c.Consumer.Subject})) ||
			!pin(servicePin{"client", b.GrantIssuer, b.GrantClientID, ""}, 0, serviceHash([]string{"A", owner, b.GrantSubject})) {
			return empty, ErrServiceUnavailable
		}
		seen[key] = true
	}
	fingerprint := serviceSHA(payload)
	if s.PersistPins != nil {
		pins := make(map[string]string, len(pending))
		for k, v := range pending {
			key := serviceHash([4]string{k.kind, k.org, k.name, k.version})
			data, err := json.Marshal(v)
			if err != nil || key == "" || pins[key] != "" {
				return empty, ErrServiceUnavailable
			}
			pins[key] = string(data)
		}
		if !time.Now().Before(snap.ExpiresAt) || s.PersistPins(ctx, snap.Generation, fingerprint, pins) != nil {
			return empty, ErrServiceUnavailable
		}
	}
	if s.Observe(ctx, snap.Generation, fingerprint) != nil || ctx.Err() != nil || !time.Now().Before(snap.ExpiresAt) {
		return empty, ErrServiceUnavailable
	}
	if s.pins == nil {
		s.pins = make(map[servicePin]pinValue)
	}
	for k, v := range pending {
		s.pins[k] = v
	}
	return snap, nil
}

func (s *SignedServiceBindings) verify(compact string) ([]byte, bool) {
	parts := strings.Split(compact, ".")
	if len(parts) != 3 || strings.ContainsAny(compact, "\r\n") {
		return nil, false
	}
	enc := base64.RawURLEncoding.Strict()
	sig, err := enc.DecodeString(parts[2])
	if err != nil || !ed25519.Verify(s.PublicKey, []byte(parts[0]+"."+parts[1]), sig) {
		return nil, false
	}
	var header struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
		Typ string `json:"typ"`
	}
	h, err := enc.DecodeString(parts[0])
	if err != nil || strict.Unmarshal(h, &header, strict.RejectUnknownMembers(true)) != nil || header.Alg != "EdDSA" || header.Kid != s.KeyID {
		return nil, false
	}
	payload, err := enc.DecodeString(parts[1])
	return payload, err == nil
}
