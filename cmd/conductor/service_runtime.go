package main

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	jose "github.com/go-jose/go-jose/v4"
	strict "github.com/go-json-experiment/json"
	"github.com/golang-jwt/jwt/v5"
	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/storage"
)

// All paths are operator-controlled. Nothing in the submitted request selects
// a token endpoint, key file, network trust store or service role.
type scheduledConfig struct {
	Deployment     string                      `json:"deployment"`
	Database       string                      `json:"database"`
	ModeFile       string                      `json:"mode_file"`
	Certificate    string                      `json:"certificate"`
	PrivateKey     string                      `json:"private_key"`
	ClientCA       string                      `json:"client_ca"`
	Submitters     map[string]ServiceSubmitter `json:"submitters"`
	Snapshot       string                      `json:"snapshot"`
	SnapshotIssuer string                      `json:"snapshot_issuer"`
	SnapshotKeyID  string                      `json:"snapshot_key_id"`
	SnapshotKey    string                      `json:"snapshot_public_key"`
	Issuer         string                      `json:"issuer"`
	JWKS           string                      `json:"jwks_file"`
	AuthorityCA    string                      `json:"authority_ca,omitempty"`
	ProviderCA     string                      `json:"provider_ca,omitempty"`
	GrantURL       string                      `json:"grant_url"`
	GrantAction    string                      `json:"grant_action,omitempty"`
	GrantProvider  string                      `json:"grant_provider"`
	GrantAudience  string                      `json:"grant_audience"`
	PEPFile        string                      `json:"pep_file"`
	GrantClients   map[string]string           `json:"grant_clients"`
	Consumers      map[string]string           `json:"consumers"`
	Reconciled     map[string]bool             `json:"reconciled_bindings,omitempty"`
}

var errScheduledConfig = errors.New("invalid scheduled service configuration")

func scheduledCA(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	pool := x509.NewCertPool()
	if err != nil || !pool.AppendCertsFromPEM(data) {
		return nil, errScheduledConfig
	}
	return pool, nil
}

func scheduledClient(path string) (*http.Client, error) {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DisableKeepAlives = true
	t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	if path != "" {
		pool, err := scheduledCA(path)
		if err != nil {
			return nil, err
		}
		t.TLSClientConfig.RootCAs = pool
	}
	return &http.Client{Transport: t, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

func serviceKeys(path string) (jwt.Keyfunc, error) {
	raw, err := os.ReadFile(path)
	var keys jose.JSONWebKeySet
	if err != nil || strict.Unmarshal(raw, &keys) != nil || len(keys.Keys) == 0 {
		return nil, errScheduledConfig
	}
	return func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		match := keys.Key(kid)
		if kid == "" || len(match) != 1 || !match[0].Valid() || !match[0].IsPublic() || match[0].Use != "" && match[0].Use != "sig" || match[0].Algorithm != "" && match[0].Algorithm != t.Method.Alg() {
			return nil, errScheduledConfig
		}
		return match[0].Key, nil
	}, nil
}

func scheduledSecret(path string) (string, error) {
	b, err := os.ReadFile(path)
	v := strings.TrimSpace(string(b))
	if err != nil || v == "" || strings.ContainsAny(v, "\r\n") {
		return "", errScheduledConfig
	}
	return v, nil
}

func (c scheduledConfig) worker(q storage.ServiceQueue, b executions.ServiceBindings) (*executions.ScheduledWorker, error) {
	auth, err := scheduledClient(c.AuthorityCA)
	if err != nil {
		return nil, err
	}
	provider, err := scheduledClient(c.ProviderCA)
	if err != nil {
		return nil, err
	}
	keys, err := serviceKeys(c.JWKS)
	if err != nil {
		return nil, err
	}
	pep, err := scheduledSecret(c.PEPFile)
	if err != nil {
		return nil, err
	}
	if len(c.GrantClients) == 0 || len(c.Consumers) == 0 || c.GrantProvider == "" || c.GrantAudience == "" || !strings.HasPrefix(c.GrantURL, "https://") || !strings.HasPrefix(c.Issuer, "https://") {
		return nil, errScheduledConfig
	}
	secrets := map[string]string{}
	for id, path := range c.GrantClients {
		if _, mixed := c.Consumers[id]; mixed || id == "" {
			return nil, errScheduledConfig
		}
		secrets[id], err = scheduledSecret(path)
		if err != nil {
			return nil, err
		}
	}
	consumerSecrets := map[string]string{}
	for id, path := range c.Consumers {
		if id == "" {
			return nil, errScheduledConfig
		}
		if consumerSecrets[id], err = scheduledSecret(path); err != nil {
			return nil, err
		}
	}
	grant := &executions.ServiceGrant{ActionID: c.GrantAction, TokenURL: strings.TrimRight(c.Issuer, "/") + "/oidc/token", BaseURL: c.GrantURL, ProviderID: c.GrantProvider, Audience: c.GrantAudience, Issuer: c.Issuer, PEPKey: pep, ClientSecrets: secrets, KeyFunc: keys, HTTP: auth}
	caller := func(binding executions.ServiceBinding) (*connectors.ServiceCaller, error) {
		consumer := binding.Connection.Consumer
		if consumer.Issuer != c.Issuer {
			return nil, errScheduledConfig
		}
		secret, ok := consumerSecrets[consumer.ClientID]
		if !ok {
			return nil, errScheduledConfig
		}
		for _, rule := range binding.Rules {
			if rule.Write() && !c.Reconciled[binding.Digest()] {
				return nil, errScheduledConfig
			}
		}
		return &connectors.ServiceCaller{Connection: binding.Connection, Rules: binding.Rules, Authority: auth, Provider: provider, Secret: secret, KeyFunc: keys}, nil
	}
	return &executions.ScheduledWorker{Queue: q, Bindings: b, Authorizer: grant, Caller: caller, LeaseTTL: 60 * time.Second}, nil
}

func scheduledMode(ctx context.Context, q storage.ServiceQueue, path string) error {
	mode, err := scheduledSecret(path)
	if err != nil || mode != "enabled" && mode != "read_only" && mode != "draining" {
		mode = "off"
	}
	ctrl, err := q.Control(ctx)
	if err != nil {
		return err
	}
	if ctrl.Mode == mode {
		return nil
	}
	return q.SetMode(ctx, ctrl.Generation, mode, time.Now())
}

func runScheduled(addr, general, path string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return scheduledContext(ctx, addr, general, path)
}

func scheduledContext(ctx context.Context, addr, general, path string) error {
	data, err := os.ReadFile(path)
	var c scheduledConfig
	if err != nil || strict.Unmarshal(data, &c, strict.RejectUnknownMembers(true)) != nil || len(c.Submitters) == 0 {
		return errScheduledConfig
	}
	files, err := c.staticInputs(path, data)
	if err != nil {
		return err
	}
	roots, err := scheduledCA(c.ClientCA)
	if err != nil {
		return err
	}
	key, err := base64.RawURLEncoding.DecodeString(c.SnapshotKey)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return errScheduledConfig
	}
	q, err := storage.OpenService(ctx, c.Database, general, c.Deployment)
	if err != nil {
		return err
	}
	defer q.Close()
	signed := &executions.SignedServiceBindings{Path: c.Snapshot, Issuer: c.SnapshotIssuer, Audience: c.Deployment, KeyID: c.SnapshotKeyID, PublicKey: key, Observe: q.AcceptSnapshot, PersistPins: q.AcceptPins}
	b := &runtimeBindings{ServiceBindings: signed, config: c, files: files}
	if err = b.Ready(ctx); err != nil {
		return err
	}
	worker, err := c.worker(q, b)
	if err != nil {
		return err
	}
	if err = scheduledMode(ctx, q, c.ModeFile); err != nil {
		return err
	}
	srv := &http.Server{Addr: addr, Handler: serviceHTTP(q, b, c.Submitters), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}}
	return serveScheduled(ctx, srv, c, worker)
}

func serveScheduled(parent context.Context, srv *http.Server, c scheduledConfig, w *executions.ScheduledWorker) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	cert, err := tls.LoadX509KeyPair(c.Certificate, c.PrivateKey)
	if err != nil {
		return err
	}
	srv.TLSConfig.Certificates = []tls.Certificate{cert}
	listener, err := tls.Listen("tcp", srv.Addr, srv.TLSConfig.Clone())
	if err != nil {
		return err
	}
	defer listener.Close()
	done := make(chan error, 2)
	go func() { done <- srv.Serve(listener) }()
	go func() { done <- w.Run(ctx, 250*time.Millisecond) }()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	pending := 2
running:
	for {
		select {
		case err = <-done:
			pending--
			break running
		case <-ctx.Done():
			break running
		case <-tick.C:
			if err = scheduledMode(ctx, w.Queue, c.ModeFile); err != nil {
				break running
			}
		}
	}
	cancel()
	_ = srv.Close()
	for ; pending > 0; pending-- {
		<-done
	}
	return err
}

// Static trust material is replaced by a controlled restart. A missing mount
// or partial rotation must stop new submissions and claims, not silently keep
// old credentials alive. Mode and signed registrations are independently live.
type runtimeBindings struct {
	executions.ServiceBindings
	config scheduledConfig
	files  map[string][32]byte
}

func (c scheduledConfig) staticInputs(path string, raw []byte) (map[string][32]byte, error) {
	files := map[string][32]byte{path: sha256.Sum256(raw)}
	paths := []string{c.Certificate, c.PrivateKey, c.ClientCA, c.JWKS, c.PEPFile, c.AuthorityCA, c.ProviderCA}
	for _, group := range []map[string]string{c.GrantClients, c.Consumers} {
		for _, file := range group {
			paths = append(paths, file)
		}
	}
	for _, file := range paths {
		if file == "" {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil || len(data) == 0 {
			return nil, errScheduledConfig
		}
		files[file] = sha256.Sum256(data)
	}
	return files, nil
}

func (r *runtimeBindings) available() bool {
	for path, digest := range r.files {
		data, err := os.ReadFile(path)
		if err != nil || sha256.Sum256(data) != digest {
			return false
		}
	}
	return true
}

func (r *runtimeBindings) Ready(ctx context.Context) error {
	if !r.available() {
		return executions.ErrServiceUnavailable
	}
	return r.ServiceBindings.Ready(ctx)
}

func (r *runtimeBindings) Lookup(ctx context.Context, org, ws, submitter, ref string, rev int64) (executions.ServiceBinding, error) {
	if !r.available() {
		return executions.ServiceBinding{}, executions.ErrServiceUnavailable
	}
	b, err := r.ServiceBindings.Lookup(ctx, org, ws, submitter, ref, rev)
	if err != nil {
		return executions.ServiceBinding{}, err
	}
	c := r.config
	if b.GrantIssuer != c.Issuer || b.GrantAudience != c.GrantAudience || b.Connection.Consumer.Issuer != c.Issuer || c.GrantClients[b.GrantClientID] == "" || c.Consumers[b.Connection.Consumer.ClientID] == "" {
		return executions.ServiceBinding{}, executions.ErrServiceUnavailable
	}
	for _, rule := range b.Rules {
		if rule.Write() && !c.Reconciled[b.Digest()] {
			return executions.ServiceBinding{}, executions.ErrServiceDenied
		}
	}
	return b, nil
}
