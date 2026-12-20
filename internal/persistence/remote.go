package persistence

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/mrchypark/rhiza"
)

// remoteSQL speaks the private v0.35 reference-host API, not the embedded
// operator endpoint. The bearer grants administrative access to that host.
type remoteSQL struct {
	origin, token string
	client        *http.Client
}

func OpenRemote(origin, token string, testLoopback bool) (*DB, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(origin, "?#") ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errors.New("invalid Rhiza SQL origin")
	}
	if u.Scheme != "https" {
		ip, parseErr := netip.ParseAddr(u.Hostname())
		if !testLoopback || u.Scheme != "http" || parseErr != nil || !ip.IsLoopback() || ip.Zone() != "" ||
			!strings.HasPrefix(token, "kiri-dr-test-") || len(token) <= len("kiri-dr-test-") {
			return nil, errors.New("Rhiza SQL requires HTTPS outside an explicit loopback test with disposable credentials")
		}
	}
	if token == "" || strings.IndexFunc(token, func(r rune) bool { return r <= 32 || r >= 127 }) >= 0 {
		return nil, errors.New("invalid Rhiza SQL bearer token")
	}
	// A pooled TCP connection can remain pinned to a sealed writer after
	// Kubernetes switches the Service selector. Never proxy or follow redirects.
	transport := &http.Transport{DisableKeepAlives: true}
	client := &http.Client{
		Transport:     transport,
		Timeout:       20 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	r := &remoteSQL{origin: u.Scheme + "://" + u.Host, token: token, client: client}
	return &DB{db: r, localReady: r.ready, close: func() error { transport.CloseIdleConnections(); return nil }}, nil
}

func (r *remoteSQL) ready(ctx context.Context) error { return r.call(ctx, "/readyz", nil, nil) }

func (r *remoteSQL) call(ctx context.Context, path string, in, out any) error {
	method := http.MethodGet
	var body io.Reader
	if in != nil {
		payload, err := json.Marshal(in)
		if err != nil {
			return errors.New("cannot encode Rhiza SQL request")
		}
		if len(payload) > 1<<20 {
			return fmt.Errorf("%w: encoded command exceeds Rhiza SQL 1 MiB limit", rhiza.ErrInvalidRequest)
		}
		method = http.MethodPost
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, r.origin+path, body)
	if err != nil {
		return errors.New("invalid Rhiza SQL request")
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := r.client.Do(req)
	if err != nil {
		if path == "/execute" {
			return errors.Join(rhiza.ErrCommitUnknown, ctx.Err())
		}
		return errors.Join(rhiza.ErrNotReady, ctx.Err())
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusUnauthorized || res.StatusCode == http.StatusForbidden || res.StatusCode == http.StatusBadRequest {
		return fmt.Errorf("Rhiza SQL %s refused: HTTP %d", path, res.StatusCode)
	}
	if out == nil && res.StatusCode == http.StatusNoContent {
		return nil
	}
	if out == nil || res.StatusCode != http.StatusOK {
		if path == "/execute" {
			return fmt.Errorf("%w: HTTP %d", rhiza.ErrCommitUnknown, res.StatusCode)
		}
		if res.StatusCode == http.StatusServiceUnavailable {
			return rhiza.ErrNotReady
		}
		return fmt.Errorf("unexpected Rhiza SQL %s status %d", path, res.StatusCode)
	}
	const limit = 16 << 20
	b, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	if err != nil || len(b) > limit || dec.Decode(out) != nil || dec.Decode(new(any)) != io.EOF {
		if path == "/execute" {
			return fmt.Errorf("%w: HTTP %d", rhiza.ErrCommitUnknown, res.StatusCode)
		}
		return errors.New("invalid Rhiza SQL response")
	}
	return nil
}

func (r *remoteSQL) Execute(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	var resp rhiza.ExecuteResponse
	if err := r.call(ctx, "/execute", req, &resp); err != nil {
		return resp, err
	}
	if resp.Slot == 0 || (resp.Status != "committed" && resp.Status != "rejected") {
		return resp, rhiza.ErrCommitUnknown
	}
	return resp, nil
}

func (r *remoteSQL) Query(ctx context.Context, req rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	var resp rhiza.QueryResponse
	if err := r.call(ctx, "/query", req, &resp); err != nil {
		return resp, err
	}
	if len(resp.Columns) == 0 {
		return resp, errors.New("missing Rhiza SQL columns")
	}
	for _, row := range resp.Rows {
		if len(row) != len(resp.Columns) {
			return resp, errors.New("invalid Rhiza SQL row width")
		}
	}
	return resp, nil
}
