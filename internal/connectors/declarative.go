package connectors

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/amp-labs/connectors/providers"
	"gopkg.in/yaml.v3"
)

//go:embed builtin/providers.yaml
var builtinProvidersYAML []byte

// DeclarativeProvider describes a cleanroom MIT provider entry with optional
// credential validation rules and a lightweight verification probe.
type DeclarativeProvider struct {
	DisplayName  string                     `yaml:"display_name" json:"display_name"`
	Categories   []string                   `yaml:"categories,omitempty" json:"categories,omitempty"`
	BaseURL      string                     `yaml:"base_url" json:"base_url"`
	AuthType     string                     `yaml:"auth_type" json:"auth_type"`
	APIKeyHeader string                     `yaml:"api_key_header,omitempty" json:"api_key_header,omitempty"`
	APIKeyPrefix string                     `yaml:"api_key_prefix,omitempty" json:"api_key_prefix,omitempty"`
	APIKeyQuery  string                     `yaml:"api_key_query,omitempty" json:"api_key_query,omitempty"`
	Headers      map[string]string          `yaml:"headers,omitempty" json:"headers,omitempty"`
	Verification *VerificationSpec          `yaml:"verification,omitempty" json:"verification,omitempty"`
	Credentials  map[string]CredentialField `yaml:"credentials,omitempty" json:"credentials,omitempty"`
}

// VerificationSpec describes a lightweight HTTP probe to validate credentials.
type VerificationSpec struct {
	Method   string            `yaml:"method" json:"method"`
	Endpoint string            `yaml:"endpoint" json:"endpoint"`
	Headers  map[string]string `yaml:"headers,omitempty" json:"headers,omitempty"`
	Body     string            `yaml:"body,omitempty" json:"body,omitempty"`
}

// CredentialField describes an expected credential input field.
type CredentialField struct {
	Required    bool           `yaml:"required,omitempty" json:"required,omitempty"`
	Pattern     string         `yaml:"pattern,omitempty" json:"pattern,omitempty"`
	Description string         `yaml:"description,omitempty" json:"description,omitempty"`
	compiled    *regexp.Regexp `yaml:"-" json:"-"`
}

const maxCredentialLength = 4096

// VerificationResult reports the outcome of Catalog.VerifyConnection.
type VerificationResult struct {
	Valid      bool          `json:"valid"`
	StatusCode int           `json:"status_code,omitempty"`
	RetryAfter time.Duration `json:"retry_after,omitempty"`
	Message    string        `json:"message,omitempty"`
}

type builtinCatalogFile struct {
	Providers map[string]DeclarativeProvider `yaml:"providers"`
}

var builtinDeclarative map[string]DeclarativeProvider

func init() {
	var parsed builtinCatalogFile
	if err := yaml.Unmarshal(builtinProvidersYAML, &parsed); err != nil {
		panic(fmt.Sprintf("parse builtin providers.yaml: %v", err))
	}
	for name, spec := range parsed.Providers {
		for field, rule := range spec.Credentials {
			if rule.Pattern != "" {
				re, err := regexp.Compile(rule.Pattern)
				if err != nil {
					panic(fmt.Sprintf("compile credential pattern for %s.%s: %v", name, field, err))
				}
				rule.compiled = re
				spec.Credentials[field] = rule
			}
		}
		parsed.Providers[name] = spec
	}
	builtinDeclarative = parsed.Providers
	existing := make(map[string]bool, len(providers.AllNames()))
	for _, n := range providers.AllNames() {
		existing[n] = true
	}
	for name, spec := range parsed.Providers {
		if existing[name] {
			continue
		}
		providers.SetInfo(name, spec.toProviderInfo(name))
	}
}

func (p DeclarativeProvider) toProviderInfo(name string) providers.ProviderInfo {
	info := providers.ProviderInfo{
		Name:        name,
		DisplayName: p.DisplayName,
		BaseURL:     p.BaseURL,
		Support:     providers.Support{Proxy: true},
	}
	switch strings.ToLower(p.AuthType) {
	case "basic":
		info.AuthType = providers.Basic
	case "oauth2":
		info.AuthType = providers.Oauth2
	case "custom":
		info.AuthType = providers.Custom
	default:
		info.AuthType = providers.ApiKey
		opts := &providers.ApiKeyOpts{}
		if p.APIKeyQuery != "" {
			opts.AttachmentType = providers.Query
			opts.Query = &providers.ApiKeyOptsQuery{Name: p.APIKeyQuery}
		} else {
			headerName := p.APIKeyHeader
			if headerName == "" {
				headerName = "Authorization"
			}
			opts.AttachmentType = providers.Header
			opts.Header = &providers.ApiKeyOptsHeader{
				Name:        headerName,
				ValuePrefix: p.APIKeyPrefix,
			}
		}
		info.ApiKeyOpts = opts
	}
	return info
}

// DeclarativeMeta returns a deep copy of the cleanroom declarative metadata
// (verification probe, categories, credential schema) for a built-in provider.
func (c *Catalog) DeclarativeMeta(name string) (DeclarativeProvider, bool) {
	spec, ok := builtinDeclarative[name]
	if !ok {
		return DeclarativeProvider{}, false
	}
	return spec.clone(), true
}

func (p DeclarativeProvider) clone() DeclarativeProvider {
	out := p
	if p.Categories != nil {
		out.Categories = slices.Clone(p.Categories)
	}
	if p.Headers != nil {
		out.Headers = maps.Clone(p.Headers)
	}
	if p.Credentials != nil {
		out.Credentials = maps.Clone(p.Credentials)
	}
	if p.Verification != nil {
		v := *p.Verification
		if v.Headers != nil {
			v.Headers = maps.Clone(v.Headers)
		}
		out.Verification = &v
	}
	return out
}

// ValidateCredentials checks creds against the provider's declarative schema.
func (p DeclarativeProvider) ValidateCredentials(creds Credentials) error {
	for field, rule := range p.Credentials {
		var val string
		switch field {
		case "api_key":
			val = creds.APIKey
		case "username":
			val = creds.BasicUser
		case "password":
			val = creds.BasicPass
		default:
			val = creds.Custom[field]
		}
		if len(val) > maxCredentialLength {
			return fmt.Errorf("credential field %q exceeds maximum length", field)
		}
		if rule.Required && strings.TrimSpace(val) == "" {
			return fmt.Errorf("missing required credential field %q", field)
		}
		if val != "" && rule.Pattern != "" {
			re := rule.compiled
			if re == nil {
				var err error
				re, err = regexp.Compile(rule.Pattern)
				if err != nil {
					return fmt.Errorf("invalid pattern for field %q: %w", field, err)
				}
			}
			if !re.MatchString(val) {
				return fmt.Errorf("credential field %q does not match expected format", field)
			}
		}
	}
	return nil
}

// VerifyConnection runs a provider's declared verification endpoint against an
// SSRF-protected HTTP client to confirm that supplied credentials are valid.
func (c *Catalog) VerifyConnection(ctx context.Context, workspaceID, name string, creds Credentials, client *http.Client) (VerificationResult, error) {
	spec, ok := builtinDeclarative[name]
	if !ok {
		return VerificationResult{}, fmt.Errorf("provider %q has no declarative verification spec", name)
	}
	if err := spec.ValidateCredentials(creds); err != nil {
		return VerificationResult{Valid: false, Message: err.Error()}, err
	}
	if spec.Verification == nil || spec.Verification.Endpoint == "" {
		return VerificationResult{}, fmt.Errorf("provider %q has no verification endpoint", name)
	}

	baseURL, err := expandTemplateURL(spec.BaseURL, creds.Metadata)
	if err != nil {
		return VerificationResult{}, err
	}
	target := strings.TrimRight(baseURL, "/") + "/" + strings.TrimLeft(spec.Verification.Endpoint, "/")
	parsed, err := url.Parse(target)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil {
		return VerificationResult{}, fmt.Errorf("invalid verification URL for %q", name)
	}
	if client == nil && !strings.EqualFold(parsed.Scheme, "https") {
		return VerificationResult{}, fmt.Errorf("verification URL for %q must use https", name)
	}

	method := spec.Verification.Method
	if method == "" {
		method = http.MethodGet
	}
	var bodyReader io.Reader
	if spec.Verification.Body != "" {
		bodyReader = bytes.NewBufferString(spec.Verification.Body)
	}
	req, err := http.NewRequestWithContext(ctx, method, parsed.String(), bodyReader)
	if err != nil {
		return VerificationResult{}, err
	}
	for k, v := range spec.Headers {
		req.Header.Set(k, v)
	}
	for k, v := range spec.Verification.Headers {
		req.Header.Set(k, v)
	}
	applyDeclarativeAuth(req, spec, creds)

	httpClient := client
	if httpClient == nil {
		httpClient = NewSSRFSafeHTTPClient(nil, false)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		safeErr := sanitizeURLError(err)
		return VerificationResult{Valid: false, Message: safeErr.Error()}, safeErr
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	res := VerificationResult{
		StatusCode: resp.StatusCode,
		Valid:      resp.StatusCode >= 200 && resp.StatusCode < 300,
	}
	if ra, ok := ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now().UTC()); ok {
		res.RetryAfter = ra
	}
	if !res.Valid {
		res.Message = fmt.Sprintf("verification returned HTTP %d", resp.StatusCode)
	}
	return res, nil
}

func sanitizeURLError(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		redacted := *ue
		if u, parseErr := url.Parse(ue.URL); parseErr == nil {
			u.RawQuery = ""
			u.User = nil
			redacted.URL = u.String()
		} else {
			redacted.URL = "<redacted>"
		}
		return &redacted
	}
	return err
}

func applyDeclarativeAuth(req *http.Request, spec DeclarativeProvider, creds Credentials) {
	switch strings.ToLower(spec.AuthType) {
	case "basic":
		req.SetBasicAuth(creds.BasicUser, creds.BasicPass)
	case "oauth2":
		if creds.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+creds.APIKey)
		}
	default:
		if creds.APIKey == "" {
			return
		}
		if spec.APIKeyQuery != "" {
			q := req.URL.Query()
			q.Set(spec.APIKeyQuery, creds.APIKey)
			req.URL.RawQuery = q.Encode()
			return
		}
		header := spec.APIKeyHeader
		if header == "" {
			header = "Authorization"
		}
		req.Header.Set(header, spec.APIKeyPrefix+creds.APIKey)
	}
}

var (
	templateVarRE = regexp.MustCompile(`\$\{([a-zA-Z0-9_]+)\}`)
	dnsLabelRE    = regexp.MustCompile(`^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)
)

func expandTemplateURL(raw string, vars map[string]string) (string, error) {
	schemeSep := strings.Index(raw, "://")
	hostEnd := len(raw)
	if schemeSep >= 0 {
		if slash := strings.IndexByte(raw[schemeSep+3:], '/'); slash >= 0 {
			hostEnd = schemeSep + 3 + slash
		}
	}
	var missing []string
	var invalidErr error
	var out strings.Builder
	last := 0
	for _, loc := range templateVarRE.FindAllStringSubmatchIndex(raw, -1) {
		out.WriteString(raw[last:loc[0]])
		key := raw[loc[2]:loc[3]]
		val := strings.TrimSpace(vars[key])
		if val == "" {
			missing = append(missing, key)
			out.WriteString(raw[loc[0]:loc[1]])
		} else if schemeSep >= 0 && loc[0] < hostEnd {
			if !dnsLabelRE.MatchString(val) {
				invalidErr = fmt.Errorf("invalid hostname template variable %q", key)
			}
			out.WriteString(val)
		} else {
			out.WriteString(url.PathEscape(val))
		}
		last = loc[1]
	}
	out.WriteString(raw[last:])
	if len(missing) > 0 {
		return "", fmt.Errorf("missing template variables for base_url: %s", strings.Join(missing, ", "))
	}
	if invalidErr != nil {
		return "", invalidErr
	}
	return out.String(), nil
}

// ParseRetryAfter parses an HTTP Retry-After header (delta-seconds or HTTP-date).
func ParseRetryAfter(header string, now time.Time) (time.Duration, bool) {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0, false
	}
	if secs, err := strconv.Atoi(header); err == nil {
		if secs < 0 {
			return 0, true
		}
		return time.Duration(secs) * time.Second, true
	}
	if ts, err := http.ParseTime(header); err == nil {
		d := ts.Sub(now)
		if d < 0 {
			d = 0
		}
		return d, true
	}
	return 0, false
}
