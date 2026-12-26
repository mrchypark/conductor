package connectors

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	amp "github.com/amp-labs/connectors"
	"github.com/amp-labs/connectors/common"
	"github.com/amp-labs/connectors/providers"
	"github.com/mrchypark/conductor/internal/handlers"
	"golang.org/x/oauth2"
)

// CredentialsResolver keeps provider secrets outside execution requests.
type CredentialsResolver func(context.Context, string) (Credentials, error)
type ScopedCredentialsResolver func(context.Context, string, string, string, int64) (Credentials, error)

// NewInvokeHandler exposes AMP's standard CRUD operations and its authenticated
// JSON client through the normal Conductor function boundary.
func (c *Catalog) NewInvokeHandler(version string, client *http.Client, resolve CredentialsResolver) (handlers.Handler, error) {
	return c.NewInvokeHandlerScoped(version, client, func(ctx context.Context, id, _, _ string, revision int64) (Credentials, error) {
		if revision != 0 {
			return Credentials{}, errors.New("legacy resolver does not support credential revisions")
		}
		if resolve == nil {
			return Credentials{}, nil
		}
		return resolve(ctx, id)
	})
}

func (c *Catalog) NewInvokeHandlerScoped(version string, client *http.Client, resolve ScopedCredentialsResolver) (handlers.Handler, error) {
	if c == nil {
		return nil, errors.New("connector catalog is required")
	}
	if version == "" {
		version = "2"
	}
	return handlers.NewFuncHandler(handlers.Manifest{
		Key: "connector.invoke", Version: version, DefaultTimeout: 30, Idempotency: "provider-defined", ResourceClass: "network",
	}, func(ctx context.Context, request handlers.Request) (handlers.Result, error) {
		return c.invokeScoped(ctx, request, client, resolve)
	})
}

const (
	maxRawHeaders       = 32
	maxRawHeadersBytes  = 8 << 10
	maxRawBodyBytes     = 10 << 20
	maxRawResponseBytes = 10 << 20
	maxMultipartParts   = 32
)

type multipartPart struct {
	Field       string `json:"field"`
	Filename    string `json:"filename,omitempty"`
	ContentType string `json:"content_type,omitempty"`
	Value       string `json:"value,omitempty"`
	Base64      string `json:"base64,omitempty"`
}

type invokeInput struct {
	Provider    string            `json:"provider"`
	Module      string            `json:"module"`
	Operation   string            `json:"operation"`
	ObjectName  string            `json:"object_name"`
	ObjectKey   string            `json:"object_key"`
	RecordID    string            `json:"record_id"`
	Record      any               `json:"record"`
	Fields      []string          `json:"fields"`
	Filter      string            `json:"filter"`
	NextPage    string            `json:"next_page"`
	Method      string            `json:"method"`
	Path        string            `json:"path"`
	Headers     map[string]string `json:"headers,omitempty"`
	ContentType string            `json:"content_type,omitempty"`
	Body        json.RawMessage   `json:"body"`
	BodyText    string            `json:"body_text,omitempty"`
	BodyBase64  string            `json:"body_base64,omitempty"`
	Form        map[string]string `json:"form,omitempty"`
	Multipart   []multipartPart   `json:"multipart,omitempty"`
}

func (c *Catalog) invokeScoped(ctx context.Context, request handlers.Request, client *http.Client, resolve ScopedCredentialsResolver) (handlers.Result, error) {
	var input invokeInput
	if len(request.Input) == 0 || !json.Valid(request.Input) {
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "connector input must be valid JSON"}
	}
	if err := json.Unmarshal(request.Input, &input); err != nil {
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: err.Error()}
	}
	if input.Provider == "" {
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "provider is required"}
	}
	if request.OperationKey == "" {
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "pinned operation is required"}
	}
	if input.Operation != "" && input.Operation != request.OperationKey {
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "input operation does not match pinned operation"}
	}
	input.Operation = request.OperationKey
	if input.ObjectName == "" {
		input.ObjectName = input.ObjectKey
	}
	operation := strings.ToLower(input.Operation)
	if parts := strings.Split(operation, "."); len(parts) > 1 {
		if input.Module == "" {
			if info, err := c.Info(input.Provider); err == nil && info.Modules != nil {
				if _, ok := (*info.Modules)[parts[0]]; ok {
					input.Module = parts[0]
				}
			}
		}
		if input.ObjectName == "" && len(parts) > 2 {
			input.ObjectName = strings.Join(parts[1:len(parts)-1], ".")
		}
		operation = parts[len(parts)-1]
	}
	if strings.EqualFold(input.Provider, "business") {
		businessOperation := strings.TrimPrefix(input.Operation, "business.")
		requestContext := map[string]string{"workspace_id": request.WorkspaceID, "workflow_key": request.WorkflowKey, "workflow_instance_id": request.WorkflowInstanceID, "task_id": request.TaskID, "node_key": request.NodeKey, "execution_request_id": request.ExecutionRequestID, "execution_id": request.ExecutionID, "attempt_id": request.LeaseID, "attempt_number": fmt.Sprintf("%d", request.AttemptNumber), "idempotency_key": request.IdempotencyKey, "actor_type": request.ActorType, "actor_id": request.ActorID}
		if request.WorkflowVersion > 0 {
			requestContext["workflow_version"] = fmt.Sprintf("%d", request.WorkflowVersion)
		}
		output, err := c.business.Invoke(ctx, businessOperation, input, requestContext)
		if err != nil {
			retryable := false
			var httpErr *HTTPError
			if errors.As(err, &httpErr) {
				retryable = httpErr.StatusCode == http.StatusTooManyRequests || httpErr.StatusCode >= 500
			}
			return handlers.Result{}, &handlers.Error{Class: "business_connector_error", Message: err.Error(), Retryable: retryable}
		}
		return handlers.Result{Output: output}, nil
	}
	if resolve == nil && request.CredentialRef != "" {
		hostProxy := handlers.HostConnectorFromContext(ctx)
		if hostProxy == nil {
			return handlers.Result{}, &handlers.Error{Class: "goauthy_misconfigured", Message: "host connector proxy is not configured for credential_ref"}
		}
		input.Operation = operation
		callJSON, err := json.Marshal(input)
		if err != nil {
			return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: err.Error()}
		}
		out, err := hostProxy(ctx, callJSON)
		if err != nil {
			return handlers.Result{}, err
		}
		return handlers.Result{Output: out}, nil
	}
	creds := Credentials{}
	if resolve != nil {
		var err error
		creds, err = resolve(ctx, request.ConnectionID, input.Provider, request.WorkspaceID, request.CredentialRevision)
		if err != nil {
			return handlers.Result{}, &handlers.Error{Class: "connection_error", Message: err.Error()}
		}
	} else if request.CredentialRevision != 0 {
		return handlers.Result{}, &handlers.Error{Class: "connection_error", Message: "credential revision resolver is required"}
	}
	if input.Module == "" && creds.Metadata != nil {
		input.Module = creds.Metadata["module"]
	}
	info, err := c.Resolve(ctx, request.WorkspaceID, input.Provider)
	if err != nil {
		return handlers.Result{}, connectorError(err)
	}
	conn, err := c.newResolved(ctx, info, input.Provider, input.Module, client, request.WorkspaceID, creds.Metadata, creds)
	if err != nil {
		return handlers.Result{}, connectorError(err)
	}
	return dispatchConnector(ctx, conn, info, operation, input)
}

// ExecuteProxyCall runs one host-mediated connector call on behalf of a Starlark or WASM guest.
func (c *Catalog) ExecuteProxyCall(ctx context.Context, workspaceID, credentialRef, delegationToken string, expiresAt time.Time, goauthyClient *GoauthyClient, httpClient *http.Client, rawInput json.RawMessage) (json.RawMessage, error) {
	if c == nil {
		return nil, &handlers.Error{Class: "connector_unavailable", Message: "connector catalog is unavailable"}
	}
	var input invokeInput
	if len(rawInput) == 0 || !json.Valid(rawInput) {
		return nil, &handlers.Error{Class: "invalid_input", Message: "connector call input must be valid JSON"}
	}
	if err := json.Unmarshal(rawInput, &input); err != nil {
		return nil, &handlers.Error{Class: "invalid_input", Message: err.Error()}
	}
	if input.Provider == "" {
		return nil, &handlers.Error{Class: "invalid_input", Message: "provider is required"}
	}
	if input.ObjectName == "" {
		input.ObjectName = input.ObjectKey
	}
	operation := strings.ToLower(strings.TrimSpace(input.Operation))
	if operation == "" {
		if input.Path != "" {
			operation = "raw"
		} else {
			return nil, &handlers.Error{Class: "invalid_input", Message: "operation or path is required"}
		}
	}
	if parts := strings.Split(operation, "."); len(parts) > 1 {
		operation = parts[len(parts)-1]
	}
	info, err := c.Resolve(ctx, workspaceID, input.Provider)
	if err != nil {
		if !errors.Is(err, providers.ErrProviderNotFound) {
			return nil, connectorError(err)
		}
		return nil, &handlers.Error{Class: "not_found", Message: fmt.Sprintf("unknown provider %q", input.Provider)}
	}
	var creds Credentials
	if credentialRef != "" {
		if goauthyClient == nil {
			return nil, &handlers.Error{Class: "goauthy_misconfigured", Message: "goauthy client is not configured"}
		}
		if !expiresAt.IsZero() && !time.Now().UTC().Before(expiresAt) {
			return nil, &handlers.Error{Class: "auth_expired", Message: "credential handle has expired"}
		}
		delivered, err := fetchAndRecoverCredential(ctx, goauthyClient, credentialRef, delegationToken, info.AuthType == providers.ApiKey)
		if err != nil {
			return nil, err
		}
		if err := validateDeliveredCredential(delivered, input.Provider, info.AuthType, time.Now().UTC()); err != nil {
			return nil, err
		}
		switch delivered.Kind {
		case "oauth2":
			var expiry time.Time
			if delivered.TokenExpiresAtUnixMs > 0 {
				expiry = time.UnixMilli(delivered.TokenExpiresAtUnixMs).UTC()
			}
			tok := &oauth2.Token{AccessToken: delivered.AccessToken, TokenType: delivered.TokenType, Expiry: expiry}
			creds.TokenSource = NewGoauthyTokenSource(goauthyClient, credentialRef, delegationToken, expiresAt, tok)
		case "api_key":
			creds.APIKey = delivered.APIKey
		}
	}
	if httpClient == nil {
		httpClient = NewSSRFSafeHTTPClient(nil, false)
	}
	conn, err := c.newResolved(ctx, info, input.Provider, input.Module, httpClient, workspaceID, creds.Metadata, creds)
	if err != nil {
		return nil, connectorError(err)
	}
	res, err := dispatchConnector(ctx, conn, info, operation, input)
	if err != nil {
		return nil, err
	}
	return res.Output, nil
}

func fetchAndRecoverCredential(ctx context.Context, client *GoauthyClient, grantID, delegationToken string, isAPIKey bool) (DeliveredCredential, error) {
	delivered, err := client.FetchCredential(ctx, grantID, delegationToken)
	if err == nil {
		return delivered, nil
	}
	if !errors.Is(err, ErrCredentialNotFound) {
		return DeliveredCredential{}, err
	}
	if isAPIKey {
		return DeliveredCredential{}, &handlers.Error{Class: "auth_expired", Message: "api_key credential not found or revoked"}
	}
	status, statusErr := client.ProbeCredentialStatus(ctx, grantID, delegationToken)
	if statusErr != nil {
		return DeliveredCredential{}, statusErr
	}
	switch status.State {
	case "refreshing":
		return DeliveredCredential{}, &handlers.Error{Class: "credential_refreshing", Message: "credential is currently refreshing", Retryable: true}
	case "ready":
		delivered, err = client.FetchCredential(ctx, grantID, delegationToken)
		if err == nil {
			return delivered, nil
		}
		if !errors.Is(err, ErrCredentialNotFound) {
			return DeliveredCredential{}, err
		}
		if !status.AllowRefresh {
			return DeliveredCredential{}, &handlers.Error{Class: "auth_expired", Message: "credential expired and refresh is not allowed"}
		}
		if refreshErr := client.RefreshCredential(ctx, grantID, delegationToken, status.Version); refreshErr != nil {
			return DeliveredCredential{}, refreshErr
		}
		delivered, err = client.FetchCredential(ctx, grantID, delegationToken)
		if err != nil {
			if errors.Is(err, ErrCredentialNotFound) {
				return DeliveredCredential{}, &handlers.Error{Class: "auth_expired", Message: "credential not found after refresh"}
			}
			return DeliveredCredential{}, err
		}
		return delivered, nil
	default:
		return DeliveredCredential{}, &handlers.Error{Class: "auth_expired", Message: fmt.Sprintf("credential state %q is not usable", status.State)}
	}
}

func validateDeliveredCredential(delivered DeliveredCredential, expectedProvider string, expectedAuth providers.AuthType, now time.Time) error {
	nowMs := now.UnixMilli()
	if delivered.ConsentExpiresAtUnixMs > 0 && nowMs >= delivered.ConsentExpiresAtUnixMs {
		return &handlers.Error{Class: "auth_expired", Message: "consent grant has expired"}
	}
	switch delivered.Kind {
	case "oauth2":
		if delivered.AccessToken == "" {
			return &handlers.Error{Class: "goauthy_unavailable", Message: "goauthy oauth2 response missing access_token"}
		}
		if delivered.TokenExpiresAtUnixMs > 0 && nowMs >= delivered.TokenExpiresAtUnixMs {
			return &handlers.Error{Class: "auth_expired", Message: "oauth2 access token has expired"}
		}
		if expectedAuth != "" && expectedAuth != providers.Oauth2 {
			return &handlers.Error{Class: "auth_mismatch", Message: "credential kind oauth2 does not match connector auth_type"}
		}
	case "api_key":
		if delivered.APIKey == "" {
			return &handlers.Error{Class: "goauthy_unavailable", Message: "goauthy api_key response missing api_key"}
		}
		if expectedAuth != "" && expectedAuth != providers.ApiKey {
			return &handlers.Error{Class: "auth_mismatch", Message: "credential kind api_key does not match connector auth_type"}
		}
	default:
		return &handlers.Error{Class: "auth_mismatch", Message: fmt.Sprintf("unsupported credential kind %q", delivered.Kind)}
	}
	if expectedProvider != "" && delivered.ProviderID != "" && !strings.EqualFold(delivered.ProviderID, expectedProvider) {
		return &handlers.Error{Class: "auth_mismatch", Message: "credential_ref provider mismatch"}
	}
	return nil
}

func dispatchConnector(ctx context.Context, conn amp.Connector, info *providers.ProviderInfo, operation string, input invokeInput) (handlers.Result, error) {
	switch operation {
	case "read", "list", "search":
		reader, ok := conn.(amp.ReadConnector)
		if !ok {
			return handlers.Result{}, unsupported("read")
		}
		fields := make(map[string]struct{}, len(input.Fields))
		for _, field := range input.Fields {
			fields[field] = struct{}{}
		}
		params := common.ReadParams{ObjectName: input.ObjectName, Fields: fields, NextPage: common.NextPageToken(input.NextPage)}
		if input.Filter != "" {
			validator, ok := conn.(amp.RawFilterConnector)
			if !ok {
				return handlers.Result{}, unsupported("raw filter")
			}
			filter := common.RawFilter{Filter: input.Filter}
			switch provider := conn.Provider(); {
			case providers.IsSalesforce(provider):
				filter.Type = "soql"
			case provider == providers.Marketo:
				filter.Type = "activityTypeIds"
			default:
				return handlers.Result{}, unsupported("raw filter")
			}
			if err := validator.ValidateRawFilter(filter); err != nil {
				return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: err.Error()}
			}
			params.RawFilter = &filter
		}
		result, err := reader.Read(ctx, params)
		if err != nil {
			return handlers.Result{}, connectorError(err)
		}
		return marshalResult(result)
	case "create", "update", "write", "upsert":
		writer, ok := conn.(amp.WriteConnector)
		if !ok {
			return handlers.Result{}, unsupported("write")
		}
		result, err := writer.Write(ctx, common.WriteParams{ObjectName: input.ObjectName, RecordId: input.RecordID, RecordData: input.Record})
		if err != nil {
			return handlers.Result{}, connectorError(err)
		}
		return marshalResult(result)
	case "delete", "remove":
		deleter, ok := conn.(amp.DeleteConnector)
		if !ok {
			return handlers.Result{}, unsupported("delete")
		}
		result, err := deleter.Delete(ctx, common.DeleteParams{ObjectName: input.ObjectName, RecordId: input.RecordID})
		if err != nil {
			return handlers.Result{}, connectorError(err)
		}
		return marshalResult(result)
	case "http", "raw":
		return rawRequest(ctx, conn, info, input)
	default:
		if input.Path != "" {
			return rawRequest(ctx, conn, info, input)
		}
		return handlers.Result{}, &handlers.Error{Class: "unsupported_operation", Message: fmt.Sprintf("connector operation %q is not supported", operation)}
	}
}

var forbiddenRawHeaders = map[string]bool{
	"authorization":       true,
	"proxy-authorization": true,
	"cookie":              true,
	"set-cookie":          true,
	"host":                true,
	"connection":          true,
	"keep-alive":          true,
	"proxy-connection":    true,
	"te":                  true,
	"trailer":             true,
	"transfer-encoding":   true,
	"upgrade":             true,
	"content-length":      true,
	"forwarded":           true,
}

func validateRequestHeaders(headers map[string]string, info *providers.ProviderInfo) (http.Header, error) {
	if len(headers) == 0 {
		return nil, nil
	}
	if len(headers) > maxRawHeaders {
		return nil, &handlers.Error{Class: "invalid_input", Message: fmt.Sprintf("too many headers (max %d)", maxRawHeaders)}
	}
	var providerAuthHeader string
	if info != nil && info.ApiKeyOpts != nil && info.ApiKeyOpts.Header != nil {
		providerAuthHeader = strings.ToLower(strings.TrimSpace(info.ApiKeyOpts.Header.Name))
	}
	out := make(http.Header, len(headers))
	totalBytes := 0
	for k, v := range headers {
		key := strings.TrimSpace(k)
		if key == "" || strings.ContainsAny(key, " \t\r\n:") || strings.ContainsAny(v, "\r\n") {
			return nil, &handlers.Error{Class: "invalid_input", Message: fmt.Sprintf("invalid header %q", k)}
		}
		lower := strings.ToLower(key)
		if forbiddenRawHeaders[lower] || strings.HasPrefix(lower, "x-forwarded-") || (providerAuthHeader != "" && lower == providerAuthHeader) {
			return nil, &handlers.Error{Class: "invalid_input", Message: fmt.Sprintf("header %q is not allowed", key)}
		}
		totalBytes += len(key) + len(v)
		if totalBytes > maxRawHeadersBytes {
			return nil, &handlers.Error{Class: "invalid_input", Message: "total header size exceeds limit"}
		}
		out.Set(key, v)
	}
	return out, nil
}

func buildRawRequestBody(input invokeInput) (io.Reader, string, error) {
	sources := 0
	if len(bytes.TrimSpace(input.Body)) > 0 {
		sources++
	}
	if input.BodyText != "" {
		sources++
	}
	if input.BodyBase64 != "" {
		sources++
	}
	if len(input.Form) > 0 {
		sources++
	}
	if len(input.Multipart) > 0 {
		sources++
	}
	if sources > 1 {
		return nil, "", &handlers.Error{Class: "invalid_input", Message: "only one of body, body_text, body_base64, form, or multipart may be set"}
	}
	if sources == 0 {
		return nil, strings.TrimSpace(input.ContentType), nil
	}
	switch {
	case len(bytes.TrimSpace(input.Body)) > 0:
		if len(input.Body) > maxRawBodyBytes {
			return nil, "", &handlers.Error{Class: "invalid_input", Message: "request body exceeds maximum size"}
		}
		ct := strings.TrimSpace(input.ContentType)
		if ct == "" {
			ct = "application/json"
		}
		return bytes.NewReader(input.Body), ct, nil
	case input.BodyText != "":
		if len(input.BodyText) > maxRawBodyBytes {
			return nil, "", &handlers.Error{Class: "invalid_input", Message: "request body_text exceeds maximum size"}
		}
		ct := strings.TrimSpace(input.ContentType)
		if ct == "" {
			ct = "text/plain; charset=utf-8"
		}
		return strings.NewReader(input.BodyText), ct, nil
	case input.BodyBase64 != "":
		raw, err := base64.StdEncoding.DecodeString(input.BodyBase64)
		if err != nil {
			return nil, "", &handlers.Error{Class: "invalid_input", Message: "invalid body_base64: " + err.Error()}
		}
		if len(raw) > maxRawBodyBytes {
			return nil, "", &handlers.Error{Class: "invalid_input", Message: "decoded body_base64 exceeds maximum size"}
		}
		ct := strings.TrimSpace(input.ContentType)
		if ct == "" {
			ct = "application/octet-stream"
		}
		return bytes.NewReader(raw), ct, nil
	case len(input.Form) > 0:
		vals := url.Values{}
		for k, v := range input.Form {
			vals.Set(k, v)
		}
		encoded := vals.Encode()
		if len(encoded) > maxRawBodyBytes {
			return nil, "", &handlers.Error{Class: "invalid_input", Message: "encoded form body exceeds maximum size"}
		}
		return strings.NewReader(encoded), "application/x-www-form-urlencoded", nil
	default:
		if len(input.Multipart) > maxMultipartParts {
			return nil, "", &handlers.Error{Class: "invalid_input", Message: fmt.Sprintf("too many multipart parts (max %d)", maxMultipartParts)}
		}
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		for _, part := range input.Multipart {
			if strings.TrimSpace(part.Field) == "" || strings.ContainsAny(part.Field, "\r\n\"") || strings.ContainsAny(part.Filename, "\r\n\"") {
				return nil, "", &handlers.Error{Class: "invalid_input", Message: "invalid multipart part field or filename"}
			}
			if part.Value != "" && part.Base64 != "" {
				return nil, "", &handlers.Error{Class: "invalid_input", Message: fmt.Sprintf("multipart part %q cannot set both value and base64", part.Field)}
			}
			var data []byte
			if part.Base64 != "" {
				var err error
				data, err = base64.StdEncoding.DecodeString(part.Base64)
				if err != nil {
					return nil, "", &handlers.Error{Class: "invalid_input", Message: fmt.Sprintf("invalid base64 in multipart part %q", part.Field)}
				}
			} else {
				data = []byte(part.Value)
			}
			var pw io.Writer
			var err error
			if part.Filename != "" || part.ContentType != "" {
				h := make(textproto.MIMEHeader)
				disp := fmt.Sprintf(`form-data; name="%s"`, part.Field)
				if part.Filename != "" {
					disp += fmt.Sprintf(`; filename="%s"`, part.Filename)
				}
				h.Set("Content-Disposition", disp)
				if part.ContentType != "" {
					if strings.ContainsAny(part.ContentType, "\r\n") {
						return nil, "", &handlers.Error{Class: "invalid_input", Message: "invalid multipart content_type"}
					}
					h.Set("Content-Type", part.ContentType)
				}
				pw, err = mw.CreatePart(h)
			} else {
				pw, err = mw.CreateFormField(part.Field)
			}
			if err != nil {
				return nil, "", &handlers.Error{Class: "invalid_input", Message: err.Error()}
			}
			if _, err := pw.Write(data); err != nil {
				return nil, "", &handlers.Error{Class: "invalid_input", Message: err.Error()}
			}
			if buf.Len() > maxRawBodyBytes {
				return nil, "", &handlers.Error{Class: "invalid_input", Message: "multipart body exceeds maximum size"}
			}
		}
		if err := mw.Close(); err != nil {
			return nil, "", &handlers.Error{Class: "invalid_input", Message: err.Error()}
		}
		return bytes.NewReader(buf.Bytes()), mw.FormDataContentType(), nil
	}
}

func rawRequest(ctx context.Context, conn amp.Connector, info *providers.ProviderInfo, input invokeInput) (handlers.Result, error) {
	if input.Path == "" {
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "path is required for raw connector calls"}
	}
	u, parseErr := url.Parse(input.Path)
	if parseErr != nil || u.IsAbs() || u.Host != "" || strings.HasPrefix(input.Path, "//") || u.User != nil || u.Fragment != "" || !strings.HasPrefix(u.Path, "/") {
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "path must be an origin-form relative URL"}
	}
	client := conn.JSONHTTPClient()
	if client == nil || client.HTTPClient == nil || client.HTTPClient.Client == nil {
		return handlers.Result{}, &handlers.Error{Class: "unsupported_operation", Message: "connector does not support raw HTTP calls"}
	}
	extraHeaders, err := validateRequestHeaders(input.Headers, info)
	if err != nil {
		return handlers.Result{}, err
	}
	method := strings.ToUpper(input.Method)
	if method == "" {
		method = http.MethodGet
	}
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: "method must be GET, POST, PUT, PATCH, or DELETE"}
	}
	var bodyReader io.Reader
	var contentType string
	if method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch {
		bodyReader, contentType, err = buildRawRequestBody(input)
		if err != nil {
			return handlers.Result{}, err
		}
	}
	target := strings.TrimRight(client.HTTPClient.Base, "/") + u.EscapedPath()
	if u.RawQuery != "" {
		target += "?" + u.RawQuery
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bodyReader)
	if err != nil {
		return handlers.Result{}, &handlers.Error{Class: "invalid_input", Message: err.Error()}
	}
	for k, vals := range extraHeaders {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := client.HTTPClient.Client.Do(req)
	if err != nil {
		return handlers.Result{}, connectorError(err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxRawResponseBytes+1))
	if err != nil {
		return handlers.Result{}, connectorError(err)
	}
	if len(respBytes) > maxRawResponseBytes {
		return handlers.Result{}, &handlers.Error{Class: "response_too_large", Message: fmt.Sprintf("connector response exceeds %d bytes", maxRawResponseBytes)}
	}
	if resp.StatusCode >= 400 {
		return handlers.Result{}, rawHTTPStatusError(resp.StatusCode, respBytes)
	}
	if len(respBytes) == 0 {
		return handlers.Result{Output: json.RawMessage("null")}, nil
	}
	respCT := resp.Header.Get("Content-Type")
	mediaType, _, _ := mime.ParseMediaType(respCT)
	isJSONContent := mediaType == "" || mediaType == "application/json" || strings.HasSuffix(mediaType, "+json")
	if isJSONContent && json.Valid(respBytes) {
		return handlers.Result{Output: append(json.RawMessage(nil), respBytes...)}, nil
	}
	envelope := map[string]any{
		"status_code":  resp.StatusCode,
		"content_type": respCT,
	}
	if isTextMediaType(mediaType) && utf8.Valid(respBytes) {
		envelope["body_text"] = string(respBytes)
	} else {
		envelope["body_base64"] = base64.StdEncoding.EncodeToString(respBytes)
	}
	return marshalResult(envelope)
}

func isTextMediaType(mediaType string) bool {
	return strings.HasPrefix(mediaType, "text/") ||
		mediaType == "application/xml" ||
		strings.HasSuffix(mediaType, "+xml") ||
		mediaType == "application/javascript" ||
		mediaType == "application/x-www-form-urlencoded"
}

func rawHTTPStatusError(status int, body []byte) *handlers.Error {
	snippet := strings.TrimSpace(string(body))
	if len(snippet) > 512 {
		snippet = snippet[:512] + "..."
	}
	msg := fmt.Sprintf("HTTP %d", status)
	if snippet != "" {
		msg += ": " + snippet
	}
	switch {
	case status == http.StatusUnauthorized:
		return &handlers.Error{Class: "auth_expired", Message: msg}
	case status == http.StatusForbidden:
		return &handlers.Error{Class: "permission_denied", Message: msg}
	case status == http.StatusNotFound:
		return &handlers.Error{Class: "not_found", Message: msg}
	case status == http.StatusConflict:
		return &handlers.Error{Class: "conflict", Message: msg}
	case status == http.StatusTooManyRequests:
		return &handlers.Error{Class: "rate_limited", Message: msg, Retryable: true}
	case status >= 500:
		return &handlers.Error{Class: "retryable", Message: msg, Retryable: true}
	default:
		return &handlers.Error{Class: "validation_failed", Message: msg}
	}
}

func marshalResult(value any) (handlers.Result, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return handlers.Result{}, &handlers.Error{Class: "connector_response_error", Message: err.Error()}
	}
	return handlers.Result{Output: data}, nil
}

func unsupported(operation string) error {
	return &handlers.Error{Class: "unsupported_operation", Message: fmt.Sprintf("connector does not support %s", operation)}
}

func connectorError(err error) *handlers.Error {
	if err == nil {
		return nil
	}
	class := "connector_error"
	retryable := false
	switch {
	case errors.Is(err, common.ErrAccessToken), errors.Is(err, common.ErrInvalidGrant):
		class = "auth_expired"
	case errors.Is(err, common.ErrForbidden):
		class = "permission_denied"
	case errors.Is(err, common.ErrLimitExceeded), common.ClassOf(err) == common.ErrorClassRateLimited:
		class, retryable = "rate_limited", true
	case errors.Is(err, common.ErrNotFound):
		class = "not_found"
	case errors.Is(err, common.ErrConflict):
		class = "conflict"
	case errors.Is(err, common.ErrFieldNotFound), common.ClassOf(err) == common.ErrorClassSchemaDriftField, common.ClassOf(err) == common.ErrorClassSchemaDriftObject:
		class = "schema_changed"
	case errors.Is(err, common.ErrBadRequest), errors.Is(err, common.ErrCaller), common.ClassOf(err) == common.ErrorClassBadRequest:
		class = "validation_failed"
	case errors.Is(err, common.ErrRetryable), errors.Is(err, common.ErrServer), common.ClassOf(err) == common.ErrorClassProvider5xx, common.ClassOf(err) == common.ErrorClassProviderMigration:
		class, retryable = "retryable", true
	}
	return &handlers.Error{Class: class, Message: err.Error(), Retryable: retryable}
}
