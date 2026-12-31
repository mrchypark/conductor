package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"math/big"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mrchypark/conductor/internal/executions"
	"github.com/mrchypark/conductor/internal/storage"
)

type ServiceSubmitter struct {
	Organization string `json:"organization"`
	Submitter    string `json:"submitter"`
}

type serviceSubmitterKey struct{}

type serviceOccurrenceReader interface {
	HasServiceOccurrence(context.Context, storage.ServiceSubmission) (bool, error)
}

func serviceHTTP(q storage.ServiceQueue, b executions.ServiceBindings, submitters map[string]ServiceSubmitter) http.Handler {
	mux := http.NewServeMux()
	const root = "/v1/workspaces/{workspace}/executions"
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if serviceMode(r, q, b) == "" {
			writeError(w, 503, "not ready")
			return
		}
		w.WriteHeader(200)
	})
	mux.HandleFunc("POST "+root, func(w http.ResponseWriter, r *http.Request) {
		mode := serviceMode(r, q, b)
		if mode == "" {
			writeError(w, 503, "not ready")
			return
		}
		if len(r.Header.Values("Prefer")) != 1 || !strings.EqualFold(strings.TrimSpace(r.Header.Get("Prefer")), "respond-async") || len(r.Header.Values("Authorization")) != 0 {
			writeError(w, 400, "expected async service request")
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		var req serviceRequest
		if err != nil || !req.decode(raw, r.PathValue("workspace")) {
			writeError(w, 400, "invalid service request")
			return
		}
		s := r.Context().Value(serviceSubmitterKey{}).(ServiceSubmitter)
		bind, err := b.Lookup(r.Context(), s.Organization, r.PathValue("workspace"), s.Submitter, req.Service.Ref, req.Service.Revision)
		if err != nil {
			serviceHTTPError(w, err)
			return
		}
		now := time.Now().UTC()
		input := jsontext.Value(bytes.Clone(bind.Input))
		if bind.Workspace != r.PathValue("workspace") || !req.matchesScope(bind, s, now) || !serviceCanonicalInput(&input) {
			writeError(w, 403, "binding denied")
			return
		}
		sub, ok := req.submission(bind)
		if !ok {
			writeError(w, 400, "invalid occurrence")
			return
		}
		if !bytes.Equal(req.Input, input) {
			// Never submit a mismatched input, even to test for a conflict.
			if reader, ok := q.(serviceOccurrenceReader); ok {
				exists, err := reader.HasServiceOccurrence(r.Context(), sub)
				if err != nil {
					serviceHTTPError(w, err)
					return
				}
				if exists {
					serviceHTTPError(w, storage.ErrServiceConflict)
					return
				}
			}
			writeError(w, 403, "binding denied")
			return
		}
		if sub.Write && mode == "read_only" {
			writeError(w, 503, "writes unavailable")
			return
		}
		e, err := q.Submit(r.Context(), sub, bind.SnapshotGeneration, now)
		if err != nil {
			serviceHTTPError(w, err)
			return
		}
		serviceStatus(w, 202, e)
	})
	const item = root + "/{id}"
	scoped := func(w http.ResponseWriter, r *http.Request) {
		s := r.Context().Value(serviceSubmitterKey{}).(ServiceSubmitter)
		ctx, ws, id := r.Context(), r.PathValue("workspace"), r.PathValue("id")
		if r.Pattern == "GET "+item+"/events" {
			events, err := q.Events(ctx, ws, s.Organization, s.Submitter, id)
			if err != nil {
				serviceHTTPError(w, err)
				return
			}
			out := make([]map[string]any, 0, len(events))
			for _, e := range events {
				out = append(out, map[string]any{"stage": e.Stage, "outcome": e.Outcome, "attempt": e.Attempt, "call_seq": e.CallSeq, "generation": e.Generation, "connection_revision": e.ConnectionRevision, "at": e.At})
			}
			writeJSON(w, 200, out)
			return
		}
		if r.Method == http.MethodPost {
			if err := q.Cancel(ctx, ws, s.Organization, s.Submitter, id, time.Now().UTC()); err != nil {
				serviceHTTPError(w, err)
				return
			}
		}
		e, err := q.Get(ctx, ws, s.Organization, s.Submitter, id)
		if err != nil {
			serviceHTTPError(w, err)
			return
		}
		serviceStatus(w, 200, e)
	}
	mux.HandleFunc("GET "+item, scoped)
	mux.HandleFunc("GET "+item+"/events", scoped)
	mux.HandleFunc("POST "+item+"/cancel", scoped)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 || len(r.TLS.VerifiedChains[0][0].URIs) != 1 {
			writeError(w, 401, "unverified submitter")
			return
		}
		// Identity comes only from the verified URI SAN, including on reused connections.
		leaf := r.TLS.VerifiedChains[0][0]
		now := time.Now()
		if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
			writeError(w, 401, "expired submitter")
			return
		}
		for _, h := range []string{"X-Organization-ID", "X-Submitter", "X-Forwarded-Client-Cert", "X-Forwarded-User", "X-Remote-User"} {
			r.Header.Del(h)
		}
		uri := r.TLS.VerifiedChains[0][0].URIs[0]
		s := submitters[uri.String()]
		if !uri.IsAbs() || strings.TrimSpace(s.Organization) == "" || strings.TrimSpace(s.Submitter) == "" {
			writeError(w, 401, "unverified submitter")
			return
		}
		if q == nil {
			writeError(w, 503, "not ready")
			return
		}
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), serviceSubmitterKey{}, s)))
	})
}

func serviceMode(r *http.Request, q storage.ServiceQueue, b executions.ServiceBindings) string {
	if b == nil || b.Ready(r.Context()) != nil {
		return ""
	}
	c, err := q.Control(r.Context())
	if err != nil || (c.Mode != "enabled" && c.Mode != "read_only") {
		return ""
	}
	return c.Mode
}

func serviceHTTPError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, storage.ErrNotFound):
		writeError(w, 404, "execution not found")
	case errors.Is(err, executions.ErrServiceDenied):
		writeError(w, 403, "binding denied")
	case errors.Is(err, storage.ErrServiceExpired):
		writeError(w, 400, "invalid occurrence")
	case errors.Is(err, storage.ErrServiceConflict):
		writeError(w, 409, "occurrence conflict")
	default:
		writeError(w, 503, "service unavailable")
	}
}

func serviceStatus(w http.ResponseWriter, status int, e storage.ServiceExecution) {
	writeJSON(w, status, map[string]any{"id": e.ID, "status": e.Status, "attempt": e.Attempt, "error_class": e.ErrorClass, "scheduled_at": e.ScheduledAt, "deadline_at": e.DeadlineAt})
}

type serviceRequest struct {
	RequestID string         `json:"execution_request_id"`
	Key       string         `json:"idempotency_key"`
	Handler   string         `json:"handler"`
	Version   string         `json:"handler_version"`
	Operation string         `json:"operation"`
	Input     jsontext.Value `json:"input"`
	Deadline  string         `json:"deadline_at"`
	Retry     struct {
		MaxAttempts int `json:"max_attempts"`
	} `json:"retry_policy"`
	Service struct {
		Schedule string `json:"schedule_id"`
		At       string `json:"scheduled_at"`
		Ref      string `json:"binding_ref"`
		Revision int64  `json:"binding_revision"`
	} `json:"service_execution"`
}

const serviceTimeLayout = "2006-01-02T15:04:05.000000000Z"

var serviceTimePattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)

func serviceTime(s string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, s)
	t = t.UTC()
	return t, err == nil && serviceTimePattern.MatchString(s) && t.Year() > 0 && t.Year() <= 9999
}

func (a *serviceRequest) decode(raw []byte, workspace string) bool {
	var fields map[string]jsontext.Value
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	for alias, name := range map[string]string{"handler_key": "handler", "function_id": "handler", "operation_key": "operation", "retry": "retry_policy"} {
		if v, ok := fields[alias]; ok {
			if _, present := fields[name]; present {
				return false
			}
			fields[name] = v
			delete(fields, alias)
		}
	}
	if v, ok := fields["workspace_id"]; ok {
		var ws string
		if json.Unmarshal(v, &ws) != nil || ws != workspace {
			return false
		}
		delete(fields, "workspace_id")
	}
	normalized, err := json.Marshal(fields)
	if err != nil || json.Unmarshal(normalized, a, json.RejectUnknownMembers(true)) != nil {
		return false
	}
	if _, ok := fields["retry_policy"]; !ok {
		a.Retry.MaxAttempts = 1
	}
	for _, v := range []string{a.RequestID, a.Key, a.Handler, a.Version, a.Operation, a.Service.Schedule, a.Service.Ref} {
		if v == "" || strings.TrimSpace(v) != v {
			return false
		}
	}
	return a.Service.Revision > 0 && a.Service.Revision <= 1<<53-1 &&
		a.Retry.MaxAttempts > 0 && int64(a.Retry.MaxAttempts) <= 1<<53-1 &&
		serviceCanonicalInput(&a.Input)
}

// JCS rounds numbers to binary64. Reject numeric aliases that would change
// decimal value, rather than accepting an input different from the binding.
func serviceCanonicalInput(v *jsontext.Value) bool {
	if v.Kind() != '{' {
		return false
	}
	d := jsontext.NewDecoder(bytes.NewReader(*v))
	for {
		tok, err := d.ReadToken()
		if err == io.EOF {
			break
		}
		if err != nil {
			return false
		}
		if tok.Kind() != '0' {
			continue
		}
		s := tok.String()
		if len(s) > 1024 {
			return false
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return false
		}
		original, ok := new(big.Rat).SetString(s)
		rounded, _ := new(big.Rat).SetString(strconv.FormatFloat(f, 'g', -1, 64))
		if !ok || original.Cmp(rounded) != 0 || original.IsInt() && original.Num().BitLen() > 53 {
			return false
		}
	}
	return v.Canonicalize() == nil
}

func (a serviceRequest) matchesScope(b executions.ServiceBinding, s ServiceSubmitter, now time.Time) bool {
	return b.OrganizationID == s.Organization && b.Submitter == s.Submitter && b.Ref == a.Service.Ref && b.Revision == a.Service.Revision && b.ScheduleID == a.Service.Schedule && b.ExpiresAt.After(now) &&
		b.Handler == a.Handler && b.HandlerVersion == a.Version && b.Operation == a.Operation
}

func (a serviceRequest) submission(b executions.ServiceBinding) (storage.ServiceSubmission, bool) {
	var sub storage.ServiceSubmission
	at, ok := serviceTime(a.Service.At)
	deadline, valid := serviceTime(a.Deadline)
	if !ok || !valid || !deadline.After(at) || b.MaxAgeSeconds <= 0 || b.MaxAgeSeconds > int64((1<<63-1)/time.Second) {
		return sub, false
	}
	effective := at.Add(time.Duration(b.MaxAgeSeconds) * time.Second)
	if deadline.Before(effective) {
		effective = deadline
	}
	a.Service.At = at.Format(serviceTimeLayout)
	a.Deadline = deadline.Format(serviceTimeLayout)
	bindingHash := executions.ServiceBindingFingerprint(b)
	if bindingHash == "" || b.Connection.Revision > 1<<53-1 {
		return sub, false
	}
	raw, err := json.Marshal(map[string]any{
		"organization": b.OrganizationID, "workspace": b.Workspace, "submitter": b.Submitter, "service_account": b.ServiceAccount,
		"binding": bindingHash, "function_hash": b.FunctionHash, "connection_revision": b.Connection.Revision,
		"service_execution": a.Service, "handler": a.Handler, "handler_version": a.Version, "operation": a.Operation,
		"input": a.Input, "deadline_at": a.Deadline, "retry_policy": a.Retry,
	})
	canon := jsontext.Value(raw)
	if err != nil || canon.Canonicalize() != nil {
		return sub, false
	}
	hash := sha256.Sum256(canon)
	sub = storage.ServiceSubmission{
		WorkspaceID: b.Workspace, OrganizationID: b.OrganizationID, Submitter: b.Submitter,
		ScheduleID: b.ScheduleID, ExecutionRequestID: a.RequestID, IdempotencyKey: a.Key,
		BindingRef: b.Ref, BindingRevision: b.Revision, ScheduledAt: at, DeadlineAt: effective,
		MaxAttempts: a.Retry.MaxAttempts, Fingerprint: hex.EncodeToString(hash[:]), Payload: []byte(bindingHash),
	}
	for _, rule := range b.Rules {
		if rule.Write() {
			sub.Write = true
		}
	}
	return sub, true
}
