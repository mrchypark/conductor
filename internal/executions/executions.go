// Package executions coordinates one durable request with one local handler call.
package executions

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/persistence"
	"github.com/mrchypark/conductor/internal/storage"
)

type Actor struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

type RetryPolicy struct {
	MaxAttempts int           `json:"max_attempts"`
	Backoff     time.Duration `json:"-"`
	BackoffMode string        `json:"backoff,omitempty"`
}

// UnmarshalJSON accepts the service contract's human-readable backoff mode
// while retaining a duration for callers that configure the runtime directly.
func (p *RetryPolicy) UnmarshalJSON(data []byte) error {
	var wire struct {
		MaxAttempts int             `json:"max_attempts"`
		Backoff     json.RawMessage `json:"backoff"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	p.MaxAttempts = wire.MaxAttempts
	p.Backoff = 0
	p.BackoffMode = ""
	if len(wire.Backoff) == 0 || string(wire.Backoff) == "null" {
		return nil
	}
	var mode string
	if err := json.Unmarshal(wire.Backoff, &mode); err == nil {
		p.BackoffMode = mode
		return nil
	}
	var duration int64
	if err := json.Unmarshal(wire.Backoff, &duration); err != nil {
		return fmt.Errorf("retry backoff must be a mode or duration in nanoseconds: %w", err)
	}
	p.Backoff = time.Duration(duration)
	return nil
}

type ExecutionRequest struct {
	ExecutionRequestID string          `json:"execution_request_id"`
	WorkspaceID        string          `json:"workspace_id"`
	WorkflowKey        string          `json:"workflow_key"`
	WorkflowVersion    uint64          `json:"workflow_version"`
	WorkflowInstanceID string          `json:"workflow_instance_id"`
	TaskID             string          `json:"task_id"`
	NodeKey            string          `json:"node_key"`
	HandlerKey         string          `json:"handler_key"`
	HandlerVersion     string          `json:"handler_version"`
	OperationKey       string          `json:"operation_key"`
	ConnectionID       string          `json:"connection_id"`
	CredentialRevision int64           `json:"credential_revision"`
	CredentialRef      string          `json:"credential_ref,omitempty"`
	SubjectToken       string          `json:"-"`
	DelegationToken    string          `json:"-"`
	ExpiresAt          time.Time       `json:"expires_at,omitempty"`
	Priority           int             `json:"priority,omitempty"`
	SubjectRef         json.RawMessage `json:"subject_ref,omitempty"`
	InputRef           json.RawMessage `json:"input_ref,omitempty"`
	DeadlineAt         time.Time       `json:"deadline_at,omitempty"`
	Actor              Actor           `json:"actor"`
	Input              json.RawMessage `json:"input"`
	Timeout            time.Duration   `json:"timeout"`
	Retry              RetryPolicy     `json:"retry"`
	CorrelationID      string          `json:"correlation_id"`
	CausationID        string          `json:"causation_id"`
	AttemptID          string          `json:"attempt_id,omitempty"`
	IdempotencyKey     string          `json:"idempotency_key"`
}

// UnmarshalJSON keeps the internal names stable while accepting the canonical
// execution wire aliases (handler, operation, timeout_seconds, retry_policy).
func (r *ExecutionRequest) UnmarshalJSON(data []byte) error {
	type alias ExecutionRequest
	var wire struct {
		*alias
		ServiceExecution json.RawMessage `json:"service_execution"`
		Handler          string          `json:"handler"`
		HandlerKey       string          `json:"handler_key"`
		FunctionID       string          `json:"function_id"`
		Operation        string          `json:"operation"`
		OperationKey     string          `json:"operation_key"`
		TimeoutSeconds   *float64        `json:"timeout_seconds"`
		RetryPolicy      json.RawMessage `json:"retry_policy"`
	}
	wire.alias = (*alias)(r)
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if wire.ServiceExecution != nil {
		return errors.New("service_execution requires the dedicated scheduler endpoint")
	}
	if r.HandlerKey == "" {
		r.HandlerKey = wire.Handler
	}
	if r.HandlerKey == "" {
		r.HandlerKey = wire.HandlerKey
	}
	if r.HandlerKey == "" {
		r.HandlerKey = wire.FunctionID
	}
	if r.OperationKey == "" {
		r.OperationKey = wire.Operation
	}
	if r.OperationKey == "" {
		r.OperationKey = wire.OperationKey
	}
	if wire.TimeoutSeconds != nil {
		if *wire.TimeoutSeconds < 0 || *wire.TimeoutSeconds > float64(math.MaxInt64)/float64(time.Second) {
			return errors.New("timeout_seconds is out of range")
		}
		r.Timeout = time.Duration(*wire.TimeoutSeconds * float64(time.Second))
	}
	if len(wire.RetryPolicy) > 0 && string(wire.RetryPolicy) != "null" {
		if err := json.Unmarshal(wire.RetryPolicy, &r.Retry); err != nil {
			return err
		}
	}
	return nil
}

func (r ExecutionRequest) MarshalJSON() ([]byte, error) {
	type alias ExecutionRequest
	data, err := json.Marshal(alias(r))
	if err != nil {
		return nil, err
	}
	var wire map[string]any
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, err
	}
	delete(wire, "handler_key")
	delete(wire, "operation_key")
	delete(wire, "timeout")
	delete(wire, "retry")
	if r.DeadlineAt.IsZero() {
		delete(wire, "deadline_at")
	}
	if r.ExpiresAt.IsZero() {
		delete(wire, "expires_at")
	}
	wire["handler"] = r.HandlerKey
	if r.OperationKey != "" {
		wire["operation"] = r.OperationKey
	}
	if r.Timeout > 0 {
		wire["timeout_seconds"] = r.Timeout.Seconds()
	}
	if r.Retry.MaxAttempts > 0 || r.Retry.Backoff > 0 || r.Retry.BackoffMode != "" {
		wire["retry_policy"] = r.Retry
	}
	return json.Marshal(wire)
}

type Execution struct {
	ID                 string          `json:"id"`
	ExecutionRequestID string          `json:"execution_request_id"`
	Status             string          `json:"status"`
	HandlerKey         string          `json:"handler_key"`
	HandlerVersion     string          `json:"handler_version"`
	OperationKey       string          `json:"operation_key"`
	ConnectionID       string          `json:"connection_id"`
	CorrelationID      string          `json:"correlation_id,omitempty"`
	CausationID        string          `json:"causation_id,omitempty"`
	AttemptID          string          `json:"attempt_id,omitempty"`
	Input              json.RawMessage `json:"input"`
	Output             json.RawMessage `json:"output,omitempty"`
	Error              *handlers.Error `json:"error,omitempty"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
}

// TokenExchanger exchanges a caller's human subject_token for a DPoP-bound delegation token.
type TokenExchanger interface {
	ExchangeToken(ctx context.Context, subjectToken string) ([]byte, time.Time, error)
}

const cancelEphemeralTopic = "conductor.cancel"

type Service struct {
	check        *delegatedCheck
	store        *storage.Store
	registry     *handlers.Registry
	exchanger    TokenExchanger
	hostProxy    func(workspaceID, credentialRef, delegationToken string, expiresAt time.Time) handlers.HostConnectorFunc
	activeMu     sync.Mutex
	nextActiveID uint64
	active       map[string]map[uint64]context.CancelFunc
}

func (s *Service) trackActive(id string, cancel context.CancelFunc) func() {
	s.activeMu.Lock()
	if s.active == nil {
		s.active = make(map[string]map[uint64]context.CancelFunc)
	}
	s.nextActiveID++
	token := s.nextActiveID
	if s.active[id] == nil {
		s.active[id] = make(map[uint64]context.CancelFunc)
	}
	s.active[id][token] = cancel
	s.activeMu.Unlock()
	return func() {
		s.activeMu.Lock()
		if entries := s.active[id]; entries != nil {
			delete(entries, token)
			if len(entries) == 0 {
				delete(s.active, id)
			}
		}
		s.activeMu.Unlock()
	}
}

func (s *Service) cancelActive(id string) {
	s.activeMu.Lock()
	var cancels []context.CancelFunc
	for _, fn := range s.active[id] {
		cancels = append(cancels, fn)
	}
	s.activeMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}

// SetTokenExchanger configures the RFC 8693 delegation token exchanger.
func (s *Service) SetTokenExchanger(ex TokenExchanger) {
	s.exchanger = ex
}

// SetHostProxy configures the host-mediated connector callback factory for guest handlers.
func (s *Service) SetHostProxy(fn func(workspaceID, credentialRef, delegationToken string, expiresAt time.Time) handlers.HostConnectorFunc) {
	s.hostProxy = fn
}

// Claim is the worker-facing pull protocol payload. The worker executes the
// pinned request and reports completion/failure with the returned lease token.
type Claim struct {
	Request ExecutionRequest    `json:"request"`
	Lease   storage.LeaseRecord `json:"lease"`
}

// Poll asks the durable queue for one execution. ErrNotFound means the queue
// is currently empty and is intentionally not a service failure.
func (s *Service) Poll(ctx context.Context, workerID string, leaseTTL time.Duration) (Claim, error) {
	if s.check != nil {
		return Claim{}, errors.New("delegated execution requires internal worker")
	}
	if workerID == "" {
		return Claim{}, errors.New("worker_id is required")
	}
	request, lease, err := s.store.ClaimNext(ctx, workerID, leaseTTL)
	if err != nil {
		return Claim{}, err
	}
	if _, marked := delegatedRef(request.SubjectRef); marked {
		_, err := s.finishLease(ctx, lease, lease.ExecutionID, nil, &handlers.Error{Class: "authorization_denied", Message: "delegated check unavailable"}, lease.AttemptNumber)
		if err != nil {
			return Claim{}, err
		}
		return Claim{}, errors.New("delegated check unavailable")
	}
	return Claim{Request: fromRecord(request), Lease: lease}, nil
}

func (s *Service) Heartbeat(ctx context.Context, workerID, leaseID string, fencingToken int64, ttl time.Duration) error {
	if _, err := s.leaseForWorker(ctx, workerID, leaseID, fencingToken); err != nil {
		return err
	}
	return s.store.HeartbeatLease(ctx, leaseID, fencingToken, ttl)
}

func (s *Service) Complete(ctx context.Context, workerID, leaseID string, fencingToken int64, executionID string, output json.RawMessage, attempt int) (Execution, error) {
	if len(output) > 0 && !json.Valid(output) {
		return Execution{}, &handlers.Error{Class: "invalid_output", Message: "worker output must be valid JSON"}
	}
	lease, err := s.leaseForWorker(ctx, workerID, leaseID, fencingToken)
	if err != nil {
		return Execution{}, err
	}
	if lease.ExecutionID != executionID || lease.AttemptNumber != attempt {
		return Execution{}, errors.New("lease does not match execution attempt")
	}
	if err := s.store.CompleteExecutionWithLease(ctx, leaseID, fencingToken, executionID, "succeeded", output, "", "", false, attempt); err != nil {
		return Execution{}, err
	}
	return s.Get(ctx, executionID)
}

func (s *Service) Fail(ctx context.Context, workerID, leaseID string, fencingToken int64, executionID string, attempt int, failure handlers.Error) (Execution, error) {
	lease, err := s.leaseForWorker(ctx, workerID, leaseID, fencingToken)
	if err != nil {
		return Execution{}, err
	}
	if lease.ExecutionID != executionID || lease.AttemptNumber != attempt {
		return Execution{}, errors.New("lease does not match execution attempt")
	}
	execRecord, err := s.store.GetExecution(ctx, executionID)
	if err != nil {
		return Execution{}, err
	}
	request, err := s.store.GetExecutionRequest(ctx, execRecord.ExecutionRequestID)
	if err != nil {
		return Execution{}, err
	}
	maxAttempts := request.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	if failure.Retryable && attempt < maxAttempts {
		delay := nextBackoff(request.RetryBackoff, request.RetryBackoffMode, attempt)
		if err := s.store.RetryExecutionWithLease(ctx, leaseID, fencingToken, executionID, attempt, failure.Class, failure.Message, time.Now().UTC().Add(delay)); err != nil {
			return Execution{}, err
		}
		return s.Get(ctx, executionID)
	}
	status := "failed"
	if failure.Class == "timed_out" || failure.Class == "deadline_exceeded" {
		status = "timed_out"
	} else if failure.Class == "cancelled" {
		status = "cancelled"
	}
	if err := s.store.CompleteExecutionWithLease(ctx, leaseID, fencingToken, executionID, status, nil, failure.Class, failure.Message, failure.Retryable, attempt); err != nil {
		return Execution{}, err
	}
	return s.Get(ctx, executionID)
}

func (s *Service) leaseForWorker(ctx context.Context, workerID, leaseID string, fencingToken int64) (storage.LeaseRecord, error) {
	if workerID == "" || leaseID == "" {
		return storage.LeaseRecord{}, errors.New("worker_id and lease_id are required")
	}
	lease, err := s.store.Lease(ctx, leaseID)
	if err != nil {
		return storage.LeaseRecord{}, err
	}
	if lease.WorkerID != workerID || lease.FencingToken != fencingToken || lease.ExpiresAt.Before(time.Now().UTC()) {
		return storage.LeaseRecord{}, errors.New("lease is stale or owned by another worker")
	}
	return lease, nil
}

func NewService(store *storage.Store, registry *handlers.Registry) (*Service, error) {
	if store == nil || registry == nil {
		return nil, errors.New("store and registry are required")
	}
	return &Service{store: store, registry: registry}, nil
}

func (s *Service) SetCallbackTarget(url string) { s.store.SetCallbackTarget(url) }

func (s *Service) Submit(ctx context.Context, request ExecutionRequest) (Execution, error) {
	request = s.normalizeRequest(request)
	if err := s.bindReference(&request); err != nil {
		return Execution{}, err
	}
	if err := validate(request); err != nil {
		return Execution{}, err
	}
	id := "exec_" + request.ExecutionRequestID
	if existing, found, err := s.precheckExisting(ctx, request, id); err != nil {
		return Execution{}, err
	} else if found {
		return existing, nil
	}
	var err error
	request, err = s.prepareDelegation(ctx, request)
	if err != nil {
		return Execution{}, err
	}
	if !request.ExpiresAt.IsZero() && !time.Now().UTC().Before(request.ExpiresAt) {
		return Execution{}, &handlers.Error{Class: "auth_expired", Message: "credential or execution expires_at has already passed"}
	}
	created, err := s.store.CreateExecution(ctx, toRecord(request), id)
	if err != nil {
		if errors.Is(err, persistence.ErrCommitUnknown) {
			return Execution{}, err
		}
		if conflictErr := s.checkIdempotencyKey(ctx, request); conflictErr != nil {
			return Execution{}, conflictErr
		}
		return Execution{}, err
	}
	if !created {
		if err := s.checkIdempotency(ctx, request); err != nil {
			return Execution{}, err
		}
	}
	return s.Get(ctx, id)
}

func (s *Service) precheckExisting(ctx context.Context, request ExecutionRequest, execID string) (Execution, bool, error) {
	if err := s.checkIdempotencyKey(ctx, request); err != nil {
		return Execution{}, false, err
	}
	if _, err := s.store.GetExecutionRequest(ctx, request.ExecutionRequestID); err == nil {
		if err := s.checkIdempotency(ctx, request); err != nil {
			return Execution{}, false, err
		}
		existing, err := s.Get(ctx, execID)
		if err != nil {
			return Execution{}, false, err
		}
		return existing, true, nil
	} else if !errors.Is(err, storage.ErrNotFound) {
		return Execution{}, false, err
	}
	return Execution{}, false, nil
}

func (s *Service) prepareDelegation(ctx context.Context, request ExecutionRequest) (ExecutionRequest, error) {
	if request.CredentialRef == "" {
		return request, nil
	}
	if !request.DeadlineAt.IsZero() && !time.Now().UTC().Before(request.DeadlineAt) {
		return request, &handlers.Error{Class: "validation_failed", Message: "execution deadline_at has already passed"}
	}
	if request.SubjectToken != "" && containsRawToken(request.SubjectToken, request.Input, request.SubjectRef, request.InputRef) {
		return request, &handlers.Error{Class: "validation_failed", Message: "raw authorization token must not appear in request payload"}
	}
	if s.exchanger == nil {
		return request, nil
	}
	if strings.TrimSpace(request.SubjectToken) == "" {
		return request, &handlers.Error{Class: "unauthorized", Message: "Authorization Bearer token is required when credential_ref is set"}
	}
	delToken, delExp, err := s.exchanger.ExchangeToken(ctx, request.SubjectToken)
	request.SubjectToken = ""
	if err != nil {
		return request, err
	}
	if !delExp.IsZero() && (request.ExpiresAt.IsZero() || delExp.Before(request.ExpiresAt)) {
		request.ExpiresAt = delExp
	}
	if !request.ExpiresAt.IsZero() && !time.Now().UTC().Before(request.ExpiresAt) {
		return request, &handlers.Error{Class: "auth_expired", Message: "delegation token has already expired"}
	}
	request.DelegationToken = string(delToken)
	return request, nil
}

func containsRawToken(token string, blobs ...[]byte) bool {
	if token == "" {
		return false
	}
	sum := sha256.Sum256([]byte(token))
	digest := hex.EncodeToString(sum[:])
	bearer := "Bearer " + token
	for _, b := range blobs {
		if len(b) == 0 {
			continue
		}
		s := string(b)
		if strings.Contains(s, token) || strings.Contains(s, bearer) || strings.Contains(s, digest) {
			return true
		}
	}
	return false
}

// RunWorker drains queued executions and recovers expired leases. It is a
// deliberately small polling loop; SQLite remains the durable coordination
// point until a broker is justified by throughput measurements.
func (s *Service) RunWorker(ctx context.Context, workerID string, poll, leaseTTL time.Duration) error {
	if workerID == "" {
		workerID = "worker"
	}
	if poll <= 0 {
		poll = 250 * time.Millisecond
	}
	if leaseTTL <= 0 {
		leaseTTL = time.Minute
	}
	var notify <-chan uint64
	if ch, cancelWatch, err := s.store.Persistence().WatchTables("executions", "retry_timers", "leases"); err == nil {
		notify = ch
		defer cancelWatch()
	}
	if cancelCh, unsubCancel, err := s.store.Persistence().EphemeralSubscribe(cancelEphemeralTopic); err == nil {
		subCtx, stopSub := context.WithCancel(ctx)
		cancelDone := make(chan struct{})
		go func() {
			defer close(cancelDone)
			for {
				select {
				case <-subCtx.Done():
					return
				case payload, ok := <-cancelCh:
					if !ok {
						return
					}
					if id := strings.TrimSpace(string(payload)); id != "" {
						s.cancelActive(id)
					}
				}
			}
		}()
		defer func() {
			stopSub()
			unsubCancel()
			<-cancelDone
		}()
	}
	for {
		if err := s.store.RecoverExpiredLeases(ctx, time.Now().UTC()); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !waitPoll(ctx, poll) {
				return ctx.Err()
			}
			continue
		}
		req, lease, err := s.store.ClaimNext(ctx, workerID, leaseTTL)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, storage.ErrNotFound) && notify != nil {
				ok, open := waitPollOrNotify(ctx, poll, notify)
				if !open {
					notify = nil
				}
				if !ok {
					return ctx.Err()
				}
				continue
			}
			if !waitPoll(ctx, poll) {
				return ctx.Err()
			}
			continue
		}
		request := fromRecord(req)
		execErr := s.executeClaim(ctx, request, lease, leaseTTL)
		if execErr != nil && ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func waitPoll(ctx context.Context, poll time.Duration) bool {
	t := time.NewTimer(poll)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func waitPollOrNotify(ctx context.Context, poll time.Duration, notify <-chan uint64) (cont bool, open bool) {
	t := time.NewTimer(poll)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false, true
	case _, ok := <-notify:
		return true, ok
	case <-t.C:
		return true, true
	}
}

func (s *Service) startLeaseHeartbeat(ctx context.Context, lease storage.LeaseRecord, leaseTTL time.Duration, onLost context.CancelFunc) func() {
	if leaseTTL < 30*time.Millisecond {
		return func() {}
	}
	interval := leaseTTL / 3
	if interval > 15*time.Second {
		interval = 15 * time.Second
	}
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if err := s.store.HeartbeatLease(hbCtx, lease.ID, lease.FencingToken, leaseTTL); err != nil {
					if hbCtx.Err() == nil && onLost != nil {
						onLost()
					}
					return
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func fromRecord(r storage.ExecutionRequestRecord) ExecutionRequest {
	return ExecutionRequest{ExecutionRequestID: r.ID, WorkspaceID: r.WorkspaceID, WorkflowKey: r.WorkflowKey, WorkflowVersion: r.WorkflowVersion, WorkflowInstanceID: r.WorkflowID, TaskID: r.TaskID, NodeKey: r.NodeKey, HandlerKey: r.HandlerKey, HandlerVersion: r.HandlerVersion, OperationKey: r.OperationKey, ConnectionID: r.ConnectionID, CredentialRevision: r.CredentialRevision, CredentialRef: r.CredentialRef, DelegationToken: string(r.DelegationToken), ExpiresAt: r.ExpiresAt, Priority: r.Priority, SubjectRef: r.SubjectRef, InputRef: r.InputRef, DeadlineAt: r.DeadlineAt, Actor: Actor{Type: r.ActorType, ID: r.ActorID}, Input: r.Input, Timeout: r.Timeout, Retry: RetryPolicy{MaxAttempts: r.MaxAttempts, Backoff: r.RetryBackoff, BackoffMode: r.RetryBackoffMode}, CorrelationID: r.CorrelationID, CausationID: r.CausationID, AttemptID: r.AttemptID, IdempotencyKey: r.IdempotencyKey}
}

func (s *Service) executeClaim(ctx context.Context, request ExecutionRequest, lease storage.LeaseRecord, leaseTTL time.Duration) error {
	callCtx, cancelCall := context.WithCancel(ctx)
	defer cancelCall()
	untrack := s.trackActive(lease.ExecutionID, cancelCall)
	defer untrack()
	stopHB := s.startLeaseHeartbeat(ctx, lease, leaseTTL, cancelCall)
	defer stopHB()
	handler, err := s.registry.ResolveScopedContext(ctx, request.WorkspaceID, request.HandlerKey, request.HandlerVersion)
	if err != nil {
		_, err = s.finishLease(ctx, lease, lease.ExecutionID, nil, &handlers.Error{Class: "handler_not_found", Message: err.Error()}, lease.AttemptNumber)
		return err
	}
	if err := handlers.ValidateJSON(handler.Manifest().InputSchema, request.Input); err != nil {
		_, finishErr := s.finishLease(ctx, lease, lease.ExecutionID, nil, &handlers.Error{Class: "validation_failed", Message: err.Error()}, lease.AttemptNumber)
		return finishErr
	}
	timeout := request.Timeout
	if timeout <= 0 && handler.Manifest().DefaultTimeout > 0 {
		timeout = time.Duration(handler.Manifest().DefaultTimeout) * time.Second
	}
	if timeout > 0 {
		timeoutCtx, cancelTimeout := context.WithTimeout(callCtx, timeout)
		callCtx = timeoutCtx
		defer cancelTimeout()
	}
	if !request.DeadlineAt.IsZero() {
		if !time.Now().Before(request.DeadlineAt) {
			_, err = s.finishLease(ctx, lease, lease.ExecutionID, nil, &handlers.Error{Class: "deadline_exceeded", Message: "execution deadline has passed"}, lease.AttemptNumber)
			return err
		}
		deadlineCtx, deadlineCancel := context.WithDeadline(callCtx, request.DeadlineAt)
		callCtx = deadlineCtx
		defer deadlineCancel()
	}
	if !request.ExpiresAt.IsZero() {
		if !time.Now().Before(request.ExpiresAt) {
			_, err = s.finishLease(ctx, lease, lease.ExecutionID, nil, &handlers.Error{Class: "auth_expired", Message: "credential handle has expired"}, lease.AttemptNumber)
			return err
		}
		expCtx, expCancel := context.WithDeadline(callCtx, request.ExpiresAt)
		callCtx = expCtx
		defer expCancel()
	}
	if s.hostProxy != nil {
		callCtx = handlers.WithHostConnector(callCtx, s.hostProxy(request.WorkspaceID, request.CredentialRef, request.DelegationToken, request.ExpiresAt))
	}
	maxAttempts := request.Retry.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	guard := s.attemptGuard(&request)
	for attempt := lease.AttemptNumber; attempt <= maxAttempts; attempt++ {
		if denial := guard(callCtx); denial != nil {
			_, err = s.finishLease(ctx, lease, lease.ExecutionID, nil, denial, attempt)
			return err
		}
		result, execErr := handler.Execute(callCtx, handlers.Request{ExecutionID: lease.ExecutionID, ExecutionRequestID: request.ExecutionRequestID, WorkspaceID: request.WorkspaceID, WorkflowKey: request.WorkflowKey, WorkflowVersion: request.WorkflowVersion, WorkflowInstanceID: request.WorkflowInstanceID, TaskID: request.TaskID, NodeKey: request.NodeKey, HandlerKey: request.HandlerKey, HandlerVersion: request.HandlerVersion, OperationKey: request.OperationKey, ConnectionID: request.ConnectionID, CredentialRevision: request.CredentialRevision, CredentialRef: request.CredentialRef, ExpiresAt: request.ExpiresAt, SubjectRef: request.SubjectRef, InputRef: request.InputRef, DeadlineAt: request.DeadlineAt, AttemptNumber: attempt, LeaseID: lease.ID, FencingToken: lease.FencingToken, IdempotencyKey: request.IdempotencyKey, ActorType: request.Actor.Type, ActorID: request.Actor.ID, Input: request.Input})
		if execErr == nil {
			if len(result.Output) > 0 && !json.Valid(result.Output) {
				_, err = s.finishLease(ctx, lease, lease.ExecutionID, nil, &handlers.Error{Class: "invalid_output", Message: "handler output must be valid JSON"}, attempt)
				return err
			}
			if err := handlers.ValidateJSON(handler.Manifest().OutputSchema, result.Output); err != nil {
				_, finishErr := s.finishLease(ctx, lease, lease.ExecutionID, nil, &handlers.Error{Class: "invalid_output", Message: err.Error()}, attempt)
				return finishErr
			}
			_, err = s.finishLease(ctx, lease, lease.ExecutionID, result.Output, nil, attempt)
			return err
		}
		failure := classify(execErr)
		if failure.Retryable && attempt < maxAttempts {
			delay := nextBackoff(request.Retry.Backoff, request.Retry.BackoffMode, attempt)
			return s.store.RetryExecutionWithLease(ctx, lease.ID, lease.FencingToken, lease.ExecutionID, attempt, failure.Class, failure.Message, time.Now().UTC().Add(delay))
		}
		_, err = s.finishLease(ctx, lease, lease.ExecutionID, nil, failure, attempt)
		return err
	}
	return errors.New("execution exhausted without a terminal result")
}

// SubmitAndExecute stores a request once, leases it, executes its pinned handler
// with the requested retry policy, and returns the existing execution for duplicates.
func (s *Service) SubmitAndExecute(ctx context.Context, request ExecutionRequest) (Execution, error) {
	request = s.normalizeRequest(request)
	if err := s.bindReference(&request); err != nil {
		return Execution{}, err
	}
	if err := validate(request); err != nil {
		return Execution{}, err
	}
	executionID := "exec_" + request.ExecutionRequestID
	if _, found, err := s.precheckExisting(ctx, request, executionID); err != nil {
		return Execution{}, err
	} else if found {
		return s.waitForTerminal(ctx, executionID)
	}
	var err error
	request, err = s.prepareDelegation(ctx, request)
	if err != nil {
		return Execution{}, err
	}
	if !request.ExpiresAt.IsZero() && !time.Now().UTC().Before(request.ExpiresAt) {
		return Execution{}, &handlers.Error{Class: "auth_expired", Message: "credential or execution expires_at has already passed"}
	}
	handler, resolveErr := s.registry.ResolveScopedContext(ctx, request.WorkspaceID, request.HandlerKey, request.HandlerVersion)
	leaseTTL := request.Timeout
	if leaseTTL <= 0 && resolveErr == nil && handler.Manifest().DefaultTimeout > 0 {
		seconds := handler.Manifest().DefaultTimeout
		if int64(seconds) > math.MaxInt64/int64(time.Second) {
			leaseTTL = time.Duration(math.MaxInt64)
		} else {
			leaseTTL = time.Duration(seconds) * time.Second
		}
	}
	if leaseTTL <= 0 {
		leaseTTL = time.Minute
	}
	// Allow time for setup, retries, and durable completion after the handler deadline.
	if leaseTTL > time.Duration(math.MaxInt64)-time.Minute {
		leaseTTL = time.Duration(math.MaxInt64)
	} else {
		leaseTTL += time.Minute
	}
	created, lease, err := s.store.CreateInlineExecution(ctx, toRecord(request), executionID, leaseTTL)
	if err != nil {
		if errors.Is(err, persistence.ErrCommitUnknown) {
			return Execution{}, err
		}
		if conflictErr := s.checkIdempotencyKey(ctx, request); conflictErr != nil {
			return Execution{}, conflictErr
		}
		return Execution{}, err
	}
	if !created {
		if err := s.checkIdempotency(ctx, request); err != nil {
			return Execution{}, err
		}
		return s.waitForTerminal(ctx, executionID)
	}
	activeCtx, activeCancel := context.WithCancel(ctx)
	defer activeCancel()
	unregisterActive := s.trackActive(executionID, activeCancel)
	defer unregisterActive()

	stopHB := s.startLeaseHeartbeat(ctx, lease, leaseTTL, activeCancel)
	defer stopHB()

	if resolveErr != nil {
		return s.finishLease(ctx, lease, executionID, nil, &handlers.Error{Class: "handler_not_found", Message: resolveErr.Error()}, 1)
	}
	if err := handlers.ValidateJSON(handler.Manifest().InputSchema, request.Input); err != nil {
		return s.finishLease(ctx, lease, executionID, nil, &handlers.Error{Class: "validation_failed", Message: err.Error()}, 1)
	}
	if !request.DeadlineAt.IsZero() && !time.Now().Before(request.DeadlineAt) {
		return s.finishLease(ctx, lease, executionID, nil, &handlers.Error{Class: "deadline_exceeded", Message: "execution deadline has passed"}, 1)
	}
	if request.Timeout <= 0 && handler.Manifest().DefaultTimeout > 0 {
		request.Timeout = time.Duration(handler.Manifest().DefaultTimeout) * time.Second
	}
	executionContext := activeCtx
	cancel := func() {}
	if request.Timeout > 0 {
		executionContext, cancel = context.WithTimeout(activeCtx, request.Timeout)
	}
	if !request.DeadlineAt.IsZero() {
		var deadlineCancel context.CancelFunc
		executionContext, deadlineCancel = context.WithDeadline(executionContext, request.DeadlineAt)
		previousCancel := cancel
		cancel = func() {
			deadlineCancel()
			previousCancel()
		}
	}
	if !request.ExpiresAt.IsZero() {
		if !time.Now().Before(request.ExpiresAt) {
			cancel()
			return s.finishLease(ctx, lease, executionID, nil, &handlers.Error{Class: "auth_expired", Message: "credential handle has expired"}, 1)
		}
		var expCancel context.CancelFunc
		executionContext, expCancel = context.WithDeadline(executionContext, request.ExpiresAt)
		previousCancel := cancel
		cancel = func() {
			expCancel()
			previousCancel()
		}
	}
	defer cancel()
	if s.hostProxy != nil {
		executionContext = handlers.WithHostConnector(executionContext, s.hostProxy(request.WorkspaceID, request.CredentialRef, request.DelegationToken, request.ExpiresAt))
	}
	maxAttempts := request.Retry.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	guard := s.attemptGuard(&request)
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if denial := guard(executionContext); denial != nil {
			return s.finishLease(ctx, lease, executionID, nil, denial, attempt)
		}
		result, executeErr := handler.Execute(executionContext, handlers.Request{
			ExecutionID: executionID, ExecutionRequestID: request.ExecutionRequestID, WorkspaceID: request.WorkspaceID,
			WorkflowKey: request.WorkflowKey, WorkflowVersion: request.WorkflowVersion, WorkflowInstanceID: request.WorkflowInstanceID, TaskID: request.TaskID, NodeKey: request.NodeKey, HandlerKey: request.HandlerKey,
			HandlerVersion: request.HandlerVersion, OperationKey: request.OperationKey, ConnectionID: request.ConnectionID, CredentialRevision: request.CredentialRevision,
			CredentialRef: request.CredentialRef, ExpiresAt: request.ExpiresAt,
			SubjectRef: append(json.RawMessage(nil), request.SubjectRef...), InputRef: append(json.RawMessage(nil), request.InputRef...),
			DeadlineAt: request.DeadlineAt, AttemptNumber: attempt, LeaseID: lease.ID, FencingToken: lease.FencingToken,
			IdempotencyKey: request.IdempotencyKey, ActorType: request.Actor.Type, ActorID: request.Actor.ID,
			Input: append(json.RawMessage(nil), request.Input...),
		})
		if executeErr == nil {
			if len(result.Output) > 0 && !json.Valid(result.Output) {
				return s.finishLease(ctx, lease, executionID, nil, &handlers.Error{Class: "invalid_output", Message: "handler output must be valid JSON"}, attempt)
			}
			if err := handlers.ValidateJSON(handler.Manifest().OutputSchema, result.Output); err != nil {
				return s.finishLease(ctx, lease, executionID, nil, &handlers.Error{Class: "invalid_output", Message: err.Error()}, attempt)
			}
			return s.finishLease(ctx, lease, executionID, result.Output, nil, attempt)
		}
		classified := classify(executeErr)
		if classified.Retryable && attempt < maxAttempts {
			if err := s.store.RecordAttempt(ctx, executionID, attempt, classified.Class, classified.Message); err != nil {
				return Execution{}, err
			}
			if err := waitBackoff(executionContext, request.Retry.Backoff, request.Retry.BackoffMode, attempt); err != nil {
				return s.finishLease(ctx, lease, executionID, nil, classify(err), attempt)
			}
			continue
		}
		return s.finishLease(ctx, lease, executionID, nil, classified, attempt)
	}
	return Execution{}, errors.New("execution exhausted without a terminal result")
}

func (s *Service) checkIdempotencyKey(ctx context.Context, request ExecutionRequest) error {
	if request.IdempotencyKey == "" {
		return nil
	}
	existing, err := s.store.FindExecutionRequestByIdempotency(ctx, request.WorkspaceID, request.IdempotencyKey)
	if errors.Is(err, storage.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if existing.ID != request.ExecutionRequestID {
		return errors.New("idempotency_conflict: key is already used by another execution request")
	}
	return nil
}

func (s *Service) waitForTerminal(ctx context.Context, id string) (Execution, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		execution, err := s.Get(ctx, id)
		if err != nil {
			return Execution{}, err
		}
		switch execution.Status {
		case "succeeded", "failed", "timed_out", "cancelled":
			return execution, nil
		}
		select {
		case <-ctx.Done():
			return Execution{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *Service) checkIdempotency(ctx context.Context, request ExecutionRequest) error {
	record, err := s.store.GetExecutionRequest(ctx, request.ExecutionRequestID)
	if err != nil {
		return err
	}
	if record.HandlerKey != request.HandlerKey || record.HandlerVersion != request.HandlerVersion || record.OperationKey != request.OperationKey || record.WorkspaceID != request.WorkspaceID || record.WorkflowKey != request.WorkflowKey || record.WorkflowVersion != request.WorkflowVersion || record.WorkflowID != request.WorkflowInstanceID || record.TaskID != request.TaskID || record.NodeKey != request.NodeKey || record.ConnectionID != request.ConnectionID || record.CredentialRevision != request.CredentialRevision || record.CredentialRef != request.CredentialRef || record.Priority != request.Priority || record.ActorType != request.Actor.Type || record.ActorID != request.Actor.ID || !bytes.Equal(record.SubjectRef, request.SubjectRef) || !bytes.Equal(record.InputRef, request.InputRef) || !record.DeadlineAt.Equal(request.DeadlineAt) || record.Timeout != request.Timeout || record.MaxAttempts != request.Retry.MaxAttempts || record.RetryBackoff != request.Retry.Backoff || record.RetryBackoffMode != request.Retry.BackoffMode || record.CorrelationID != request.CorrelationID || record.CausationID != request.CausationID || record.AttemptID != request.AttemptID || record.IdempotencyKey != request.IdempotencyKey || !bytes.Equal(record.Input, request.Input) {
		return errors.New("idempotency_conflict: execution request already exists with different content")
	}
	return nil
}

func (s *Service) finish(ctx context.Context, executionID string, output json.RawMessage, failure *handlers.Error, attempt int) (Execution, error) {
	return s.finishLease(ctx, storage.LeaseRecord{}, executionID, output, failure, attempt)
}

func (s *Service) finishLease(ctx context.Context, lease storage.LeaseRecord, executionID string, output json.RawMessage, failure *handlers.Error, attempt int) (Execution, error) {
	status, class, message := "succeeded", "", ""
	retryable := false
	if failure != nil {
		status, class, message = "failed", failure.Class, failure.Message
		if failure.Class == "timed_out" || failure.Class == "deadline_exceeded" {
			status = "timed_out"
		} else if failure.Class == "cancelled" {
			status = "cancelled"
		}
		retryable = failure.Retryable
	}
	var err error
	if lease.ID != "" {
		err = s.store.CompleteExecutionWithLease(ctx, lease.ID, lease.FencingToken, executionID, status, output, class, message, retryable, attempt)
	} else {
		err = s.store.CompleteExecutionWithAttempt(ctx, executionID, status, output, class, message, retryable, attempt)
	}
	if err != nil {
		return Execution{}, err
	}
	return s.Get(ctx, executionID)
}

func (s *Service) Get(ctx context.Context, id string) (Execution, error) {
	record, err := s.store.GetExecution(ctx, id)
	if err != nil {
		return Execution{}, err
	}
	return executionFromRecord(record), nil
}

func (s *Service) GetForWorkspace(ctx context.Context, workspaceID, id string) (Execution, error) {
	record, err := s.store.GetExecutionForWorkspace(ctx, workspaceID, id)
	if err != nil {
		return Execution{}, err
	}
	return executionFromRecord(record), nil
}

func executionFromRecord(record storage.ExecutionRecord) Execution {
	execution := Execution{ID: record.ID, ExecutionRequestID: record.ExecutionRequestID, Status: record.Status,
		HandlerKey: record.HandlerKey, HandlerVersion: record.HandlerVersion, OperationKey: record.OperationKey,
		ConnectionID: record.ConnectionID, CorrelationID: record.CorrelationID, CausationID: record.CausationID, AttemptID: record.AttemptID,
		Input: record.Input, Output: record.Output, CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt}
	if record.ErrorClass != "" {
		execution.Error = &handlers.Error{Class: record.ErrorClass, Message: record.ErrorMessage, Retryable: record.ErrorRetryable}
	}
	return execution
}

func (s *Service) Cancel(ctx context.Context, id string) (Execution, error) {
	return s.cancelExecution(ctx, "", id)
}

func (s *Service) CancelForWorkspace(ctx context.Context, workspaceID, id string) (Execution, error) {
	return s.cancelExecution(ctx, workspaceID, id)
}

func (s *Service) cancelExecution(ctx context.Context, workspaceID, id string) (Execution, error) {
	get := func() (Execution, error) {
		if workspaceID != "" {
			return s.GetForWorkspace(ctx, workspaceID, id)
		}
		return s.Get(ctx, id)
	}
	e, err := get()
	if err != nil {
		return Execution{}, err
	}
	if e.Status == "succeeded" || e.Status == "failed" || e.Status == "timed_out" || e.Status == "cancelled" {
		return e, nil
	}
	if err := s.store.CancelExecution(ctx, id); err != nil {
		return Execution{}, err
	}
	s.cancelActive(id)
	_ = s.store.Persistence().EphemeralPublish(ctx, cancelEphemeralTopic, []byte(id))
	return get()
}

func (s *Service) Events(ctx context.Context, id string) ([]storage.ExecutionEventRecord, error) {
	return s.store.ListExecutionEvents(ctx, id)
}

func (s *Service) EventsForWorkspace(ctx context.Context, workspaceID, id string) ([]storage.ExecutionEventRecord, error) {
	if _, err := s.store.GetExecutionForWorkspace(ctx, workspaceID, id); err != nil {
		return nil, err
	}
	return s.store.ListExecutionEvents(ctx, id)
}

func validate(request ExecutionRequest) error {
	if request.ExecutionRequestID == "" || request.HandlerKey == "" || request.HandlerVersion == "" {
		return errors.New("execution request id, handler key, and handler version are required")
	}
	if len(request.Input) > 0 && !json.Valid(request.Input) {
		return errors.New("execution input must be valid JSON")
	}
	if request.Timeout < 0 || request.Retry.MaxAttempts < 0 || request.Retry.Backoff < 0 {
		return errors.New("timeout and retry values must not be negative")
	}
	if request.CredentialRevision < 0 {
		return errors.New("credential revision must not be negative")
	}
	if request.CredentialRevision > 0 && request.ConnectionID == "" {
		return errors.New("connection id is required when credential revision is set")
	}
	return nil
}

func (s *Service) normalizeRequest(request ExecutionRequest) ExecutionRequest {
	if request.CredentialRef != "" && request.ExpiresAt.IsZero() {
		request.ExpiresAt = time.Now().UTC().Add(5 * time.Minute)
	}
	if request.Retry.MaxAttempts <= 1 {
		return request
	}
	if request.HandlerKey == "connector.invoke" && !connectorReadOperation(request.OperationKey) {
		request.Retry.MaxAttempts = 1
		return request
	}
	if s.registry != nil {
		if h, err := s.registry.ResolveScoped(request.WorkspaceID, request.HandlerKey, request.HandlerVersion); err == nil {
			if h.Manifest().Idempotency == "side_effecting" {
				request.Retry.MaxAttempts = 1
			}
		}
	}
	return request
}

func connectorReadOperation(operation string) bool {
	parts := strings.Split(strings.ToLower(strings.TrimSpace(operation)), ".")
	leaf := parts[len(parts)-1]
	switch leaf {
	case "get", "read", "list", "search", "schema":
		return true
	default:
		return false
	}
}

func classify(err error) *handlers.Error {
	if errors.Is(err, context.DeadlineExceeded) {
		return &handlers.Error{Class: "timed_out", Message: err.Error()}
	}
	if errors.Is(err, context.Canceled) {
		return &handlers.Error{Class: "cancelled", Message: err.Error()}
	}
	var classified *handlers.Error
	if errors.As(err, &classified) {
		return classified
	}
	return &handlers.Error{Class: "handler_error", Message: err.Error()}
}

func nextBackoff(base time.Duration, mode string, attempt int) time.Duration {
	if base <= 0 {
		base = time.Second
	}
	delay := base
	if mode == "exponential" {
		for i := 1; i < attempt && delay <= time.Duration(math.MaxInt64/2); i++ {
			delay *= 2
		}
	}
	return delay
}

func waitBackoff(ctx context.Context, base time.Duration, mode string, attempt int) error {
	timer := time.NewTimer(nextBackoff(base, mode, attempt))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func toRecord(request ExecutionRequest) storage.ExecutionRequestRecord {
	return storage.ExecutionRequestRecord{ID: request.ExecutionRequestID, WorkspaceID: request.WorkspaceID,
		WorkflowKey: request.WorkflowKey, WorkflowVersion: request.WorkflowVersion, WorkflowID: request.WorkflowInstanceID,
		TaskID: request.TaskID, NodeKey: request.NodeKey, HandlerKey: request.HandlerKey, HandlerVersion: request.HandlerVersion,
		OperationKey: request.OperationKey, ConnectionID: request.ConnectionID, CredentialRevision: request.CredentialRevision, CredentialRef: request.CredentialRef, DelegationToken: []byte(request.DelegationToken), ExpiresAt: request.ExpiresAt, Priority: request.Priority, ActorType: request.Actor.Type, ActorID: request.Actor.ID,
		SubjectRef: append([]byte(nil), request.SubjectRef...), InputRef: append([]byte(nil), request.InputRef...), DeadlineAt: request.DeadlineAt,
		Input: append([]byte(nil), request.Input...), Timeout: request.Timeout, MaxAttempts: request.Retry.MaxAttempts, RetryBackoff: request.Retry.Backoff, RetryBackoffMode: request.Retry.BackoffMode,
		CorrelationID: request.CorrelationID, CausationID: request.CausationID, AttemptID: request.AttemptID, IdempotencyKey: request.IdempotencyKey}
}
