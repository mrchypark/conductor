package executions

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"go.starlark.net/syntax"

	"github.com/mrchypark/conductor/internal/connectors"
	"github.com/mrchypark/conductor/internal/handlers"
	"github.com/mrchypark/conductor/internal/storage"
)

// ScheduledWorker consumes only the isolated service queue. It has no external
// lease API and cannot fall back to the general handler or credential registry.
type ScheduledWorker struct {
	Queue      storage.ServiceQueue
	Bindings   ServiceBindings
	Authorizer ServiceAuthorizer
	Caller     func(ServiceBinding) (*connectors.ServiceCaller, error)
	LeaseTTL   time.Duration
}

func (w *ScheduledWorker) Run(ctx context.Context, poll time.Duration) error {
	if w.Queue == nil || w.Bindings == nil || w.Authorizer == nil || w.Caller == nil {
		return ErrServiceUnavailable
	}
	if poll <= 0 {
		poll = 250 * time.Millisecond
	}
	ttl := w.LeaseTTL
	if ttl <= 0 {
		ttl = time.Minute
	}
	for ctx.Err() == nil {
		if w.Bindings.Ready(ctx) == nil {
			e, err := w.Queue.ClaimNext(ctx, time.Now(), ttl)
			if err == nil {
				a := scheduledAttempt{worker: w, execution: e}
				a.run(ctx, min(poll, 250*time.Millisecond))
				continue
			}
		}
		if !waitPoll(ctx, poll) {
			break
		}
	}
	return ctx.Err()
}

type scheduledAttempt struct {
	worker    *ScheduledWorker
	execution storage.ServiceExecution
	revision  int64
	seq       int
	wrote     bool
}

func (a *scheduledAttempt) run(parent context.Context, interval time.Duration) {
	e := a.execution
	deadline := e.LeaseUntil
	if e.DeadlineAt.Before(deadline) {
		deadline = e.DeadlineAt
	}
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	// Interrupt in-flight HTTP requests too. This monitor never grants permission:
	// each outbound call separately checks the current signed snapshot and lease.
	done := make(chan struct{})
	var fenced bool
	go func() {
		defer close(done)
		q := a.worker.Queue
		for waitPoll(ctx, interval) {
			c, err := q.Control(ctx)
			if err != nil || q.Check(ctx, e, c.SnapshotGeneration, e.Write, time.Now()) != nil {
				fenced = ctx.Err() == nil
				cancel()
				return
			}
		}
	}()
	class := a.execute(ctx)
	cancel()
	<-done
	now := time.Now()
	// Lease recovery owns abandoned attempts.
	if fenced || parent.Err() != nil || !now.Before(deadline) {
		return
	}
	var retry time.Time
	if !a.wrote && (class == "grant_unavailable" || class == "connector_unavailable") && e.Attempt < e.MaxAttempts {
		next := now.Add(time.Second << min(max(e.Attempt-1, 0), 5))
		if next.Before(e.DeadlineAt) {
			retry = next
		}
	}
	// Finish is itself fenced. Never retry a failed commit outside this lease.
	_ = a.worker.Queue.Finish(parent, e, class, retry, now)
}

func (a *scheduledAttempt) binding(ctx context.Context, write bool) (ServiceBinding, error) {
	e := a.execution
	if ctx.Err() != nil {
		return ServiceBinding{}, ctx.Err()
	}
	b, err := a.worker.Bindings.Lookup(ctx, e.OrganizationID, e.WorkspaceID, e.Submitter, e.BindingRef, e.BindingRevision)
	if err != nil {
		return ServiceBinding{}, err
	}
	if b.Workspace != e.WorkspaceID || b.OrganizationID != e.OrganizationID || b.Submitter != e.Submitter ||
		b.Ref != e.BindingRef || b.Revision != e.BindingRevision || b.ScheduleID != e.ScheduleID ||
		b.SnapshotGeneration <= 0 || !time.Now().Before(b.ExpiresAt) ||
		!b.validHandlerInput() || len(e.Payload) == 0 || ServiceBindingFingerprint(b) != string(e.Payload) {
		return ServiceBinding{}, ErrServiceDenied
	}
	if err := a.worker.Queue.Check(ctx, e, b.SnapshotGeneration, write, time.Now()); err != nil {
		return ServiceBinding{}, err
	}
	return b, ctx.Err()
}

func (a *scheduledAttempt) audit(ctx context.Context, stage, outcome string) error {
	e := a.execution
	return a.worker.Queue.Audit(ctx, e, storage.ServiceEvent{Stage: stage, Outcome: outcome, Attempt: e.Attempt, Generation: e.Generation, CallSeq: a.seq, ConnectionRevision: a.revision, At: time.Now()})
}

func (a *scheduledAttempt) execute(ctx context.Context) string {
	b, err := a.binding(ctx, a.execution.Write)
	if err != nil {
		return "binding_denied"
	}
	a.revision = b.Connection.Revision
	err = a.worker.Authorizer.Authorize(ctx, b)
	decision := "allowed"
	if errors.Is(err, ErrServiceUnavailable) || errors.Is(err, context.DeadlineExceeded) {
		decision = "unavailable"
	} else if err != nil {
		decision = "denied"
	}
	if a.audit(ctx, "grant", decision) != nil {
		return "audit_failed"
	}
	if err != nil {
		return "grant_" + decision
	}
	b, err = a.binding(ctx, a.execution.Write)
	if err != nil {
		return "binding_denied"
	}
	caller, err := a.worker.Caller(b)
	if err != nil {
		return serviceCallClass(err)
	}
	if caller == nil {
		return "connector_unsupported"
	}
	c := *caller
	c.Connection, c.Rules = b.Connection, b.Rules
	var failure string
	host := func(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
		a.seq++
		out, err := a.call(ctx, c, b, input)
		outcome := "success"
		if err != nil {
			outcome = serviceCallClass(err)
			failure = outcome
		}
		if a.audit(ctx, "connector", outcome) != nil {
			failure = "audit_failed"
			return nil, ErrServiceDenied
		}
		return out, err
	}
	if a.audit(ctx, "function", "start") != nil {
		return "audit_failed"
	}
	if err := runScheduledFunction(ctx, b, host); err != nil {
		if failure != "" {
			return failure
		}
		return "function_failed"
	}
	if _, err := a.binding(ctx, a.execution.Write); err != nil {
		return "binding_denied"
	}
	return ""
}

func serviceCallClass(err error) string {
	switch {
	case errors.Is(err, connectors.ErrServiceUnknown):
		return "outcome_unknown"
	case errors.Is(err, connectors.ErrServiceTemporary):
		return "connector_unavailable"
	case errors.Is(err, connectors.ErrServiceUnsupported):
		return "connector_unsupported"
	case errors.Is(err, connectors.ErrServiceDelivery):
		return "delivery_denied"
	case errors.Is(err, connectors.ErrServiceProvider):
		return "provider_denied"
	default:
		return "connector_denied"
	}
}

func runScheduledFunction(ctx context.Context, b ServiceBinding, host handlers.HostConnectorFunc) error {
	if b.Handler == "connector.invoke" {
		_, err := host(ctx, b.Input)
		return err
	}
	// The shared Starlark handler defaults to stderr for print, including
	// during module initialization. Never expose scheduled inputs there.
	if strings.Contains(b.Source, "print") {
		file, err := new(syntax.FileOptions).Parse("scheduled.star", b.Source, 0)
		if err != nil {
			return err
		}
		printUsed := false
		syntax.Walk(file, func(n syntax.Node) bool {
			if id, ok := n.(*syntax.Ident); ok && id.Name == "print" {
				printUsed = true
			}
			return !printUsed
		})
		if printUsed {
			return ErrServiceDenied
		}
	}
	h, err := handlers.NewStarlarkHandler(handlers.StarlarkSpec{
		Manifest: handlers.Manifest{Key: b.Handler, Version: b.HandlerVersion}, Source: []byte(b.Source),
	})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err = h.Execute(handlers.WithHostConnector(ctx, host), handlers.Request{Input: b.Input})
	return err
}

func (a *scheduledAttempt) call(ctx context.Context, c connectors.ServiceCaller, b ServiceBinding, input json.RawMessage) (json.RawMessage, error) {
	q, e := a.worker.Queue, a.execution
	id := strconv.Itoa(a.seq)
	pending, write := false, false
	c.Check = func(ctx context.Context, r connectors.ServiceRule) error {
		_, err := a.binding(ctx, r.Write())
		return err
	}
	c.Intent = func(ctx context.Context, r connectors.ServiceRule) (string, error) {
		current, err := a.binding(ctx, r.Write())
		if err != nil {
			return "", err
		}
		call := storage.ServiceCall{Seq: a.seq, Operation: r.Operation, ConnectionRevision: a.revision, Write: r.Write()}
		if err := q.BeginCall(ctx, e, call, current.SnapshotGeneration, time.Now()); err != nil {
			return "", err
		}
		pending, write = true, r.Write()
		return id, nil
	}
	c.Complete = func(ctx context.Context, got string) error {
		if !pending || got != id {
			return ErrServiceDenied
		}
		if err := q.EndCall(ctx, e, a.seq, "success", time.Now()); err != nil {
			return err
		}
		pending = false
		a.wrote = a.wrote || write
		return nil
	}
	var out json.RawMessage
	var err error
	if b.Handler == "connector.invoke" {
		var result handlers.Result
		result, err = c.Invoke(ctx, handlers.Request{HandlerKey: b.Handler, HandlerVersion: b.HandlerVersion, OperationKey: b.Operation, Input: input})
		out = result.Output
	} else {
		out, err = c.Call(ctx, input)
	}
	if pending {
		// ServiceCaller maps every unconfirmed post-send write to Unknown.
		outcome := "no_effect"
		if write && errors.Is(err, connectors.ErrServiceUnknown) {
			outcome = "outcome_unknown"
			a.wrote = true
		}
		if endErr := q.EndCall(ctx, e, a.seq, outcome, time.Now()); endErr != nil {
			return nil, endErr
		}
	}
	return out, err
}
