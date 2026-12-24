// Package persistence is Conductor's Rhiza boundary.
package persistence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
)

type Config = rhiza.Config
type Member = rhiza.Member
type Statement = rhiza.SQLStatement
type Receipt = rhiza.MutationReceipt

var (
	ErrCommitUnknown  = rhiza.ErrCommitUnknown
	ErrInvalidRequest = rhiza.ErrInvalidRequest
)

type engine interface {
	Execute(context.Context, rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error)
	Query(context.Context, rhiza.QueryRequest) (rhiza.QueryResponse, error)
}

type managedHost interface {
	engine
	Ready(context.Context) error
	RecoverRequest(context.Context, network.RequestStatusRequest) (managedsql.RecoveryResult, error)
}

type DB struct {
	db         engine
	close      func() error
	localReady func(context.Context) error
}

type RejectedError struct {
	Code string
}

func (e *RejectedError) Error() string {
	if e.Code == "" {
		return "replicated mutation was rejected"
	}
	return "replicated mutation was rejected: " + e.Code
}

func Open(ctx context.Context, config Config) (*DB, error) {
	db, err := rhiza.Open(ctx, config)
	if err != nil {
		return nil, err
	}
	return &DB{db: db, close: db.Close, localReady: func(context.Context) error {
		if !db.Ready() {
			return rhiza.ErrNotReady
		}
		return nil
	}}, nil
}

func OpenManaged(ctx context.Context) (*DB, error) {
	runtime, err := managedruntime.OpenFromEnvironment(ctx)
	if err != nil {
		return nil, err
	}
	var host managedHost = runtime.Host()
	return &DB{db: host, close: runtime.Close, localReady: host.Ready}, nil
}

func (d *DB) Close() error { return d.close() }

// StartupQuery waits for managed catch-up and a linearizable read within
// the caller's startup budget. Never retry a migration write here.
func (d *DB) StartupQuery(ctx context.Context, sql string) ([][]any, error) {
	if _, embedded := d.db.(*rhiza.DB); embedded {
		return d.Query(ctx, sql)
	}
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		err := d.localReady(ctx)
		if err == nil {
			var rows [][]any
			rows, err = d.Query(ctx, sql)
			if err == nil {
				return rows, nil
			}
		}
		// Rhiza refuses initial admission while repair owns the control
		// slot. Keep the runtime alive but repeat both checks before any DDL.
		// This untyped refusal is not permission to retry a mutation.
		if !transientAdmission(err) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, errors.Join(ctx.Err(), err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func transientAdmission(err error) bool {
	if err == nil || errors.Is(err, rhiza.ErrCommitUnknown) || errors.Is(err, managedsql.ErrSQLRecoveryRequired) {
		return false
	}
	// Rhiza also returns untyped admission errors on the barrier path.
	return errors.Is(err, rhiza.ErrNotReady) || errors.Is(err, rhiza.ErrQuorumUnavailable) ||
		errors.Is(err, node.ErrManagedAdmissionHistoryPending) || errors.Is(err, node.ErrManagedAdmissionSnapshotChanged) ||
		err.Error() == node.ErrManagedAdmissionHistoryPending.Error() ||
		err.Error() == node.ErrManagedAdmissionSnapshotChanged.Error() ||
		err.Error() == "certified control barrier below observed recorder target" ||
		err.Error() == "initial admission has pending control or closed repair"
}

// Ready proves that a linearizable read can currently cross a quorum.
func (d *DB) Ready(ctx context.Context) error {
	if err := d.localReady(ctx); err != nil {
		return err
	}
	_, err := d.Query(ctx, `SELECT identity FROM schema_metadata WHERE id=1`)
	return err
}

// Mutate submits one deterministic atomic SQL command. Managed unknown
// outcomes must resolve the retained original, never replay the write.
func (d *DB) Mutate(ctx context.Context, operation string, statements ...Statement) (Receipt, error) {
	if operation == "" || len(statements) == 0 {
		return Receipt{}, errors.New("mutation operation and statements are required")
	}
	id, err := requestID(operation, statements)
	if err != nil {
		return Receipt{}, err
	}
	req := rhiza.ExecuteRequest{RequestID: id, Statements: statements}
	if err := rhiza.ValidateExecuteRequest(req); err != nil {
		return Receipt{}, err
	}
	_, hasDeadline := ctx.Deadline()
	var deadline time.Time
	if !hasDeadline {
		deadline = time.Now().Add(15 * time.Second)
	}

	// The reference host has no exact-selector recovery API. Never
	// replay a transport failure or use its unscoped /recover-pending.
	if _, remote := d.db.(*remoteSQL); remote {
		response, err := d.db.Execute(ctx, req)
		if err != nil {
			return Receipt{}, err
		}
		return finalizeExecuteResponse(response)
	}
	if host, managed := d.db.(managedHost); managed {
		return d.mutateManaged(ctx, host, req, id, hasDeadline, deadline)
	}
	return d.mutateEmbedded(ctx, req, hasDeadline, deadline)
}

func (d *DB) mutateManaged(ctx context.Context, host managedHost, req rhiza.ExecuteRequest, id string, hasDeadline bool, deadline time.Time) (Receipt, error) {
	for {
		response, err := host.Execute(ctx, req)
		if err == nil {
			return finalizeExecuteResponse(response)
		}
		var refused *managedsql.SQLNotSubmittedError
		if errors.As(err, &refused) && refused.Stage == managedsql.SQLStageAdmission &&
			!refused.RecoveryRequired && transientAdmission(refused.Cause) &&
			!errors.Is(err, rhiza.ErrCommitUnknown) && !errors.Is(err, managedsql.ErrSQLRecoveryRequired) {
			if !hasDeadline && !time.Now().Before(deadline) {
				return Receipt{}, err
			}
			select {
			case <-ctx.Done():
				return Receipt{}, errors.Join(ctx.Err(), err)
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}
		if !errors.Is(err, rhiza.ErrCommitUnknown) && !errors.Is(err, managedsql.ErrSQLRecoveryRequired) {
			return Receipt{}, err
		}
		result, recoveryErr := host.RecoverRequest(ctx, network.RequestStatusRequest{Kind: "sql", RequestID: id})
		if recoveryErr != nil || result.SQL == nil || result.Kind != "sql" || string(result.RequestID) != id ||
			result.SQL.Slot == 0 || !terminalStatus(string(result.SQL.Status)) {
			return Receipt{}, errors.Join(err, recoveryErr, rhiza.ErrCommitUnknown)
		}
		return finalizeExecuteResponse(*result.SQL)
	}
}

func (d *DB) mutateEmbedded(ctx context.Context, req rhiza.ExecuteRequest, hasDeadline bool, deadline time.Time) (Receipt, error) {
	savepointRetries := 0
	delay := 10 * time.Millisecond
	for {
		response, err := d.db.Execute(ctx, req)
		if err == nil {
			return finalizeExecuteResponse(response)
		}
		if !retryableMutationError(err, savepointRetries) {
			return Receipt{}, err
		}
		if !hasDeadline && !time.Now().Before(deadline) {
			return Receipt{}, err
		}
		if lostRhizaSavepoint(err) {
			savepointRetries++
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return Receipt{}, errors.Join(ctx.Err(), err)
		case <-timer.C:
		}
		if delay < 250*time.Millisecond {
			delay *= 2
			if delay > 250*time.Millisecond {
				delay = 250 * time.Millisecond
			}
		}
	}
}

func finalizeExecuteResponse(response rhiza.ExecuteResponse) (Receipt, error) {
	if response.Slot == 0 || !terminalStatus(string(response.Status)) {
		return Receipt{}, rhiza.ErrCommitUnknown
	}
	if string(response.Status) == "rejected" {
		return response.MutationReceipt, &RejectedError{Code: response.ErrorCode}
	}
	return response.MutationReceipt, nil
}

func terminalStatus(status string) bool {
	return status == "applied" || status == "committed" || status == "rejected"
}

func retryableMutationError(err error, savepointRetries int) bool {
	return errors.Is(err, rhiza.ErrCommitUnknown) || errors.Is(err, rhiza.ErrNotReady) || errors.Is(err, rhiza.ErrQuorumUnavailable) ||
		lostRhizaSavepoint(err) && savepointRetries == 0
}

func lostRhizaSavepoint(err error) bool {
	return strings.Contains(err.Error(), "no such savepoint: rhiza_command")
}

func (d *DB) Query(ctx context.Context, sql string, args ...any) ([][]any, error) {
	response, err := d.db.Query(ctx, rhiza.QueryRequest{SQL: sql, Args: args, Consistency: rhiza.ConsistencyLinearizable})
	if err != nil {
		return nil, err
	}
	return response.Rows, nil
}

func requestID(operation string, statements []Statement) (string, error) {
	payload, err := json.Marshal(struct {
		Operation  string      `json:"operation"`
		Statements []Statement `json:"statements"`
	}{operation, statements})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

type guardProber interface {
	GuardProbe(context.Context, string, string) (network.RecoveryProbe, error)
}

// An SDK change must not silently remove the operator's challenge endpoint.
var _ guardProber = (*managedsql.Host)(nil)

// WithGuardProbe leaves direct and remote SQL listeners untouched. The managed
// host authenticates operator challenges independently of the application.
func (d *DB) WithGuardProbe(next http.Handler) http.Handler {
	host, ok := d.db.(guardProber)
	if !ok {
		return next
	}
	return managedruntime.GuardProbeHandler(next, host.GuardProbe)
}
