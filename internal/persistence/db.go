// Package persistence is Conductor's Rhiza boundary.
package persistence

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/felixge/httpsnoop"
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
type Migration = rhiza.Migration
type ObjectStoreDurability = rhiza.ObjectStoreDurability
type ObjectStoreStats = rhiza.ObjectStoreStats
type SQLRetentionBarrierStatus = rhiza.SQLRetentionBarrierStatus
type ReplicaConfig = rhiza.ReplicaConfig
type ManagedReplicaConfig = rhiza.ManagedReplicaConfig
type ReadReplica = rhiza.ReadReplica

var (
	ErrCommitUnknown        = rhiza.ErrCommitUnknown
	ErrInvalidRequest       = rhiza.ErrInvalidRequest
	ErrWatchUnsupported     = errors.New("watch is not supported by this persistence backend")
	ErrMigrateUnsupported   = errors.New("built-in migrate is not supported by this persistence backend")
	ErrEphemeralUnsupported = errors.New("ephemeral pub/sub is not supported by this persistence backend")
	ErrReturningUnsupported = errors.New("execute returning is not supported by this persistence backend")
)

// Per-request durability context helpers forwarded from Rhiza.
var (
	WithAsyncWrite        = rhiza.WithAsyncWrite
	WithBeforeAckWrite    = rhiza.WithBeforeAckWrite
	WithRequestDurability = rhiza.WithRequestDurability
)

// Read-only replica / learner constructors forwarded from Rhiza.
var (
	OpenReadReplica        = rhiza.OpenReadReplica
	OpenManagedReadReplica = rhiza.OpenManagedReadReplica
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

type tableWatcher interface {
	WatchTip() (<-chan uint64, func(), error)
	WatchTables(tables ...string) (<-chan uint64, func(), error)
}

type migrator interface {
	Migrate(context.Context, []rhiza.Migration) error
}

type ephemeralBus interface {
	EphemeralPublish(context.Context, string, []byte) error
	EphemeralSubscribe(string) (<-chan []byte, func(), error)
	EphemeralDrops() uint64
}

var (
	_ tableWatcher = (*rhiza.DB)(nil)
	_ tableWatcher = (*managedsql.Host)(nil)
	_ migrator     = (*rhiza.DB)(nil)
	_ migrator     = (*managedsql.Host)(nil)
	_ ephemeralBus = (*rhiza.DB)(nil)
	_ ephemeralBus = (*managedsql.Host)(nil)
)

// Migrate runs Rhiza's built-in ordered, checksum-verified schema migrations.
// Returns ErrMigrateUnsupported on remoteSQL backends.
func (d *DB) Migrate(ctx context.Context, migrations []Migration) error {
	m, ok := d.db.(migrator)
	if !ok {
		return ErrMigrateUnsupported
	}
	if _, embedded := d.db.(*rhiza.DB); embedded {
		return m.Migrate(ctx, migrations)
	}
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
	}
	for {
		err := m.Migrate(ctx, migrations)
		if err == nil {
			return nil
		}
		var refused *managedsql.SQLNotSubmittedError
		if errors.As(err, &refused) && refused.Stage == managedsql.SQLStageAdmission &&
			!refused.RecoveryRequired && transientAdmission(refused.Cause) &&
			!errors.Is(err, rhiza.ErrCommitUnknown) && !errors.Is(err, managedsql.ErrSQLRecoveryRequired) {
			select {
			case <-ctx.Done():
				return errors.Join(ctx.Err(), err)
			case <-time.After(200 * time.Millisecond):
				continue
			}
		}
		return err
	}
}

const maxEphemeralPayloadBytes = 4096

// EphemeralPublish broadcasts a best-effort, non-replicated message over QUIC
// to local subscribers and active cluster peers without consensus or disk I/O.
func (d *DB) EphemeralPublish(ctx context.Context, topic string, payload []byte) error {
	if strings.TrimSpace(topic) == "" || len(payload) > maxEphemeralPayloadBytes {
		return ErrInvalidRequest
	}
	bus, ok := d.db.(ephemeralBus)
	if !ok {
		return ErrEphemeralUnsupported
	}
	return bus.EphemeralPublish(ctx, topic, payload)
}

// EphemeralSubscribe subscribes to best-effort ephemeral messages on topic.
func (d *DB) EphemeralSubscribe(topic string) (<-chan []byte, func(), error) {
	bus, ok := d.db.(ephemeralBus)
	if !ok {
		return nil, func() {}, ErrEphemeralUnsupported
	}
	return bus.EphemeralSubscribe(topic)
}

// EphemeralDrops reports ephemeral messages dropped due to full subscriber buffers.
func (d *DB) EphemeralDrops() uint64 {
	bus, ok := d.db.(ephemeralBus)
	if !ok {
		return 0
	}
	return bus.EphemeralDrops()
}

// ExecuteReturning executes a single replicated mutation and returns its bounded
// rows when backed by an embedded *rhiza.DB. Managed/remote backends return
// ErrReturningUnsupported.
func (d *DB) ExecuteReturning(ctx context.Context, operation, sql string, args ...any) (rhiza.ExecuteResponse, error) {
	embedded, ok := d.db.(*rhiza.DB)
	if !ok {
		return rhiza.ExecuteResponse{}, ErrReturningUnsupported
	}
	if operation == "" || sql == "" {
		return rhiza.ExecuteResponse{}, errors.New("mutation operation and SQL are required")
	}
	id, err := requestID(operation, []Statement{{SQL: sql, Args: args}})
	if err != nil {
		return rhiza.ExecuteResponse{}, err
	}
	req := rhiza.ExecuteRequest{RequestID: id, SQL: sql, Args: args}
	if err := rhiza.ValidateExecuteRequest(req); err != nil {
		return rhiza.ExecuteResponse{}, err
	}
	resp, err := embedded.ExecuteReturning(ctx, req)
	if err != nil {
		return rhiza.ExecuteResponse{}, err
	}
	if _, err := finalizeExecuteResponse(resp); err != nil {
		return resp, err
	}
	return resp, nil
}

// Diagnostics exposes local non-consensus observability snapshots from Rhiza.
type Diagnostics struct {
	Backend             string                     `json:"backend"`
	EphemeralDrops      uint64                     `json:"ephemeral_drops"`
	ObjectStoreStats    *ObjectStoreStats          `json:"object_store_stats,omitempty"`
	SQLRetentionBarrier *SQLRetentionBarrierStatus `json:"sql_retention_barriers,omitempty"`
}

// Diagnostics returns local observability counters for the active persistence backend.
func (d *DB) Diagnostics() Diagnostics {
	out := Diagnostics{
		EphemeralDrops: d.EphemeralDrops(),
	}
	switch backend := d.db.(type) {
	case *rhiza.DB:
		out.Backend = "embedded"
		if stats, ok := backend.ObjectStoreStats(); ok {
			out.ObjectStoreStats = &stats
		}
		barriers := backend.SQLRetentionBarriers()
		out.SQLRetentionBarrier = &barriers
	case managedHost:
		out.Backend = "managed"
	case *remoteSQL:
		out.Backend = "remote"
	default:
		out.Backend = "app"
	}
	return out
}

// WatchTip returns a zero-consensus local apply notification channel when
// backed by embedded or managed Rhiza. Remote SQL returns ErrWatchUnsupported.
func (d *DB) WatchTip() (<-chan uint64, func(), error) {
	w, ok := d.db.(tableWatcher)
	if !ok {
		return nil, func() {}, ErrWatchUnsupported
	}
	return w.WatchTip()
}

// WatchTables returns a zero-consensus coalescing channel that fires whenever
// a committed batch modifies any of the named tables (case-insensitive) or a
// checkpoint restore advances the tip.
func (d *DB) WatchTables(tables ...string) (<-chan uint64, func(), error) {
	w, ok := d.db.(tableWatcher)
	if !ok {
		return nil, func() {}, ErrWatchUnsupported
	}
	return w.WatchTables(tables...)
}

type guardProber interface {
	GuardProbe(context.Context, string, string) (network.RecoveryProbe, error)
}

// An SDK change must not silently remove the operator's challenge endpoint.
var _ guardProber = (*managedsql.Host)(nil)

// WithGuardProbe leaves direct and remote SQL listeners untouched. The managed
// host authenticates operator challenges independently of the application.
func (d *DB) WithGuardProbe(next http.Handler, liveHandoff bool) http.Handler {
	if host, managed := d.db.(*managedsql.Host); managed && liveHandoff {
		handler := managedruntime.LiveHandoffHandler(next, host.GuardProbe, host.AuthorizeGuardAdmin, liveHandoffOptions())
		return logHandoffAdmin(handler, log.Default())
	}
	host, ok := d.db.(guardProber)
	if !ok {
		return next
	}
	return managedruntime.GuardProbeHandler(next, host.GuardProbe)
}

func liveHandoffOptions() managedruntime.LiveHandoffOptions {
	// Match cmd/conductor/http_handlers.go: 4 MiB WASM + 1 MiB multipart overhead.
	// 32 pending bodies total at most 160 MiB, excluding runtime overhead.
	return managedruntime.LiveHandoffOptions{
		Wait:         90 * time.Second, // Leave 30s of the server's 2-minute write budget.
		MaxPending:   32,
		MaxBodyBytes: 5 << 20,
	}
}

var handoffProbePattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

func logHandoffAdmin(next http.Handler, logger *log.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/recovery/drain", "/recovery/handoff", "/recovery/drain-abort":
		default:
			if rest, ok := strings.CutPrefix(r.URL.Path, "/v1/workspaces/"); ok && r.Method == http.MethodPost {
				if id, tail, _ := strings.Cut(rest, "/"); id != "" && id != "." && id != ".." && tail == "executions" {
					probes := r.Header.Values("X-Conductor-Handoff-Probe")
					if len(probes) == 1 && handoffProbePattern.MatchString(probes[0]) {
						logger.Printf("handoff execution probe=%x received=%s", sha256.Sum256([]byte(probes[0])), time.Now().UTC().Format(time.RFC3339Nano))
					}
				}
			}
			next.ServeHTTP(w, r)
			return
		}
		path := r.URL.Path
		logger.Printf("%s start=%s", path, time.Now().UTC().Format(time.RFC3339Nano))
		// Preserve optional ResponseWriter interfaces on the admin paths.
		metrics := httpsnoop.CaptureMetrics(next, w, r)
		logger.Printf("%s end=%s status=%d", path, time.Now().UTC().Format(time.RFC3339Nano), metrics.Code)
	})
}
