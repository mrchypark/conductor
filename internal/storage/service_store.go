package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mrchypark/conductor/internal/persistence"
)

// ServiceStore deliberately has no general execution or external polling API.
type ServiceStore struct {
	db     *persistence.DB
	ownsDB bool
}

var _ ServiceQueue = (*ServiceStore)(nil)

func OpenService(ctx context.Context, dir, generalDir, deploymentID string) (*ServiceStore, error) {
	dir = strings.TrimPrefix(dir, "file:")
	generalDir = strings.TrimPrefix(generalDir, "file:")
	if strings.TrimSpace(dir) == "" || generalDir == "" || filepath.Clean(dir) == filepath.Clean(generalDir) {
		return nil, ErrServiceBlocked
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	a, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	b, err := os.Stat(generalDir)
	if err == nil && os.SameFile(a, b) {
		return nil, ErrServiceBlocked
	}
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	cfg := LocalConfig(dir)
	cfg.ClusterID = "conductor-service"
	db, err := persistence.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s, err := NewService(ctx, db, deploymentID)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	s.ownsDB = true
	return s, nil
}
func (s *ServiceStore) Close() error {
	if s.ownsDB {
		return s.db.Close()
	}
	return nil
}

const serviceIdentity = "conductor-service-v1"

// NewService borrows an exclusively provisioned Rhiza database. Both store
// roles check schema_metadata before migration; neither imports the other.
func NewService(ctx context.Context, db *persistence.DB, deploymentID string) (*ServiceStore, error) {
	if db == nil || strings.TrimSpace(deploymentID) == "" {
		return nil, ErrServiceBlocked
	}
	rows, err := db.StartupQuery(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name IN ('schema_metadata','execution_requests','executions')`)
	if err != nil {
		return nil, err
	}
	if len(rows) > 0 {
		if len(rows) != 1 || str(rows[0][0]) != "schema_metadata" {
			return nil, ErrServiceBlocked
		}
		rows, err = db.StartupQuery(ctx, `SELECT identity FROM schema_metadata WHERE id=1`)
		if err != nil {
			return nil, err
		}
		if len(rows) != 1 || str(rows[0][0]) != serviceIdentity {
			return nil, ErrServiceBlocked
		}
	} else {
		_, err = db.Mutate(ctx, "initialize service store",
			st(`CREATE TABLE schema_metadata(id INTEGER PRIMARY KEY CHECK(id=1),identity TEXT NOT NULL)`),
			stm(`INSERT INTO schema_metadata VALUES(1,?)`, serviceIdentity),
			st(`CREATE TABLE service_control(deployment_id TEXT PRIMARY KEY NOT NULL,mode TEXT NOT NULL,generation INTEGER NOT NULL,snapshot_generation INTEGER NOT NULL,fingerprint TEXT NOT NULL,change_id TEXT NOT NULL)`),
			stm(`INSERT INTO service_control VALUES(?,'off',0,0,'','')`, deploymentID),
			st(`CREATE TABLE service_occurrences(
 workspace_id TEXT NOT NULL,organization_id TEXT NOT NULL,submitter TEXT NOT NULL,schedule_id TEXT NOT NULL,
 execution_request_id TEXT NOT NULL UNIQUE,idempotency_key TEXT NOT NULL,binding_ref TEXT NOT NULL,fingerprint TEXT NOT NULL,
 binding_revision INTEGER NOT NULL,scheduled_at_utc TEXT NOT NULL,deadline TEXT NOT NULL,max_attempts INTEGER NOT NULL,
 is_write INTEGER NOT NULL,payload TEXT NOT NULL,execution_id TEXT NOT NULL UNIQUE,status TEXT NOT NULL,error_class TEXT NOT NULL DEFAULT '',
 attempt INTEGER NOT NULL DEFAULT 0,generation INTEGER NOT NULL DEFAULT 0,control_generation INTEGER NOT NULL DEFAULT 0,
 lease_until TEXT NOT NULL DEFAULT '',ready_at TEXT NOT NULL,
 PRIMARY KEY(workspace_id,schedule_id,scheduled_at_utc),UNIQUE(workspace_id,idempotency_key))`),
			st(`CREATE INDEX service_ready ON service_occurrences(status,ready_at,execution_id)`),
			st(`CREATE INDEX service_expiry ON service_occurrences(status,lease_until)`),
			st(`CREATE TABLE service_calls(execution_id TEXT NOT NULL,attempt INTEGER NOT NULL,call_seq INTEGER NOT NULL,
 generation INTEGER NOT NULL,operation TEXT NOT NULL,connection_revision INTEGER NOT NULL,is_write INTEGER NOT NULL,
 trace_id TEXT NOT NULL UNIQUE,state TEXT NOT NULL,PRIMARY KEY(execution_id,attempt,call_seq))`),
			st(`CREATE TABLE service_events(seq INTEGER PRIMARY KEY,change_id TEXT NOT NULL,execution_id TEXT NOT NULL,attempt INTEGER NOT NULL,
 generation INTEGER NOT NULL,call_seq INTEGER NOT NULL,connection_revision INTEGER NOT NULL,stage TEXT NOT NULL,outcome TEXT NOT NULL,at_utc TEXT NOT NULL,
 UNIQUE(change_id,execution_id,call_seq))`),
			st(`CREATE INDEX service_history ON service_events(execution_id,seq)`))
		if err != nil {
			return nil, err
		}
	}
	rows, err = db.StartupQuery(ctx, `SELECT deployment_id FROM service_control`)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 || str(rows[0][0]) != deploymentID {
		return nil, ErrServiceBlocked
	}
	return &ServiceStore{db: db}, nil
}

func serviceTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000000Z")
}
func (s *ServiceStore) Control(ctx context.Context) (ServiceControl, error) {
	rows, err := s.db.Query(ctx, `SELECT mode,generation,snapshot_generation,fingerprint FROM service_control`)
	if err != nil {
		return ServiceControl{}, err
	}
	if len(rows) != 1 {
		return ServiceControl{}, ErrServiceBlocked
	}
	r := rows[0]
	return ServiceControl{str(r[0]), i64(r[1]), i64(r[2]), str(r[3])}, nil
}
func (s *ServiceStore) AcceptSnapshot(ctx context.Context, g int64, fp string) error {
	if g <= 0 || fp == "" {
		return ErrServiceBlocked
	}
	c, err := s.Control(ctx)
	if err != nil {
		return err
	}
	if c.SnapshotGeneration < g {
		_, err = s.db.Mutate(ctx, "advance service snapshot", stm(`UPDATE service_control SET snapshot_generation=?,fingerprint=? WHERE snapshot_generation<?`, g, fp, g))
		if err != nil {
			return err
		}
		c, err = s.Control(ctx)
		if err != nil {
			return err
		}
	}
	if c.SnapshotGeneration != g || c.SnapshotFingerprint != fp {
		return ErrServiceBlocked
	}
	return nil
}

const serviceColumns = `workspace_id,organization_id,submitter,schedule_id,execution_request_id,idempotency_key,binding_ref,fingerprint,
 binding_revision,scheduled_at_utc,deadline,max_attempts,is_write,payload,execution_id,status,error_class,attempt,generation,control_generation,lease_until`
const scoped = `workspace_id=? AND organization_id=? AND submitter=? AND execution_id=?`

func (s *ServiceStore) get(ctx context.Context, where string, args ...any) (ServiceExecution, error) {
	rows, err := s.db.Query(ctx, "SELECT "+serviceColumns+" FROM service_occurrences WHERE "+where, args...)
	if err != nil {
		return ServiceExecution{}, err
	}
	if len(rows) != 1 {
		return ServiceExecution{}, ErrNotFound
	}
	r := rows[0]
	return ServiceExecution{ServiceSubmission: ServiceSubmission{
		WorkspaceID: str(r[0]), OrganizationID: str(r[1]), Submitter: str(r[2]), ScheduleID: str(r[3]),
		ExecutionRequestID: str(r[4]), IdempotencyKey: str(r[5]), BindingRef: str(r[6]), Fingerprint: str(r[7]),
		BindingRevision: i64(r[8]), ScheduledAt: pt(str(r[9])), DeadlineAt: pt(str(r[10])), MaxAttempts: num(r[11]), Write: num(r[12]) != 0, Payload: blob(r[13])},
		ID: str(r[14]), Status: str(r[15]), ErrorClass: str(r[16]), Attempt: num(r[17]), Generation: i64(r[18]), ControlGeneration: i64(r[19]), LeaseUntil: pt(str(r[20]))}, nil
}
func (s *ServiceStore) Get(ctx context.Context, w, o, u, id string) (ServiceExecution, error) {
	return s.get(ctx, scoped, w, o, u, id)
}
func (s *ServiceStore) Events(ctx context.Context, w, o, u, id string) ([]ServiceEvent, error) {
	rows, err := s.db.Query(ctx, `SELECT stage,outcome,attempt,call_seq,generation,connection_revision,at_utc FROM service_events WHERE execution_id IN (SELECT execution_id FROM service_occurrences WHERE `+scoped+`) ORDER BY seq`, w, o, u, id)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}
	out := make([]ServiceEvent, 0, len(rows))
	for _, r := range rows {
		out = append(out, ServiceEvent{str(r[0]), str(r[1]), num(r[2]), num(r[3]), i64(r[4]), i64(r[5]), pt(str(r[6]))})
	}
	return out, nil
}

const activeMode = `(mode='enabled' OR (mode='read_only' AND ?=0))`

func (s *ServiceStore) Submit(ctx context.Context, in ServiceSubmission, snapshot int64, now time.Time) (ServiceExecution, error) {
	var zero ServiceExecution
	if in.WorkspaceID == "" || in.OrganizationID == "" || in.Submitter == "" || in.ScheduleID == "" || in.ExecutionRequestID == "" || in.IdempotencyKey == "" || in.BindingRef == "" || in.Fingerprint == "" || in.BindingRevision <= 0 || in.ScheduledAt.IsZero() || in.DeadlineAt.IsZero() || in.MaxAttempts < 1 || snapshot <= 0 || len(in.Payload) == 0 {
		return zero, ErrServiceBlocked
	}
	at := serviceTime(in.ScheduledAt)
	// Expired submissions may replay an existing occurrence, never reserve one.
	expired := !in.DeadlineAt.After(now)
	if !expired {
		id, err := opaque()
		if err != nil {
			return zero, err
		}
		id = "svc_" + id
		_, err = s.db.Mutate(ctx, "submit service",
			stm(`INSERT INTO service_occurrences(workspace_id,organization_id,submitter,schedule_id,execution_request_id,idempotency_key,binding_ref,fingerprint,
 binding_revision,scheduled_at_utc,deadline,max_attempts,is_write,payload,execution_id,status,ready_at)
 SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'queued',? FROM service_control WHERE snapshot_generation=? AND `+activeMode+` ON CONFLICT DO NOTHING`,
				in.WorkspaceID, in.OrganizationID, in.Submitter, in.ScheduleID, in.ExecutionRequestID, in.IdempotencyKey, in.BindingRef, in.Fingerprint,
				in.BindingRevision, at, serviceTime(in.DeadlineAt), in.MaxAttempts, boolNum(in.Write), encodeBlob(in.Payload), id, at, snapshot, boolNum(in.Write)),
			stm(`INSERT INTO service_events(change_id,execution_id,attempt,generation,call_seq,connection_revision,stage,outcome,at_utc)
 SELECT execution_id,execution_id,0,0,0,0,'submit','queued',? FROM service_occurrences WHERE execution_id=?`, serviceTime(now), id))
		if err != nil {
			return zero, err
		}
	}
	e, err := s.get(ctx, `workspace_id=? AND schedule_id=? AND scheduled_at_utc=? AND EXISTS(SELECT 1 FROM service_control WHERE snapshot_generation=? AND `+activeMode+`)`, in.WorkspaceID, in.ScheduleID, at, snapshot, boolNum(in.Write))
	if errors.Is(err, ErrNotFound) {
		c, ce := s.Control(ctx)
		if ce != nil {
			return zero, ce
		}
		if c.SnapshotGeneration != snapshot || !(c.Mode == "enabled" || c.Mode == "read_only" && !in.Write) {
			return zero, ErrServiceBlocked
		}
		if expired {
			rows, err := s.db.Query(ctx, `SELECT 1 FROM service_occurrences WHERE execution_request_id=? OR (workspace_id=? AND idempotency_key=?) LIMIT 1`, in.ExecutionRequestID, in.WorkspaceID, in.IdempotencyKey)
			if err != nil {
				return zero, err
			}
			if len(rows) == 0 {
				return zero, ErrServiceExpired
			}
		}
		return zero, ErrServiceConflict
	}
	if err != nil {
		return zero, err
	}
	if e.ExecutionRequestID != in.ExecutionRequestID || e.IdempotencyKey != in.IdempotencyKey || e.Fingerprint != in.Fingerprint || e.OrganizationID != in.OrganizationID || e.Submitter != in.Submitter || e.BindingRef != in.BindingRef || e.BindingRevision != in.BindingRevision || e.Write != in.Write || e.MaxAttempts != in.MaxAttempts {
		return zero, ErrServiceConflict
	}
	return e, nil
}
