package storage

import (
	"context"
	"regexp"
	"time"

	"github.com/mrchypark/conductor/internal/persistence"
)

// A fresh event ID is the durable witness of a successful conditional mutation.
// Never infer ownership from status alone: another worker may have won.
const eventInsert = `INSERT INTO service_events(change_id,execution_id,attempt,generation,call_seq,connection_revision,stage,outcome,at_utc) `
const witnessed = `execution_id IN (SELECT execution_id FROM service_events WHERE change_id=?)`

func (s *ServiceStore) commit(ctx context.Context, key string, ss ...persistence.Statement) error {
	if _, err := s.db.Mutate(ctx, "service transition", ss...); err != nil {
		return err
	}
	rows, err := s.db.Query(ctx, `SELECT 1 FROM service_events WHERE change_id=? LIMIT 1`, key)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return ErrServiceFenced
	}
	return nil
}

const live = `execution_id=? AND attempt=? AND generation=? AND control_generation=? AND status='running'
 AND lease_until>? AND deadline>? AND EXISTS(SELECT 1 FROM service_control c WHERE c.generation=control_generation
 AND (mode='enabled' OR (mode='read_only' AND is_write=0)))`
const permitted = ` AND EXISTS(SELECT 1 FROM service_control WHERE snapshot_generation=? AND ` + activeMode + `) AND (?=0 OR is_write=1)`

func leaseArgs(e ServiceExecution, t time.Time) []any {
	return []any{e.ID, e.Attempt, e.Generation, e.ControlGeneration, serviceTime(t), serviceTime(t)}
}
func (s *ServiceStore) Check(ctx context.Context, e ServiceExecution, snapshot int64, write bool, t time.Time) error {
	rows, err := s.db.Query(ctx, `SELECT 1 FROM service_occurrences WHERE `+live+permitted, append(leaseArgs(e, t), snapshot, boolNum(write), boolNum(write))...)
	if err != nil {
		return err
	}
	if len(rows) != 1 {
		return ErrServiceFenced
	}
	return nil
}

func (s *ServiceStore) ClaimNext(ctx context.Context, t time.Time, ttl time.Duration) (ServiceExecution, error) {
	var zero ServiceExecution
	if ttl <= 0 {
		return zero, ErrServiceBlocked
	}
	if err := s.Recover(ctx, t); err != nil {
		return zero, err
	}
	// Avoid appending empty transactions to Rhiza on idle polls. Repeat the
	// predicate inside the transaction; this read never grants a lease.
	const candidate = ` FROM service_occurrences
 WHERE status IN ('queued','retry_wait') AND ready_at<=? AND deadline>? AND attempt<max_attempts
 AND EXISTS(SELECT 1 FROM service_control WHERE mode='enabled' OR (mode='read_only' AND is_write=0))
 ORDER BY ready_at,execution_id LIMIT 1`
	at := serviceTime(t)
	rows, err := s.db.Query(ctx, "SELECT 1"+candidate, at, at)
	if err != nil {
		return zero, err
	}
	if len(rows) == 0 {
		return zero, ErrNotFound
	}
	key, err := opaque()
	if err != nil {
		return zero, err
	}
	_, err = s.db.Mutate(ctx, "claim service",
		stm(eventInsert+`SELECT ?,execution_id,attempt+1,generation+1,0,0,'claim','running',?`+candidate, key, at, at, at),
		stm(`UPDATE service_occurrences SET status='running',attempt=attempt+1,generation=generation+1,
 control_generation=(SELECT generation FROM service_control),lease_until=min(deadline,?),error_class='' WHERE `+witnessed, serviceTime(t.Add(ttl)), key))
	if err != nil {
		return zero, err
	}
	return s.get(ctx, `status='running' AND EXISTS(SELECT 1 FROM service_events v WHERE change_id=? AND v.execution_id=service_occurrences.execution_id AND v.generation=service_occurrences.generation)`, key)
}

// Only host classifications belong in the ledger, never an error body.
var serviceLabel = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,96}$`)

func (s *ServiceStore) Audit(ctx context.Context, e ServiceExecution, v ServiceEvent) error {
	if !serviceLabel.MatchString(v.Stage) || !serviceLabel.MatchString(v.Outcome) || v.At.IsZero() || v.CallSeq < 0 {
		return ErrServiceBlocked
	}
	key, err := opaque()
	if err != nil {
		return err
	}
	args := []any{key, v.CallSeq, v.ConnectionRevision, v.Stage, v.Outcome, serviceTime(v.At)}
	return s.commit(ctx, key, stm(eventInsert+`SELECT ?,execution_id,attempt,generation,?,?,?,?,? FROM service_occurrences WHERE `+live, append(args, leaseArgs(e, v.At)...)...))
}

func (s *ServiceStore) BeginCall(ctx context.Context, e ServiceExecution, c ServiceCall, snapshot int64, t time.Time) error {
	if c.Seq < 1 || !serviceLabel.MatchString(c.Operation) || c.ConnectionRevision < 1 {
		return ErrServiceBlocked
	}
	key, err := opaque()
	if err != nil {
		return err
	}
	args := []any{c.Seq, c.Operation, c.ConnectionRevision, boolNum(c.Write), key}
	args = append(args, leaseArgs(e, t)...)
	args = append(args, snapshot, boolNum(c.Write), boolNum(c.Write))
	return s.commit(ctx, key,
		stm(`INSERT INTO service_calls SELECT execution_id,attempt,?,generation,?,?,?,?,'intent' FROM service_occurrences WHERE `+live+permitted+`
 AND NOT EXISTS(SELECT 1 FROM service_calls c WHERE c.execution_id=service_occurrences.execution_id AND c.is_write=1 AND c.state IN ('intent','outcome_unknown'))
 ON CONFLICT(execution_id,attempt,call_seq) DO NOTHING`, args...),
		stm(eventInsert+`SELECT trace_id,execution_id,attempt,generation,call_seq,connection_revision,'send','intent',? FROM service_calls WHERE trace_id=?`, serviceTime(t), key))
}
func (s *ServiceStore) EndCall(ctx context.Context, e ServiceExecution, seq int, outcome string, t time.Time) error {
	if outcome != "success" && outcome != "no_effect" && outcome != "outcome_unknown" {
		return ErrServiceBlocked
	}
	key, err := opaque()
	if err != nil {
		return err
	}
	args := []any{key, outcome, serviceTime(t), e.Attempt, e.Generation, seq}
	return s.commit(ctx, key,
		stm(eventInsert+`SELECT ?,execution_id,attempt,generation,call_seq,connection_revision,'response',?,? FROM service_calls
 WHERE attempt=? AND generation=? AND call_seq=? AND state='intent' AND execution_id IN (SELECT execution_id FROM service_occurrences WHERE `+live+`)`, append(args, leaseArgs(e, t)...)...),
		stm(`UPDATE service_calls SET state=? WHERE attempt=? AND call_seq=? AND `+witnessed, outcome, e.Attempt, seq, key))
}
