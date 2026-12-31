package storage

import (
	"context"
	"time"

	"github.com/mrchypark/conductor/internal/persistence"
)

// Evaluate the whole execution, not just the latest attempt. These predicates
// run in the same replicated transaction as retirement of the lease.
const uncertainWrite = `EXISTS(SELECT 1 FROM service_calls c WHERE c.execution_id=service_occurrences.execution_id
 AND c.is_write=1 AND c.state IN ('intent','outcome_unknown'))`
const successfulWrite = `EXISTS(SELECT 1 FROM service_calls c WHERE c.execution_id=service_occurrences.execution_id
 AND c.is_write=1 AND c.state='success')`

// retire applies to rows selected by the transition's stage event. A control
// change may select many rows, each with multiple open calls.
func retire(key string, t time.Time, status, ready string) []persistence.Statement {
	return []persistence.Statement{
		stm(eventInsert+`SELECT ?,execution_id,attempt,generation,call_seq,connection_revision,'response','outcome_unknown',?
 FROM service_calls WHERE state='intent' AND `+witnessed, key, serviceTime(t), key),
		stm(`UPDATE service_calls SET state='outcome_unknown' WHERE state='intent' AND `+witnessed, key),
		stm(`UPDATE service_occurrences SET lease_until='',ready_at=?,status=CASE
 WHEN `+uncertainWrite+` THEN 'failed'
 WHEN (`+status+`)='retry_wait' AND (attempt>=max_attempts OR deadline<=? OR `+successfulWrite+`) THEN 'failed'
 ELSE `+status+` END,
 error_class=(SELECT CASE WHEN stage='finish' AND outcome='succeeded' THEN '' ELSE outcome END
 FROM service_events v WHERE v.execution_id=service_occurrences.execution_id AND change_id=? AND call_seq=0)
 WHERE `+witnessed, ready, ready, key, key),
	}
}

func (s *ServiceStore) Finish(ctx context.Context, e ServiceExecution, class string, retryAt, t time.Time) error {
	if class != "" && !serviceLabel.MatchString(class) {
		return ErrServiceBlocked
	}
	key, err := opaque()
	if err != nil {
		return err
	}
	status := "'failed'"
	if class == "" {
		status = "'succeeded'"
		class = "succeeded"
	} else if !retryAt.IsZero() {
		status = "'retry_wait'"
	}
	args := []any{key, class, serviceTime(t)}
	event := stm(eventInsert+`SELECT ?,execution_id,attempt,generation,0,0,'finish',CASE WHEN `+uncertainWrite+` THEN 'outcome_unknown' ELSE ? END,?
 FROM service_occurrences WHERE `+live, append(args, leaseArgs(e, t)...)...)
	return s.commit(ctx, key, append([]persistence.Statement{event}, retire(key, t, status, serviceTime(retryAt))...)...)
}
func (s *ServiceStore) Cancel(ctx context.Context, w, o, u, id string, t time.Time) error {
	key, err := opaque()
	if err != nil {
		return err
	}
	event := stm(eventInsert+`SELECT ?,execution_id,attempt,generation,0,0,'cancel',CASE WHEN `+uncertainWrite+` THEN 'outcome_unknown' ELSE 'canceled' END,?
 FROM service_occurrences WHERE `+scoped+` AND status IN ('queued','retry_wait','running')`, key, serviceTime(t), w, o, u, id)
	err = s.commit(ctx, key, append([]persistence.Statement{event}, retire(key, t, "'canceled'", "")...)...)
	if err == ErrServiceFenced {
		_, err = s.Get(ctx, w, o, u, id)
	}
	return err
}

func (s *ServiceStore) Recover(ctx context.Context, t time.Time) error {
	at := serviceTime(t)
	const expired = `(status='running' AND lease_until<=?) OR (status IN ('queued','retry_wait') AND deadline<=?)`
	rows, err := s.db.Query(ctx, `SELECT 1 FROM service_occurrences WHERE `+expired+` LIMIT 1`, at, at)
	if err != nil || len(rows) == 0 {
		return err
	}
	key, err := opaque()
	if err != nil {
		return err
	}
	event := stm(eventInsert+`SELECT ?,execution_id,attempt,generation,0,0,'recover',CASE WHEN `+uncertainWrite+` THEN 'outcome_unknown'
 WHEN deadline<=? THEN 'deadline_exceeded' ELSE 'lease_expired' END,? FROM service_occurrences WHERE `+expired, key, at, at, at, at)
	_, err = s.db.Mutate(ctx, "recover service", append([]persistence.Statement{event}, retire(key, t, "'retry_wait'", at)...)...)
	return err
}

func (s *ServiceStore) SetMode(ctx context.Context, expected int64, mode string, t time.Time) error {
	if mode != "off" && mode != "draining" && mode != "enabled" && mode != "read_only" {
		return ErrServiceBlocked
	}
	key, err := opaque()
	if err != nil {
		return err
	}
	ss := []persistence.Statement{stm(`UPDATE service_control SET generation=generation+1,mode=?,change_id=?
 WHERE generation=? AND (? IN ('off','draining') OR snapshot_generation>0)`, mode, key, expected, mode)}
	if mode == "draining" {
		ss = append(ss, stm(eventInsert+`SELECT ?,execution_id,attempt,generation,0,0,'drain',
 CASE WHEN `+uncertainWrite+` THEN 'outcome_unknown' WHEN status='running' THEN 'canceled' ELSE 'quarantined' END,?
 FROM service_occurrences WHERE status IN ('queued','running','retry_wait') AND EXISTS(SELECT 1 FROM service_control WHERE change_id=?)`, key, serviceTime(t), key))
		ss = append(ss, retire(key, t, `CASE WHEN status='running' THEN 'canceled' ELSE 'quarantined' END`, "")...)
	}
	_, err = s.db.Mutate(ctx, "service mode", ss...)
	if err != nil {
		return err
	}
	rows, err := s.db.Query(ctx, `SELECT 1 FROM service_control WHERE change_id=?`, key)
	if err != nil {
		return err
	}
	if len(rows) != 1 {
		return ErrServiceBlocked
	}
	return nil
}
