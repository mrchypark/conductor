package storage

import (
	"errors"
	"sync"
	"testing"
	"time"
)

var serviceNow = time.Date(2026, 10, 1, 10, 0, 0, 123, time.UTC)

func serviceInput() ServiceSubmission {
	return ServiceSubmission{WorkspaceID: "w", OrganizationID: "o", Submitter: "u", ScheduleID: "daily", ExecutionRequestID: "r", IdempotencyKey: "k", BindingRef: "b", Fingerprint: "f", BindingRevision: 1, ScheduledAt: serviceNow, DeadlineAt: serviceNow.Add(time.Hour), MaxAttempts: 3, Write: true, Payload: []byte("{}")}
}
func mustService(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func openServiceTest(t *testing.T, dir string) *ServiceStore {
	t.Helper()
	ctx := t.Context()
	s, err := OpenService(ctx, dir, t.TempDir(), "test")
	mustService(t, err)
	return s
}
func serviceTest(t *testing.T) *ServiceStore {
	t.Helper()
	s := openServiceTest(t, t.TempDir())
	t.Cleanup(func() { mustService(t, s.Close()) })
	mustService(t, s.AcceptSnapshot(t.Context(), 1, "fp"))
	mustService(t, s.SetMode(t.Context(), 0, "enabled", serviceNow))
	return s
}
func serviceClaim(t *testing.T, s *ServiceStore) ServiceExecution {
	t.Helper()
	ctx := t.Context()
	_, err := s.Submit(ctx, serviceInput(), 1, serviceNow)
	mustService(t, err)
	e, err := s.ClaimNext(ctx, serviceNow, time.Minute)
	mustService(t, err)
	return e
}
func TestServiceWrite(t *testing.T) {
	s := serviceTest(t)
	ctx := t.Context()
	e := serviceClaim(t, s)
	now := serviceNow
	mustService(t, s.Check(ctx, e, 1, true, now))
	mustService(t, s.Audit(ctx, e, ServiceEvent{Stage: "grant", Outcome: "allowed", At: now}))
	c := ServiceCall{1, "update", 1, true}
	mustService(t, s.BeginCall(ctx, e, c, 1, now))
	if err := s.BeginCall(ctx, e, c, 1, now); !errors.Is(err, ErrServiceFenced) {
		t.Fatal(err)
	}
	mustService(t, s.EndCall(ctx, e, 1, "success", now))
	mustService(t, s.Finish(ctx, e, "read_error", now.Add(time.Second), now))
	got, err := s.Get(ctx, "w", "o", "u", e.ID)
	mustService(t, err)
	if got.Status != "failed" || got.ErrorClass != "read_error" {
		t.Fatal(got.Status, got.ErrorClass)
	}
	events, err := s.Events(ctx, "w", "o", "u", e.ID)
	mustService(t, err)
	if len(events) != 6 || events[3].CallSeq != 1 {
		t.Fatal(events)
	}
	if _, err = s.ClaimNext(ctx, now.Add(time.Minute), time.Minute); err != ErrNotFound {
		t.Fatal(err)
	}
}

func TestServiceConcurrency(t *testing.T) {
	s := serviceTest(t)
	ctx := t.Context()
	in := serviceInput()
	var wg sync.WaitGroup
	ids := make(chan string, 8)
	for i := 0; i < 8; i++ {
		wg.Go(func() {
			e, err := s.Submit(ctx, in, 1, serviceNow)
			if err != nil {
				t.Error(err)
				return
			}
			ids <- e.ID
		})
	}
	wg.Wait()
	close(ids)
	first := <-ids
	for id := range ids {
		if id != first {
			t.Fatal("duplicate")
		}
	}
	in.ScheduledAt = in.ScheduledAt.In(time.FixedZone("offset", 3600))
	in.DeadlineAt = in.DeadlineAt.Add(time.Minute)
	e, err := s.Submit(ctx, in, 1, serviceNow)
	mustService(t, err)
	if e.ID != first || !e.DeadlineAt.Equal(serviceInput().DeadlineAt) || string(e.Payload) != "{}" {
		t.Fatal("replay changed")
	}
	for _, edit := range []func(*ServiceSubmission){
		func(p *ServiceSubmission) { p.Fingerprint = "new" },
		func(p *ServiceSubmission) { p.ScheduledAt = p.ScheduledAt.Add(1); p.IdempotencyKey = "new" },
		func(p *ServiceSubmission) { p.ScheduledAt = p.ScheduledAt.Add(1); p.ExecutionRequestID = "new" },
	} {
		p := in
		edit(&p)
		if _, err = s.Submit(ctx, p, 1, serviceNow); err != ErrServiceConflict {
			t.Fatal(err)
		}
	}
	won := make(chan bool, 4)
	for i := 0; i < 4; i++ {
		wg.Go(func() {
			_, err := s.ClaimNext(ctx, serviceNow, time.Second)
			if err == nil {
				won <- true
			} else if err != ErrNotFound {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(won) != 1 {
		t.Fatal(len(won))
	}
}

func TestServiceRecovery(t *testing.T) {
	for _, scenario := range []string{"intent", "confirmed", "read", "cancel", "unknown", "no_effect"} {
		t.Run(scenario, func(t *testing.T) {
			s := serviceTest(t)
			ctx := t.Context()
			e := serviceClaim(t, s)
			at := serviceNow
			mustService(t, s.BeginCall(ctx, e, ServiceCall{1, "op", 1, scenario != "read"}, 1, at))
			switch scenario {
			case "confirmed":
				mustService(t, s.EndCall(ctx, e, 1, "success", at))
			case "cancel":
				mustService(t, s.Cancel(ctx, "w", "o", "u", e.ID, at))
			case "unknown":
				mustService(t, s.EndCall(ctx, e, 1, "outcome_unknown", at))
				mustService(t, s.Finish(ctx, e, "timeout", at.Add(time.Second), at))
			case "no_effect":
				mustService(t, s.EndCall(ctx, e, 1, "no_effect", at))
				mustService(t, s.Finish(ctx, e, "busy", at.Add(time.Second), at))
			}
			next, err := s.ClaimNext(ctx, e.LeaseUntil, time.Minute)
			if scenario == "read" || scenario == "no_effect" {
				mustService(t, err)
				if next.ID != e.ID || next.Generation <= e.Generation || next.Attempt != 2 {
					t.Fatal("bad handoff")
				}
				mustService(t, s.Finish(ctx, next, "", time.Time{}, e.LeaseUntil))
			} else if err != ErrNotFound {
				t.Fatal(err)
			}
			if err = s.EndCall(ctx, e, 1, "success", at); err != ErrServiceFenced {
				t.Fatal(err)
			}
			if err = s.Finish(ctx, e, "", time.Time{}, at); err != ErrServiceFenced {
				t.Fatal(err)
			}
			got, err := s.Get(ctx, "w", "o", "u", e.ID)
			mustService(t, err)
			switch scenario {
			case "read", "no_effect":
				if got.Status != "succeeded" || got.ErrorClass != "" {
					t.Fatal(got.Status, got.ErrorClass)
				}
			case "confirmed":
				if got.Status != "failed" || got.ErrorClass != "lease_expired" {
					t.Fatal(got.Status, got.ErrorClass)
				}
			default:
				if got.Status != "failed" || got.ErrorClass != "outcome_unknown" {
					t.Fatal(got.Status, got.ErrorClass)
				}
			}
		})
	}
}
func TestServiceControlRestart(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := openServiceTest(t, dir)
	defer func() {
		if s != nil {
			mustService(t, s.Close())
		}
	}()
	now := serviceNow
	in := serviceInput()
	if _, err := s.Submit(ctx, in, 1, now); err != ErrServiceBlocked {
		t.Fatal(err)
	}
	mustService(t, s.AcceptSnapshot(ctx, 2, "fp"))
	if err := s.AcceptSnapshot(ctx, 1, "fp"); err != ErrServiceBlocked {
		t.Fatal(err)
	}
	if err := s.AcceptSnapshot(ctx, 2, "other"); err != ErrServiceBlocked {
		t.Fatal(err)
	}
	mustService(t, s.SetMode(ctx, 0, "read_only", now))
	if err := s.SetMode(ctx, 0, "enabled", now); err != ErrServiceBlocked {
		t.Fatal(err)
	}
	if _, err := s.Submit(ctx, in, 2, now); err != ErrServiceBlocked {
		t.Fatal(err)
	}
	in.Write = false
	_, err := s.Submit(ctx, in, 2, now)
	mustService(t, err)
	e, err := s.ClaimNext(ctx, now, time.Minute)
	mustService(t, err)
	if err = s.BeginCall(ctx, e, ServiceCall{1, "op", 1, true}, 2, now); err != ErrServiceFenced {
		t.Fatal(err)
	}
	if err = s.Check(ctx, e, 1, false, now); err != ErrServiceFenced {
		t.Fatal(err)
	}
	if err = s.Cancel(ctx, "w", "other", "u", e.ID, now); err != ErrNotFound {
		t.Fatal(err)
	}
	if _, err = s.Events(ctx, "w", "o", "other", e.ID); err != ErrNotFound {
		t.Fatal(err)
	}
	mustService(t, s.SetMode(ctx, 1, "enabled", now))
	if err = s.Check(ctx, e, 2, false, now); err != ErrServiceFenced {
		t.Fatal(err)
	}
	in.Write = true
	in.ScheduleID = "other"
	in.IdempotencyKey = "other"
	in.ExecutionRequestID = "other"
	_, err = s.Submit(ctx, in, 2, now)
	mustService(t, err)
	writer, err := s.ClaimNext(ctx, now, time.Minute)
	mustService(t, err)
	mustService(t, s.BeginCall(ctx, writer, ServiceCall{1, "op", 1, true}, 2, now))
	in.ScheduledAt = now.Add(time.Second)
	in.ExecutionRequestID = "next"
	in.IdempotencyKey = "next"
	pending, err := s.Submit(ctx, in, 2, now)
	mustService(t, err)
	mustService(t, s.SetMode(ctx, 2, "draining", now))
	mustService(t, s.Close())
	s = nil
	s = openServiceTest(t, dir)
	for id, status := range map[string]string{pending.ID: "quarantined", writer.ID: "failed", e.ID: "canceled"} {
		got, err := s.Get(ctx, "w", "o", "u", id)
		mustService(t, err)
		if got.Status != status {
			t.Fatal(got.Status, status)
		}
		events, err := s.Events(ctx, "w", "o", "u", id)
		mustService(t, err)
		if len(events) < 2 {
			t.Fatal("missing audit")
		}
	}
	mustService(t, s.SetMode(ctx, 3, "enabled", now))
	if _, err = s.ClaimNext(ctx, now.Add(time.Hour), time.Minute); err != ErrNotFound {
		t.Fatal(err)
	}
}

func TestServiceIsolation(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	if _, err := OpenService(ctx, dir, dir, "test"); err != ErrServiceBlocked {
		t.Fatal(err)
	}
	general, err := Open(ctx, dir)
	mustService(t, err)
	defer general.Close()
	if _, err = NewService(ctx, general.Persistence(), "test"); err != ErrServiceBlocked {
		t.Fatal(err)
	}
	s := serviceTest(t)
	serviceClaim(t, s)
	if _, err = New(ctx, s.db); err == nil {
		t.Fatal("general schema accepted service database")
	}
	if _, err = NewService(ctx, s.db, "other"); err != ErrServiceBlocked {
		t.Fatal(err)
	}
	if _, _, err = general.ClaimNext(ctx, "service", time.Minute); err != ErrNotFound {
		t.Fatal(err)
	}
}

func TestServiceAuditRollback(t *testing.T) {
	s := serviceTest(t)
	ctx := t.Context()
	p := serviceInput()
	first, err := s.Submit(ctx, p, 1, serviceNow)
	mustService(t, err)
	// Force the second statement of Submit to fail in this disposable database.
	_, err = s.db.Mutate(ctx, "test audit rejection", st("CREATE UNIQUE INDEX reject_duplicate_stage ON service_events(stage)"))
	mustService(t, err)
	p.ExecutionRequestID = "another"
	p.IdempotencyKey = "another"
	p.ScheduledAt = serviceNow.Add(time.Nanosecond)
	if _, err = s.Submit(ctx, p, 1, serviceNow); err == nil {
		t.Fatal("audit failure accepted")
	}
	rows, err := s.db.Query(ctx, "SELECT execution_id FROM service_occurrences")
	mustService(t, err)
	if len(rows) != 1 || str(rows[0][0]) != first.ID {
		t.Fatal("orphan occurrence")
	}
}

func TestServiceBudgetAndDeadline(t *testing.T) {
	s := serviceTest(t)
	ctx := t.Context()
	p := serviceInput()
	p.MaxAttempts = 1
	p.ScheduledAt = serviceNow.Add(time.Nanosecond)
	_, err := s.Submit(ctx, p, 1, serviceNow)
	mustService(t, err)
	if _, err = s.ClaimNext(ctx, serviceNow, time.Minute); err != ErrNotFound {
		t.Fatal("early claim", err)
	}
	e, err := s.ClaimNext(ctx, p.ScheduledAt, time.Minute)
	mustService(t, err)
	mustService(t, s.Finish(ctx, e, "timeout", p.ScheduledAt.Add(time.Second), p.ScheduledAt))
	got, err := s.Get(ctx, "w", "o", "u", e.ID)
	mustService(t, err)
	if got.Status != "failed" {
		t.Fatal("budget exceeded")
	}
	p.MaxAttempts = 2
	p.ExecutionRequestID = "second"
	p.IdempotencyKey = "second"
	p.ScheduledAt = p.ScheduledAt.Add(1)
	queued, err := s.Submit(ctx, p, 1, serviceNow)
	mustService(t, err)
	if _, err = s.ClaimNext(ctx, p.DeadlineAt, time.Minute); err != ErrNotFound {
		t.Fatal("late claim", err)
	}
	got, err = s.Get(ctx, "w", "o", "u", queued.ID)
	mustService(t, err)
	if got.Status != "failed" || got.ErrorClass != "deadline_exceeded" {
		t.Fatal(got.Status, got.ErrorClass)
	}
}

func TestServiceSnapshotFenceAndIntentRace(t *testing.T) {
	s := serviceTest(t)
	ctx := t.Context()
	e := serviceClaim(t, s)
	c := ServiceCall{Seq: 1, Operation: "update", ConnectionRevision: 1, Write: true}
	mustService(t, s.Check(ctx, e, 1, true, serviceNow))
	mustService(t, s.AcceptSnapshot(ctx, 2, "new"))
	if err := s.BeginCall(ctx, e, c, 1, serviceNow); err != ErrServiceFenced {
		t.Fatal("stale snapshot", err)
	}
	var wg sync.WaitGroup
	sent := make(chan bool, 4)
	for i := 0; i < 4; i++ {
		wg.Go(func() {
			err := s.BeginCall(ctx, e, c, 2, serviceNow)
			if err == nil {
				sent <- true
			} else if err != ErrServiceFenced {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(sent) != 1 {
		t.Fatal("intent winners", len(sent))
	}
	mustService(t, s.EndCall(ctx, e, 1, "success", serviceNow))
	if err := s.BeginCall(ctx, e, c, 2, serviceNow); err != ErrServiceFenced {
		t.Fatal("reused call", err)
	}
	if err := s.EndCall(ctx, e, 1, "no_effect", serviceNow); err != ErrServiceFenced {
		t.Fatal("rewrote outcome", err)
	}
	mustService(t, s.Finish(ctx, e, "", time.Time{}, serviceNow))
}
