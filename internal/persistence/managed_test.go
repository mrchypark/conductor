package persistence

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedsql"
	"github.com/mrchypark/rhiza/pkg/network"
	"github.com/mrchypark/rhiza/pkg/node"
)

type uncertainHost struct {
	managedHost
	writes, recoveries int
	id                 string
	mismatch           bool
}

func (h *uncertainHost) Execute(_ context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	h.writes++
	h.id = req.RequestID
	return rhiza.ExecuteResponse{}, rhiza.ErrCommitUnknown
}

func (h *uncertainHost) RecoverRequest(_ context.Context, req network.RequestStatusRequest) (managedsql.RecoveryResult, error) {
	h.recoveries++
	if req.Kind != "sql" || req.RequestID != h.id || h.id == "" {
		return managedsql.RecoveryResult{}, errors.New("wrong selector")
	}
	if h.mismatch {
		req.RequestID = "other"
	}
	return managedsql.RecoveryResult{Kind: req.Kind, RequestID: []byte(req.RequestID), SQL: &rhiza.ExecuteResponse{MutationReceipt: Receipt{Slot: 42, Status: "applied"}}}, nil
}

func TestManagedUnknownRecoversOnlyOriginal(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		h := &uncertainHost{mismatch: mismatch}
		db := &DB{db: h}
		receipt, err := db.Mutate(t.Context(), "test", Statement{SQL: "INSERT INTO items(id) VALUES (1)"})
		if mismatch && !errors.Is(err, rhiza.ErrCommitUnknown) || !mismatch && (err != nil || receipt.Slot != 42) || h.writes != 1 || h.recoveries != 1 {
			t.Fatalf("mismatch=%v writes=%d recoveries=%d slot=%d err=%v", mismatch, h.writes, h.recoveries, receipt.Slot, err)
		}
	}
}

type probingHost struct {
	managedHost
	queries int
}

func (h *probingHost) Query(_ context.Context, req rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	h.queries++
	if req.Consistency != rhiza.ConsistencyLinearizable {
		return rhiza.QueryResponse{}, errors.New("not linearizable")
	}
	return rhiza.QueryResponse{}, rhiza.ErrQuorumUnavailable
}

func TestReadyRequiresLocalCatchUpAndQuorum(t *testing.T) {
	h := &probingHost{}
	localErr := rhiza.ErrNotReady
	db := &DB{db: h, localReady: func(context.Context) error { return localErr }}
	if err := db.Ready(t.Context()); !errors.Is(err, rhiza.ErrNotReady) || h.queries != 0 {
		t.Fatalf("local admission: %v, queries=%d", err, h.queries)
	}
	localErr = nil
	if err := db.Ready(t.Context()); !errors.Is(err, rhiza.ErrQuorumUnavailable) || h.queries != 1 {
		t.Fatalf("quorum admission: %v, queries=%d", err, h.queries)
	}
}

type startupHost struct {
	managedHost
	err   error
	reads int
}

func (h *startupHost) Query(_ context.Context, req rhiza.QueryRequest) (rhiza.QueryResponse, error) {
	h.reads++
	if h.reads == 1 {
		return rhiza.QueryResponse{}, h.err
	}
	return rhiza.QueryResponse{Rows: [][]any{{"schema_metadata"}}}, nil
}

func TestManagedStartupQuery(t *testing.T) {
	fatal := errors.New("invalid schema")
	for _, tc := range []struct {
		name        string
		cause, want error
		timeout     time.Duration
		reads       int
	}{
		{"quorum recovers", rhiza.ErrQuorumUnavailable, nil, 3 * time.Second, 2},
		{"Kiri final_state", errors.New("managed runtime has unapplied or unresolved history"), nil, 3 * time.Second, 2},
		{"typed history", node.ErrManagedAdmissionHistoryPending, nil, 3 * time.Second, 2},
		{"snapshot changed", node.ErrManagedAdmissionSnapshotChanged, nil, 3 * time.Second, 2},
		{"control barrier", errors.New("certified control barrier below observed recorder target"), nil, 3 * time.Second, 2},
		{"repair closes during query", errors.New("initial admission has pending control or closed repair"), nil, 3 * time.Second, 2},
		{"permanent error", fatal, fatal, time.Second, 1},
		{"deadline", rhiza.ErrNotReady, context.DeadlineExceeded, 30 * time.Millisecond, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), tc.timeout)
			defer cancel()
			h := &startupHost{err: tc.cause}
			db := &DB{db: h, localReady: func(context.Context) error { return nil }}
			rows, err := db.StartupQuery(ctx, "SELECT name FROM sqlite_master")
			if !errors.Is(err, tc.want) || h.reads != tc.reads || (err == nil && len(rows) != 1) {
				t.Fatalf("reads=%d rows=%v err=%v", h.reads, rows, err)
			}
		})
	}
}

type admissionHost struct {
	managedHost
	err error
	ids []string
}

func (h *admissionHost) Execute(_ context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	h.ids = append(h.ids, req.RequestID)
	if len(h.ids) == 1 {
		return rhiza.ExecuteResponse{}, h.err
	}
	return rhiza.ExecuteResponse{MutationReceipt: Receipt{Slot: 1, Status: "applied"}}, nil
}

func TestManagedRetryOnlyBeforeSubmission(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		attempts int
	}{
		{"admission", &managedsql.SQLNotSubmittedError{Stage: managedsql.SQLStageAdmission, Cause: node.ErrManagedAdmissionHistoryPending}, 2},
		{"authority", &managedsql.SQLNotSubmittedError{Stage: managedsql.SQLStageAuthority, Cause: node.ErrManagedAdmissionHistoryPending}, 1},
		{"no submission proof", node.ErrManagedAdmissionHistoryPending, 1},
		{"closed repair", errors.New("initial admission has pending control or closed repair"), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &admissionHost{err: tc.err}
			db := &DB{db: h}
			_, err := db.Mutate(t.Context(), "test", Statement{SQL: "INSERT INTO items(id) VALUES (1)"})
			if len(h.ids) != tc.attempts || tc.attempts == 2 && (err != nil || h.ids[0] != h.ids[1]) || tc.attempts == 1 && !errors.Is(err, tc.err) {
				t.Fatalf("ids=%v err=%v", h.ids, err)
			}
		})
	}
}

func TestStartupWaitsForRepairWithoutServingTraffic(t *testing.T) {
	pending := errors.New("initial admission has pending control or closed repair")
	h := &startupHost{}
	checks := 0
	db := &DB{db: h, localReady: func(context.Context) error {
		checks++
		if checks <= 2 {
			return pending
		}
		return nil
	}}
	if err := db.Ready(t.Context()); !errors.Is(err, pending) || h.reads != 0 {
		t.Fatalf("served before admission: err=%v reads=%d", err, h.reads)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := db.StartupQuery(ctx, "SELECT 1"); err != nil || checks != 3 || h.reads != 1 {
		t.Fatalf("checks=%d reads=%d err=%v", checks, h.reads, err)
	}
	db.localReady = func(context.Context) error { return pending }
	short, stop := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stop()
	if _, err := db.StartupQuery(short, "SELECT 1"); !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, pending) || h.reads != 1 {
		t.Fatalf("persistent repair: reads=%d err=%v", h.reads, err)
	}
}
