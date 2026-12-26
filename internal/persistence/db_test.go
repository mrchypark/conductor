package persistence

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetryableMutationError(t *testing.T) {
	savepoint := errors.New("sqlite3: SQL logic error: no such savepoint: rhiza_command")
	if !retryableMutationError(savepoint, 0) {
		t.Fatal("Rhiza savepoint loss must retry the identical mutation")
	}
	if retryableMutationError(savepoint, 1) {
		t.Fatal("persistent savepoint loss must return after one retry")
	}
	if retryableMutationError(errors.New("sqlite3: constraint failed"), 0) {
		t.Fatal("deterministic SQL failures must not retry")
	}
}

func TestWatchTablesAndTip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, err := Open(ctx, Config{
		ClusterID: "watch-test",
		NodeID:    "n1",
		DataDir:   t.TempDir(),
		Members:   []Member{{ID: "n1"}},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if _, err := db.Mutate(ctx, "init", Statement{SQL: `CREATE TABLE items(id TEXT PRIMARY KEY)`}); err != nil {
		t.Fatalf("create table: %v", err)
	}

	tblCh, cancelTbl, err := db.WatchTables("items")
	if err != nil {
		t.Fatalf("WatchTables: %v", err)
	}
	defer cancelTbl()

	tipCh, cancelTip, err := db.WatchTip()
	if err != nil {
		t.Fatalf("WatchTip: %v", err)
	}
	defer cancelTip()

	if _, err := db.Mutate(ctx, "insert-1", Statement{SQL: `INSERT INTO items(id) VALUES(?)`, Args: []any{"a"}}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	select {
	case tip := <-tblCh:
		if tip == 0 {
			t.Fatalf("WatchTables returned zero tip")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("WatchTables did not fire after table mutation")
	}

	select {
	case tip := <-tipCh:
		if tip == 0 {
			t.Fatalf("WatchTip returned zero tip")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("WatchTip did not fire after mutation")
	}

	remote := &DB{db: &remoteSQL{}}
	if _, _, err := remote.WatchTables("items"); !errors.Is(err, ErrWatchUnsupported) {
		t.Fatalf("remote WatchTables err = %v, want ErrWatchUnsupported", err)
	}
	if _, _, err := remote.WatchTip(); !errors.Is(err, ErrWatchUnsupported) {
		t.Fatalf("remote WatchTip err = %v, want ErrWatchUnsupported", err)
	}
	if err := remote.Migrate(ctx, nil); !errors.Is(err, ErrMigrateUnsupported) {
		t.Fatalf("remote Migrate err = %v, want ErrMigrateUnsupported", err)
	}
	if err := remote.EphemeralPublish(ctx, "cancel", []byte("x")); !errors.Is(err, ErrEphemeralUnsupported) {
		t.Fatalf("remote EphemeralPublish err = %v, want ErrEphemeralUnsupported", err)
	}
	if _, err := remote.ExecuteReturning(ctx, "op", "SELECT 1"); !errors.Is(err, ErrReturningUnsupported) {
		t.Fatalf("remote ExecuteReturning err = %v, want ErrReturningUnsupported", err)
	}
}

func TestMigrateEphemeralReturningAndDiagnostics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, err := Open(ctx, Config{
		ClusterID: "features-test",
		NodeID:    "n1",
		DataDir:   t.TempDir(),
		Members:   []Member{{ID: "n1"}},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if err := db.Migrate(ctx, []Migration{
		{Version: 1, Name: "create_kv", Statements: []Statement{{SQL: `CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)`}}},
	}); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	// Idempotent re-run must succeed.
	if err := db.Migrate(ctx, []Migration{
		{Version: 1, Name: "create_kv", Statements: []Statement{{SQL: `CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)`}}},
	}); err != nil {
		t.Fatalf("Migrate repeat: %v", err)
	}

	// ExecuteReturning on embedded DB.
	resp, err := db.ExecuteReturning(ctx, "insert-kv", `INSERT INTO kv(k,v) VALUES(?,?) RETURNING k,v`, "a", "1")
	if err != nil {
		t.Fatalf("ExecuteReturning: %v", err)
	}
	if len(resp.Statements) == 0 || len(resp.Statements[0].Rows) != 1 {
		t.Fatalf("ExecuteReturning rows = %+v, want 1 row", resp.Statements)
	}

	// Ephemeral pub/sub local loopback.
	sub, cancelSub, err := db.EphemeralSubscribe("conductor.cancel")
	if err != nil {
		t.Fatalf("EphemeralSubscribe: %v", err)
	}
	defer cancelSub()
	if err := db.EphemeralPublish(ctx, "", []byte("x")); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("empty topic err = %v, want ErrInvalidRequest", err)
	}
	if err := db.EphemeralPublish(ctx, "conductor.cancel", make([]byte, maxEphemeralPayloadBytes+1)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("oversized payload err = %v, want ErrInvalidRequest", err)
	}
	if err := db.EphemeralPublish(ctx, "conductor.cancel", []byte("exec_123")); err != nil {
		t.Fatalf("EphemeralPublish: %v", err)
	}
	select {
	case msg := <-sub:
		if string(msg) != "exec_123" {
			t.Fatalf("ephemeral msg = %q, want exec_123", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("EphemeralSubscribe did not receive published payload")
	}

	// Per-request async write helper works seamlessly.
	if _, err := db.Mutate(WithAsyncWrite(ctx), "async-kv", Statement{SQL: `INSERT INTO kv(k,v) VALUES(?,?)`, Args: []any{"b", "2"}}); err != nil {
		t.Fatalf("Mutate(WithAsyncWrite): %v", err)
	}

	diag := db.Diagnostics()
	if diag.Backend != "embedded" || diag.SQLRetentionBarrier == nil {
		t.Fatalf("unexpected diagnostics: %+v", diag)
	}
}
