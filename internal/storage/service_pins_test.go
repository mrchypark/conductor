package storage

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestServicePinsRestart(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := openServiceTest(t, dir)
	defer func() { mustService(t, s.Close()) }()
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	pin := func(rev int, digest string) string { return fmt.Sprintf(`{"revision":%d,"digest":"%s"}`, rev, digest) }
	original := map[string]string{a: pin(0, a), b: pin(2, b)}
	mustService(t, s.AcceptSnapshot(ctx, 1, "one"))
	mustService(t, s.AcceptPins(ctx, 1, "one", original))
	mustService(t, s.AcceptPins(ctx, 1, "one", original))
	mustService(t, s.AcceptPins(ctx, 2, "removed", map[string]string{}))
	mustService(t, s.Close())
	s = openServiceTest(t, dir)
	reject := func(g int64, fp string, pins map[string]string) {
		t.Helper()
		if err := s.AcceptPins(ctx, g, fp, pins); !errors.Is(err, ErrServiceBlocked) {
			t.Fatalf("expected blocked, got %v", err)
		}
	}
	reject(1, "one", original)
	reject(2, "different", original)
	reject(2, "removed", original)
	reject(3, "replacement", map[string]string{a: pin(0, b), b: pin(4, a)})
	reject(3, "promote immutable", map[string]string{a: pin(1, b)})
	reject(3, "reused", map[string]string{b: pin(2, a)})
	reject(3, "older", map[string]string{b: pin(1, b)})
	reject(3, "malformed", map[string]string{"plaintext": pin(0, a)})
	reject(3, "malformed", map[string]string{a: "{}"})
	c, err := s.Control(ctx)
	mustService(t, err)
	if c.SnapshotGeneration != 2 || c.SnapshotFingerprint != "removed" {
		t.Fatal("failed publication advanced control")
	}
	mustService(t, s.AcceptPins(ctx, 3, "valid", map[string]string{a: pin(0, a), b: pin(3, a)}))
	mustService(t, s.AcceptSnapshot(ctx, 3, "valid"))
	reject(4, "older", original)
}

func TestServicePinsConcurrent(t *testing.T) {
	ctx := t.Context()
	s := serviceTest(t)
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	mustService(t, s.AcceptPins(ctx, 1, "fp", map[string]string{}))
	results := make(chan error, 2)
	for _, digest := range []string{a, b} {
		go func() {
			results <- s.AcceptPins(ctx, 2, digest, map[string]string{a: `{"revision":0,"digest":"` + digest + `"}`})
		}()
	}
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, ErrServiceBlocked) {
		t.Fatalf("expected exactly one winner: %v %v", first, second)
	}
	c, err := s.Control(ctx)
	mustService(t, err)
	if c.SnapshotGeneration != 2 {
		t.Fatal("missing winning generation")
	}
	mustService(t, s.AcceptPins(ctx, 3, "next", map[string]string{a: `{"revision":0,"digest":"` + c.SnapshotFingerprint + `"}`}))
}
