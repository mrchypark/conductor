//go:build !bento

package bento

import (
	"testing"

	"github.com/mrchypark/conductor/internal/handlers"
)

func TestBentoDisabledByDefault(t *testing.T) {
	if Enabled() {
		t.Fatal("expected Enabled() == false without -tags bento")
	}
	if got := EnabledComponents(); len(got) != 0 {
		t.Fatalf("expected no enabled components, got %v", got)
	}
	reg := handlers.NewRegistry()
	if err := RegisterHandlers(reg); err != nil {
		t.Fatalf("RegisterHandlers stub failed: %v", err)
	}
	if _, err := reg.Resolve("transform.bloblang", "1"); err == nil {
		t.Fatal("transform.bloblang should not be registered without -tags bento")
	}
}
