//go:build bento

package bento

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"github.com/mrchypark/conductor/internal/handlers"
)

func TestBentoEnabledAndHandlers(t *testing.T) {
	if !Enabled() {
		t.Fatal("expected Enabled() == true with -tags bento")
	}
	if !slices.Contains(EnabledComponents(), "pure") {
		t.Fatalf("expected 'pure' in EnabledComponents(), got %v", EnabledComponents())
	}

	reg := handlers.NewRegistry()
	if err := RegisterHandlers(reg); err != nil {
		t.Fatalf("RegisterHandlers: %v", err)
	}

	// 1. bento.invoke@1 must be disabled by default (opt-in via CONDUCTOR_ENABLE_BENTO_INVOKE=true)
	if _, err := reg.Resolve("bento.invoke", "1"); err == nil {
		t.Fatal("expected bento.invoke@1 to be disabled by default")
	}

	// 2. Test transform.bloblang@1
	blobH, err := reg.Resolve("transform.bloblang", "1")
	if err != nil {
		t.Fatalf("resolve transform.bloblang@1: %v", err)
	}
	res, err := blobH.Execute(context.Background(), handlers.Request{
		Input: json.RawMessage(`{"mapping":"root.greeting = \"hello \" + this.name.uppercase()","input":{"name":"conductor"}}`),
	})
	if err != nil {
		t.Fatalf("bloblang Execute: %v", err)
	}
	var got map[string]string
	if err := json.Unmarshal(res.Output, &got); err != nil {
		t.Fatalf("unmarshal bloblang output %q: %v", res.Output, err)
	}
	if got["greeting"] != "hello CONDUCTOR" {
		t.Fatalf("got %+v, want greeting='hello CONDUCTOR'", got)
	}

	// 3. Sandbox check: env() and file() must be rejected in transform.bloblang@1
	for _, mapping := range []string{`root.x = env("PATH")`, `root.x = file("/etc/hosts")`} {
		payload, _ := json.Marshal(map[string]any{"mapping": mapping, "input": map[string]any{}})
		if _, err := blobH.Execute(context.Background(), handlers.Request{Input: payload}); err == nil {
			t.Fatalf("expected sandbox error for mapping %q", mapping)
		}
	}

	// 4. Test bento.invoke@1 with explicit opt-in
	t.Setenv("CONDUCTOR_ENABLE_BENTO_INVOKE", "true")
	optInReg := handlers.NewRegistry()
	if err := RegisterHandlers(optInReg); err != nil {
		t.Fatalf("RegisterHandlers (opt-in): %v", err)
	}
	invH, err := optInReg.Resolve("bento.invoke", "1")
	if err != nil {
		t.Fatalf("resolve bento.invoke@1: %v", err)
	}
	res, err = invH.Execute(context.Background(), handlers.Request{
		Input: json.RawMessage(`{"processor_yaml":"mapping: 'root.doubled = this.n * 2'","payload":{"n":21}}`),
	})
	if err != nil {
		t.Fatalf("bento.invoke Execute: %v", err)
	}
	var invOut map[string]int
	if err := json.Unmarshal(res.Output, &invOut); err != nil {
		t.Fatalf("unmarshal invoke output %q: %v", res.Output, err)
	}
	if invOut["doubled"] != 42 {
		t.Fatalf("got %+v, want doubled=42", invOut)
	}
}
