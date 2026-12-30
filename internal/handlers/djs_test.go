package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestDJSHandlerTypeScriptAndAsyncConnector(t *testing.T) {
	ctx := context.Background()
	rt, err := NewDJSRuntime(ctx)
	if err != nil {
		t.Fatalf("NewDJSRuntime: %v", err)
	}
	defer rt.Close(ctx)

	// 1. TypeScript syntax + Korean UTF-8 + async connector.call
	src := `
interface Input { name: string; count: number }
const data: Input = input;
const remote = await connector.call({ provider: "openai", operation: "raw", method: "POST", path: "/chat", body: { msg: "안녕 " + data.name } });
return { greeting: "hello " + data.name, doubled: data.count * 2, remote };
`
	h, err := rt.NewHandler(ctx, DJSSpec{
		Manifest: Manifest{Key: "transform.ts", Version: "1"},
		Source:   []byte(src),
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	var calledReq map[string]any
	execCtx := WithHostConnector(ctx, func(_ context.Context, callInput json.RawMessage) (json.RawMessage, error) {
		if err := json.Unmarshal(callInput, &calledReq); err != nil {
			t.Fatalf("unmarshal connector call input: %v", err)
		}
		return json.RawMessage(`{"reply":"반갑습니다"}`), nil
	})

	res, err := h.Execute(execCtx, Request{
		Input: json.RawMessage(`{"name":"컨덕터","count":21}`),
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	var out struct {
		Greeting string            `json:"greeting"`
		Doubled  int               `json:"doubled"`
		Remote   map[string]string `json:"remote"`
	}
	if err := json.Unmarshal(res.Output, &out); err != nil {
		t.Fatalf("unmarshal output %s: %v", res.Output, err)
	}
	if out.Greeting != "hello 컨덕터" || out.Doubled != 42 || out.Remote["reply"] != "반갑습니다" {
		t.Fatalf("unexpected output: %+v", out)
	}
	if calledReq["provider"] != "openai" || calledReq["path"] != "/chat" {
		t.Fatalf("unexpected connector call: %+v", calledReq)
	}
}

func TestDJSHandlerSyntaxAndLimits(t *testing.T) {
	ctx := context.Background()
	rt, err := NewDJSRuntime(ctx)
	if err != nil {
		t.Fatalf("NewDJSRuntime: %v", err)
	}
	defer rt.Close(ctx)

	// 1. Registration rejects syntax errors
	if _, err := rt.NewHandler(ctx, DJSSpec{
		Manifest: Manifest{Key: "bad.syntax", Version: "1"},
		Source:   []byte(`const x = (`),
	}); err == nil {
		t.Fatal("expected compile error for invalid JS/TS syntax")
	}

	// 2. Infinite loop hits fuel limit cleanly
	loopH, err := rt.NewHandler(ctx, DJSSpec{
		Manifest: Manifest{Key: "loop.ts", Version: "1"},
		Source:   []byte(`while (true) {}`),
		MaxFuel:  50_000,
	})
	if err != nil {
		t.Fatalf("NewHandler loop: %v", err)
	}
	_, err = loopH.Execute(ctx, Request{Input: json.RawMessage(`{}`)})
	var hErr *Error
	if !errors.As(err, &hErr) || hErr.Class != "execution_limit_exceeded" {
		t.Fatalf("expected execution_limit_exceeded, got %v", err)
	}

	// 3. Frozen builtins prevent prototype pollution
	protoH, err := rt.NewHandler(ctx, DJSSpec{
		Manifest: Manifest{Key: "proto.ts", Version: "1"},
		Source:   []byte(`"use strict"; Object.prototype.polluted = 1; return { ok: true };`),
	})
	if err != nil {
		t.Fatalf("NewHandler proto: %v", err)
	}
	_, err = protoH.Execute(ctx, Request{Input: json.RawMessage(`{}`)})
	if !errors.As(err, &hErr) || hErr.Class != "script_error" {
		t.Fatalf("expected script_error on frozen Object.prototype mutation, got %v", err)
	}

	// 4. Context timeout interrupts long execution
	slowH, err := rt.NewHandler(ctx, DJSSpec{
		Manifest: Manifest{Key: "slow.ts", Version: "1"},
		Source:   []byte(`let s = 0; for (let i = 0; i < 1e9; i++) { s += i; } return s;`),
		MaxFuel:  maxDJSMaxFuelLimit,
	})
	if err != nil {
		t.Fatalf("NewHandler slow: %v", err)
	}
	tCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = slowH.Execute(tCtx, Request{Input: json.RawMessage(`{}`)})
	if !errors.As(err, &hErr) || (hErr.Class != "timeout" && !strings.Contains(hErr.Message, "deadline")) {
		t.Fatalf("expected timeout error, got %v", err)
	}
}
