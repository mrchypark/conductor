package handlers

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

//go:embed djs/djs.wasm.gz
var djsWasmGZ []byte

const (
	maxDJSSourceBytes    = 256 << 10
	defaultDJSMaxFuel    = 2_000_000
	maxDJSMaxFuelLimit   = 50_000_000
	defaultDJSTimeout    = 30
	maxDJSHostCalls      = 16
	maxDJSOutputBytes    = 1 << 20
	maxDJSInputBytes     = 1 << 20
	djsVMHeapBytes       = 16 << 20
	djsMemoryLimitPages  = 512 // 32 MiB linear memory per execution
	djsFuelSlice         = 100_000
	djsExpectedABI       = 18
	djsVMFrozenBuiltins  = 1
	djsHostFnConnector   = 1
	djsGoalAsyncBody     = 1
	djsGoalTypeScript    = 2
	djsPromisePending    = 1
	djsPromiseFulfilled  = 2
	djsPromiseRejected   = 3
	djsWireVersion       = 1
	djsWireTagStrUTF8    = 0x10
	djsTagPrefix         = 65528
	djsTagString         = 8
	djsHdrKindOff        = 0
	djsHdrFlagsOff       = 2
	djsKindStr8          = 2
	djsKindStr16         = 3
	djsKindRope          = 4
	djsKindSlice         = 22
	djsStr8LenOff        = 8
	djsStr8DataOff       = 16
	djsStr16LenOff       = 8
	djsStr16DataOff      = 16
	djsRopeLenOff        = 8
	djsRopeLeftOff       = 16
	djsRopeRightOff      = 20
	djsRopeFlagFlattened = 2
	djsRopeFlagAppend    = 4
	djsSliceLenOff       = 8
	djsSliceParentOff    = 16
	djsSliceOffOff       = 20
)

// djs-wasm ABI v18 operation codes (from @earendil-works/djs dist/abi.js).
const (
	opDJSABIVersion     uint32 = 0
	opDJSBasePtr        uint32 = 2
	opDJSBaseInjectPtr  uint32 = 3
	opDJSBaseInject     uint32 = 4
	opDJSBaseCodedPtr   uint32 = 5
	opDJSBaseLen        uint32 = 6
	opDJSStaging        uint32 = 7
	opDJSOutPtr         uint32 = 8
	opDJSOutLen         uint32 = 9
	opVMNew             uint32 = 13
	opVMFree            uint32 = 15
	opVMArenaPtr        uint32 = 16
	opVMArenaLen        uint32 = 17
	opVMCompileFile     uint32 = 19
	opVMGlobal          uint32 = 22
	opVMNewAsyncHostFn  uint32 = 25
	opVMDefine          uint32 = 26
	opVMDecodeWire      uint32 = 27
	opVMNewError        uint32 = 29
	opVMHandleFree      uint32 = 31
	opVMDisplay         uint32 = 32
	opVMCall            uint32 = 33
	opVMRun             uint32 = 34
	opVMFuelUsed        uint32 = 35
	opVMSetNow          uint32 = 36
	opVMSetRandomSeed   uint32 = 39
	opVMResult          uint32 = 42
	opVMHostCallInfo    uint32 = 45
	opVMNewHostCalls    uint32 = 46
	opVMPromiseState    uint32 = 48
	opVMResolveHostCall uint32 = 49
)

// djs-wasm VM stop status codes.
const (
	djsStopDone            uint32 = 0
	djsStopThrew           uint32 = 1
	djsStopOutOfFuel       uint32 = 2
	djsStopHostCall        uint32 = 3
	djsStopIdle            uint32 = 4
	djsStopHostOutOfMemory uint32 = 5
	djsStopNeedStack       uint32 = 6
	djsStopNeedTables      uint32 = 7
	djsStopOutOfBudget     uint32 = 8
	djsStopInterrupted     uint32 = 9
)

const djsBootstrapSource = `const input = JSON.parse(input_json);
const connector = Object.freeze({
  call: async (req) => {
    const raw = await __conductor_call(JSON.stringify(req));
    return JSON.parse(raw);
  },
});
const result = await __user_fn(input, connector);
return result === undefined ? "null" : JSON.stringify(result);`

// DJSSpec describes a versioned, sandboxed JavaScript/TypeScript handler
// powered by the embedded djs-wasm engine. The source is compiled as an async
// TypeScript function body with parameters (input, connector) and returns a
// JSON-serializable value.
type DJSSpec struct {
	Manifest   Manifest
	Source     []byte
	MaxFuel    int
	SourceHash string
}

// DJSRuntime owns the compiled djs.wasm module and its decoded base realm
// image shared by all DJSHandler instances. Each execution gets a fresh
// isolated WASM instance.
type DJSRuntime struct {
	runtime     wazero.Runtime
	compiled    wazero.CompiledModule
	codedBase   []byte
	decodedBase []byte
}

var (
	djsWasmBytesOnce sync.Once
	djsWasmBytes     []byte
	djsWasmBytesErr  error
)

func loadEmbeddedDJSWasm() ([]byte, error) {
	djsWasmBytesOnce.Do(func() {
		gr, err := gzip.NewReader(bytes.NewReader(djsWasmGZ))
		if err != nil {
			djsWasmBytesErr = fmt.Errorf("decompress embedded djs.wasm: %w", err)
			return
		}
		defer gr.Close()
		b, err := io.ReadAll(gr)
		if err != nil {
			djsWasmBytesErr = fmt.Errorf("read embedded djs.wasm: %w", err)
			return
		}
		djsWasmBytes = b
	})
	return djsWasmBytes, djsWasmBytesErr
}

// NewDJSRuntime compiles the embedded djs.wasm module once for reuse.
func NewDJSRuntime(ctx context.Context) (*DJSRuntime, error) {
	wasmBytes, err := loadEmbeddedDJSWasm()
	if err != nil {
		return nil, err
	}
	cfg := wazero.NewRuntimeConfig().
		WithCloseOnContextDone(true).
		WithMemoryLimitPages(djsMemoryLimitPages)
	rt := wazero.NewRuntimeWithConfig(ctx, cfg)
	if _, err := rt.NewHostModuleBuilder("env").
		NewFunctionBuilder().
		WithFunc(func(callCtx context.Context) uint32 {
			if callCtx.Err() != nil {
				return 1
			}
			return 0
		}).
		Export("djs_interrupt").
		Instantiate(ctx); err != nil {
		_ = rt.Close(ctx)
		return nil, fmt.Errorf("instantiate djs env host module: %w", err)
	}
	compiled, err := rt.CompileModule(ctx, wasmBytes)
	if err != nil {
		_ = rt.Close(ctx)
		return nil, fmt.Errorf("compile embedded djs.wasm: %w", err)
	}
	codedBase := extractWasmCustomSection(wasmBytes, "djs_base")
	djsRT := &DJSRuntime{runtime: rt, compiled: compiled, codedBase: codedBase}
	if len(codedBase) > 0 {
		decoded, err := djsRT.decodeBaseImage(ctx)
		if err != nil {
			_ = rt.Close(ctx)
			return nil, fmt.Errorf("decode djs base image: %w", err)
		}
		djsRT.decodedBase = decoded
	}
	return djsRT, nil
}

// extractWasmCustomSection reads a named custom section (id=0) from a WASM binary.
func extractWasmCustomSection(wasm []byte, target string) []byte {
	if len(wasm) < 8 || !bytes.Equal(wasm[:4], []byte{0x00, 0x61, 0x73, 0x6d}) {
		return nil
	}
	readULEB := func(b []byte, pos int) (uint32, int, bool) {
		var val uint32
		var shift uint
		for pos < len(b) && shift < 35 {
			c := b[pos]
			pos++
			val |= uint32(c&0x7f) << shift
			if c&0x80 == 0 {
				return val, pos, true
			}
			shift += 7
		}
		return 0, pos, false
	}
	pos := 8
	for pos < len(wasm) {
		secID := wasm[pos]
		pos++
		secLen, nextPos, ok := readULEB(wasm, pos)
		if !ok || nextPos+int(secLen) > len(wasm) {
			return nil
		}
		secEnd := nextPos + int(secLen)
		if secID == 0 {
			nameLen, nameStart, ok := readULEB(wasm, nextPos)
			if ok && nameStart+int(nameLen) <= secEnd && string(wasm[nameStart:nameStart+int(nameLen)]) == target {
				return append([]byte(nil), wasm[nameStart+int(nameLen):secEnd]...)
			}
		}
		pos = secEnd
	}
	return nil
}

func (r *DJSRuntime) decodeBaseImage(ctx context.Context) ([]byte, error) {
	mod, err := r.runtime.InstantiateModule(ctx, r.compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return nil, err
	}
	defer mod.Close(ctx)
	inst := &djsVM{mod: mod, fn: mod.ExportedFunction("djs"), mem: mod.Memory()}
	if inst.fn == nil || inst.mem == nil {
		return nil, errors.New("djs.wasm missing djs export or memory")
	}
	at, err := inst.call(ctx, opDJSBaseCodedPtr, uint32(len(r.codedBase)), 0, 0, 0, 0, 0, 0)
	if err != nil || at == 0 {
		return nil, fmt.Errorf("djs_base_coded_ptr failed: at=%d err=%v", at, err)
	}
	if !inst.mem.Write(at, r.codedBase) {
		return nil, errors.New("write coded djs_base out of bounds")
	}
	basePtr, err := inst.call(ctx, opDJSBasePtr, 0, 0, 0, 0, 0, 0, 0)
	if err != nil || basePtr == 0 {
		return nil, fmt.Errorf("djs_base_ptr failed: ptr=%d err=%v", basePtr, err)
	}
	baseLen, err := inst.call(ctx, opDJSBaseLen, 0, 0, 0, 0, 0, 0, 0)
	if err != nil || baseLen == 0 {
		return nil, fmt.Errorf("djs_base_len failed: len=%d err=%v", baseLen, err)
	}
	decoded, ok := inst.mem.Read(basePtr, baseLen)
	if !ok {
		return nil, errors.New("read decoded djs_base out of bounds")
	}
	return append([]byte(nil), decoded...), nil
}

func (r *DJSRuntime) Close(ctx context.Context) error {
	if r == nil || r.runtime == nil {
		return nil
	}
	return r.runtime.Close(ctx)
}

type DJSHandler struct {
	runtime    *DJSRuntime
	manifest   Manifest
	source     []byte
	maxFuel    int
	sourceHash string
}

// NewDJSHandler validates the manifest and syntax-checks the JS/TS source
// against the embedded djs engine before returning an immutable handler.
func (r *DJSRuntime) NewHandler(ctx context.Context, spec DJSSpec) (*DJSHandler, error) {
	if r == nil || r.compiled == nil {
		return nil, errors.New("djs runtime is required")
	}
	if err := validateManifest(spec.Manifest); err != nil {
		return nil, err
	}
	if len(spec.Source) == 0 {
		return nil, errors.New("djs source is required")
	}
	if len(spec.Source) > maxDJSSourceBytes {
		return nil, fmt.Errorf("djs source exceeds %d bytes", maxDJSSourceBytes)
	}
	if !utf8.Valid(spec.Source) {
		return nil, errors.New("djs source must be valid UTF-8")
	}
	maxFuel := spec.MaxFuel
	if maxFuel <= 0 {
		maxFuel = defaultDJSMaxFuel
	}
	if maxFuel > maxDJSMaxFuelLimit {
		return nil, fmt.Errorf("djs max_fuel exceeds %d", maxDJSMaxFuelLimit)
	}
	sum := sha256.Sum256(spec.Source)
	sourceHash := hex.EncodeToString(sum[:])
	if spec.SourceHash != "" && spec.SourceHash != sourceHash {
		return nil, errors.New("djs source hash mismatch")
	}
	manifest := spec.Manifest
	if manifest.DefaultTimeout <= 0 {
		manifest.DefaultTimeout = defaultDJSTimeout
	}

	// Validate compilation at registration time with a bounded context.
	valCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := r.validateSource(valCtx, spec.Source); err != nil {
		return nil, err
	}

	return &DJSHandler{
		runtime:    r,
		manifest:   manifest,
		source:     append([]byte(nil), spec.Source...),
		maxFuel:    maxFuel,
		sourceHash: sourceHash,
	}, nil
}

func (h *DJSHandler) Manifest() Manifest { return h.manifest }
func (h *DJSHandler) SourceHash() string { return h.sourceHash }
func (h *DJSHandler) MaxFuel() int       { return h.maxFuel }

func (r *DJSRuntime) newInstance(ctx context.Context) (*djsVM, error) {
	mod, err := r.runtime.InstantiateModule(ctx, r.compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return nil, err
	}
	fn := mod.ExportedFunction("djs")
	mem := mod.Memory()
	if fn == nil || mem == nil {
		_ = mod.Close(ctx)
		return nil, errors.New("djs.wasm missing djs export or memory")
	}
	inst := &djsVM{mod: mod, fn: fn, mem: mem}
	abiVer, err := inst.call(ctx, opDJSABIVersion, 0, 0, 0, 0, 0, 0, 0)
	if err != nil {
		_ = mod.Close(ctx)
		return nil, err
	}
	if abiVer != djsExpectedABI {
		_ = mod.Close(ctx)
		return nil, fmt.Errorf("unsupported djs ABI version %d (want %d)", abiVer, djsExpectedABI)
	}
	if len(r.decodedBase) > 0 {
		at, err := inst.call(ctx, opDJSBaseInjectPtr, uint32(len(r.decodedBase)), 0, 0, 0, 0, 0, 0)
		if err != nil || at == 0 || !inst.mem.Write(at, r.decodedBase) {
			_ = mod.Close(ctx)
			return nil, fmt.Errorf("inject djs base failed: at=%d err=%v", at, err)
		}
		ok, err := inst.call(ctx, opDJSBaseInject, 0, 0, 0, 0, 0, 0, 0)
		if err != nil || ok != 1 {
			_ = mod.Close(ctx)
			return nil, fmt.Errorf("djs_base_inject failed: ok=%d err=%v", ok, err)
		}
	}
	vmID, err := inst.call(ctx, opVMNew, djsVMHeapBytes, djsVMFrozenBuiltins, 0, 0, 0, 0, 0)
	if err != nil || vmID == 0 {
		reason, _ := inst.readOut(ctx)
		_ = mod.Close(ctx)
		return nil, fmt.Errorf("create djs vm: %s (%v)", string(reason), err)
	}
	inst.vm = vmID
	return inst, nil
}

func (r *DJSRuntime) validateSource(ctx context.Context, src []byte) error {
	inst, err := r.newInstance(ctx)
	if err != nil {
		return err
	}
	defer inst.close(ctx)

	h, errMsg, err := inst.compileFile(ctx, djsGoalAsyncBody|djsGoalTypeScript, "handler.ts", "input\nconnector", src)
	if err != nil {
		return err
	}
	if h == 0 {
		return fmt.Errorf("compile djs source: %s", errMsg)
	}
	return nil
}

func (h *DJSHandler) Execute(ctx context.Context, request Request) (Result, error) {
	if len(request.Input) > maxDJSInputBytes {
		return Result{}, &Error{Class: "invalid_input", Message: fmt.Sprintf("input exceeds %d bytes", maxDJSInputBytes)}
	}
	inputJSON := bytes.TrimSpace(request.Input)
	if len(inputJSON) == 0 {
		inputJSON = []byte("null")
	}
	if !json.Valid(inputJSON) {
		return Result{}, &Error{Class: "invalid_input", Message: "djs input must be valid JSON"}
	}

	inst, err := h.runtime.newInstance(ctx)
	if err != nil {
		return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
	}
	defer inst.close(ctx)

	// Seed clock and PRNG from host.
	_, _ = inst.call(ctx, opVMSetNow, inst.vm, 0, 0, 0, 0, 0, float64(time.Now().UnixMilli()))
	var seed [8]byte
	_, _ = rand.Read(seed[:])
	_, _ = inst.call(ctx, opVMSetRandomSeed, inst.vm, binary.LittleEndian.Uint32(seed[:4]), binary.LittleEndian.Uint32(seed[4:]), 0, 0, 0, 0)

	globalHandle, err := inst.call(ctx, opVMGlobal, inst.vm, 0, 0, 0, 0, 0, 0)
	if err != nil || globalHandle == 0 {
		return Result{}, &Error{Class: "runtime_error", Message: "failed to get djs global object"}
	}

	// Register async host connector bridge.
	hostFnHandle, err := inst.newAsyncHostFunction(ctx, djsHostFnConnector, "__conductor_call")
	if err != nil {
		return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
	}
	if err := inst.defineGlobal(ctx, globalHandle, "__conductor_call", hostFnHandle); err != nil {
		return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
	}

	// Compile user TypeScript/JS async body and bind as __user_fn.
	userFnHandle, errMsg, err := inst.compileFile(ctx, djsGoalAsyncBody|djsGoalTypeScript, "handler.ts", "input\nconnector", h.source)
	if err != nil {
		return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
	}
	if userFnHandle == 0 {
		return Result{}, &Error{Class: "script_error", Message: errMsg}
	}
	if err := inst.defineGlobal(ctx, globalHandle, "__user_fn", userFnHandle); err != nil {
		return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
	}

	// Compile bootstrap wrapper.
	bootFnHandle, errMsg, err := inst.compileFile(ctx, djsGoalAsyncBody, "bootstrap.js", "input_json", []byte(djsBootstrapSource))
	if err != nil {
		return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
	}
	if bootFnHandle == 0 {
		return Result{}, &Error{Class: "runtime_error", Message: "compile bootstrap: " + errMsg}
	}

	// Pass input JSON string and start call.
	inputHandle, err := inst.newString(ctx, string(inputJSON))
	if err != nil {
		return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
	}
	if err := inst.callFn(ctx, bootFnHandle, 0, []uint32{inputHandle}); err != nil {
		return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
	}

	hostConnector := HostConnectorFromContext(ctx)
	fuelLeft := float64(h.maxFuel)
	hostCalls := 0
	var promiseHandle uint32

	for {
		if ctx.Err() != nil {
			return Result{}, &Error{Class: "timeout", Message: ctx.Err().Error()}
		}
		slice := uint32(djsFuelSlice)
		if fuelLeft < float64(slice) {
			slice = uint32(fuelLeft)
		}
		if slice == 0 {
			return Result{}, &Error{Class: "execution_limit_exceeded", Message: fmt.Sprintf("djs fuel limit (%d) exceeded", h.maxFuel)}
		}
		status, err := inst.call(ctx, opVMRun, inst.vm, slice, 0, 0, 0, 0, fuelLeft)
		if err != nil {
			if ctx.Err() != nil {
				return Result{}, &Error{Class: "timeout", Message: ctx.Err().Error()}
			}
			return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
		}
		used, _ := inst.call(ctx, opVMFuelUsed, inst.vm, 0, 0, 0, 0, 0, 0)
		fuelLeft -= float64(used)

		switch status {
		case djsStopDone:
			if promiseHandle == 0 {
				promiseHandle, err = inst.call(ctx, opVMResult, inst.vm, 0, 0, 0, 0, 0, 0)
				if err != nil {
					return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
				}
			}
		case djsStopThrew:
			resH, _ := inst.call(ctx, opVMResult, inst.vm, 0, 0, 0, 0, 0, 0)
			msg, _ := inst.display(ctx, resH)
			return Result{}, &Error{Class: "script_error", Message: msg}
		case djsStopOutOfFuel, djsStopOutOfBudget:
			if fuelLeft <= 0 {
				return Result{}, &Error{Class: "execution_limit_exceeded", Message: fmt.Sprintf("djs fuel limit (%d) exceeded", h.maxFuel)}
			}
			continue
		case djsStopHostOutOfMemory:
			return Result{}, &Error{Class: "memory_limit_exceeded", Message: "djs heap memory limit exceeded"}
		case djsStopInterrupted:
			return Result{}, &Error{Class: "timeout", Message: "djs execution interrupted"}
		case djsStopIdle:
			// Drain async host calls below.
		default:
			return Result{}, &Error{Class: "runtime_error", Message: fmt.Sprintf("unexpected djs stop status %d", status)}
		}

		// Drain any pending async host calls.
		pendingIDs, err := inst.takeNewHostCalls(ctx)
		if err != nil {
			return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
		}
		if len(pendingIDs) > 0 {
			for _, callID := range pendingIDs {
				hostCalls++
				if hostCalls > maxDJSHostCalls {
					errH, _ := inst.newError(ctx, fmt.Sprintf("host connector call limit (%d) exceeded", maxDJSHostCalls))
					_, _ = inst.call(ctx, opVMResolveHostCall, inst.vm, callID, 0, errH, 0, 0, 0)
					continue
				}
				if err := inst.dispatchHostCall(ctx, callID, hostConnector); err != nil {
					return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
				}
			}
			continue
		}

		if promiseHandle == 0 {
			return Result{}, &Error{Class: "runtime_error", Message: "djs execution completed without result"}
		}
		pState, settledHandle, err := inst.promiseState(ctx, promiseHandle)
		if err != nil {
			return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
		}
		switch pState {
		case djsPromiseFulfilled:
			outStr, err := inst.display(ctx, settledHandle)
			if err != nil {
				return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
			}
			if len(outStr) > maxDJSOutputBytes {
				return Result{}, &Error{Class: "output_too_large", Message: fmt.Sprintf("djs output exceeds %d bytes", maxDJSOutputBytes)}
			}
			raw := json.RawMessage(outStr)
			if !json.Valid(raw) {
				return Result{}, &Error{Class: "invalid_output", Message: "djs handler must return a JSON-serializable value"}
			}
			return Result{Output: raw}, nil
		case djsPromiseRejected:
			msg, _ := inst.display(ctx, settledHandle)
			return Result{}, &Error{Class: "script_error", Message: msg}
		case djsPromisePending:
			return Result{}, &Error{Class: "script_error", Message: "djs script returned an unresolved promise"}
		default:
			outStr, err := inst.display(ctx, promiseHandle)
			if err != nil {
				return Result{}, &Error{Class: "runtime_error", Message: err.Error()}
			}
			return Result{Output: json.RawMessage(outStr)}, nil
		}
	}
}

type djsVM struct {
	mod api.Module
	fn  api.Function
	mem api.Memory
	vm  uint32
}

func (v *djsVM) close(ctx context.Context) {
	if v.vm != 0 {
		_, _ = v.call(ctx, opVMFree, v.vm, 0, 0, 0, 0, 0, 0)
		v.vm = 0
	}
	_ = v.mod.Close(ctx)
}

func (v *djsVM) call(ctx context.Context, op, a, b, c, d, e, g uint32, t float64) (uint32, error) {
	res, err := v.fn.Call(ctx,
		uint64(op), uint64(a), uint64(b), uint64(c), uint64(d), uint64(e), uint64(g), api.EncodeF64(t),
	)
	if err != nil {
		return 0, err
	}
	if len(res) == 0 {
		return 0, errors.New("djs returned no result")
	}
	return uint32(res[0]), nil
}

func (v *djsVM) writeStaging(ctx context.Context, data []byte) error {
	ptr, err := v.call(ctx, opDJSStaging, uint32(len(data)), 0, 0, 0, 0, 0, 0)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	if !v.mem.Write(ptr, data) {
		return errors.New("djs staging write out of bounds")
	}
	return nil
}

func (v *djsVM) readOut(ctx context.Context) ([]byte, error) {
	ptr, err := v.call(ctx, opDJSOutPtr, 0, 0, 0, 0, 0, 0, 0)
	if err != nil {
		return nil, err
	}
	n, err := v.call(ctx, opDJSOutLen, 0, 0, 0, 0, 0, 0, 0)
	if err != nil {
		return nil, err
	}
	if n == 0 {
		return nil, nil
	}
	b, ok := v.mem.Read(ptr, n)
	if !ok {
		return nil, errors.New("djs out buffer read out of bounds")
	}
	return append([]byte(nil), b...), nil
}

func (v *djsVM) compileFile(ctx context.Context, goal uint32, name, params string, src []byte) (uint32, string, error) {
	buf := make([]byte, 0, len(name)+len(params)+len(src))
	buf = append(buf, name...)
	buf = append(buf, params...)
	buf = append(buf, src...)
	if err := v.writeStaging(ctx, buf); err != nil {
		return 0, "", err
	}
	h, err := v.call(ctx, opVMCompileFile, v.vm, goal, uint32(len(name)), uint32(len(params)), uint32(len(src)), 0, 0)
	if err != nil {
		return 0, "", err
	}
	if h == 0 || h >= 0xfffffffe {
		out, _ := v.readOut(ctx)
		return 0, string(out), nil
	}
	return h, "", nil
}

func (v *djsVM) newAsyncHostFunction(ctx context.Context, fnID uint32, name string) (uint32, error) {
	if err := v.writeStaging(ctx, []byte(name)); err != nil {
		return 0, err
	}
	h, err := v.call(ctx, opVMNewAsyncHostFn, v.vm, fnID, uint32(len(name)), 0, 0, 0, 0)
	if err != nil || h == 0 {
		return 0, fmt.Errorf("create async host function %q: %v", name, err)
	}
	return h, nil
}

func (v *djsVM) defineGlobal(ctx context.Context, globalHandle uint32, name string, valHandle uint32) error {
	if err := v.writeStaging(ctx, []byte(name)); err != nil {
		return err
	}
	rc, err := v.call(ctx, opVMDefine, v.vm, globalHandle, uint32(len(name)), valHandle, 0, 0, 0)
	if err != nil || int32(rc) != 0 {
		return fmt.Errorf("define global %q: rc=%d err=%v", name, int32(rc), err)
	}
	return nil
}

func (v *djsVM) newString(ctx context.Context, s string) (uint32, error) {
	wire := encodeWireString(s)
	if err := v.writeStaging(ctx, wire); err != nil {
		return 0, err
	}
	h, err := v.call(ctx, opVMDecodeWire, v.vm, uint32(len(wire)), 0, 0, 0, 0, 0)
	if err != nil || h == 0 {
		out, _ := v.readOut(ctx)
		return 0, fmt.Errorf("decode wire string: %s (%v)", string(out), err)
	}
	return h, nil
}

func (v *djsVM) newError(ctx context.Context, msg string) (uint32, error) {
	if err := v.writeStaging(ctx, []byte(msg)); err != nil {
		return 0, err
	}
	h, err := v.call(ctx, opVMNewError, v.vm, 0, uint32(len(msg)), 0, 0, 0, 0)
	if err != nil || h == 0 {
		return 0, fmt.Errorf("create djs error: %v", err)
	}
	return h, nil
}

func (v *djsVM) callFn(ctx context.Context, fnHandle, thisHandle uint32, args []uint32) error {
	buf := make([]byte, len(args)*4)
	for i, a := range args {
		binary.LittleEndian.PutUint32(buf[i*4:], a)
	}
	if err := v.writeStaging(ctx, buf); err != nil {
		return err
	}
	rc, err := v.call(ctx, opVMCall, v.vm, fnHandle, thisHandle, uint32(len(args)), 0, 0, 0)
	if err != nil || int32(rc) != 0 {
		return fmt.Errorf("vm_call failed: rc=%d err=%v", int32(rc), err)
	}
	return nil
}

func (v *djsVM) display(ctx context.Context, h uint32) (string, error) {
	if h == 0 {
		return "undefined", nil
	}
	if _, err := v.call(ctx, opVMDisplay, v.vm, h, 0, 0, 0, 0, 0); err != nil {
		return "", err
	}
	out, err := v.readOut(ctx)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func (v *djsVM) takeNewHostCalls(ctx context.Context) ([]uint32, error) {
	n, err := v.call(ctx, opVMNewHostCalls, v.vm, 0, 0, 0, 0, 0, 0)
	if err != nil || n == 0 {
		return nil, err
	}
	out, err := v.readOut(ctx)
	if err != nil {
		return nil, err
	}
	if len(out) < int(n)*4 {
		return nil, errors.New("short host call id buffer")
	}
	ids := make([]uint32, n)
	for i := range ids {
		ids[i] = binary.LittleEndian.Uint32(out[i*4:])
	}
	return ids, nil
}

func (v *djsVM) promiseState(ctx context.Context, h uint32) (uint32, uint32, error) {
	state, err := v.call(ctx, opVMPromiseState, v.vm, h, 0, 0, 0, 0, 0)
	if err != nil {
		return 0, 0, err
	}
	if state == djsPromiseFulfilled || state == djsPromiseRejected {
		out, err := v.readOut(ctx)
		if err != nil || len(out) < 4 {
			return state, 0, errors.New("missing settled promise result handle")
		}
		return state, binary.LittleEndian.Uint32(out[:4]), nil
	}
	return state, 0, nil
}

func (v *djsVM) dispatchHostCall(ctx context.Context, callID uint32, hostConnector HostConnectorFunc) error {
	argc, err := v.call(ctx, opVMHostCallInfo, v.vm, callID, 0, 0, 0, 0, 0)
	if err != nil {
		return err
	}
	out, err := v.readOut(ctx)
	if err != nil {
		return err
	}
	// Layout: [call_id, fn_id, this_lo, this_hi, arg0_lo, arg0_hi, ...]
	if len(out) < 16 {
		return errors.New("short host call info buffer")
	}
	fnID := binary.LittleEndian.Uint32(out[4:8])
	if fnID != djsHostFnConnector {
		errH, _ := v.newError(ctx, fmt.Sprintf("unknown host function %d", fnID))
		_, _ = v.call(ctx, opVMResolveHostCall, v.vm, callID, 0, errH, 0, 0, 0)
		return nil
	}
	if hostConnector == nil {
		errH, _ := v.newError(ctx, "connector host proxy is not configured")
		_, _ = v.call(ctx, opVMResolveHostCall, v.vm, callID, 0, errH, 0, 0, 0)
		return nil
	}
	if argc < 1 || len(out) < 24 {
		errH, _ := v.newError(ctx, "connector.call requires a request object")
		_, _ = v.call(ctx, opVMResolveHostCall, v.vm, callID, 0, errH, 0, 0, 0)
		return nil
	}
	argLo := binary.LittleEndian.Uint32(out[16:20])
	argHi := binary.LittleEndian.Uint32(out[20:24])
	reqJSON, err := v.readArenaString(ctx, argLo, argHi)
	if err != nil {
		errH, _ := v.newError(ctx, "invalid connector.call argument: "+err.Error())
		_, _ = v.call(ctx, opVMResolveHostCall, v.vm, callID, 0, errH, 0, 0, 0)
		return nil
	}
	if len(reqJSON) > MaxWASMHostPayload {
		errH, _ := v.newError(ctx, "connector.call request exceeds payload limit")
		_, _ = v.call(ctx, opVMResolveHostCall, v.vm, callID, 0, errH, 0, 0, 0)
		return nil
	}
	respBytes, callErr := hostConnector(ctx, json.RawMessage(reqJSON))
	if callErr != nil {
		errH, _ := v.newError(ctx, callErr.Error())
		_, _ = v.call(ctx, opVMResolveHostCall, v.vm, callID, 0, errH, 0, 0, 0)
		return nil
	}
	if len(respBytes) == 0 {
		respBytes = []byte("null")
	}
	if len(respBytes) > MaxWASMHostPayload {
		errH, _ := v.newError(ctx, "connector.call response exceeds payload limit")
		_, _ = v.call(ctx, opVMResolveHostCall, v.vm, callID, 0, errH, 0, 0, 0)
		return nil
	}
	strH, err := v.newString(ctx, string(respBytes))
	if err != nil {
		return err
	}
	_, err = v.call(ctx, opVMResolveHostCall, v.vm, callID, 1, strH, 0, 0, 0)
	return err
}

func (v *djsVM) readArenaString(ctx context.Context, lo, hi uint32) (string, error) {
	wantHi := (uint32(djsTagPrefix) << 16) | djsTagString
	if hi != wantHi {
		return "", errors.New("expected string value")
	}
	arenaPtr, err := v.call(ctx, opVMArenaPtr, v.vm, 0, 0, 0, 0, 0, 0)
	if err != nil {
		return "", err
	}
	arenaLen, err := v.call(ctx, opVMArenaLen, v.vm, 0, 0, 0, 0, 0, 0)
	if err != nil {
		return "", err
	}
	arena, ok := v.mem.Read(arenaPtr, arenaLen)
	if !ok {
		return "", errors.New("arena read out of bounds")
	}
	return decodeArenaString(arena, lo, 0)
}

func decodeArenaString(arena []byte, off uint32, depth int) (string, error) {
	if depth > 64 {
		return "", errors.New("string rope depth exceeded")
	}
	if int(off)+16 > len(arena) {
		return "", errors.New("string offset out of bounds")
	}
	kind := arena[off+djsHdrKindOff]
	switch kind {
	case djsKindStr8:
		n := binary.LittleEndian.Uint32(arena[off+djsStr8LenOff:])
		start := int(off) + djsStr8DataOff
		if start+int(n) > len(arena) {
			return "", errors.New("str8 out of bounds")
		}
		return latin1ToUTF8(arena[start : start+int(n)]), nil
	case djsKindStr16:
		n := binary.LittleEndian.Uint32(arena[off+djsStr16LenOff:])
		start := int(off) + djsStr16DataOff
		if start+int(n)*2 > len(arena) {
			return "", errors.New("str16 out of bounds")
		}
		units := make([]uint16, n)
		for i := range units {
			units[i] = binary.LittleEndian.Uint16(arena[start+i*2:])
		}
		return string(utf16.Decode(units)), nil
	case djsKindSlice:
		if int(off)+24 > len(arena) {
			return "", errors.New("slice out of bounds")
		}
		n := binary.LittleEndian.Uint32(arena[off+djsSliceLenOff:])
		parent := binary.LittleEndian.Uint32(arena[off+djsSliceParentOff:])
		sliceOff := binary.LittleEndian.Uint32(arena[off+djsSliceOffOff:])
		start := int(parent) + djsStr8DataOff + int(sliceOff)
		if start+int(n) > len(arena) {
			return "", errors.New("slice parent out of bounds")
		}
		return latin1ToUTF8(arena[start : start+int(n)]), nil
	case djsKindRope:
		if int(off)+24 > len(arena) {
			return "", errors.New("rope out of bounds")
		}
		flags := binary.LittleEndian.Uint16(arena[off+djsHdrFlagsOff:])
		left := binary.LittleEndian.Uint32(arena[off+djsRopeLeftOff:])
		if flags&djsRopeFlagAppend != 0 {
			n := binary.LittleEndian.Uint32(arena[off+djsRopeLenOff:])
			if int(left)+16 > len(arena) {
				return "", errors.New("append rope buffer out of bounds")
			}
			if arena[left+djsHdrKindOff] == djsKindStr8 {
				start := int(left) + djsStr8DataOff
				if start+int(n) > len(arena) {
					return "", errors.New("append rope str8 out of bounds")
				}
				return latin1ToUTF8(arena[start : start+int(n)]), nil
			}
			start := int(left) + djsStr16DataOff
			if start+int(n)*2 > len(arena) {
				return "", errors.New("append rope str16 out of bounds")
			}
			units := make([]uint16, n)
			for i := range units {
				units[i] = binary.LittleEndian.Uint16(arena[start+i*2:])
			}
			return string(utf16.Decode(units)), nil
		}
		if flags&djsRopeFlagFlattened != 0 {
			return decodeArenaString(arena, left, depth+1)
		}
		right := binary.LittleEndian.Uint32(arena[off+djsRopeRightOff:])
		lStr, err := decodeArenaString(arena, left, depth+1)
		if err != nil {
			return "", err
		}
		rStr, err := decodeArenaString(arena, right, depth+1)
		if err != nil {
			return "", err
		}
		return lStr + rStr, nil
	default:
		return "", fmt.Errorf("unexpected string cell kind %d", kind)
	}
}

func latin1ToUTF8(b []byte) string {
	isASCII := true
	for _, c := range b {
		if c >= 0x80 {
			isASCII = false
			break
		}
	}
	if isASCII {
		return string(b)
	}
	runes := make([]rune, len(b))
	for i, c := range b {
		runes[i] = rune(c)
	}
	return string(runes)
}

func encodeWireString(s string) []byte {
	// Wire v1: ["DJW", VERSION=1, Tag.STR_UTF8=0x10, LEB128(utf16_units), LEB128(utf8_bytes), bytes...]
	var utf16Units uint32
	for _, r := range s {
		if r >= 0x10000 {
			utf16Units += 2
		} else {
			utf16Units++
		}
	}
	out := make([]byte, 0, 5+10+len(s))
	out = append(out, 'D', 'J', 'W', djsWireVersion, djsWireTagStrUTF8)
	appendULEB := func(n uint32) {
		for n >= 0x80 {
			out = append(out, byte(n&0x7f)|0x80)
			n >>= 7
		}
		out = append(out, byte(n))
	}
	appendULEB(utf16Units)
	appendULEB(uint32(len(s)))
	out = append(out, s...)
	return out
}
