package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

const (
	wasmFuelGlobal     = "__mkdocument_fuel"
	wasmMemoryGlobal   = "__mkdocument_grow_result"
	wasmStartExport    = "__mkdocument_start"
	maxWasmModuleBytes = 2 << 20
)

// WasmOptions bounds individual invocations. The clock defaults to Unix epoch.
type WasmOptions struct {
	Fuel                  uint64
	MemoryPages           uint32
	Timeout               time.Duration
	HostCalls, QueryCalls uint32
	MaxJSONBytes          uint32
	NowMS                 func() int64
	Log                   func(context.Context, uint32, string)
	Reader                WasmQueryReader
}

type WasmQueryReader interface {
	QueryRead(context.Context, string, json.RawMessage) (json.RawMessage, error)
}

type WasmVersion struct {
	Name   string
	Handle uint32
}
type wasmInvocation struct {
	runtime       *WasmRuntime
	host, queries uint32
	now           int64
	doc           core.Document
	hasDoc        bool
	changed       bool
	err           error
}
type wasmInvocationKey struct{}

type WasmRuntime struct {
	mu       sync.RWMutex
	options  WasmOptions
	runtime  wazero.Runtime
	closed   bool
	modules  map[uint32]wazero.CompiledModule
	cache    map[[32]byte]uint32
	versions map[string]uint32
	triggers map[string][]WasmVersion
	order    map[string]chan struct{}
}

func NewWasmRuntime(options WasmOptions) *WasmRuntime { return &WasmRuntime{options: options} }

func (r *WasmRuntime) init(ctx context.Context) error {
	if r.runtime != nil {
		return nil
	}
	if r.closed {
		return core.Newf(core.KindValidation, "WASM runtime closed")
	}
	o := r.options
	if o.Fuel == 0 {
		o.Fuel = 1_000_000
	}
	if o.MemoryPages == 0 {
		o.MemoryPages = 256
	}
	if o.Timeout == 0 {
		o.Timeout = time.Second
	}
	if o.HostCalls == 0 {
		o.HostCalls = 128
	}
	if o.QueryCalls == 0 {
		o.QueryCalls = 8
	}
	if o.MaxJSONBytes == 0 {
		o.MaxJSONBytes = 1 << 20
	}
	if o.MemoryPages > 65536 || o.Timeout < 0 || o.MaxJSONBytes > core.MaxDocumentBytes || o.Fuel > math.MaxInt64 {
		return core.Newf(core.KindValidation, "invalid WASM limits")
	}
	config := wazero.NewRuntimeConfig().
		WithCoreFeatures(api.CoreFeaturesV2 &^ api.CoreFeatureSIMD).
		WithMemoryLimitPages(o.MemoryPages).WithCloseOnContextDone(true)
	runtime := wazero.NewRuntimeWithConfig(ctx, config)
	host := runtime.NewHostModuleBuilder("mkdocument")
	host.NewFunctionBuilder().WithFunc(wasmNow).Export("now_ms")
	host.NewFunctionBuilder().WithFunc(wasmLog).Export("log")
	host.NewFunctionBuilder().WithFunc(wasmGet).Export("get_field")
	host.NewFunctionBuilder().WithFunc(wasmSet).Export("set_field")
	host.NewFunctionBuilder().WithFunc(wasmQuery).Export("query_read")
	if _, err := host.Instantiate(ctx); err != nil {
		_ = runtime.Close(ctx)
		return err
	}
	r.options = o
	r.runtime = runtime
	r.modules = make(map[uint32]wazero.CompiledModule)
	r.cache = make(map[[32]byte]uint32)
	r.versions = make(map[string]uint32)
	r.triggers = make(map[string][]WasmVersion)
	r.order = make(map[string]chan struct{})
	return nil
}

func (r *WasmRuntime) LoadModule(wasm []byte) (uint32, error) {
	if len(wasm) == 0 || len(wasm) > maxWasmModuleBytes {
		return 0, core.Newf(core.KindValidation, "invalid WASM module size")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	ctx := context.Background()
	if err := r.init(ctx); err != nil {
		return 0, err
	}
	if r.closed {
		return 0, core.Newf(core.KindValidation, "WASM runtime closed")
	}
	hash := sha256.Sum256(wasm)
	if existing := r.cache[hash]; existing != 0 {
		return existing, nil
	}
	if len(r.modules) >= 256 {
		return 0, core.Newf(core.KindOverloaded, "WASM module cache full")
	}
	metered, err := instrumentWasm(wasm)
	if err != nil {
		return 0, err
	}
	// Validate the original before inserting globals so a guest cannot refer to
	// an out-of-range global index that becomes valid after instrumentation.
	original, err := r.runtime.CompileModule(ctx, wasm)
	if err != nil {
		return 0, core.Wrap(core.KindValidation, err, "invalid WASM module or memory limit exceeded")
	}
	_ = original.Close(ctx)
	compiled, err := r.runtime.CompileModule(ctx, metered)
	if err != nil {
		return 0, core.Wrap(core.KindValidation, err, "invalid metered WASM module")
	}
	handle := uint32(len(r.modules)) + 1
	r.modules[handle] = compiled
	r.cache[hash] = handle
	return handle, nil
}

// Reload atomically publishes a module. Previously pinned handles stay valid.
func (r *WasmRuntime) Reload(name string, wasm []byte) (WasmVersion, error) {
	if name == "" {
		return WasmVersion{}, core.Newf(core.KindValidation, "empty WASM module name")
	}
	handle, err := r.LoadModule(wasm)
	if err != nil {
		return WasmVersion{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return WasmVersion{}, core.Newf(core.KindValidation, "WASM runtime closed")
	}
	r.versions[name] = handle
	return WasmVersion{name, handle}, nil
}

func (r *WasmRuntime) Pin(name string) (WasmVersion, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	handle := r.versions[name]
	return WasmVersion{name, handle}, handle != 0 && !r.closed
}

// WasmModuleRegistry supplies stored module bytes for an explicit reload.
type WasmModuleRegistry interface {
	LoadWasm(context.Context, string) ([]byte, error)
}

func (r *WasmRuntime) ReloadFrom(ctx context.Context, registry WasmModuleRegistry, name string) (WasmVersion, error) {
	b, err := registry.LoadWasm(ctx, name)
	if err != nil {
		return WasmVersion{}, err
	}
	return r.Reload(name, b)
}

func (r *WasmRuntime) Call(handle uint32, export string, argsJSON []byte) ([]byte, error) {
	return r.CallContext(context.Background(), handle, export, argsJSON)
}

// CallContext uses alloc(len) -> ptr and export(ptr,len) -> i64, with the
// result pointer in the high 32 bits and byte length in the low 32 bits.
func (r *WasmRuntime) CallContext(ctx context.Context, handle uint32, export string, argsJSON []byte) ([]byte, error) {
	switch export {
	case "validate", "on_insert", "on_update", "on_delete", "udf", "merge_resolver":
	default:
		return nil, core.Newf(core.KindValidation, "unsupported WASM entry point %q", export)
	}
	r.mu.RLock()
	compiled, runtime, o := r.modules[handle], r.runtime, r.options
	closed := r.closed
	r.mu.RUnlock()
	if compiled == nil || closed {
		return nil, core.Newf(core.KindNotFound, "WASM module version unavailable")
	}
	if uint64(len(argsJSON)) > uint64(o.MaxJSONBytes) || !json.Valid(argsJSON) {
		return nil, core.Newf(core.KindValidation, "invalid WASM input JSON or size")
	}
	ctx, cancel := context.WithTimeout(ctx, o.Timeout)
	defer cancel()
	state := &wasmInvocation{runtime: r, host: o.HostCalls, queries: o.QueryCalls}
	if o.NowMS != nil {
		state.now = o.NowMS()
	}
	if doc, err := decodeWasmDocument(argsJSON); err == nil {
		state.doc = doc
		state.hasDoc = true
	}
	ctx = context.WithValue(ctx, wasmInvocationKey{}, state)
	module, err := runtime.InstantiateModule(ctx, compiled, wazero.NewModuleConfig().WithName("").WithStartFunctions())
	if err != nil {
		return nil, wasmCallError(ctx, state, nil, err)
	}
	defer module.Close(context.Background())
	fuel, ok := module.ExportedGlobal(wasmFuelGlobal).(api.MutableGlobal)
	if !ok {
		return nil, core.Newf(core.KindInternal, "WASM fuel meter missing")
	}
	fuel.Set(o.Fuel)
	if fn := module.ExportedFunction(wasmStartExport); fn != nil {
		if _, err = fn.Call(ctx); err != nil || state.err != nil {
			return nil, wasmCallError(ctx, state, module, err)
		}
	}
	alloc, invoke := module.ExportedFunction("alloc"), module.ExportedFunction(export)
	if !wasmSignature(alloc, []api.ValueType{api.ValueTypeI32}, api.ValueTypeI32) ||
		!wasmSignature(invoke, []api.ValueType{api.ValueTypeI32, api.ValueTypeI32}, api.ValueTypeI64) || module.Memory() == nil {
		return nil, core.Newf(core.KindValidation, "WASM module does not implement the JSON ABI")
	}
	ptr, err := alloc.Call(ctx, uint64(len(argsJSON)))
	if err != nil || state.err != nil {
		return nil, wasmCallError(ctx, state, module, err)
	}
	if !module.Memory().Write(uint32(ptr[0]), argsJSON) {
		return nil, core.Newf(core.KindValidation, "WASM input exceeds linear memory")
	}
	result, err := invoke.Call(ctx, ptr[0], uint64(len(argsJSON)))
	if err != nil || state.err != nil {
		return nil, wasmCallError(ctx, state, module, err)
	}
	resultSize := uint32(result[0])
	if resultSize > o.MaxJSONBytes {
		return nil, core.Newf(core.KindValidation, "WASM output too large")
	}
	data, ok := module.Memory().Read(uint32(result[0]>>32), resultSize)
	if !ok || !json.Valid(data) {
		return nil, core.Newf(core.KindValidation, "invalid WASM output JSON")
	}
	if state.changed && bytes.Equal(bytes.TrimSpace(data), []byte("null")) && export != "validate" {
		result, err := codec.ToRelaxedJSON(state.doc)
		if err != nil {
			return nil, err
		}
		if uint64(len(result)) > uint64(o.MaxJSONBytes) {
			return nil, core.Newf(core.KindOverloaded, "WASM output document too large")
		}
		return []byte(result), nil
	}
	return bytes.Clone(data), nil
}

func wasmSignature(fn api.Function, params []api.ValueType, result api.ValueType) bool {
	if fn == nil {
		return false
	}
	d := fn.Definition()
	if len(d.ParamTypes()) != len(params) || len(d.ResultTypes()) != 1 || d.ResultTypes()[0] != result {
		return false
	}
	for i, p := range params {
		if d.ParamTypes()[i] != p {
			return false
		}
	}
	return true
}
func wasmCallError(ctx context.Context, s *wasmInvocation, mod api.Module, err error) error {
	if s.err != nil {
		return s.err
	}
	if ctx.Err() != nil {
		return core.Wrap(core.KindTimeout, ctx.Err(), "WASM call timed out or was canceled")
	}
	if mod != nil {
		if g := mod.ExportedGlobal(wasmMemoryGlobal); g != nil && uint32(g.Get()) == math.MaxUint32 {
			return core.Newf(core.KindOverloaded, "WASM memory limit exceeded")
		}
		if g := mod.ExportedGlobal(wasmFuelGlobal); g != nil && g.Get() == 0 {
			return core.Newf(core.KindOverloaded, "WASM fuel exhausted")
		}
	}
	return core.Wrap(core.KindValidation, err, "WASM execution failed")
}

func wasmState(ctx context.Context) *wasmInvocation {
	s, _ := ctx.Value(wasmInvocationKey{}).(*wasmInvocation)
	if s == nil || s.err != nil {
		return nil
	}
	if s.host == 0 {
		s.err = core.Newf(core.KindOverloaded, "WASM host call budget exhausted")
		return nil
	}
	s.host--
	return s
}

func (s *wasmInvocation) input(m api.Module, ptr, n uint32) []byte {
	if m.Memory() != nil && n <= s.runtime.options.MaxJSONBytes {
		if b, ok := m.Memory().Read(ptr, n); ok {
			return b
		}
	}
	s.err = core.Newf(core.KindValidation, "WASM host input exceeds memory or size limit")
	return nil
}

func (s *wasmInvocation) output(m api.Module, ptr, capacity uint32, b []byte) uint32 {
	if uint64(len(b)) > uint64(s.runtime.options.MaxJSONBytes) {
		s.err = core.Newf(core.KindOverloaded, "WASM host response too large")
		return 0
	}
	if uint32(len(b)) > capacity {
		return uint32(len(b))
	}
	if m.Memory() == nil || !m.Memory().Write(ptr, b) {
		s.err = core.Newf(core.KindValidation, "invalid WASM host output buffer")
		return 0
	}
	return uint32(len(b))
}

func wasmNow(ctx context.Context) uint64 {
	if s := wasmState(ctx); s != nil {
		return uint64(s.now)
	}
	return 0
}
func wasmLog(ctx context.Context, m api.Module, level, ptr, n uint32) {
	s := wasmState(ctx)
	if s == nil {
		return
	}
	b := s.input(m, ptr, n)
	if f := s.runtime.options.Log; f != nil && s.err == nil {
		f(ctx, level, string(b))
	}
}
func wasmGet(ctx context.Context, m api.Module, path, n, output, capacity uint32) uint32 {
	s := wasmState(ctx)
	if s == nil {
		return 0
	}
	name := s.input(m, path, n)
	if s.err != nil {
		return 0
	}
	parsed, err := codec.ParsePath(string(name))
	if err != nil || parsed.Wildcard {
		s.err = core.Newf(core.KindValidation, "invalid WASM field path")
		return 0
	}
	if !s.hasDoc {
		return 0
	}
	value, exists := codec.GetPath(s.doc, parsed)
	if !exists {
		return 0
	}
	data, err := encodeWasmValue(value)
	if err != nil {
		s.err = err
		return 0
	}
	return s.output(m, output, capacity, data)
}
func wasmSet(ctx context.Context, m api.Module, path, n, value, size uint32) uint32 {
	s := wasmState(ctx)
	if s == nil {
		return 0
	}
	name, b := s.input(m, path, n), s.input(m, value, size)
	if s.err != nil {
		return 0
	}
	parsed, err := codec.ParsePath(string(name))
	if err != nil || parsed.Wildcard || !s.hasDoc {
		s.err = core.Newf(core.KindValidation, "invalid WASM field mutation")
		return 0
	}
	for _, segment := range parsed.Segments[1:] {
		if segment.IsIndex {
			index, err := strconv.Atoi(segment.Raw)
			if err != nil || index >= min(4096, int(s.runtime.options.MaxJSONBytes)/16) {
				s.err = core.Newf(core.KindOverloaded, "WASM field mutation exceeds array budget")
				return 0
			}
		}
	}
	doc, err := decodeWasmDocument(append(append([]byte(`{"value":`), b...), '}'))
	if err == nil && len(doc) == 1 {
		err = codec.SetPath(&s.doc, parsed, doc[0].Value)
		if size := codec.EncodedSize(s.doc); err == nil && (size == 0 || uint64(size) > uint64(s.runtime.options.MaxJSONBytes)) {
			err = core.Newf(core.KindOverloaded, "WASM document mutation exceeds size budget")
		}
	} else if err == nil {
		err = core.Newf(core.KindValidation, "invalid WASM field JSON")
	}
	if err != nil {
		s.err = err
		return 0
	}
	s.changed = true
	return 1
}
func wasmQuery(ctx context.Context, m api.Module, collection, n, filter, size, out, capacity uint32) uint32 {
	s := wasmState(ctx)
	if s == nil {
		return 0
	}
	if s.queries == 0 {
		s.err = core.Newf(core.KindOverloaded, "WASM query budget exhausted")
		return 0
	}
	s.queries--
	if s.runtime.options.Reader == nil {
		s.err = core.Newf(core.KindUnsupported, "WASM query_read is disabled")
		return 0
	}
	name, b := s.input(m, collection, n), s.input(m, filter, size)
	if s.err != nil {
		return 0
	}
	if len(name) == 0 || len(name) > core.MaxCollectionNameBytes || !json.Valid(b) {
		s.err = core.Newf(core.KindValidation, "invalid WASM query_read arguments")
		return 0
	}
	result, err := s.runtime.options.Reader.QueryRead(ctx, string(name), append(json.RawMessage(nil), b...))
	if err != nil {
		s.err = err
		return 0
	}
	if !json.Valid(result) {
		s.err = core.Newf(core.KindValidation, "invalid WASM query_read response")
		return 0
	}
	return s.output(m, out, capacity, result)
}

// SetTriggers fixes the pinned versions and execution order for a collection.
func (r *WasmRuntime) SetTriggers(collection string, versions []WasmVersion) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || collection == "" || r.runtime == nil {
		return core.Newf(core.KindValidation, "invalid WASM trigger registry")
	}
	for _, v := range versions {
		if r.modules[v.Handle] == nil {
			return core.Newf(core.KindNotFound, "WASM trigger version unavailable")
		}
	}
	r.triggers[collection] = append([]WasmVersion(nil), versions...)
	if r.order[collection] == nil {
		r.order[collection] = make(chan struct{}, 1)
	}
	return nil
}

func (r *WasmRuntime) RunTriggers(ctx context.Context, collection, event string, doc []byte) ([]byte, error) {
	switch event {
	case "on_insert", "on_update", "on_delete":
	default:
		return nil, core.Newf(core.KindValidation, "invalid WASM trigger event")
	}
	r.mu.RLock()
	order := r.order[collection]
	r.mu.RUnlock()
	if order == nil {
		return append([]byte(nil), doc...), nil
	}
	select {
	case order <- struct{}{}:
		defer func() { <-order }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	r.mu.RLock()
	versions := r.triggers[collection]
	r.mu.RUnlock()
	result := append([]byte(nil), doc...)
	for _, version := range versions {
		next, err := r.CallContext(ctx, version.Handle, event, result)
		if err != nil {
			return nil, err
		}
		result = next
	}
	return result, nil
}

func (r *WasmRuntime) Close(ctx context.Context) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	runtime := r.runtime
	r.mu.Unlock()
	if runtime != nil {
		return runtime.Close(ctx)
	}
	return nil
}

// instrumentWasm adds a private, exported fuel counter and a memory.grow trap.
// It preserves original function/global indices. SIMD and experimental
// extensions are excluded by the runtime and rejected during instrumentation.
func instrumentWasm(wasm []byte) ([]byte, error) {
	if len(wasm) < 8 || string(wasm[:8]) != "\x00asm\x01\x00\x00\x00" {
		return nil, invalidWasm("invalid module header")
	}
	output := append([]byte(nil), wasm[:8]...)
	var globals uint32
	var globalSeen, exportSeen bool
	var start *uint32
	// The start section follows exports. Collect it before rewriting exports.
	for rest := wasm[8:]; len(rest) > 0; {
		id, section, next, err := wasmSection(rest)
		if err != nil {
			return nil, err
		}
		rest = next
		if id == 8 {
			index, tail, ok := wasmULEB(section)
			if !ok || len(tail) != 0 || start != nil {
				return nil, invalidWasm("invalid start function")
			}
			start = &index
		}
	}
	appendGlobals := func(section []byte) error {
		payload := section
		if section != nil {
			var ok bool
			globals, payload, ok = wasmULEB(section)
			if !ok || globals > math.MaxUint32-2 {
				return invalidWasm("invalid globals")
			}
		}
		data := binary.AppendUvarint(nil, uint64(globals+2))
		data = append(data, payload...)
		// mutable i64 fuel and mutable i32 memory.grow result, initially zero.
		data = append(data, 0x7e, 1, 0x42, 0, 0x0b, 0x7f, 1, 0x41, 0, 0x0b)
		output = appendWasmSection(output, 6, data)
		globalSeen = true
		return nil
	}
	appendExports := func(section []byte) error {
		var count uint32
		payload := section
		if section != nil {
			var ok bool
			count, payload, ok = wasmULEB(section)
			if !ok || count > math.MaxUint32-3 {
				return invalidWasm("invalid exports")
			}
		}
		added := uint32(2)
		if start != nil {
			added++
		}
		data := binary.AppendUvarint(nil, uint64(count+added))
		data = append(data, payload...)
		data = appendWasmExport(data, wasmFuelGlobal, 3, globals)
		data = appendWasmExport(data, wasmMemoryGlobal, 3, globals+1)
		if start != nil {
			data = appendWasmExport(data, wasmStartExport, 0, *start)
		}
		output = appendWasmSection(output, 7, data)
		exportSeen = true
		return nil
	}
	for rest := wasm[8:]; len(rest) > 0; {
		id, section, next, err := wasmSection(rest)
		if err != nil {
			return nil, err
		}
		rest = next
		if id > 6 && !globalSeen {
			if err = appendGlobals(nil); err != nil {
				return nil, err
			}
		}
		if id > 7 && !exportSeen {
			if err = appendExports(nil); err != nil {
				return nil, err
			}
		}
		switch id {
		case 2:
			if err = wasmImports(section); err != nil {
				return nil, err
			}
			output = appendWasmSection(output, id, section)
		case 6:
			if err = appendGlobals(section); err != nil {
				return nil, err
			}
		case 7:
			if err = appendExports(section); err != nil {
				return nil, err
			}
		case 8: // Explicitly invoked once per instance after setting its fuel.
		case 10:
			data, err := wasmInstrumentCode(section, globals)
			if err != nil {
				return nil, err
			}
			output = appendWasmSection(output, id, data)
		default:
			output = appendWasmSection(output, id, section)
		}
	}
	if !globalSeen {
		if err := appendGlobals(nil); err != nil {
			return nil, err
		}
	}
	if !exportSeen {
		if err := appendExports(nil); err != nil {
			return nil, err
		}
	}
	return output, nil
}

func invalidWasm(s string) error { return core.Newf(core.KindValidation, "%s", s) }
func wasmULEB(b []byte) (uint32, []byte, bool) {
	value, n := binary.Uvarint(b)
	if n <= 0 || n > 5 || value > math.MaxUint32 {
		return 0, nil, false
	}
	return uint32(value), b[n:], true
}
func wasmSection(b []byte) (byte, []byte, []byte, error) {
	id := b[0]
	n, tail, ok := wasmULEB(b[1:])
	if !ok || uint64(n) > uint64(len(tail)) {
		return 0, nil, nil, invalidWasm("invalid WASM section length")
	}
	return id, tail[:n], tail[n:], nil
}
func appendWasmSection(out []byte, id byte, b []byte) []byte {
	out = append(out, id)
	out = binary.AppendUvarint(out, uint64(len(b)))
	return append(out, b...)
}
func appendWasmExport(b []byte, name string, kind byte, index uint32) []byte {
	b = binary.AppendUvarint(b, uint64(len(name)))
	b = append(b, name...)
	b = append(b, kind)
	return binary.AppendUvarint(b, uint64(index))
}
func wasmName(b []byte) (string, []byte, bool) {
	n, tail, ok := wasmULEB(b)
	if !ok || uint64(n) > uint64(len(tail)) {
		return "", nil, false
	}
	return string(tail[:n]), tail[n:], true
}
func wasmImports(b []byte) error {
	n, tail, ok := wasmULEB(b)
	if !ok {
		return invalidWasm("invalid WASM imports")
	}
	for range n {
		mod, next, ok := wasmName(tail)
		if !ok {
			return invalidWasm("invalid WASM import module")
		}
		name, next, ok := wasmName(next)
		if !ok || mod != "mkdocument" || len(next) == 0 || next[0] != 0 {
			return invalidWasm("only mkdocument function imports are allowed")
		}
		switch name {
		case "get_field", "set_field", "log", "now_ms", "query_read":
		default:
			return invalidWasm("unsupported WASM host function")
		}
		_, tail, ok = wasmULEB(next[1:])
		if !ok {
			return invalidWasm("invalid WASM import type")
		}
	}
	if len(tail) != 0 {
		return invalidWasm("invalid WASM import length")
	}
	return nil
}

func wasmInstrumentCode(section []byte, global uint32) ([]byte, error) {
	functions, tail, ok := wasmULEB(section)
	if !ok {
		return nil, invalidWasm("invalid WASM code section")
	}
	out := binary.AppendUvarint(nil, uint64(functions))
	get := binary.AppendUvarint([]byte{0x23}, uint64(global))
	set := binary.AppendUvarint([]byte{0x24}, uint64(global))
	charge := append(append([]byte(nil), get...), 0x50, 0x04, 0x40, 0x00, 0x0b)
	charge = append(charge, get...)
	charge = append(charge, 0x42, 1, 0x7d)
	charge = append(charge, set...)
	checkGrow := binary.AppendUvarint([]byte{0x24}, uint64(global+1))
	checkGrow = binary.AppendUvarint(append(checkGrow, 0x23), uint64(global+1))
	checkGrow = append(checkGrow, 0x41, 0x7f, 0x46, 0x04, 0x40, 0x00, 0x0b)
	checkGrow = binary.AppendUvarint(append(checkGrow, 0x23), uint64(global+1))
	for range functions {
		size, next, ok := wasmULEB(tail)
		if !ok || size == 0 || uint64(size) > uint64(len(next)) {
			return nil, invalidWasm("invalid WASM function length")
		}
		body := next[:size]
		tail = next[size:]
		locals, code, ok := wasmULEB(body)
		if !ok {
			return nil, invalidWasm("invalid WASM locals")
		}
		for range locals {
			_, next, ok := wasmULEB(code)
			if !ok || len(next) == 0 {
				return nil, invalidWasm("invalid WASM local type")
			}
			code = next[1:]
		}
		rewritten := append([]byte(nil), body[:len(body)-len(code)]...)
		for len(code) > 0 {
			n, err := wasmInstructionSize(code)
			if err != nil {
				return nil, err
			}
			if code[0] != 0x05 && code[0] != 0x0b {
				rewritten = append(rewritten, charge...)
			}
			rewritten = append(rewritten, code[:n]...)
			if code[0] == 0x40 {
				rewritten = append(rewritten, checkGrow...)
			}
			code = code[n:]
		}
		out = binary.AppendUvarint(out, uint64(len(rewritten)))
		out = append(out, rewritten...)
	}
	if len(tail) != 0 {
		return nil, invalidWasm("trailing WASM code bytes")
	}
	return out, nil
}

func wasmInstructionSize(code []byte) (int, error) {
	op := code[0]
	args := code[1:]
	leb, nBytes := 0, 0
	switch {
	case op == 0x02 || op == 0x03 || op == 0x04:
		leb = 1 // block type (signed)
	case op == 0x0c || op == 0x0d || op == 0x10 || (op >= 0x20 && op <= 0x26) || op == 0x3f || op == 0x40 || op == 0x41 || op == 0x42 || op == 0xd2:
		leb = 1
	case op == 0x11 || (op >= 0x28 && op <= 0x3e):
		leb = 2
	case op == 0x0e:
		count, tail, ok := wasmULEB(args)
		if !ok || uint64(count)+1 > uint64(len(tail)) {
			return 0, invalidWasm("invalid WASM branch table")
		}
		args = tail
		leb = int(count) + 1
	case op == 0x1c:
		count, tail, ok := wasmULEB(args)
		if !ok || uint64(count) > uint64(len(tail)) {
			return 0, invalidWasm("invalid typed WASM select")
		}
		args = tail
		nBytes = int(count)
	case op == 0x43:
		nBytes = 4
	case op == 0x44:
		nBytes = 8
	case op == 0xd0:
		leb = 1
	case op == 0xfc:
		sub, tail, ok := wasmULEB(args)
		if !ok {
			return 0, invalidWasm("invalid WASM prefixed instruction")
		}
		args = tail
		switch sub {
		case 0, 1, 2, 3, 4, 5, 6, 7:
		case 8, 10, 12, 14:
			leb = 2
		case 9, 11, 13, 15, 16, 17:
			leb = 1
		default:
			return 0, invalidWasm("unsupported WASM prefixed instruction")
		}
	case op == 0x00 || op == 0x01 || op == 0x05 || op == 0x0b || op == 0x0f || op == 0x1a || op == 0x1b || (op >= 0x45 && op <= 0xc4) || op == 0xd1:
	default:
		return 0, invalidWasm(fmt.Sprintf("unsupported WASM opcode %#x", op))
	}
	for range leb {
		i := 0
		for i < len(args) && i < 10 && args[i]&0x80 != 0 {
			i++
		}
		if i >= len(args) || i >= 10 {
			return 0, invalidWasm("invalid WASM instruction immediate")
		}
		args = args[i+1:]
	}
	if len(args) < nBytes {
		return 0, invalidWasm("truncated WASM instruction immediate")
	}
	return len(code) - len(args) + nBytes, nil
}

func decodeWasmDocument(b []byte) (core.Document, error) { return codec.FromJSON(string(b)) }

func encodeWasmValue(v core.Value) ([]byte, error) {
	const prefix = `{"value":`
	doc, err := codec.ToRelaxedJSON(core.Document{{Key: "value", Value: v}})
	if err != nil {
		return nil, err
	}
	return []byte(doc[len(prefix) : len(doc)-1]), nil
}

// Validate calls a pinned validator. A JSON null result accepts the document.
func (r *WasmRuntime) Validate(ctx context.Context, version WasmVersion, document json.RawMessage) error {
	b, err := r.CallContext(ctx, version.Handle, "validate", document)
	if err != nil {
		return err
	}
	if !bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		return core.Newf(core.KindValidation, "WASM validator rejected the document")
	}
	return nil
}

// UDF invokes a pinned module with the aggregation function's JSON arguments.
func (r *WasmRuntime) UDF(ctx context.Context, version WasmVersion, args json.RawMessage) (json.RawMessage, error) {
	return r.CallContext(ctx, version.Handle, "udf", args)
}

// ResolveConflict supplies both versions and merge metadata in a JSON object.
func (r *WasmRuntime) ResolveConflict(ctx context.Context, version WasmVersion, local, remote, meta json.RawMessage) (json.RawMessage, error) {
	input, err := json.Marshal(struct {
		Local  json.RawMessage `json:"local"`
		Remote json.RawMessage `json:"remote"`
		Meta   json.RawMessage `json:"meta"`
	}{local, remote, meta})
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "invalid WASM conflict input")
	}
	return r.CallContext(ctx, version.Handle, "merge_resolver", input)
}
