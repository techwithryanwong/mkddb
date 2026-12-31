package edge

// WASM runtime for triggers, validators, UDFs, and custom conflict resolvers.
//
// Runtime: github.com/tetratelabs/wazero (pure Go, no cgo; works in tiny builds).
// Sandbox rules:
//   - no filesystem/network; host functions expose limited doc access:
//     get_field(path), set_field(path, json), log(level, msg), now_ms(),
//     optional query_read(collection, filter) with a budget
//   - fuel limit + memory limit per invocation; timeouts; deterministic execution
//     (no wall-clock unless granted; use injected now_ms)
//   - ABI: JSON-in/JSON-out exported functions:
//     validate(doc_json) -> err_json | null
//     on_insert(before, after) -> new_doc / on_update / on_delete
//     udf(args_json) -> result_json (callable from aggregation $function)
//     merge_resolver(local, remote, meta) -> resolved_doc
//   - hot reload from a module registry collection; version pinning; compiled module
//     cache; per-collection triggers with ordering guarantees
//
// TODO(M11): implement with wazero; SDKs/templates for Go/TinyGo/TS (compile to wasm).

// WasmRuntime loads and invokes WASM modules.
type WasmRuntime struct{}

// LoadModule loads a module (wasm bytes) with limits and returns a handle.
func (r *WasmRuntime) LoadModule(wasm []byte) (uint32, error) { panic("TODO(M11): load WASM module") }

// Call invokes an exported function with JSON args, bounded by fuel.
func (r *WasmRuntime) Call(handle uint32, export string, argsJSON []byte) ([]byte, error) {
	panic("TODO(M11): call WASM export")
}
