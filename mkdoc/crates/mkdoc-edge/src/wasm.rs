//! WASM runtime for triggers, validators, UDFs, and custom conflict resolvers.
//!
//! Runtime: wasmtime (default) / wasmi (edge-size build), feature-gated `wasm`.
//! Sandbox rules:
//! - no filesystem/network; host functions expose limited doc access:
//!   `get_field(path)`, `set_field(path, json)`, `log(level, msg)`, `now_ms()`,
//!   optional `query_read(collection, filter)` with a budget
//! - fuel limit + memory limit per invocation; timeouts; deterministic execution
//!   (no wall-clock unless granted; use injected `now_ms`)
//! - ABI: WIT/component or simple JSON-in/JSON-out exported functions:
//!   `validate(doc_json) -> err_json | null`
//!   `on_insert(before, after) -> new_doc` / `on_update` / `on_delete`
//!   `udf(args_json) -> result_json` (callable from aggregation `$function`)
//!   `merge_resolver(local, remote, meta) -> resolved_doc`
//! - hot reload from a module registry collection; version pinning; compiled module
//!   cache; per-collection triggers with ordering guarantees
//!
//! TODO(M11): implement with wasmtime; SDKs for Rust/TS/Go (compile to wasm).

use mkdoc_core::Result;

pub struct WasmRuntime;

impl WasmRuntime {
    /// TODO(M11): load a module (wasm bytes) with limits; returns a handle.
    pub fn load_module(_wasm: &[u8]) -> Result<u32> {
        todo!("M11: load WASM module")
    }

    /// TODO(M11): invoke an exported function with JSON args, bounded by fuel.
    pub fn call(_handle: u32, _export: &str, _args_json: &[u8]) -> Result<Vec<u8>> {
        todo!("M11: call WASM export")
    }
}
