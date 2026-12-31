//! Field paths (e.g. `_id`, `a.b`, `items.0.sku`, `arr.$`, `$**` wildcards).
//!
//! TODO(M2): full parser handling numeric indices, escaped dots (`a\.b`),
//! array-positional `$` / `$[]` update operators later; cached/interned `Path`
//! handles so the query planner/executor can reuse parsed paths (no per-row parse).

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    /// Field name or numeric array index (raw text when `is_index` is false).
    pub raw: String,
    pub is_index: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Path {
    pub segments: Vec<Segment>,
    /// True when the path ends with a wildcard (`$**`).
    pub wildcard: bool,
}

impl Path {
    /// TODO(M2): parse; report errors on empty segments.
    pub fn parse(_s: &str) -> mkdoc_core::Result<Path> {
        todo!("M2: Path::parse")
    }

    /// `a.b.c` style rendering.
    pub fn to_dotted(&self) -> String {
        self.segments
            .iter()
            .map(|s| s.raw.as_str())
            .collect::<Vec<_>>()
            .join(".")
    }
}
