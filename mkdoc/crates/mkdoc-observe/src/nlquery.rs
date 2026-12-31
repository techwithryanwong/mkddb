//! Natural-language query interface (AI-native feature).
//!
//! Pipeline:
//! 1. Build schema context: collection names, field paths/types, sample values,
//!    index list (privacy: sampled, cached, never raw secrets).
//! 2. Call configured LLM provider (API key from config/secret store) with a
//!    strict prompt + schema; require structured output (MQL filter / aggregation
//!    pipeline / SQL).
//! 3. Validate output: parse, check fields exist, run EXPLAIN (cost guard).
//! 4. Require user confirmation (or auto-run for read-only with cost caps).
//! 5. Audit the prompt/response/query; cache by (normalized NL, schema epoch).
//! Must never execute arbitrary JS `$where` or write operations without approval.
//!
//! TODO(M12): implement provider trait + HTTP adapters (OpenAI-compatible endpoint,
//! local models), schema sampler, prompt templates, safety validation, tests with
//! mocked provider. No hard dependency: feature-gated in server config.

use mkdoc_core::Result;

pub struct NlQueryService;

impl NlQueryService {
    /// TODO(M12): translate natural language to a validated query + explanation.
    pub fn translate(_nl: &str, _namespace: &str) -> Result<String> {
        todo!("M12: NL -> MQL translation")
    }
}
