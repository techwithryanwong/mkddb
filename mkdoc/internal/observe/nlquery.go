package observe

// NlQueryService translates natural language to validated MQL/SQL.
//
// Pipeline:
//  1. Build schema context: collection names, field paths/types, sample values,
//     index list (privacy: sampled, cached, never raw secrets).
//  2. Call the configured LLM provider (API key from config/secret store) with a
//     strict prompt + schema; require structured output (MQL filter / aggregation
//     pipeline / SQL).
//  3. Validate output: parse, check fields exist, run EXPLAIN (cost guard).
//  4. Require user confirmation (or auto-run read-only queries with cost caps).
//  5. Audit the prompt/response/query; cache by (normalized NL, schema epoch).
//  6. Must never execute arbitrary JS `$where` or write operations without approval.
//  7. Privacy: AI features are OFF by default and require explicit opt-in with a
//     configured provider; sample values are redacted/sampled, secrets never
//     sent, field-level-encrypted fields are excluded from schema context, and
//     the data-residency/provider policy is recorded in config + audit log.
//
// TODO(M12): implement a provider interface + HTTP adapter (OpenAI-compatible
// endpoint, local models via Ollama), schema sampler, prompt templates, safety
// validation, tests with a mocked provider. Feature-gated in server config.
type NlQueryService struct{}

// Translate translates natural language to a validated query + explanation.
func (s *NlQueryService) Translate(nl, namespace string) (string, error) {
	panic("TODO(M12): NL -> MQL translation")
}
