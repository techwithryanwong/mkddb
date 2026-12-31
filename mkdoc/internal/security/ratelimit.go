package security

// Rate limiting, IP allowlists, query cost limits, per-tenant resource governance.
//
// TODO(M12):
//   - token-bucket rate limits per connection/IP/user/tenant (ops/s, bytes in/out)
//   - query cost model: estimated work (docs scanned, index probes, memory) +
//     admission control; reject/queue with KindOverloaded/KindTimeout; per-tenant
//     budgets (concurrent queries, memory bytes, I/O bandwidth)
//   - IP allowlist per listener/user; connection caps
//   - noisy-neighbor isolation: weighted fair queuing across tenants
//   - metrics: rejected ops, queue latency, per-tenant usage

// RateLimit configures a token bucket.
type RateLimit struct {
	OpsPerSec uint32
	Burst     uint32
}

// TenantBudget configures per-tenant resource budgets.
type TenantBudget struct {
	MaxConcurrentQueries uint32
	MaxMemoryBytes       uint64
	MaxScanDocs          uint64
}

// Governor admits or rejects queries against budgets.
type Governor struct{}

// Admit admits a query or returns KindOverloaded/KindTimeout.
func (g *Governor) Admit(tenant string, cost uint64) error { panic("TODO(M12): admission control") }
