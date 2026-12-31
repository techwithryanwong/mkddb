package observe

// QueryBaseline stores baseline metrics for one query shape.
type QueryBaseline struct {
	ShapeHash uint64
	PlanHash  uint64
	P50MS     float64
	P99MS     float64
}

// Query regression detection: watch query shapes over time; alert when the plan
// shape changes unexpectedly (plan hash change after stats/DDL) or latency
// regresses (p50/p99 vs a baseline window).
//
// TODO(M12): store per-shape baselines keyed by namespace + shape; detect abrupt
// shifts; emit events to the audit log/metrics/alerts (webhook); integration with
// admin UI dashboards.
