package workloads

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func seedLogging(ctx context.Context, mc *MongoConn, w *Workload, deployment string, rng *rand.Rand, state *SeedState) error {
	for _, c := range w.Collections {
		opts := map[string]any{}
		if c.Options != nil {
			for k, v := range c.Options {
				var val any
				jsonUnmarshal(v, &val)
				opts[k] = val
			}
		}
		// Create time-series spec collections as normal collections on both
		// engines: MongoDB forbids text indexes on time-series collections
		// (fulltext_error_search), while mkdocument does not accept the
		// timeseries create option. Normal collections preserve index parity.
		delete(opts, "timeField")
		delete(opts, "metaField")
		delete(opts, "granularity")
		delete(opts, "bucketMaxSpanSeconds")
		delete(opts, "expireAfterSeconds")
		if err := mc.CreateCollection(ctx, c.Name, opts); err != nil {
			mc.CreateCollection(ctx, c.Name, map[string]any{})
		}
	}
	services := []string{"checkout", "auth", "search", "payments", "inventory", "notifications", "gateway", "billing", "shipping", "analytics"}
	state.Services = services
	// hosts per service
	hosts := []string{}
	hostByService := map[string][]string{}
	for _, s := range services {
		for h := 0; h < 3; h++ {
			hid := fmt.Sprintf("host-%s-%d", s, h)
			hosts = append(hosts, hid)
			hostByService[s] = append(hostByService[s], hid)
		}
	}
	state.Hosts = hosts
	loggers := []string{"app", "worker", "db", "http"}
	state.Loggers = loggers
	metrics := []string{"cache.hit.ratio", "cpu.util", "disk.io.write", "gc.pause.ms", "http.req.rate", "mem.used", "net.rx.bytes", "net.tx.bytes", "queue.depth"}
	state.Metrics = metrics

	// logs_events
	nEvents := depCount(w, deployment, "logs_events")
	batch := make([]map[string]any, 0, 5000)
	now := state.Now
	levels := []string{"info", "warn", "error"}
	levelWeights := []float64{0.6, 0.15, 0.25}
	for i := 0; i < nEvents; i++ {
		svc := pickZipfStr(rng, services, 1.0)
		lvl := weightedChoice(rng, levels, levelWeights)
		ts := now.Add(-time.Duration(rng.Intn(7*24*3600)) * time.Second)
		msg := "ok"
		errMsg := interface{}(nil)
		if lvl == "error" {
			msgs := []string{"timeout", "connection refused", "panic", "deadline exceeded", "out of memory", "rate limit"}
			msg = msgs[rng.Intn(len(msgs))]
			errMsg = map[string]any{"message": msg, "code": rng.Intn(100)}
		}
		batch = append(batch, map[string]any{
			"_id":       bson.NewObjectID(),
			"ts":        ts,
			"service":   svc,
			"logger":    loggers[rng.Intn(len(loggers))],
			"level":     lvl,
			"message":   msg,
			"host":      hostByService[svc][rng.Intn(len(hostByService[svc]))],
			"traceId":   fmt.Sprintf("trace-%d", rng.Intn(500000)),
			"http":      map[string]any{"path": fmt.Sprintf("/api/%s", svc), "method": "GET", "status": 200},
			"error":     errMsg,
			"durationMs": rng.Intn(5000),
		})
		if len(batch) >= 5000 {
			if err := mc.BulkInsert(ctx, "logs_events", batch, 5000, false); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if err := mc.BulkInsert(ctx, "logs_events", batch, 5000, false); err != nil {
			return err
		}
	}

	// logs_metrics: 10M container - big. Insert in batches.
	nMetrics := depCount(w, deployment, "logs_metrics")
	batch = make([]map[string]any, 0, 5000)
	for i := 0; i < nMetrics; i++ {
		svc := pickZipfStr(rng, services, 1.0)
		host := hostByService[svc][rng.Intn(len(hostByService[svc]))]
		metric := metrics[rng.Intn(len(metrics))]
		ts := now.Add(-time.Duration(rng.Intn(7*24*3600)) * time.Second)
		batch = append(batch, map[string]any{
			"_id":     bson.NewObjectID(),
			"ts":      ts,
			"service": svc,
			"host":    host,
			"metric":  metric,
			"value":   rng.Float64() * 100,
		})
		if len(batch) >= 5000 {
			if err := mc.BulkInsert(ctx, "logs_metrics", batch, 5000, false); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if err := mc.BulkInsert(ctx, "logs_metrics", batch, 5000, false); err != nil {
			return err
		}
	}

	// logs_spans
	nSpans := depCount(w, deployment, "logs_spans")
	batch = make([]map[string]any, 0, 5000)
	for i := 0; i < nSpans; i++ {
		svc := pickZipfStr(rng, services, 1.0)
		ts := now.Add(-time.Duration(rng.Intn(7*24*3600)) * time.Second)
		batch = append(batch, map[string]any{
			"_id":       bson.NewObjectID(),
			"ts":        ts,
			"traceId":   fmt.Sprintf("trace-%d", rng.Intn(500000)),
			"service":   svc,
			"operation": "op",
			"status":    []string{"ok", "error"}[rng.Intn(2)],
			"durationMs": rng.Intn(1000),
			"tags":      map[string]any{"http.path": fmt.Sprintf("/api/%s", svc)},
		})
		if len(batch) >= 5000 {
			if err := mc.BulkInsert(ctx, "logs_spans", batch, 5000, false); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if err := mc.BulkInsert(ctx, "logs_spans", batch, 5000, false); err != nil {
			return err
		}
	}

	// logs_audit
	nAudit := depCount(w, deployment, "logs_audit")
	batch = make([]map[string]any, 0, 5000)
	actors := []string{"user1", "admin", "svc-account"}
	actions := []string{"login", "delete", "update", "create"}
	for i := 0; i < nAudit; i++ {
		batch = append(batch, map[string]any{
			"_id":       bson.NewObjectID(),
			"ts":        now.Add(-time.Duration(rng.Intn(7*24*3600)) * time.Second),
			"actor":     actors[rng.Intn(len(actors))],
			"action":    actions[rng.Intn(len(actions))],
			"service":   services[rng.Intn(len(services))],
			"status":    []string{"success", "failure"}[rng.Intn(2)],
			"target":    fmt.Sprintf("res-%d", rng.Intn(1000)),
		})
		if len(batch) >= 5000 {
			if err := mc.BulkInsert(ctx, "logs_audit", batch, 5000, false); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		if err := mc.BulkInsert(ctx, "logs_audit", batch, 5000, false); err != nil {
			return err
		}
	}

	return CreateIndexes(ctx, mc, w, state)
}
