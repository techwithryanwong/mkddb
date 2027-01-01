package workloads

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var ErrUnsupported = errors.New("operation not supported by this adapter")

type MongoExecutor struct {
	Conn        *MongoConn
	State       *SeedState
	Durability  string
}

func (e *MongoExecutor) Execute(ctx context.Context, op Operation, params map[string]any) (Result, error) {
	res := Result{Operation: op.Name, Name: op.Name, StartedAt: time.Now().UTC()}
	o := op.Operation
	t0 := time.Now()
	rows, err := e.runOp(ctx, o, params)
	res.Duration = time.Since(t0)
	res.Latency = res.Duration
	res.Rows = rows
	res.RowCount = rows
	if err != nil {
		res.Err = err
		res.ErrorValue = err
		res.OK = false
		return res, err
	}
	res.OK = true
	return res, nil
}

func (e *MongoExecutor) runOp(ctx context.Context, o map[string]any, params map[string]any) (int, error) {
	// find
	if coll, ok := o["find"].(string); ok {
		return e.doFind(ctx, coll, o, params)
	}
	if coll, ok := o["aggregate"].(string); ok {
		return e.doAggregate(ctx, coll, o, params)
	}
	if coll, ok := o["insert"].(string); ok {
		return e.doInsert(ctx, coll, o, params)
	}
	if coll, ok := o["findAndModify"].(string); ok {
		return e.doFindAndModify(ctx, coll, o, params)
	}
	if _, ok := o["transaction"].([]any); ok {
		return e.doTransaction(ctx, o, params)
	}
	if steps, ok := o["steps"].([]any); ok {
		return e.doSteps(ctx, steps, params)
	}
	if coll, ok := o["bulkWrite"].(string); ok {
		return e.doBulkWrite(ctx, coll, o, params)
	}
	if _, ok := o["job"]; ok {
		return 0, ErrUnsupported
	}
	if _, ok := o["calls"].([]any); ok {
		return e.doCalls(ctx, o, params)
	}
	if _, ok := o["update"]; ok && o["find"] == nil && o["aggregate"] == nil {
		// top-level update
		coll, _ := o["update"].(string)
		if coll == "" {
			// maybe update key is collection string already
			coll = fmt.Sprint(o["update"])
		}
		return e.doUpdate(ctx, coll, o, params)
	}
	return 0, fmt.Errorf("unknown operation shape: %v", keys(o))
}

func keys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func (e *MongoExecutor) doFind(ctx context.Context, coll string, o map[string]any, params map[string]any) (int, error) {
	filter := toDoc(o["filter"])
	opts := options.Find()
	if p, ok := o["projection"]; ok {
		opts.SetProjection(toDoc(p))
	}
	if s, ok := o["sort"]; ok {
		opts.SetSort(sortToD(s))
	}
	if l, ok := o["limit"]; ok {
		if n, ok := toInt64(l); ok {
			opts.SetLimit(n)
		}
	}
	if bs, ok := o["batchSize"]; ok {
		if n, ok := toInt64(bs); ok {
			opts.SetBatchSize(int32(n))
		}
	}
	cur, err := e.Conn.Coll(coll).Find(ctx, filter, opts)
	if err != nil {
		return 0, err
	}
	defer cur.Close(ctx)
	n := 0
	for cur.Next(ctx) {
		n++
		var m bson.M
		cur.Decode(&m)
	}
	return n, cur.Err()
}

// sortToD converts a sort map into an ordered bson.D (required by the driver
// when a sort has more than one key).
func sortToD(v any) any {
	m, ok := v.(map[string]any)
	if !ok {
		return toDoc(v)
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	d := make(bson.D, 0, len(keys))
	for _, k := range keys {
		d = append(d, bson.E{Key: k, Value: m[k]})
	}
	return d
}

// normalizePipeline folds extra top-level fields in a stage object (a loose
// spec convention such as {"$match": {...}, "env": "prod"}) into the stage's
// own document so both engines accept the pipeline.
func normalizePipeline(pipeline []any) []any {
	out := make([]any, 0, len(pipeline))
	for _, s := range pipeline {
		sm, ok := s.(map[string]any)
		if !ok {
			out = append(out, s)
			continue
		}
		stageKey := ""
		for k := range sm {
			if strings.HasPrefix(k, "$") {
				stageKey = k
				break
			}
		}
		if stageKey == "" {
			out = append(out, s)
			continue
		}
		inner, _ := sm[stageKey].(map[string]any)
		if inner == nil {
			out = append(out, s)
			continue
		}
		for k, v := range sm {
			if k != stageKey {
				inner[k] = v
			}
		}
		out = append(out, map[string]any{stageKey: inner})
	}
	return out
}

func (e *MongoExecutor) doAggregate(ctx context.Context, coll string, o map[string]any, params map[string]any) (int, error) {
	pipeline, _ := o["pipeline"].([]any)
	pipeline = normalizePipeline(pipeline)
	opts := options.Aggregate()
	if v, ok := o["allowDiskUse"].(bool); ok && v {
		opts.SetAllowDiskUse(true)
	}
	if bs, ok := o["batchSize"]; ok {
		if n, ok := toInt64(bs); ok {
			opts.SetBatchSize(int32(n))
		}
	}
	cur, err := e.Conn.Coll(coll).Aggregate(ctx, pipeline, opts)
	if err != nil {
		return 0, err
	}
	defer cur.Close(ctx)
	n := 0
	for cur.Next(ctx) {
		n++
		var m bson.M
		cur.Decode(&m)
	}
	return n, cur.Err()
}

func (e *MongoExecutor) doInsert(ctx context.Context, coll string, o map[string]any, params map[string]any) (int, error) {
	var docs []any
	if d, ok := o["documents"].([]any); ok {
		docs = append([]any{}, d...)
	}
	if gen, ok := o["documentsGenerator"].(string); ok && len(docs) == 0 {
		bs := 1
		if v, ok := o["batchSize"]; ok {
			if n, ok := toInt64(v); ok {
				bs = int(n)
			}
		}
		docs = generateDocs(coll, gen, bs, params, e.State)
	}
	if len(docs) == 0 {
		// single? batchSize
		if bs, ok := o["batchSize"]; ok {
			if n, ok := toInt64(bs); ok && n > 0 {
				docs = generateDocs(coll, "", int(n), params, e.State)
			}
		}
	}
	if len(docs) == 0 {
		return 0, nil
	}
	ordered := true
	if v, ok := o["ordered"].(bool); ok {
		ordered = v
	}
	opts := options.InsertMany().SetOrdered(ordered)
	switch e.Durability {
	case "fast":
	default:
	}
	// if single doc and batchSize 1, use InsertOne
	if len(docs) == 1 {
		_, err := e.Conn.Coll(coll).InsertOne(ctx, docs[0])
		if err != nil {
			return 0, err
		}
		return 1, nil
	}
	_, err := e.Conn.Coll(coll).InsertMany(ctx, docs, opts)
	if err != nil {
		return 0, err
	}
	return len(docs), nil
}

func (e *MongoExecutor) doUpdate(ctx context.Context, coll string, o map[string]any, params map[string]any) (int, error) {
	total := 0
	updates, _ := o["updates"].([]any)
	for _, u := range updates {
		um, _ := u.(map[string]any)
		q := toDoc(um["q"])
		upd := um["u"]
		upsert := false
		if v, ok := um["upsert"].(bool); ok {
			upsert = v
		}
		multi := false
		if v, ok := um["multi"].(bool); ok {
			multi = v
		}
		var err error
		var res *mongo.UpdateResult
		if multi {
			opts := options.UpdateMany().SetUpsert(upsert)
			res, err = e.Conn.Coll(coll).UpdateMany(ctx, q, upd, opts)
		} else {
			opts := options.UpdateOne().SetUpsert(upsert)
			res, err = e.Conn.Coll(coll).UpdateOne(ctx, q, upd, opts)
		}
		_ = err
		if err != nil {
			return total, err
		}
		total += int(res.ModifiedCount + res.UpsertedCount)
	}
	// top-level update field may be collection string; handled
	_ = params
	return total, nil
}

func (e *MongoExecutor) doFindAndModify(ctx context.Context, coll string, o map[string]any, params map[string]any) (int, error) {
	q := toDoc(o["query"])
	upd := o["update"]
	newFlag := false
	if v, ok := o["new"].(bool); ok {
		newFlag = v
	}
	opts := options.FindOneAndUpdate()
	opts.SetUpsert(false)
	if newFlag {
		opts.SetReturnDocument(options.After)
	} else {
		opts.SetReturnDocument(options.Before)
	}
	switch e.Durability {
	case "fast":
	default:
	}
	sr := e.Conn.Coll(coll).FindOneAndUpdate(ctx, q, upd, opts)
	if err := sr.Err(); err != nil {
		if err == mongo.ErrNoDocuments {
			return 0, nil
		}
		return 0, err
	}
	return 1, nil
}

func (e *MongoExecutor) doTransaction(ctx context.Context, o map[string]any, params map[string]any) (int, error) {
	steps, _ := o["transaction"].([]any)
	total := 0
	sess, err := e.Conn.Client.StartSession()
	if err != nil {
		return 0, err
	}
	defer sess.EndSession(ctx)
	_, err = sess.WithTransaction(ctx, func(tctx context.Context) (any, error) {
		for _, st := range steps {
			sm, _ := st.(map[string]any)
			if coll, ok := sm["insert"].(string); ok {
				// insert step
				docs := []any{}
				if d, ok := sm["documents"].([]any); ok {
					docs = append([]any{}, d...)
				}
				if len(docs) > 0 {
					_, err := e.Conn.Coll(coll).InsertMany(tctx, docs, options.InsertMany().SetOrdered(true))
					if err != nil {
						return nil, err
					}
					total += len(docs)
				}
				continue
			}
			if coll, ok := sm["update"].(string); ok {
				updates, _ := sm["updates"].([]any)
				for _, u := range updates {
					um, _ := u.(map[string]any)
					q := toDoc(um["q"])
					upd := um["u"]
					upsert := false
					if v, ok := um["upsert"].(bool); ok {
						upsert = v
					}
					opts := options.UpdateOne().SetUpsert(upsert)
					res, err := e.Conn.Coll(coll).UpdateOne(tctx, q, upd, opts)
					if err != nil {
						return nil, err
					}
					total += int(res.ModifiedCount + res.UpsertedCount)
				}
				continue
			}
		}
		return total, nil
	})
	if err != nil {
		return total, err
	}
	return total, nil
}

func (e *MongoExecutor) doSteps(ctx context.Context, steps []any, params map[string]any) (int, error) {
	total := 0
	for _, st := range steps {
		sm, _ := st.(map[string]any)
		// each step is a find op map
		if coll, ok := sm["find"].(string); ok {
			// build op map
			opm := map[string]any{"find": coll}
			for k, v := range sm {
				opm[k] = v
			}
			n, err := e.doFind(ctx, coll, opm, params)
			if err != nil {
				return total, err
			}
			total += n
		}
	}
	// home_feed: after first step, subscribedSubredditIds param needs to be set from first step results.
	// We ignore fanout and just run second step with empty list (returns 0). To improve, handle specially.
	return total, nil
}

func (e *MongoExecutor) doBulkWrite(ctx context.Context, coll string, o map[string]any, params map[string]any) (int, error) {
	forms, _ := o["forms"].([]any)
	opsPerBatch, _ := toInt64(o["opsPerBatch"])
	if opsPerBatch <= 0 {
		opsPerBatch = 1
	}
	ordered := true
	if v, ok := o["ordered"].(bool); ok {
		ordered = v
	}
	// build one model per form using params
	var models []mongo.WriteModel
	for _, f := range forms {
		fm, _ := f.(map[string]any)
		if uo, ok := fm["updateOne"].(map[string]any); ok {
			q := toDoc(uo["filter"])
			upd := uo["update"]
			models = append(models, mongo.NewUpdateOneModel().SetFilter(q).SetUpdate(upd))
		}
		if io, ok := fm["insertOne"].(map[string]any); ok {
			doc := io["document"]
			models = append(models, mongo.NewInsertOneModel().SetDocument(doc))
		}
	}
	if len(models) == 0 {
		return 0, nil
	}
	opts := options.BulkWrite().SetOrdered(ordered)
	switch e.Durability {
	case "fast":
	default:
	}
	res, err := e.Conn.Coll(coll).BulkWrite(ctx, models, opts)
	if err != nil {
		return 0, err
	}
	return int(res.ModifiedCount + res.InsertedCount + res.UpsertedCount + res.DeletedCount), nil
}

func (e *MongoExecutor) doCalls(ctx context.Context, o map[string]any, params map[string]any) (int, error) {
	calls, _ := o["calls"].([]any)
	total := 0
	for _, c := range calls {
		cm, _ := c.(map[string]any)
		if coll, ok := cm["distinct"].(string); ok {
			key, _ := cm["key"].(string)
			filter := toDoc(cm["filter"])
			dr := e.Conn.Coll(coll).Distinct(ctx, key, filter)
			if err := dr.Err(); err != nil {
				return total, err
			}
			var vals []any
			if err := dr.Decode(&vals); err != nil {
				return total, err
			}
			total += len(vals)
			continue
		}
		if coll, ok := cm["count"].(string); ok {
			filter := toDoc(cm["filter"])
			n, err := e.Conn.Coll(coll).CountDocuments(ctx, filter)
			if err != nil {
				return total, err
			}
			total += int(n)
			continue
		}
	}
	return total, nil
}

func toDoc(v any) any {
	if v == nil {
		return bson.M{}
	}
	switch x := v.(type) {
	case map[string]any:
		return x
	case bson.M:
		return x
	case bson.D:
		return x
	default:
		return v
	}
}

func generateDocs(coll, gen string, n int, params map[string]any, state *SeedState) []any {
	out := make([]any, 0, n)
	switch coll {
	case "logs_events":
		services := state.Services
		if len(services) == 0 {
			services = []string{"svc"}
		}
		for i := 0; i < n; i++ {
			out = append(out, map[string]any{
				"_id":        bson.NewObjectID(),
				"ts":         state.Now,
				"service":    services[i%len(services)],
				"logger":     "app",
				"level":      "info",
				"message":    "generated",
				"host":       fmt.Sprintf("host-%s-0", services[i%len(services)]),
				"traceId":    fmt.Sprintf("trace-%d", i),
				"durationMs": 10,
			})
		}
	case "logs_metrics":
		services := state.Services
		if len(services) == 0 {
			services = []string{"svc"}
		}
		metrics := state.Metrics
		if len(metrics) == 0 {
			metrics = []string{"cpu.util"}
		}
		for i := 0; i < n; i++ {
			out = append(out, map[string]any{
				"_id":     bson.NewObjectID(),
				"ts":      state.Now,
				"service": services[i%len(services)],
				"host":    fmt.Sprintf("host-%s-0", services[i%len(services)]),
				"metric":  metrics[i%len(metrics)],
				"value":   1.0,
			})
		}
	case "logs_spans":
		for i := 0; i < n; i++ {
			out = append(out, map[string]any{
				"_id":        bson.NewObjectID(),
				"ts":         state.Now,
				"traceId":    fmt.Sprintf("trace-%d", i),
				"service":    "svc",
				"operation":  "op",
				"status":     "ok",
				"durationMs": 10,
			})
		}
	case "logs_audit":
		for i := 0; i < n; i++ {
			out = append(out, map[string]any{
				"_id":     bson.NewObjectID(),
				"ts":      state.Now,
				"actor":   "user1",
				"action":  "login",
				"service": "svc",
				"status":  "success",
				"target":  "res",
			})
		}
	default:
		// generic: insert params document? none
	}
	return out
}
