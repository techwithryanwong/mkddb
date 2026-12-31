package query

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sort"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

type rowOperator struct {
	next  func() ([]byte, error)
	close func() error
}

type queryExecution struct {
	ctx      context.Context
	executor *Executor
	snapshot storage.SnapshotTS
	config   ExecutionConfig
	id       uint64
	retained int64
}

func (q *queryExecution) contextError() error {
	if err := q.ctx.Err(); err != nil {
		return core.Wrap(core.KindTimeout, err, "query canceled")
	}
	return nil
}

func (q *queryExecution) build(p *LogicalPlan) (rowOperator, error) {
	switch p.Kind {
	case PlanScan, PlanIndexScan:
		return q.scan(p)
	case PlanUnion:
		return q.union(p)
	}
	if p.Input == nil {
		return rowOperator{}, core.Newf(core.KindValidation, "%s requires input", p.Kind)
	}
	in, err := q.build(p.Input)
	if err != nil {
		return rowOperator{}, err
	}
	out, err := q.transform(p, in)
	if err != nil {
		_ = in.close()
	}
	return out, err
}

func (q *queryExecution) transform(p *LogicalPlan, in rowOperator) (rowOperator, error) {
	switch p.Kind {
	case PlanFilter:
		filter, err := planFilter(p)
		if err != nil {
			return rowOperator{}, err
		}
		return selectRows(in, func(raw []byte) ([]byte, bool, error) {
			ok, err := filter.MatchesBSON(raw)
			return raw, ok, err
		}), nil
	case PlanProject:
		return projectRows(p, in)
	case PlanLimit:
		return sliceRows(in, p.Offset, p.Limit, true), nil
	case PlanSkip:
		return sliceRows(in, max(p.Offset, p.Limit), 0, false), nil
	case PlanSort, PlanTopK:
		spec, err := planSort(p)
		if err != nil {
			return rowOperator{}, err
		}
		return q.sortRows(in, spec, p), nil
	case PlanDistinct:
		return q.distinct(in, p.Field)
	case PlanMaterialize:
		return q.materialize(in), nil
	case PlanLookup:
		return q.lookup(p, in)
	case PlanTraverse:
		return q.traverseGraph(p, in)
	case PlanCount:
		return q.count(in, p), nil
	default:
		return rowOperator{}, core.Newf(core.KindUnsupported, "executor does not support %s", p.Kind)
	}
}

func (q *queryExecution) scan(p *LogicalPlan) (rowOperator, error) {
	var handle *doc.CollectionHandle
	var policy *doc.Filter
	var epoch uint64
	var err error
	if q.executor.Collection != nil {
		handle, err = q.executor.Collection(p.Collection)
		if err != nil {
			return rowOperator{}, err
		}
		if handle == nil {
			return rowOperator{}, core.Newf(core.KindNotFound, "collection %q", p.Collection)
		}
		epoch = handle.PolicyEpoch()
		policy, err = handle.AuthorizedFilter(q.ctx, nil, security.ActionFind)
		if err != nil {
			return rowOperator{}, err
		}
	}
	var source rowOperator
	if p.Kind == PlanIndexScan {
		source, err = q.indexScan(p)
	} else if parallel, ok := q.parallelScan(p.Collection); ok {
		source = parallel
	} else if store, ok := q.executor.Store.(interface {
		DocIterator(string, storage.SnapshotTS) (func() (storage.DocRecord, error), error)
	}); ok {
		var next func() (storage.DocRecord, error)
		next, err = store.DocIterator(p.Collection, q.snapshot)
		source = rowOperator{next: func() ([]byte, error) { r, err := next(); return r.Bytes, err }, close: func() error { return nil }}
	} else {
		source = q.produce(func(emit func([]byte) error) error {
			return q.executor.Store.ScanDocs(p.Collection, q.snapshot, func(r storage.DocRecord) error { return emit(r.Bytes) })
		})
	}
	if err != nil {
		return rowOperator{}, err
	}
	return selectRows(source, func(raw []byte) ([]byte, bool, error) {
		if err := q.contextError(); err != nil {
			return nil, false, err
		}
		if stats := q.executor.Stats; stats != nil {
			stats.RowsScanned.Add(1)
		}
		if handle != nil && epoch != handle.PolicyEpoch() {
			return nil, false, core.Newf(core.KindConflict, "authorization changed during query")
		}
		if handle != nil && handle.Hooks.Schema != nil {
			d, err := codec.DecodeBSON(raw)
			if err != nil {
				return nil, false, err
			}
			d, err = handle.Hooks.Schema.Upcast(d)
			if err != nil {
				return nil, false, err
			}
			ok, err := policy.Match(d)
			if err != nil || !ok {
				return nil, false, err
			}
			raw, err = codec.EncodeBSON(d)
			return raw, err == nil, err
		}
		if policy == nil {
			return raw, true, nil
		}
		ok, err := policy.MatchesBSON(raw)
		return raw, ok, err
	}), nil
}

type morselStore interface {
	DocIDHighWater(string) (core.DocID, error)
	DocIteratorRange(string, storage.SnapshotTS, core.DocID, core.DocID) (func() (storage.DocRecord, error), error)
}

func (q *queryExecution) parallelScan(collection string) (rowOperator, bool) {
	store, ok := q.executor.Store.(morselStore)
	// An unbuffered worker can have one maximum-sized row in flight. Keep half
	// of the query budget available to downstream stages.
	workers := int(min(int64(min(runtime.GOMAXPROCS(0), 8)), q.config.MemoryBudgetBytes/(2*core.MaxDocumentBytes)))
	if !q.config.Parallel || !ok || workers < 2 {
		return rowOperator{}, false
	}
	return q.produce(func(emit func([]byte) error) error {
		end, err := store.DocIDHighWater(collection)
		if err != nil {
			return err
		}
		const blockSize core.DocID = 512
		ctx, cancel := context.WithCancel(q.ctx)
		var wg sync.WaitGroup
		defer func() { cancel(); wg.Wait() }()
		type item struct {
			data []byte
			err  error
		}
		pipes := make([]chan item, workers)
		for i := range pipes {
			pipe := make(chan item)
			pipes[i] = pipe
			wg.Go(func() {
				send := func(v item) bool {
					select {
					case pipe <- v:
						return true
					case <-ctx.Done():
						return false
					}
				}
				for start := core.DocID(i) * blockSize; start < end; {
					stop := start + min(blockSize, end-start)
					read, err := store.DocIteratorRange(collection, q.snapshot, start, stop)
					if err != nil {
						send(item{err: err})
						return
					}
					for {
						rec, err := read()
						if err != nil {
							if !send(item{err: err}) || !errors.Is(err, io.EOF) {
								return
							}
							break
						}
						if !send(item{data: rec.Bytes}) {
							return
						}
					}
					step := core.DocID(workers) * blockSize
					if end-start <= step {
						break
					}
					start += step
				}
			})
		}
		worker := 0
		for start := core.DocID(0); start < end; start += min(blockSize, end-start) {
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case row := <-pipes[worker]:
					if row.err != nil {
						if errors.Is(row.err, io.EOF) {
							goto nextMorsel
						}
						return row.err
					}
					if err := emit(row.data); err != nil {
						return err
					}
				}
			}
		nextMorsel:
			worker = (worker + 1) % workers
		}
		return nil
	}), true
}

func (q *queryExecution) produce(produce func(func([]byte) error) error) rowOperator {
	ctx, cancel := context.WithCancel(q.ctx)
	var rows chan []byte
	var result chan error
	return rowOperator{next: func() ([]byte, error) {
		if rows == nil {
			rows = make(chan []byte)
			result = make(chan error, 1)
			go func() {
				defer close(rows)
				result <- produce(func(raw []byte) error {
					select {
					case rows <- raw:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
			}()
		}
		select {
		case raw, ok := <-rows:
			if ok {
				return raw, nil
			}
			err := <-result
			if err == nil {
				err = io.EOF
			}
			return nil, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}, close: func() error { cancel(); return nil }}
}

func (q *queryExecution) indexScan(p *LogicalPlan) (rowOperator, error) {
	if q.executor.Index == nil {
		return rowOperator{}, core.Newf(core.KindValidation, "index resolver required")
	}
	idx, ok := q.executor.Index(p.Collection, p.Index)
	if !ok || idx.Spec().Hidden {
		return rowOperator{}, core.Newf(core.KindNotFound, "usable index %q missing", p.Index)
	}
	spec := idx.Spec()
	lo, hi, reverse, accept, err := scanBounds(spec, p.IndexBounds)
	if err != nil {
		return rowOperator{}, err
	}
	return q.produce(func(emit func([]byte) error) error {
		// A multikey document can appear under multiple keys. Dedup consumes the
		// query budget and rejects an unbounded scan before exhausting memory.
		var seen map[uint64]bool
		if spec.Kind == index.KindMultikey {
			seen = make(map[uint64]bool)
		}
		visit := func(key index.IndexKey, r index.DocRef) error {
			if err := q.contextError(); err != nil {
				return err
			}
			if r.Version > uint64(q.snapshot) || (key.Bytes != nil && !accept(key)) || seen[r.DocID] {
				return nil
			}
			if seen != nil {
				if int64(len(seen)+1)*32 > q.config.MemoryBudgetBytes {
					return core.Newf(core.KindOverloaded, "index dedup exceeds query budget")
				}
				seen[r.DocID] = true
			}
			docRecord, ok, err := q.executor.Store.GetDoc(p.Collection, core.DocID(r.DocID), q.snapshot)
			if err != nil || !ok || docRecord.Deleted {
				return err
			}
			if key.Bytes == nil && p.IndexBounds != nil {
				matched, err := matchDocumentBounds(docRecord.Bytes, p.IndexBounds)
				if err != nil || !matched {
					return err
				}
			}
			return emit(docRecord.Bytes)
		}
		if scanner, ok := idx.(interface {
			ScanRangeAt(*index.IndexKey, *index.IndexKey, bool, uint64, func(index.IndexKey, index.DocRef) error) error
		}); ok {
			return scanner.ScanRangeAt(lo, hi, reverse, uint64(q.snapshot), visit)
		}
		if scanner, ok := idx.(interface {
			ScanRange(*index.IndexKey, *index.IndexKey, bool, func(index.IndexKey, index.DocRef) error) error
		}); ok && spec.Kind != index.KindHash {
			return scanner.ScanRange(lo, hi, reverse, visit)
		}
		// Hash lookup exposes just refs. A range requires an ordered index.
		if lo == nil || hi == nil || index.Compare(*lo, *hi) != 0 {
			return core.Newf(core.KindUnsupported, "index %q requires equality bounds or range iteration", p.Index)
		}
		refs, err := idx.LookupEq(*lo)
		if err != nil {
			return err
		}
		for _, r := range refs {
			if err = visit(*lo, r); err != nil {
				return err
			}
		}
		return nil
	}), nil
}

func scanBounds(spec *index.IndexSpec, b *IndexBounds) (lo, hi *index.IndexKey, reverse bool, accept func(index.IndexKey) bool, err error) {
	accept = func(index.IndexKey) bool { return true }
	if b == nil || len(b.Fields) == 0 {
		return
	}
	reverse = b.Reverse
	dirs := make([]index.SortDir, len(spec.Keys))
	for i, f := range spec.Keys {
		dirs[i] = f.Dir
	}
	// Encode equality tuples directly. General bounds are evaluated on decoded
	// key fields, preserving inclusive, exclusive and descending comparisons.
	lookup := make(map[string]int, len(spec.Keys))
	for i, f := range spec.Keys {
		lookup[f.Path] = i
	}
	exact := len(b.Fields) == len(spec.Keys)
	values := make([]core.Value, len(spec.Keys))
	seen := make(map[string]bool)
	for _, f := range b.Fields {
		pos, ok := lookup[f.Field]
		if !ok || seen[f.Field] {
			err = core.Newf(core.KindValidation, "invalid index bound field %q", f.Field)
			return
		}
		seen[f.Field] = true
		exact = exact && f.HasLow && f.HasHigh && f.LowInclusive && f.HighInclusive && core.EqualBSON(f.Low, f.High) && !f.Prefix
		values[pos] = f.Low
	}
	if spec.Collation != "" && spec.Collation != "simple" {
		err = core.Newf(core.KindUnsupported, "executor requires simple collation for index bounds")
		return
	}
	if exact {
		var k index.IndexKey
		k, err = index.EncodeTuple(values, dirs)
		lo, hi = &k, &k
		return
	}
	if len(b.Fields) == 1 && len(spec.Keys) == 1 && !b.Fields[0].Prefix {
		field := b.Fields[0]
		if field.HasLow {
			var k index.IndexKey
			k, err = index.EncodeTuple([]core.Value{field.Low}, dirs)
			if err != nil {
				return
			}
			lo = &k
		}
		if field.HasHigh {
			var k index.IndexKey
			k, err = index.EncodeTuple([]core.Value{field.High}, dirs)
			if err != nil {
				return
			}
			hi = &k
		}
		if dirs[0] == index.Desc {
			lo, hi = hi, lo
		}
	}
	accept = func(key index.IndexKey) bool {
		values, err := key.Decode(dirs)
		if err != nil || len(values) != len(dirs) {
			return false
		}
		for _, f := range b.Fields {
			if !boundMatches(values[lookup[f.Field]], f) {
				return false
			}
		}
		return true
	}
	return
}

func boundMatches(value core.Value, b IndexBound) bool {
	if b.Prefix {
		return value.Kind == core.KindString && b.Low.Kind == core.KindString && strings.HasPrefix(value.Str, b.Low.Str)
	}
	if b.HasLow {
		c := core.CompareBSON(value, b.Low)
		if c < 0 || c == 0 && !b.LowInclusive {
			return false
		}
	}
	if b.HasHigh {
		c := core.CompareBSON(value, b.High)
		if c > 0 || c == 0 && !b.HighInclusive {
			return false
		}
	}
	return true
}

func matchDocumentBounds(raw []byte, b *IndexBounds) (bool, error) {
	d, err := codec.DecodeBSON(raw)
	if err != nil {
		return false, err
	}
	for _, f := range b.Fields {
		path, err := codec.ParsePath(f.Field)
		if err != nil {
			return false, err
		}
		v, _ := codec.GetPath(d, path)
		if !boundMatches(v, f) {
			return false, nil
		}
	}
	return true, nil
}

func selectRows(in rowOperator, selectRow func([]byte) ([]byte, bool, error)) rowOperator {
	return rowOperator{next: func() ([]byte, error) {
		for {
			raw, err := in.next()
			if err != nil {
				return nil, err
			}
			raw, ok, err := selectRow(raw)
			if err != nil || ok {
				return raw, err
			}
		}
	}, close: in.close}
}

func sliceRows(in rowOperator, skip, limit uint64, limited bool) rowOperator {
	return rowOperator{next: func() ([]byte, error) {
		if limited && limit == 0 {
			return nil, io.EOF
		}
		for skip > 0 {
			if _, err := in.next(); err != nil {
				return nil, err
			}
			skip--
		}
		raw, err := in.next()
		if limited && err == nil {
			limit--
		}
		return raw, err
	}, close: in.close}
}

func planFilter(p *LogicalPlan) (*doc.Filter, error) {
	if p.PredicateExpr == nil {
		return doc.ParseFilter(p.Predicate)
	}
	v, err := expressionValue(p.PredicateExpr)
	if err != nil {
		return nil, err
	}
	return doc.CompileFilterDocument(core.Document{{Key: "$expr", Value: v}})
}

func expressionValue(expr Expr) (core.Value, error) {
	op := func(name string, args ...Expr) (core.Value, error) {
		name = mapExpressionOp(name)
		values := make([]core.Value, 0, len(args))
		for _, e := range args {
			v, err := expressionValue(e)
			if err != nil {
				return core.Value{}, err
			}
			values = append(values, v)
		}
		return core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: name, Value: core.Value{Kind: core.KindArray, Array: values}}}}, nil
	}
	switch x := expr.(type) {
	case Literal:
		return core.Value{Kind: core.KindDocument, Doc: core.Document{{Key: "$literal", Value: x.Value}}}, nil
	case FieldPath:
		return core.Value{Kind: core.KindString, Str: "$" + x.Path}, nil
	case BinaryOp:
		return op(x.Op, x.Left, x.Right)
	case UnaryOp:
		return op(x.Op, x.Operand)
	case Call:
		return op(x.Name, x.Args...)
	case Cond:
		return op("$cond", x.If, x.Then, x.Else)
	case IfNull:
		return op("$ifNull", x.Args...)
	default:
		return core.Value{}, core.Newf(core.KindUnsupported, "unsupported executor expression %T", expr)
	}
}

func mapExpressionOp(op string) string {
	switch strings.ToLower(op) {
	case "=", "==":
		return "$eq"
	case "!=", "<>":
		return "$ne"
	case ">":
		return "$gt"
	case ">=":
		return "$gte"
	case "<":
		return "$lt"
	case "<=":
		return "$lte"
	case "and":
		return "$and"
	case "or":
		return "$or"
	case "not":
		return "$not"
	case "+":
		return "$add"
	case "-":
		return "$subtract"
	case "*":
		return "$multiply"
	case "/":
		return "$divide"
	}
	return op
}

func projectRows(p *LogicalPlan, in rowOperator) (rowOperator, error) {
	if len(p.Projection) == 0 {
		projection, err := doc.ParseProjection(p.Spec)
		if err != nil {
			return rowOperator{}, err
		}
		return decodeRows(in, projection.Apply), nil
	}
	fields := make(core.Document, 0, len(p.Projection))
	for _, field := range p.Projection {
		n := int32(0)
		if field.Include {
			n = 1
		}
		fields = append(fields, core.Field{Key: field.Path, Value: core.Value{Kind: core.KindInt32, Int32: n}})
	}
	plain := true
	for _, f := range p.Projection {
		if f.Expr != nil {
			plain = false
			break
		}
	}
	if plain {
		raw, err := codec.ToRelaxedJSON(fields)
		if err != nil {
			return rowOperator{}, err
		}
		projection, err := doc.ParseProjection(raw)
		if err != nil {
			return rowOperator{}, err
		}
		return decodeRows(in, projection.Apply), nil
	}
	type computed struct {
		path codec.Path
		eval func(core.Document) (core.Value, error)
	}
	computedFields := make([]computed, 0, len(p.Projection))
	for _, field := range p.Projection {
		out, err := codec.ParsePath(field.Path)
		if err != nil {
			return rowOperator{}, err
		}
		expr := field.Expr
		if expr == nil {
			if !field.Include {
				continue
			}
			expr = FieldPath{Path: field.Path}
		}
		value, err := expressionValue(expr)
		if err != nil {
			return rowOperator{}, err
		}
		eval, err := doc.CompileExpression(value)
		if err != nil {
			return rowOperator{}, err
		}
		computedFields = append(computedFields, computed{out, eval})
	}
	return decodeRows(in, func(d core.Document) (core.Document, error) {
		out := core.Document{}
		for _, f := range computedFields {
			v, err := f.eval(d)
			if err != nil {
				return nil, err
			}
			if err = codec.SetPath(&out, f.path, v); err != nil {
				return nil, err
			}
		}
		return out, nil
	}), nil
}

func decodeRows(in rowOperator, apply func(core.Document) (core.Document, error)) rowOperator {
	return selectRows(in, func(raw []byte) ([]byte, bool, error) {
		d, err := codec.DecodeBSON(raw)
		if err != nil {
			return nil, false, err
		}
		d, err = apply(d)
		if err != nil {
			return nil, false, err
		}
		raw, err = codec.EncodeBSON(d)
		return raw, err == nil, err
	})
}

func (q *queryExecution) union(p *LogicalPlan) (rowOperator, error) {
	var plans []*LogicalPlan
	if p.Input != nil {
		plans = append(plans, p.Input)
	}
	for i := range p.Inputs {
		plans = append(plans, &p.Inputs[i])
	}
	if len(p.Inputs) == 0 && p.RightCollection != "" {
		plans = append(plans, &LogicalPlan{Kind: PlanScan, Collection: p.RightCollection})
	}
	var inputs []rowOperator
	for _, plan := range plans {
		input, err := q.build(plan)
		if err != nil {
			for _, op := range inputs {
				_ = op.close()
			}
			return rowOperator{}, err
		}
		inputs = append(inputs, input)
	}
	current := 0
	out := rowOperator{next: func() ([]byte, error) {
		for current < len(inputs) {
			raw, err := inputs[current].next()
			if !errors.Is(err, io.EOF) {
				return raw, err
			}
			if err = inputs[current].close(); err != nil {
				return nil, err
			}
			current++
		}
		return nil, io.EOF
	}, close: func() error {
		var err error
		for ; current < len(inputs); current++ {
			err = errors.Join(err, inputs[current].close())
		}
		return err
	}}
	if p.Spec == "distinct" {
		return q.distinct(out, "")
	}
	return out, nil
}

func (q *queryExecution) reserve(n int64) error {
	if n > q.config.MemoryBudgetBytes-q.retained {
		return core.Newf(core.KindOverloaded, "query memory budget exceeded")
	}
	q.retained += n
	return nil
}

func (q *queryExecution) distinct(in rowOperator, field string) (rowOperator, error) {
	var path codec.Path
	if field != "" {
		var err error
		path, err = codec.ParsePath(field)
		if err != nil {
			return rowOperator{}, err
		}
	}
	seen := make(map[uint64][]core.Value)
	var reserved int64
	op := selectRows(in, func(raw []byte) ([]byte, bool, error) {
		if err := q.contextError(); err != nil {
			return nil, false, err
		}
		d, err := codec.DecodeBSON(raw)
		if err != nil {
			return nil, false, err
		}
		value := core.Value{Kind: core.KindDocument, Doc: d}
		if field != "" {
			var ok bool
			value, ok = codec.GetPath(d, path)
			if !ok {
				return nil, false, nil
			}
		}
		hash := core.HashValue(value)
		for _, old := range seen[hash] {
			if core.EqualBSON(old, value) {
				return nil, false, nil
			}
		}
		n := int64(len(raw))*4 + 96
		if err = q.reserve(n); err != nil {
			return nil, false, err
		}
		reserved += n
		seen[hash] = append(seen[hash], value)
		if field != "" {
			raw, err = codec.EncodeBSON(core.Document{{Key: field, Value: value}})
		}
		return raw, err == nil, err
	})
	op.close = func() error { q.retained -= reserved; reserved = 0; seen = nil; return in.close() }
	return op, nil
}

func (q *queryExecution) materialize(in rowOperator) rowOperator {
	var rows [][]byte
	var reserved int64
	var ready bool
	op := rowOperator{next: func() ([]byte, error) {
		if !ready {
			for {
				if err := q.contextError(); err != nil {
					return nil, err
				}
				raw, err := in.next()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return nil, err
				}
				n := int64(len(raw)) + 24
				if err = q.reserve(n); err != nil {
					return nil, err
				}
				reserved += n
				rows = append(rows, raw)
			}
			ready = true
		}
		if len(rows) == 0 {
			return nil, io.EOF
		}
		raw := rows[0]
		rows[0] = nil
		rows = rows[1:]
		n := int64(len(raw)) + 24
		reserved -= n
		q.retained -= n
		return raw, nil
	}, close: func() error { q.retained -= reserved; reserved = 0; rows = nil; return in.close() }}
	return op
}

func (q *queryExecution) count(in rowOperator, p *LogicalPlan) rowOperator {
	done := false
	return rowOperator{next: func() ([]byte, error) {
		if done {
			return nil, io.EOF
		}
		done = true
		var count int64
		for {
			if err := q.contextError(); err != nil {
				return nil, err
			}
			_, err := in.next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
			}
			count++
		}
		if count == 0 {
			return nil, io.EOF
		}
		field := p.Field
		if field == "" {
			field = "count"
		}
		return codec.EncodeBSON(core.Document{{Key: field, Value: core.Value{Kind: core.KindInt64, Int64: count}}})
	}, close: in.close}
}

func (q *queryExecution) lookup(p *LogicalPlan, in rowOperator) (rowOperator, error) {
	join := p.Join
	if join == nil {
		join = &JoinSpec{RightCollection: p.RightCollection, LocalField: p.LocalField, ForeignField: p.ForeignField, AsField: p.AsField}
	}
	if join.RightCollection == "" || join.AsField == "" || len(join.Pipeline) > 0 || join.Predicate != nil {
		return rowOperator{}, core.Newf(core.KindUnsupported, "executor supports equality lookup with named fields")
	}
	local, err := codec.ParsePath(join.LocalField)
	if err != nil {
		return rowOperator{}, err
	}
	foreign, err := codec.ParsePath(join.ForeignField)
	if err != nil {
		return rowOperator{}, err
	}
	target, err := codec.ParsePath(join.AsField)
	if err != nil {
		return rowOperator{}, err
	}
	return decodeRows(in, func(left core.Document) (core.Document, error) {
		right, err := q.scan(&LogicalPlan{Kind: PlanScan, Collection: join.RightCollection})
		if err != nil {
			return nil, err
		}
		defer right.close()
		expected, ok := codec.GetPath(left, local)
		if !ok {
			expected = core.Value{Kind: core.KindNull}
		}
		var matches []core.Value
		var retained int64
		for {
			raw, err := right.next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
			}
			candidate, err := codec.DecodeBSON(raw)
			if err != nil {
				return nil, err
			}
			value, ok := codec.GetPath(candidate, foreign)
			if !ok {
				value = core.Value{Kind: core.KindNull}
			}
			if !core.EqualBSON(value, expected) {
				continue
			}
			retained += int64(len(raw))*4 + 128
			if retained > q.config.MemoryBudgetBytes-q.retained {
				return nil, core.Newf(core.KindOverloaded, "lookup exceeds query budget")
			}
			matches = append(matches, core.Value{Kind: core.KindDocument, Doc: candidate})
		}
		err = codec.SetPath(&left, target, core.Value{Kind: core.KindArray, Array: matches})
		return left, err
	}), nil
}

func planSort(p *LogicalPlan) (*doc.SortSpec, error) {
	if len(p.SortKeys) == 0 {
		return doc.ParseSort(p.Keys)
	}
	spec := &doc.SortSpec{}
	for _, key := range p.SortKeys {
		direction := 1
		if key.Descending {
			direction = -1
		}
		spec.Keys = append(spec.Keys, doc.SortKey{Path: key.Path, Dir: direction})
	}
	return spec, nil
}

type sortRow struct {
	raw []byte
	d   core.Document
}

func (q *queryExecution) sortRows(in rowOperator, spec *doc.SortSpec, p *LogicalPlan) rowOperator {
	var result rowOperator
	var initialized bool
	op := rowOperator{next: func() ([]byte, error) {
		if !initialized {
			initialized = true
			var err error
			result, err = q.buildSort(in, spec, p)
			if err != nil {
				return nil, err
			}
			if p.Kind == PlanTopK {
				result = sliceRows(result, p.Offset, p.Limit, true)
			}
		}
		return result.next()
	}, close: func() error {
		err := in.close()
		if result.close != nil {
			err = errors.Join(err, result.close())
		}
		return err
	}}
	return op
}

func (q *queryExecution) buildSort(in rowOperator, spec *doc.SortSpec, p *LogicalPlan) (result rowOperator, err error) {
	var keep uint64
	if p.Kind == PlanTopK {
		if p.Limit == 0 {
			return rowOperator{next: func() ([]byte, error) { return nil, io.EOF }, close: func() error { return nil }}, nil
		}
		keep = p.Offset + p.Limit
		if keep < p.Offset {
			keep = 0
		}
	}

	var pending []sortRow
	var size int64
	var runs []*SpillFile
	var final *SpillFile
	defer func() {
		if err != nil {
			for _, run := range runs {
				if run != nil {
					_ = run.Close()
				}
			}
			if final != nil {
				_ = final.Close()
			}
		}
	}()
	sortPending := func() error {
		var compareErr error
		sort.SliceStable(pending, func(i, j int) bool {
			if compareErr != nil {
				return false
			}
			var order int
			order, compareErr = spec.Compare(pending[i].d, pending[j].d)
			return order < 0
		})
		return compareErr
	}
	trim := func() {
		if keep == 0 || uint64(len(pending)) <= keep {
			return
		}
		for _, row := range pending[int(keep):] {
			size -= int64(len(row.raw))*4 + 128
		}
		clear(pending[int(keep):])
		pending = pending[:int(keep)]
	}

	flush := func() error {
		if err := sortPending(); err != nil {
			return err
		}
		trim()
		run, err := q.newRun()
		if err != nil {
			return err
		}
		for _, row := range pending {
			if _, err = run.Write(row.raw); err != nil {
				_ = run.Close()
				return err
			}
		}
		pending, size = nil, 0
		for level := 0; ; level++ {
			if level == len(runs) {
				runs = append(runs, run)
				return nil
			}
			if runs[level] == nil {
				runs[level] = run
				return nil
			}
			run, err = q.mergeRuns(runs[level], run, spec)
			runs[level] = nil
			if err != nil {
				return err
			}
		}
	}
	for {
		if err = q.contextError(); err != nil {
			return result, err
		}
		var raw []byte
		raw, err = in.next()
		if errors.Is(err, io.EOF) {
			err = nil
			break
		}
		if err != nil {
			return result, err
		}
		cost := int64(len(raw))*4 + 128
		budget := q.config.MemoryBudgetBytes - q.retained
		if cost > budget {
			return result, core.Newf(core.KindOverloaded, "sort row exceeds query memory budget")
		}
		if size+cost > budget && keep != 0 && uint64(len(pending)) > keep {
			if err = sortPending(); err != nil {
				return result, err
			}
			trim()
		}
		if size+cost > budget {
			if err = flush(); err != nil {
				return result, err
			}
		}
		var d core.Document
		d, err = codec.DecodeBSON(raw)
		if err != nil {
			return result, err
		}
		pending = append(pending, sortRow{raw, d})
		size += cost
	}
	if len(runs) == 0 {
		if err = sortPending(); err != nil {
			return result, err
		}
		trim()
		if err = q.reserve(size); err != nil {
			return result, err
		}
		return rowOperator{next: func() ([]byte, error) {
			if len(pending) == 0 {
				return nil, io.EOF
			}
			raw := pending[0].raw
			pending[0] = sortRow{}
			pending = pending[1:]
			cost := int64(len(raw))*4 + 128
			size -= cost
			q.retained -= cost
			return raw, nil
		}, close: func() error { pending = nil; q.retained -= size; size = 0; return nil }}, nil
	}
	if len(pending) > 0 {
		if err = flush(); err != nil {
			return result, err
		}
	}
	// Higher levels contain earlier input runs. Merge from oldest to newest.
	for level := len(runs) - 1; level >= 0; level-- {
		run := runs[level]
		if run == nil {
			continue
		}
		runs[level] = nil
		if final == nil {
			final = run
			continue
		}
		final, err = q.mergeRuns(final, run, spec)
		if err != nil {
			return result, err
		}
	}
	return readRun(final), nil
}

func (q *queryExecution) newRun() (*SpillFile, error) {
	if q.executor.Spill == nil || !q.config.AllowDiskUse {
		return nil, core.Newf(core.KindOverloaded, "sort exceeds memory budget and disk use is disabled")
	}
	f, err := q.executor.Spill.Create(q.ctx, fmt.Sprintf("exec-%d", q.id), true)
	if err == nil && q.executor.Stats != nil {
		q.executor.Stats.SpilledRuns.Add(1)
	}
	return f, err
}

func readRun(file *SpillFile) rowOperator {
	var reader *io.PipeReader
	done := make(chan struct{})
	return rowOperator{next: func() ([]byte, error) {
		if reader == nil {
			var writer *io.PipeWriter
			reader, writer = io.Pipe()
			go func() {
				defer close(done)
				_, err := file.WriteTo(writer)
				_ = writer.CloseWithError(err)
			}()
		}
		var h [4]byte
		if _, err := io.ReadFull(reader, h[:]); err != nil {
			return nil, err
		}
		n := int(binary.LittleEndian.Uint32(h[:]))
		if n < 5 || n > core.MaxDocumentBytes {
			return nil, core.Newf(core.KindCorrupt, "invalid spill BSON frame")
		}
		row := make([]byte, n)
		copy(row, h[:])
		_, err := io.ReadFull(reader, row[4:])
		return row, err
	}, close: func() error {
		if reader != nil {
			_ = reader.Close()
			<-done
			reader = nil
		}
		return file.Close()
	}}
}

func (q *queryExecution) mergeRuns(left, right *SpillFile, spec *doc.SortSpec) (out *SpillFile, err error) {
	a, b := readRun(left), readRun(right)
	defer func() {
		err = errors.Join(err, a.close(), b.close())
		if err != nil && out != nil {
			_ = out.Close()
			out = nil
		}
	}()
	out, err = q.newRun()
	if err != nil {
		return nil, err
	}
	var first, second sortRow
	load := func(op rowOperator, row *sortRow) error {
		raw, err := op.next()
		if errors.Is(err, io.EOF) {
			*row = sortRow{}
			return nil
		}
		if err != nil {
			return err
		}
		d, err := codec.DecodeBSON(raw)
		*row = sortRow{raw, d}
		return err
	}
	if err = load(a, &first); err != nil {
		return out, err
	}
	if err = load(b, &second); err != nil {
		return out, err
	}
	for first.raw != nil || second.raw != nil {
		if err = q.contextError(); err != nil {
			return out, err
		}
		if (int64(len(first.raw))+int64(len(second.raw)))*4+128 > q.config.MemoryBudgetBytes-q.retained {
			return out, core.Newf(core.KindOverloaded, "sort merge exceeds query memory budget")
		}
		takeLeft := second.raw == nil
		if first.raw != nil && second.raw != nil {
			var order int
			order, err = spec.Compare(first.d, second.d)
			if err != nil {
				return out, err
			}
			takeLeft = order <= 0
		}
		row, op := &second, b
		if takeLeft {
			row, op = &first, a
		}
		if _, err = out.Write(row.raw); err != nil {
			return out, err
		}
		if err = load(op, row); err != nil {
			return out, err
		}
	}
	return out, nil
}
