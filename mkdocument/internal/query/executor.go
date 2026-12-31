package query

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sync/atomic"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

type ExecutionConfig struct {
	MaxBatchRows      int
	MemoryBudgetBytes int64
	AllowDiskUse      bool
	Parallel          bool
	DefaultTimeoutMS  int64
	// Metrics receives query execution counters/latency histograms.
	Metrics core.Metrics
}

func DefaultExecutionConfig() ExecutionConfig {
	return ExecutionConfig{MaxBatchRows: 4096, MemoryBudgetBytes: 64 << 20, AllowDiskUse: true}
}

// ByteColumn stores variable-width values in one buffer with an end offset per
// row. BSON rows are kept encoded until a stage needs to inspect their fields.
type ByteColumn struct {
	Data  []byte
	Ends  []int
	Nulls []uint64
}

type Batch struct {
	NumRows   int
	Documents ByteColumn
}

func (b *Batch) Raw(row int) []byte {
	if row < 0 || row >= b.NumRows {
		return nil
	}
	start := 0
	if row > 0 {
		start = b.Documents.Ends[row-1]
	}
	end := b.Documents.Ends[row]
	return b.Documents.Data[start:end:end]
}

func (b *Batch) Document(row int) (core.Document, error) {
	return codec.DecodeBSON(b.Raw(row))
}

// FixedColumn contains values of one scalar kind in consecutive little-endian
// slots. A set bit in Nulls represents a null or a missing field.
type FixedColumn struct {
	Kind  core.ValueKind
	Width int
	Data  []byte
	Nulls []uint64
}

func (b *Batch) FixedColumn(field string, kind core.ValueKind) (FixedColumn, error) {
	column := FixedColumn{Kind: kind}
	switch kind {
	case core.KindBool:
		column.Width = 1
	case core.KindInt32:
		column.Width = 4
	case core.KindInt64, core.KindDateTime, core.KindDouble, core.KindTimestamp:
		column.Width = 8
	default:
		return FixedColumn{}, core.Newf(core.KindValidation, "unsupported fixed column kind %d", kind)
	}
	column.Data = make([]byte, b.NumRows*column.Width)
	column.Nulls = make([]uint64, (b.NumRows+63)/64)
	for row := range b.NumRows {
		v, ok, err := codec.DecodeBSONField(b.Raw(row), field)
		if err != nil {
			return FixedColumn{}, err
		}
		if !ok || v.Kind == core.KindNull {
			column.Nulls[row/64] |= uint64(1) << uint(row%64)
			continue
		}
		if v.Kind != kind {
			return FixedColumn{}, core.Newf(core.KindValidation, "field %q has mixed fixed column types", field)
		}
		dst := column.Data[row*column.Width:]
		switch kind {
		case core.KindBool:
			if v.Bool {
				dst[0] = 1
			}
		case core.KindInt32:
			binary.LittleEndian.PutUint32(dst, uint32(v.Int32))
		case core.KindInt64:
			binary.LittleEndian.PutUint64(dst, uint64(v.Int64))
		case core.KindDateTime:
			binary.LittleEndian.PutUint64(dst, uint64(v.TimeMs))
		case core.KindDouble:
			binary.LittleEndian.PutUint64(dst, math.Float64bits(v.Double))
		case core.KindTimestamp:
			binary.LittleEndian.PutUint64(dst, v.Timestamp)
		}
	}
	return column, nil
}

type Operator interface {
	NextBatch(maxRows int) (*Batch, error)
}

type ExecutionStats struct {
	RowsScanned, RowsReturned, SpilledRuns atomic.Uint64
}

type QueryStore interface {
	GetDoc(string, core.DocID, storage.SnapshotTS) (storage.DocRecord, bool, error)
	ScanDocs(string, storage.SnapshotTS, func(storage.DocRecord) error) error
}

type Executor struct {
	Config ExecutionConfig
	Store  QueryStore
	Index  func(collection, name string) (index.Index, bool)
	// Collection must resolve the canonical collection handle when policies or
	// schema upgrades are enabled. All leaves, including index scans, use it.
	Collection func(string) (*doc.CollectionHandle, error)
	Spill      *SpillManager
	Stats      *ExecutionStats
}

// executorGraphSource adapts the executor's scan path (including collection
// policies and schema upcasting) to the graph traversal GraphSource seam.
type executorGraphSource struct {
	q        *queryExecution
	cache    map[string][]core.Document
	reserved int64
}

func (s *executorGraphSource) FindAllGraph(ctx context.Context, collection string) ([]core.Document, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if docs, ok := s.cache[collection]; ok {
		return docs, nil
	}
	scan, err := s.q.scan(&LogicalPlan{Kind: PlanScan, Collection: collection})
	if err != nil {
		return nil, err
	}
	defer scan.close()
	var docs []core.Document
	for {
		if err := s.q.contextError(); err != nil {
			return nil, err
		}
		raw, err := scan.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		d, err := codec.DecodeBSON(raw)
		if err != nil {
			return nil, err
		}
		n := int64(len(raw)) + 24
		if err := s.q.reserve(n); err != nil {
			return nil, err
		}
		s.reserved += n
		docs = append(docs, d)
	}
	if s.cache == nil {
		s.cache = make(map[string][]core.Document)
	}
	s.cache[collection] = docs
	return docs, nil
}

func (s *executorGraphSource) release() {
	if s.reserved != 0 {
		s.q.retained -= s.reserved
		s.reserved = 0
	}
	s.cache = nil
}

// traverseGraph executes a PlanTraverse node with ApplyGraphLookup, attaching
// the traversal result array (and optional depthField) to each input document.
func (q *queryExecution) traverseGraph(p *LogicalPlan, in rowOperator) (rowOperator, error) {
	source := &executorGraphSource{q: q}
	spec, err := TraversalSpecFromPlan(p, source)
	if err != nil {
		return rowOperator{}, err
	}
	if _, verr := resolveTraversal(spec); verr != nil {
		return rowOperator{}, verr
	}
	var (
		loaded   bool
		loadErr  error
		rows     [][]byte
		index    int
		retained int64
	)
	load := func() error {
		var inputReserved int64
		defer func() {
			if inputReserved != 0 {
				q.retained -= inputReserved
			}
			source.release()
		}()
		var inputs []core.Document
		for {
			if err := q.contextError(); err != nil {
				return err
			}
			raw, err := in.next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return err
			}
			d, err := codec.DecodeBSON(raw)
			if err != nil {
				return err
			}
			n := int64(len(raw)) + 24
			if err := q.reserve(n); err != nil {
				return err
			}
			inputReserved += n
			inputs = append(inputs, d)
		}
		out, err := ApplyGraphLookup(q.ctx, spec, inputs)
		if err != nil {
			return err
		}
		source.release()
		for _, d := range out {
			raw, err := codec.EncodeBSON(d)
			if err != nil {
				return err
			}
			n := int64(len(raw)) + 24
			if err := q.reserve(n); err != nil {
				return err
			}
			retained += n
			rows = append(rows, raw)
		}
		return nil
	}
	return rowOperator{
		next: func() ([]byte, error) {
			if !loaded {
				loaded = true
				loadErr = load()
			}
			if loadErr != nil {
				return nil, loadErr
			}
			if index >= len(rows) {
				return nil, io.EOF
			}
			raw := rows[index]
			rows[index] = nil
			index++
			return raw, nil
		},
		close: func() error {
			if retained != 0 {
				q.retained -= retained
				retained = 0
			}
			rows = nil
			source.release()
			return in.close()
		},
	}, nil
}

func (e *Executor) Execute(plan *LogicalPlan) (Operator, error) {
	return e.ExecuteContext(context.Background(), plan, storage.SnapshotTS(math.MaxUint64))
}

var querySequence atomic.Uint64

func (e *Executor) ExecuteContext(ctx context.Context, plan *LogicalPlan, snapshot storage.SnapshotTS) (*QueryCursor, error) {
	start := time.Now()
	if e.Store == nil {
		return nil, core.Newf(core.KindValidation, "query execution requires a document store")
	}
	if err := ValidatePlan(plan); err != nil {
		return nil, err
	}
	config := e.Config
	if config == (ExecutionConfig{}) {
		config = DefaultExecutionConfig()
	}
	if config.MaxBatchRows <= 0 {
		config.MaxBatchRows = 4096
	}
	if config.MemoryBudgetBytes <= 0 {
		config.MemoryBudgetBytes = 64 << 20
	}
	var cancel context.CancelFunc
	if config.DefaultTimeoutMS > 0 {
		maxMS := int64(math.MaxInt64) / int64(time.Millisecond)
		ctx, cancel = context.WithTimeout(ctx, time.Duration(min(config.DefaultTimeoutMS, maxMS))*time.Millisecond)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	run := queryExecution{ctx: ctx, executor: e, snapshot: snapshot, config: config, id: querySequence.Add(1)}
	root, err := run.build(plan)
	if err != nil {
		cancel()
		if config.Metrics != nil {
			config.Metrics.CounterAdd("mkdocument_query_plans_total", []core.Label{{Key: "result", Value: "error"}}, 1)
			config.Metrics.HistogramRecord("mkdocument_query_execute_seconds", nil, time.Since(start).Seconds())
		}
		return nil, err
	}
	if config.Metrics != nil {
		config.Metrics.CounterAdd("mkdocument_query_plans_total", []core.Label{{Key: "result", Value: "ok"}}, 1)
		config.Metrics.HistogramRecord("mkdocument_query_execute_seconds", nil, time.Since(start).Seconds())
	}
	return &QueryCursor{run: &run, root: root, cancel: cancel}, nil
}

type QueryCursor struct {
	run     *queryExecution
	root    rowOperator
	cancel  context.CancelFunc
	pending []byte
	eof     bool
}

func (q *QueryCursor) Close() error {
	if !q.eof {
		q.eof = true
		q.pending = nil
		q.cancel()
		return q.root.close()
	}
	return nil
}

func (q *QueryCursor) NextBatch(maxRows int) (*Batch, error) {
	if q.eof {
		return nil, io.EOF
	}
	limit := q.run.config.MaxBatchRows
	if maxRows > 0 {
		limit = min(limit, maxRows)
	}
	b := &Batch{}
	for b.NumRows < limit {
		if err := q.run.contextError(); err != nil {
			return nil, errors.Join(err, q.Close())
		}
		raw := q.pending
		q.pending = nil
		if raw == nil {
			var err error
			raw, err = q.root.next()
			if errors.Is(err, io.EOF) {
				if err = q.Close(); err != nil {
					return nil, err
				}
				break
			}
			if err != nil {
				if canceled := q.run.contextError(); canceled != nil {
					err = canceled
				}
				return nil, errors.Join(err, q.Close())
			}
		}
		size := int64(len(raw)) + 8
		if size > q.run.config.MemoryBudgetBytes {
			return nil, errors.Join(core.Newf(core.KindOverloaded, "query row exceeds memory budget"), q.Close())
		}
		if b.NumRows != 0 && int64(len(b.Documents.Data))+int64(b.NumRows)*8+size > q.run.config.MemoryBudgetBytes {
			q.pending = raw
			break
		}
		b.Documents.Data = append(b.Documents.Data, raw...)
		b.Documents.Ends = append(b.Documents.Ends, len(b.Documents.Data))
		b.NumRows++
	}
	if b.NumRows == 0 {
		return nil, io.EOF
	}
	if stats := q.run.executor.Stats; stats != nil {
		stats.RowsReturned.Add(uint64(b.NumRows))
	}
	if q.run.config.Metrics != nil {
		q.run.config.Metrics.CounterAdd("mkdocument_query_rows_returned_total", nil, uint64(b.NumRows))
		q.run.config.Metrics.HistogramRecord("mkdocument_query_batch_rows", nil, float64(b.NumRows))
	}
	return b, nil
}
