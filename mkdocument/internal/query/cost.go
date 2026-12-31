package query

import (
	"math"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

// CostModel holds calibrated unit cost constants used by the optimizer. All
// values are relative units (arbitrary but consistent): a sequential scan of
// one average document costs SeqScanPerDoc + AvgDocSize*SeqScanPerByte.
type CostModel struct {
	SeqScanPerDoc           float64
	SeqScanPerByte          float64
	IndexSeekPerLevel       float64
	IndexEntryPerDoc        float64
	FetchPerDoc             float64
	FetchPerByte            float64
	FilterPerDoc            float64
	SortLogNFactor          float64
	AggregatePerRow         float64
	HashJoinBuildPerRow     float64
	HashJoinProbePerRow     float64
	IndexNestedLoopPerRow   float64
	IntersectionPerRow      float64
	UnionPerRow             float64
	DefaultEqSelectivity    float64
	DefaultRangeSelectivity float64
}

// DefaultCostModel returns the calibrated default cost model.
func DefaultCostModel() CostModel {
	return CostModel{
		SeqScanPerDoc:           1.0,
		SeqScanPerByte:          0.02,
		IndexSeekPerLevel:       0.5,
		IndexEntryPerDoc:        0.15,
		FetchPerDoc:             0.8,
		FetchPerByte:            0.02,
		FilterPerDoc:            0.2,
		SortLogNFactor:          1.5,
		AggregatePerRow:         0.4,
		HashJoinBuildPerRow:     0.6,
		HashJoinProbePerRow:     0.4,
		IndexNestedLoopPerRow:   0.5,
		IntersectionPerRow:      0.1,
		UnionPerRow:             0.15,
		DefaultEqSelectivity:    0.1,
		DefaultRangeSelectivity: 0.33,
	}
}

func (m CostModel) withDefaults() CostModel {
	d := DefaultCostModel()
	fill := func(dst *float64, def float64) {
		if *dst <= 0 {
			*dst = def
		}
	}
	fill(&m.SeqScanPerDoc, d.SeqScanPerDoc)
	fill(&m.SeqScanPerByte, d.SeqScanPerByte)
	fill(&m.IndexSeekPerLevel, d.IndexSeekPerLevel)
	fill(&m.IndexEntryPerDoc, d.IndexEntryPerDoc)
	fill(&m.FetchPerDoc, d.FetchPerDoc)
	fill(&m.FetchPerByte, d.FetchPerByte)
	fill(&m.FilterPerDoc, d.FilterPerDoc)
	fill(&m.SortLogNFactor, d.SortLogNFactor)
	fill(&m.AggregatePerRow, d.AggregatePerRow)
	fill(&m.HashJoinBuildPerRow, d.HashJoinBuildPerRow)
	fill(&m.HashJoinProbePerRow, d.HashJoinProbePerRow)
	fill(&m.IndexNestedLoopPerRow, d.IndexNestedLoopPerRow)
	fill(&m.IntersectionPerRow, d.IntersectionPerRow)
	fill(&m.UnionPerRow, d.UnionPerRow)
	fill(&m.DefaultEqSelectivity, d.DefaultEqSelectivity)
	fill(&m.DefaultRangeSelectivity, d.DefaultRangeSelectivity)
	return m
}

// CostEstimate is a plan/candidate cost estimate.
type CostEstimate struct {
	Total   float64
	Startup float64
	Rows    float64
	CPU     float64
	IO      float64
}

// SeqScanCost estimates a full collection scan.
func (m CostModel) SeqScanCost(docCount uint64, avgDocSize float64) CostEstimate {
	m = m.withDefaults()
	n := float64(docCount)
	cpu := n * m.SeqScanPerDoc
	io := n * avgDocSize * m.SeqScanPerByte
	return CostEstimate{Total: cpu + io, Rows: n, CPU: cpu, IO: io}
}

// IndexScanCost estimates an index access path. estRows is the estimated number
// of index entries/docIDs traversed; covering avoids document fetch; residual
// filter re-checks matched documents.
func (m CostModel) IndexScanCost(height int, estRows float64, covering bool, avgDocSize float64, residualFilter bool) CostEstimate {
	m = m.withDefaults()
	if height < 1 {
		height = 1
	}
	if estRows < 0 {
		estRows = 0
	}
	seek := float64(height) * m.IndexSeekPerLevel
	entries := estRows * m.IndexEntryPerDoc
	var fetch, io float64
	if !covering {
		fetch = estRows * m.FetchPerDoc
		io = estRows * avgDocSize * m.FetchPerByte
	}
	filter := 0.0
	if residualFilter {
		filter = estRows * m.FilterPerDoc
	}
	cpu := seek + entries + fetch + filter
	return CostEstimate{Total: cpu + io, Startup: seek, Rows: estRows, CPU: cpu, IO: io}
}

// IndexIntersectCost estimates intersecting multiple indexes then fetching the
// surviving documents.
func (m CostModel) IndexIntersectCost(heights []int, estRows float64, avgDocSize float64, covering bool) CostEstimate {
	m = m.withDefaults()
	var seek float64
	for _, h := range heights {
		if h < 1 {
			h = 1
		}
		seek += float64(h) * m.IndexSeekPerLevel
	}
	inter := estRows * m.IntersectionPerRow
	var fetch, io, filter float64
	if !covering {
		fetch = estRows * m.FetchPerDoc
		io = estRows * avgDocSize * m.FetchPerByte
	}
	filter = estRows * m.FilterPerDoc
	cpu := seek + inter + fetch + filter
	return CostEstimate{Total: cpu + io, Startup: seek, Rows: estRows, CPU: cpu, IO: io}
}

// IndexUnionCost estimates a union over index branches.
func (m CostModel) IndexUnionCost(heights []int, estBranchRows float64, avgDocSize float64, covering bool) CostEstimate {
	m = m.withDefaults()
	var seek float64
	for _, h := range heights {
		if h < 1 {
			h = 1
		}
		seek += float64(h) * m.IndexSeekPerLevel
	}
	union := estBranchRows * m.UnionPerRow
	var fetch, io float64
	if !covering {
		fetch = estBranchRows * m.FetchPerDoc
		io = estBranchRows * avgDocSize * m.FetchPerByte
	}
	filter := estBranchRows * m.FilterPerDoc
	cpu := seek + union + fetch + filter
	return CostEstimate{Total: cpu + io, Startup: seek, Rows: estBranchRows, CPU: cpu, IO: io}
}

// SortCost estimates comparison sort cost (rows * log2(rows) * constant).
func (m CostModel) SortCost(rows float64) float64 {
	m = m.withDefaults()
	if rows <= 1 {
		return 0
	}
	return rows * math.Log2(rows) * m.SortLogNFactor
}

// AggregateCost estimates hash aggregation cost.
func (m CostModel) AggregateCost(rows float64) float64 {
	m = m.withDefaults()
	return rows * m.AggregatePerRow
}

// HashJoinCost estimates building a hash table on the smaller side and probing
// with the larger side.
func (m CostModel) HashJoinCost(leftRows, rightRows float64) CostEstimate {
	m = m.withDefaults()
	build, probe := leftRows, rightRows
	if rightRows < leftRows {
		build, probe = rightRows, leftRows
	}
	cpu := build*m.HashJoinBuildPerRow + probe*m.HashJoinProbePerRow
	return CostEstimate{Total: cpu, Rows: leftRows, CPU: cpu}
}

// IndexNestedLoopJoinCost estimates an index nested-loop join where each left
// row performs an index lookup on the right collection. Non-indexed right
// collections return +Inf (callers must choose hash join).
func (m CostModel) IndexNestedLoopJoinCost(leftRows, rightRows float64, height int, rightIndexed bool) CostEstimate {
	m = m.withDefaults()
	if !rightIndexed {
		return CostEstimate{Total: math.Inf(1), Rows: leftRows}
	}
	if height < 1 {
		height = 1
	}
	perRow := float64(height)*m.IndexSeekPerLevel + m.FetchPerDoc + m.IndexNestedLoopPerRow
	cpu := leftRows * perRow
	return CostEstimate{Total: cpu, Rows: leftRows, CPU: cpu}
}

// EncodeStatValue encodes a value for FieldStats.Min/Max/HistogramBounds/MCV
// (canonical JSON bytes).
func EncodeStatValue(v core.Value) []byte {
	return []byte(canonicalValueJSON(v))
}

// DecodeStatValue decodes bytes produced by EncodeStatValue.
func DecodeStatValue(b []byte) (core.Value, bool) {
	if len(b) == 0 {
		return core.Value{}, false
	}
	doc, err := codec.FromJSON(`{"v":` + string(b) + `}`)
	if err != nil {
		return core.Value{}, false
	}
	v, ok := codec.Get(doc, "v")
	return v, ok
}

func clampSel(s float64, docCount uint64) float64 {
	if math.IsNaN(s) || s < 0 {
		return 0
	}
	if s > 1 {
		s = 1
	}
	if docCount > 0 {
		minSel := 1.0 / float64(docCount)
		if s < minSel {
			s = minSel
		}
	}
	return s
}

// EqSelectivity estimates SELECTIVITY of field = value.
func EqSelectivity(stats CollectionStats, field string, v core.Value, cm CostModel) float64 {
	cm = cm.withDefaults()
	if stats.DocCount == 0 {
		return 0
	}
	fs, ok := stats.Fields[field]
	if !ok {
		return cm.DefaultEqSelectivity
	}
	if v.Kind == core.KindNull && fs.NullCount > 0 {
		return clampSel(float64(fs.NullCount)/float64(stats.DocCount), stats.DocCount)
	}
	for _, e := range fs.MCV {
		if cv, ok := DecodeStatValue(e.Value); ok && core.EqualBSON(cv, v) {
			return clampSel(e.Freq, stats.DocCount)
		}
	}
	if fs.NDV > 0 {
		return clampSel(1.0/float64(fs.NDV), stats.DocCount)
	}
	return clampSel(cm.DefaultEqSelectivity, stats.DocCount)
}

// RangeSelectivity estimates the selectivity of a range predicate on field.
func RangeSelectivity(stats CollectionStats, field string, low, high core.Value, hasLow, hasHigh bool, cm CostModel) float64 {
	cm = cm.withDefaults()
	if stats.DocCount == 0 {
		return 0
	}
	fs, ok := stats.Fields[field]
	if !ok {
		// Two-sided range narrower than one-sided default.
		s := cm.DefaultRangeSelectivity
		if hasLow && hasHigh {
			s = s * s
		}
		return clampSel(s, stats.DocCount)
	}
	if len(fs.HistogramBounds) == len(fs.HistogramCounts)+1 && len(fs.HistogramCounts) > 0 {
		bounds := make([]core.Value, len(fs.HistogramBounds))
		okAll := true
		for i, b := range fs.HistogramBounds {
			v, ok := DecodeStatValue(b)
			if !ok {
				okAll = false
				break
			}
			bounds[i] = v
		}
		if okAll {
			var total uint64
			for _, c := range fs.HistogramCounts {
				total += c
			}
			if total > 0 {
				matched := 0.0
				for i, c := range fs.HistogramCounts {
					lo, hi := bounds[i], bounds[i+1]
					// Bucket [lo, hi): skip if hi <= low or lo >= high.
					if hasLow && core.CompareBSON(hi, low) <= 0 {
						continue
					}
					if hasHigh && core.CompareBSON(lo, high) >= 0 {
						continue
					}
					if !hasLow && !hasHigh {
						matched += float64(c)
						continue
					}
					// Estimate overlap fraction within bucket using linear interpolation
					// on orderable numeric/date bounds.
					frac := bucketOverlapFraction(lo, hi, low, high, hasLow, hasHigh)
					matched += frac * float64(c)
				}
				return clampSel(matched/float64(total), stats.DocCount)
			}
		}
	}
	if len(fs.Min) > 0 && len(fs.Max) > 0 {
		minV, ok1 := DecodeStatValue(fs.Min)
		maxV, ok2 := DecodeStatValue(fs.Max)
		if ok1 && ok2 && minV.IsNumber() && maxV.IsNumber() {
			minF, _ := numericFloat(minV)
			maxF, _ := numericFloat(maxV)
			span := maxF - minF
			if span <= 0 {
				return clampSel(cm.DefaultRangeSelectivity, stats.DocCount)
			}
			lo, hi := minF, maxF
			if hasLow {
				lf, _ := numericFloat(low)
				if lf > lo {
					lo = lf
				}
			}
			if hasHigh {
				hf, _ := numericFloat(high)
				if hf < hi {
					hi = hf
				}
			}
			if hi <= lo {
				return clampSel(1.0/float64(stats.DocCount), stats.DocCount)
			}
			return clampSel((hi-lo)/span, stats.DocCount)
		}
	}
	s := cm.DefaultRangeSelectivity
	if hasLow && hasHigh {
		s = s * s
	}
	return clampSel(s, stats.DocCount)
}

func bucketOverlapFraction(lo, hi, low, high core.Value, hasLow, hasHigh bool) float64 {
	loF, ok1 := numericFloat(lo)
	hiF, ok2 := numericFloat(hi)
	if !ok1 || !ok2 || hiF <= loF {
		return 0.5
	}
	fracLo := 0.0
	fracHi := 1.0
	if hasLow {
		lf, ok := numericFloat(low)
		if ok {
			fracLo = (lf - loF) / (hiF - loF)
		}
	}
	if hasHigh {
		hf, ok := numericFloat(high)
		if ok {
			fracHi = (hf - loF) / (hiF - loF)
		}
	}
	if fracLo < 0 {
		fracLo = 0
	}
	if fracHi > 1 {
		fracHi = 1
	}
	if fracHi <= fracLo {
		return 0
	}
	return fracHi - fracLo
}

// EstimatePredicateSelectivity estimates combined selectivity of a predicate
// summary using stats.
func EstimatePredicateSelectivity(stats CollectionStats, pred index.PredicateSummary, cm CostModel) float64 {
	cm = cm.withDefaults()
	if stats.DocCount == 0 {
		return 0
	}
	if len(pred.Or) > 0 {
		var total float64
		for _, branch := range pred.Or {
			sel := EstimatePredicateSelectivity(stats, index.PredicateSummary{Fields: branch}, cm)
			total += sel
		}
		return clampSel(total, stats.DocCount)
	}
	if len(pred.Fields) == 0 {
		return 1
	}
	type conds struct {
		hasEq   bool
		eqVal   core.Value
		inVals  []core.Value
		hasLow  bool
		low     core.Value
		hasHigh bool
		high    core.Value
	}
	byField := map[string]*conds{}
	order := []string{}
	for _, f := range pred.Fields {
		c := byField[f.Path]
		if c == nil {
			c = &conds{}
			byField[f.Path] = c
			order = append(order, f.Path)
		}
		switch f.Op {
		case "eq", "$eq":
			if len(f.Values) > 0 && !c.hasEq {
				c.hasEq = true
				c.eqVal = f.Values[0]
			}
		case "in", "$in":
			c.inVals = append(c.inVals, f.Values...)
		case "gt", "gte", "$gt", "$gte":
			if len(f.Values) > 0 {
				v := f.Values[0]
				if !c.hasLow || core.CompareBSON(v, c.low) > 0 {
					c.low, c.hasLow = v, true
				}
			}
		case "lt", "lte", "$lt", "$lte":
			if len(f.Values) > 0 {
				v := f.Values[0]
				if !c.hasHigh || core.CompareBSON(v, c.high) < 0 {
					c.high, c.hasHigh = v, true
				}
			}
		}
	}
	sel := 1.0
	for _, path := range order {
		c := byField[path]
		var fs float64
		switch {
		case c.hasEq:
			fs = EqSelectivity(stats, path, c.eqVal, cm)
		case len(c.inVals) > 0:
			fs = cm.DefaultEqSelectivity * float64(len(c.inVals))
			if len(c.inVals) == 1 {
				fs = EqSelectivity(stats, path, c.inVals[0], cm)
			}
		case c.hasLow || c.hasHigh:
			fs = RangeSelectivity(stats, path, c.low, c.high, c.hasLow, c.hasHigh, cm)
		default:
			fs = cm.DefaultEqSelectivity
		}
		sel *= fs
	}
	return clampSel(sel, stats.DocCount)
}

// EstimatePredicateRows returns estimated output rows for a predicate.
func EstimatePredicateRows(stats CollectionStats, pred index.PredicateSummary, cm CostModel) float64 {
	if stats.DocCount == 0 {
		return 0
	}
	sel := EstimatePredicateSelectivity(stats, pred, cm)
	rows := float64(stats.DocCount) * sel
	if rows < 1 {
		rows = 1
	}
	if rows > float64(stats.DocCount) {
		rows = float64(stats.DocCount)
	}
	return rows
}

// Selectivity is a small helper for tests/tools: estimate combined selectivity
// of field conditions.
func (s *CollectionStats) Selectivity(field string, cm CostModel, eqValue core.Value) float64 {
	return EqSelectivity(*s, field, eqValue, cm)
}
