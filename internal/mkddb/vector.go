package mkddb

import (
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// Vectorized / SIMD-friendly batch aggregate kernels.
//
// Rows are scanned in fixed-size blocks; numeric column values are decoded into
// contiguous []float64 blocks and reduced with 8-lane unrolled accumulators so
// the compiler can schedule independent chains and keep the hot loop branch
// light. COUNT(*) uses direct status-byte counting.

const vectorBlockSize = 512

func vectorSumFloatLANES(vals []float64) float64 {
	var lanes [8]float64
	n := len(vals)
	i := 0
	for ; i+8 <= n; i += 8 {
		lanes[0] += vals[i]
		lanes[1] += vals[i+1]
		lanes[2] += vals[i+2]
		lanes[3] += vals[i+3]
		lanes[4] += vals[i+4]
		lanes[5] += vals[i+5]
		lanes[6] += vals[i+6]
		lanes[7] += vals[i+7]
	}
	sum := (lanes[0] + lanes[1]) + (lanes[2] + lanes[3]) + (lanes[4] + lanes[5]) + (lanes[6] + lanes[7])
	for ; i < n; i++ {
		sum += vals[i]
	}
	return sum
}

func vectorSumIntLANES(vals []int64) int64 {
	var lanes [8]int64
	n := len(vals)
	i := 0
	for ; i+8 <= n; i += 8 {
		lanes[0] += vals[i]
		lanes[1] += vals[i+1]
		lanes[2] += vals[i+2]
		lanes[3] += vals[i+3]
		lanes[4] += vals[i+4]
		lanes[5] += vals[i+5]
		lanes[6] += vals[i+6]
		lanes[7] += vals[i+7]
	}
	sum := (lanes[0] + lanes[1]) + (lanes[2] + lanes[3]) + (lanes[4] + lanes[5]) + (lanes[6] + lanes[7])
	for ; i < n; i++ {
		sum += vals[i]
	}
	return sum
}

func vectorMinMaxLANES(vals []float64, wantMax bool) float64 {
	var best [8]float64
	counts := [8]int{}
	n := len(vals)
	i := 0
	for ; i+8 <= n; i += 8 {
		for lane := 0; lane < 8; lane++ {
			v := vals[i+lane]
			if counts[lane] == 0 {
				best[lane] = v
				counts[lane] = 1
			} else if (!wantMax && v < best[lane]) || (wantMax && v > best[lane]) {
				best[lane] = v
			}
		}
	}
	out := 0.0
	have := false
	for lane := 0; lane < 8; lane++ {
		if counts[lane] == 0 {
			continue
		}
		if !have {
			out = best[lane]
			have = true
		} else if (!wantMax && best[lane] < out) || (wantMax && best[lane] > out) {
			out = best[lane]
		}
	}
	for ; i < n; i++ {
		v := vals[i]
		if !have {
			out = v
			have = true
		} else if (!wantMax && v < out) || (wantMax && v > out) {
			out = v
		}
	}
	return out
}

type vectorAggSpec struct {
	op     string
	colIdx int
	expr   query.Expr
	isInt  bool
	star   bool
	name   string
}

func vectorExprEligible(e query.Expr, s *Schema) (isInt bool, ok bool) {
	switch x := e.(type) {
	case *query.Literal:
		switch x.Value.(type) {
		case int64, int:
			return true, true
		case float64, float32:
			return false, true
		}
		return false, false
	case *query.ColumnRef:
		ci := s.ColumnIndex(x.Name)
		if ci < 0 {
			return false, false
		}
		col := s.Columns[ci]
		if col.Type.Kind == TypeDecimal || !col.Type.IsNumeric() {
			return false, false
		}
		return intLikeNumericType(col.Type), true
	case *query.UnaryExpr:
		if x.Op != "+" && x.Op != "-" {
			return false, false
		}
		return vectorExprEligible(x.X, s)
	case *query.BinaryExpr:
		switch x.Op {
		case "+", "-", "*", "/", "%", "MOD", "DIV":
		default:
			return false, false
		}
		li, lok := vectorExprEligible(x.Left, s)
		ri, rok := vectorExprEligible(x.Right, s)
		if !lok || !rok {
			return false, false
		}
		if x.Op == "/" {
			return false, true
		}
		return li && ri, true
	case *query.CastExpr:
		if x.Type == nil {
			return false, false
		}
		base := strings.ToUpper(strings.TrimSpace(x.Type.Name))
		switch base {
		case "SIGNED", "SIGNED INTEGER", "UNSIGNED", "UNSIGNED INTEGER", "INT", "INTEGER", "BIGINT":
			return true, true
		case "DECIMAL", "DEC", "NUMERIC", "FIXED":
			return false, false
		case "DOUBLE", "FLOAT", "REAL":
			return false, true
		}
		return false, false
	}
	return false, false
}

// tryVectorAggregateSelect handles single-table aggregate queries over numeric
// columns without GROUP BY using the vectorized batch kernel. Returns
// handled=false for shapes outside the kernel (DISTINCT, non-numeric, etc.).
func (ctx *evalCtx) tryVectorAggregateSelect(sel *query.Select) (*relation, bool, error) {
	if selectHasEnumOrSetSemantics(ctx.db, sel) {
		return nil, false, nil
	}
	if sel == nil || sel.With != nil || len(sel.Unions) > 0 || sel.Into != nil ||
		len(sel.GroupBy) > 0 || sel.Having != nil || len(sel.Window) > 0 ||
		selectIsDistinct(sel) || sel.LimitExpr != nil || sel.OffsetExpr != nil {
		return nil, false, nil
	}
	tn, ok := sel.From.(*query.TableName)
	if !ok || ctx.db == nil || len(tn.ColumnAliases) > 0 {
		return nil, false, nil
	}
	name := strings.ToLower(tn.Name)
	if name == "dual" {
		return nil, false, nil
	}
	if _, cte := ctx.ctes[name]; cte {
		return nil, false, nil
	}
	if _, view := ctx.db.views[name]; view {
		return nil, false, nil
	}
	t, err := ctx.db.table(name)
	if err != nil {
		return nil, false, nil
	}
	s := t.Schema
	items := sel.Items
	if len(items) == 0 {
		if sel.CountStar {
			items = []query.SelectItem{{Expr: &query.FuncCall{Name: "COUNT", Star: true}}}
		} else {
			return nil, false, nil
		}
	}
	var specs []vectorAggSpec
	for _, it := range items {
		fc, ok := it.Expr.(*query.FuncCall)
		if !ok || fc.Over != nil || fc.Distinct || len(fc.Qualifiers) > 0 {
			return nil, false, nil
		}
		aggName := strings.ToUpper(fc.Name)
		if aggName != "COUNT" && aggName != "SUM" && aggName != "AVG" && aggName != "MIN" && aggName != "MAX" {
			return nil, false, nil
		}
		sp := vectorAggSpec{op: aggName}
		if it.HasAlias {
			sp.name = it.Alias
		} else {
			sp.name = exprDisplayName(it.Expr)
		}
		if aggName == "COUNT" && fc.Star {
			sp.star = true
			specs = append(specs, sp)
			continue
		}
		if len(fc.Args) != 1 {
			return nil, false, nil
		}
		if ref, ok := fc.Args[0].(*query.ColumnRef); ok {
			ci := s.ColumnIndex(ref.Name)
			if ci < 0 {
				return nil, false, nil
			}
			col := s.Columns[ci]
			if aggName != "COUNT" && !col.Type.IsNumeric() {
				return nil, false, nil
			}
			if col.Type.Kind == TypeDecimal {
				return nil, false, nil
			}
			if aggName == "COUNT" && col.Type.IsBinary() {
				return nil, false, nil
			}
			sp.colIdx = ci
			sp.isInt = col.Type.IsInteger() || col.Type.IsNumeric() && intLikeNumericType(col.Type)
			specs = append(specs, sp)
			continue
		}
		isInt, eligible := vectorExprEligible(fc.Args[0], s)
		if !eligible {
			return nil, false, nil
		}
		sp.colIdx = -1
		sp.expr = fc.Args[0]
		sp.isInt = isInt
		specs = append(specs, sp)
	}
	if len(specs) == 0 {
		return nil, false, nil
	}
	var where fastPred
	if sel.Where != nil {
		fw, fastOK, ferr := compileFastPredicate(sel.Where, s, ctx.params)
		if ferr != nil {
			return nil, false, nil
		}
		if fastOK {
			where = fw
		} else if vm, vok := compileExprVM(sel.Where, s, ctx.params); vok {
			where = func(raw []byte) (int8, error) {
				v, err := vm.Eval(raw)
				if err != nil {
					return 0, err
				}
				t, known, terr := truthiness(v)
				if terr != nil {
					return 0, terr
				}
				if known && t {
					return 1, nil
				}
				return 0, nil
			}
		} else {
			return nil, false, nil
		}
	}
	// Per-spec accumulators.
	type acc struct {
		count   int64
		sumF    []float64
		sumI    []int64
		haveMin bool
		bestF   float64
		bestI   int64
		intCol  bool
	}
	accs := make([]acc, len(specs))
	for i, sp := range specs {
		accs[i].sumF = make([]float64, 0, vectorBlockSize)
		accs[i].sumI = make([]int64, 0, vectorBlockSize)
		accs[i].intCol = sp.isInt
	}
	// Find the columns needed by non-count specs.
	colVals := make([][]float64, len(specs))
	colInts := make([][]int64, len(specs))
	for i, sp := range specs {
		if sp.op == "COUNT" {
			continue
		}
		if accs[i].intCol {
			colInts[i] = make([]int64, 0, vectorBlockSize)
		} else {
			colVals[i] = make([]float64, 0, vectorBlockSize)
		}
	}
	evalSpecVal := func(sp vectorAggSpec, raw []byte) (any, error) {
		if sp.colIdx >= 0 {
			return DecodeColumn(s, sp.colIdx, raw)
		}
		return evalRowExpr(sp.expr, s, raw, ctx.params)
	}
	flush := func() {
		for i, sp := range specs {
			switch sp.op {
			case "COUNT":
				continue
			case "SUM", "AVG":
				if accs[i].intCol {
					accs[i].sumI = append(accs[i].sumI, vectorSumIntLANES(colInts[i]))
					colInts[i] = colInts[i][:0]
				} else {
					accs[i].sumF = append(accs[i].sumF, vectorSumFloatLANES(colVals[i]))
					colVals[i] = colVals[i][:0]
				}
			case "MIN", "MAX":
				vals := colVals[i]
				best := 0.0
				have := false
				if accs[i].intCol {
					b := int64(0)
					h := false
					for _, v := range colInts[i] {
						if !h {
							b = v
							h = true
						} else if (sp.op == "MIN" && v < b) || (sp.op == "MAX" && v > b) {
							b = v
						}
					}
					colInts[i] = colInts[i][:0]
					if h {
						if !accs[i].haveMin {
							accs[i].bestI = b
							accs[i].bestF = float64(b)
							accs[i].haveMin = true
						} else if (sp.op == "MIN" && b < accs[i].bestI) || (sp.op == "MAX" && b > accs[i].bestI) {
							accs[i].bestI = b
							accs[i].bestF = float64(b)
						}
					}
					continue
				}
				if len(vals) > 0 {
					best = vectorMinMaxLANES(vals, sp.op == "MAX")
					have = true
				}
				colVals[i] = colVals[i][:0]
				if have {
					if !accs[i].haveMin {
						accs[i].bestF = best
						accs[i].haveMin = true
					} else if (sp.op == "MIN" && best < accs[i].bestF) || (sp.op == "MAX" && best > accs[i].bestF) {
						accs[i].bestF = best
					}
				}
			}
		}
	}
	var blockN uint64
	pending := 0
	processRow := func(slot uint64, raw []byte) error {
		blockN++
		if blockN&255 == 0 {
			if err := ctx.checkBudgetNow(); err != nil {
				return err
			}
		}
		if raw[0] != StatusLive {
			return nil
		}
		if where != nil {
			v, err := where(raw)
			if err != nil {
				return err
			}
			if v != 1 {
				return nil
			}
		}
		for i, sp := range specs {
			if sp.op == "COUNT" {
				if sp.star {
					accs[i].count++
				} else {
					v, err := evalSpecVal(sp, raw)
					if err != nil {
						return err
					}
					if v != nil {
						accs[i].count++
					}
				}
				continue
			}
			v, err := evalSpecVal(sp, raw)
			if err != nil {
				return err
			}
			if v == nil {
				continue
			}
			if accs[i].intCol {
				n, ok := intSQL(v)
				if !ok {
					f, _ := floatSQL(v)
					n = int64(f)
				}
				colInts[i] = append(colInts[i], n)
			} else {
				f, ok := floatSQL(v)
				if !ok {
					continue
				}
				colVals[i] = append(colVals[i], f)
			}
			accs[i].count++
		}
		pending++
		if pending >= vectorBlockSize {
			flush()
			pending = 0
		}
		return nil
	}
	var accessPlan *Plan
	if sel.Where != nil && ctx.db != nil {
		accessPlan = ctx.db.tableAccessPlan(name, sel.Where, nil, ctx.params)
	}
	coveringOK := false
	if accessPlan != nil {
		needed := selectReferencedColumns(sel)
		coveringOK = indexColumnsCover(planIndexCols(accessPlan), needed)
	}
	var scanErr error
	if coveringOK {
		entries, ok, cerr := ctx.db.coveringPlanEntries(accessPlan, ctx.params)
		if cerr != nil {
			return nil, true, cerr
		}
		if ok {
			cols := planIndexCols(accessPlan)
			buf := make([]byte, s.RowWidth)
			for _, ent := range entries {
				raw, berr := buildCoveringRawRow(s, cols, ent.vals, buf)
				if berr != nil {
					return nil, true, berr
				}
				if perr := processRow(ent.slot, raw); perr != nil {
					scanErr = perr
					break
				}
			}
		} else {
			coveringOK = false
		}
	}
	if !coveringOK {
		scanFn := t.Scan
		if accessPlan != nil {
			scanFn = func(fn func(slot uint64, raw []byte) error) error {
				return ctx.db.scanPlanRows(accessPlan, ctx.params, fn)
			}
		}
		scanErr = scanFn(processRow)
	}
	if scanErr != nil {
		return nil, true, scanErr
	}
	flush()
	row := make([]any, len(specs))
	cols := make([]relColumn, len(specs))
	typeSource := &relation{cols: schemaRelColumnsFor(s, s.Name, nil)}
	for i, sp := range specs {
		cols[i] = relColumn{Name: sp.name}
		if t, ok := averageColumnType(ctx.db, typeSource, items[i].Expr); ok {
			cols[i].HasType = true
			cols[i].Type = t
		}
		switch sp.op {
		case "COUNT":
			row[i] = accs[i].count
		case "SUM":
			if accs[i].count == 0 {
				row[i] = nil
			} else if sp.isInt {
				var total int64
				for _, p := range accs[i].sumI {
					total += p
				}
				row[i] = total
			} else {
				var total float64
				for _, p := range accs[i].sumF {
					total += p
				}
				row[i] = total
			}
		case "AVG":
			if accs[i].count == 0 {
				row[i] = nil
			} else if sp.isInt {
				var total int64
				for _, p := range accs[i].sumI {
					total += p
				}
				inc := ctx.db.divPrecisionIncrement()
				if avg, ok := decimalDivision(decimalFromScaled(total, 0), decimalFromScaled(accs[i].count, 0), inc); ok {
					row[i] = avg
					if !cols[i].HasType {
						cols[i].HasType = true
						cols[i].Type = ColumnType{Kind: TypeDecimal, Precision: 19 + inc, Scale: inc}
					}
				} else {
					row[i] = float64(total) / float64(accs[i].count)
				}
			} else {
				var total float64
				for _, p := range accs[i].sumF {
					total += p
				}
				row[i] = total / float64(accs[i].count)
			}
		case "MIN", "MAX":
			if !accs[i].haveMin {
				row[i] = nil
			} else if sp.isInt {
				row[i] = accs[i].bestI
			} else {
				row[i] = accs[i].bestF
			}
		}
	}
	if sel.Offset != nil && *sel.Offset > 0 {
		row = nil
	}
	if sel.Limit != nil && *sel.Limit <= 0 {
		row = nil
	}
	if ctx.db != nil && ctx.db.core != nil {
		ctx.db.core.vectorScans.Add(1)
	}
	rows := [][]any{}
	if row != nil {
		rows = append(rows, row)
	}
	return &relation{cols: cols, rows: rows}, true, nil
}

func intLikeNumericType(t ColumnType) bool {
	switch t.Kind {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeBigInt, TypeYear:
		return true
	}
	return false
}

// VectorScanCount returns how many queries used the vectorized aggregate kernel.
func (db *DB) VectorScanCount() int64 { return db.core.vectorScans.Load() }

// ParallelWindowCount returns how many window queries used the parallel path.
func (db *DB) ParallelWindowCount() int64 { return db.core.parallelWindows.Load() }
