package mkddb

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb/query"
)

func dedupeWindowFuncs(in []*query.FuncCall) []*query.FuncCall {
	seen := map[*query.FuncCall]bool{}
	out := make([]*query.FuncCall, 0, len(in))
	for _, fc := range in {
		if fc == nil || seen[fc] {
			continue
		}
		seen[fc] = true
		out = append(out, fc)
	}
	return out
}

func resolveWindowSpec(spec *query.WindowSpec, defs map[string]*query.WindowSpec) (*query.WindowSpec, error) {
	if spec == nil {
		return nil, fmt.Errorf("missing window specification")
	}
	visited := map[string]bool{}
	var resolve func(s *query.WindowSpec) (*query.WindowSpec, error)
	resolve = func(s *query.WindowSpec) (*query.WindowSpec, error) {
		if s == nil {
			return nil, fmt.Errorf("missing window specification")
		}
		out := &query.WindowSpec{}
		if s.Ref != "" {
			key := strings.ToLower(s.Ref)
			if visited[key] {
				return nil, fmt.Errorf("circular window reference %q", s.Ref)
			}
			visited[key] = true
			base, ok := defs[key]
			if !ok {
				return nil, fmt.Errorf("unknown window %q", s.Ref)
			}
			resolvedBase, err := resolve(base)
			if err != nil {
				return nil, err
			}
			out.PartitionBy = append(out.PartitionBy, resolvedBase.PartitionBy...)
			out.OrderBy = append(out.OrderBy, resolvedBase.OrderBy...)
			out.Unit = resolvedBase.Unit
			out.Frame = append(out.Frame, resolvedBase.Frame...)
			delete(visited, key)
		}
		if len(s.PartitionBy) > 0 {
			out.PartitionBy = append([]query.Expr(nil), s.PartitionBy...)
		}
		if len(s.OrderBy) > 0 {
			out.OrderBy = append([]query.OrderItem(nil), s.OrderBy...)
		}
		if s.Unit != "" || len(s.Frame) > 0 {
			out.Unit = s.Unit
			out.Frame = append([]string(nil), s.Frame...)
		}
		return out, nil
	}
	return resolve(spec)
}

func windowKeyEqual(a, b []any) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		c, n, err := compareSQL(a[i], b[i])
		if err != nil {
			return false
		}
		if n {
			if a[i] != nil || b[i] != nil {
				return false
			}
			continue
		}
		if c != 0 {
			return false
		}
	}
	return true
}

func windowOrderExpr(o query.OrderItem) query.Expr {
	if o.Expr != nil {
		return o.Expr
	}
	return &query.ColumnRef{Name: o.Column}
}

func evalWindowForEnv(env *evalCtx, e query.Expr) (any, error) {
	cp := *env
	cp.windowResults = nil
	cp.rowIndex = -1
	cp.aliases = nil
	return evalE(&cp, e)
}

func computeWindowResults(candidates []*evalCtx, funcs []*query.FuncCall, defs map[string]*query.WindowSpec) (map[*query.FuncCall][]any, error) {
	results := map[*query.FuncCall][]any{}
	if len(candidates) == 0 {
		for _, fc := range funcs {
			results[fc] = nil
		}
		return results, nil
	}
	for _, fc := range funcs {
		spec, err := resolveWindowSpec(fc.Over, defs)
		if err != nil {
			return nil, err
		}
		vals := make([]any, len(candidates))
		// Partition.
		partMap := map[string][]int{}
		partKeys := map[string]string{}
		order := []string{}
		for ci, env := range candidates {
			kvals := make([]any, len(spec.PartitionBy))
			for i, pe := range spec.PartitionBy {
				v, err := evalWindowForEnv(env, pe)
				if err != nil {
					return nil, err
				}
				kvals[i] = v
			}
			k := valuesEqualKey(kvals)
			if _, ok := partMap[k]; !ok {
				order = append(order, k)
				partKeys[k] = k
			}
			partMap[k] = append(partMap[k], ci)
		}
		for _, pk := range order {
			idxs := partMap[pk]
			n := len(idxs)
			orderKeys := make([][]any, n)
			orderTypes := make([]ColumnType, len(spec.OrderBy))
			for k, o := range spec.OrderBy {
				orderTypes[k] = resolveSortExprType(nil, nil, candidates, windowOrderExpr(o))
			}
			for pos, ci := range idxs {
				if len(spec.OrderBy) > 0 {
					keys := make([]any, len(spec.OrderBy))
					for ki, o := range spec.OrderBy {
						v, err := evalWindowForEnv(candidates[ci], windowOrderExpr(o))
						if err != nil {
							return nil, err
						}
						if isEnumOrSetType(orderTypes[ki]) {
							v = coerceEnumSortKey(orderTypes[ki], v)
						}
						keys[ki] = v
					}
					orderKeys[pos] = keys
				}
			}
			if len(spec.OrderBy) > 0 {
				orderColls := make([]string, len(spec.OrderBy))
				for k, o := range spec.OrderBy {
					if c, err := candidates[idxs[0]].collationFor(windowOrderExpr(o)); err == nil {
						orderColls[k] = c
					}
				}
				// Sort positions together with original candidate indices.
				perm := make([]int, n)
				for i := range perm {
					perm[i] = i
				}
				sort.SliceStable(perm, func(i, j int) bool {
					ki, kj := orderKeys[perm[i]], orderKeys[perm[j]]
					for k, o := range spec.OrderBy {
						cmp, hn, err := compareSQLWithCollation(ki[k], kj[k], orderColls[k])
						if err != nil {
							return false
						}
						if hn {
							if ki[k] == nil && kj[k] == nil {
								continue
							}
							if ki[k] == nil {
								return !o.Desc
							}
							return o.Desc
						}
						if cmp != 0 {
							if o.Desc {
								return cmp > 0
							}
							return cmp < 0
						}
					}
					return false
				})
				newIdxs := make([]int, n)
				newKeys := make([][]any, n)
				for i, p := range perm {
					newIdxs[i] = idxs[p]
					newKeys[i] = orderKeys[p]
				}
				idxs = newIdxs
				orderKeys = newKeys
			}
			// Peer groups, ranks.
			rank := make([]int, n)
			dense := make([]int, n)
			peerStart := make([]int, n)
			peerEnd := make([]int, n)
			curRank, curDense := 1, 1
			for i := 0; i < n; {
				j := i + 1
				for j < n && windowKeyEqual(orderKeys[i], orderKeys[j]) {
					j++
				}
				for k := i; k < j; k++ {
					rank[k] = curRank
					dense[k] = curDense
					peerStart[k] = i
					peerEnd[k] = j - 1
				}
				curRank += j - i
				curDense++
				i = j
			}
			name := strings.ToUpper(fc.Name)
			for pos, ci := range idxs {
				env := candidates[ci]
				var val any
				var err error
				switch name {
				case "ROW_NUMBER":
					val = int64(pos + 1)
				case "RANK":
					val = int64(rank[pos])
				case "DENSE_RANK":
					val = int64(dense[pos])
				case "PERCENT_RANK":
					if n == 1 {
						val = float64(0)
					} else {
						val = float64(rank[pos]-1) / float64(n-1)
					}
				case "CUME_DIST":
					val = float64(peerEnd[pos]+1) / float64(n)
				case "NTILE":
					if len(fc.Args) != 1 {
						return nil, fmt.Errorf("NTILE requires 1 argument")
					}
					av, err := evalWindowForEnv(env, fc.Args[0])
					if err != nil {
						return nil, err
					}
					nt, ok := intSQL(av)
					if !ok || nt <= 0 {
						return nil, fmt.Errorf("NTILE requires a positive integer")
					}
					val = int64(ntileBucket(pos, n, int(nt)))
				case "LAG", "LEAD":
					if len(fc.Args) < 1 {
						return nil, fmt.Errorf("%s requires at least 1 argument", name)
					}
					offset := int64(1)
					if len(fc.Args) >= 2 {
						ov, err := evalWindowForEnv(env, fc.Args[1])
						if err != nil {
							return nil, err
						}
						if o2, ok := intSQL(ov); ok {
							offset = o2
						}
					}
					target := pos + int(offset)
					if name == "LAG" {
						target = pos - int(offset)
					}
					if target < 0 || target >= n {
						if len(fc.Args) >= 3 {
							val, err = evalWindowForEnv(env, fc.Args[2])
							if err != nil {
								return nil, err
							}
						} else {
							val = nil
						}
					} else {
						val, err = evalWindowForEnv(candidates[idxs[target]], fc.Args[0])
						if err != nil {
							return nil, err
						}
					}
				case "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
					if len(fc.Args) < 1 {
						return nil, fmt.Errorf("%s requires at least 1 argument", name)
					}
					lo, hi := windowFrameBounds(spec, pos, n, orderKeys, peerStart, peerEnd, env)
					chosen := lo
					switch name {
					case "FIRST_VALUE":
						chosen = lo
					case "LAST_VALUE":
						chosen = hi
					case "NTH_VALUE":
						if len(fc.Args) < 2 {
							return nil, fmt.Errorf("NTH_VALUE requires 2 arguments")
						}
						nv, err := evalWindowForEnv(env, fc.Args[1])
						if err != nil {
							return nil, err
						}
						nn, ok := intSQL(nv)
						if !ok || nn <= 0 {
							val = nil
							break
						}
						chosen = lo + int(nn) - 1
					}
					if chosen < lo || chosen > hi || chosen < 0 || chosen >= n {
						val = nil
					} else if strings.EqualFold(fc.NullTreatment, "IGNORE NULLS") {
						type frameVal struct {
							pos int
							val any
						}
						var nonNull []frameVal
						start, end, step := lo, hi, 1
						if name == "LAST_VALUE" {
							start, end, step = hi, lo, -1
						}
						for p := start; ; p += step {
							if step > 0 && p > end {
								break
							}
							if step < 0 && p < end {
								break
							}
							v, err := evalWindowForEnv(candidates[idxs[p]], fc.Args[0])
							if err != nil {
								return nil, err
							}
							if v != nil {
								nonNull = append(nonNull, frameVal{pos: p, val: v})
							}
						}
						if name == "NTH_VALUE" {
							nv, err := evalWindowForEnv(env, fc.Args[1])
							if err != nil {
								return nil, err
							}
							nn, ok := intSQL(nv)
							if !ok || nn <= 0 || int(nn) > len(nonNull) {
								val = nil
							} else {
								val = nonNull[nn-1].val
							}
						} else if len(nonNull) > 0 {
							val = nonNull[0].val
						} else {
							val = nil
						}
					} else {
						val, err = evalWindowForEnv(candidates[idxs[chosen]], fc.Args[0])
						if err != nil {
							return nil, err
						}
					}
				default:
					if !funcIsAggregate(name) {
						return nil, fmt.Errorf("unsupported window function %s", fc.Name)
					}
					positions := windowFramePositions(spec, pos, n, orderKeys, peerStart, peerEnd, env)
					if len(positions) == 0 {
						val, err = evalWindowAggregateEmpty(name)
					} else {
						frameEnvs := make([]*evalCtx, 0, len(positions))
						for _, p := range positions {
							frameEnvs = append(frameEnvs, candidates[idxs[p]])
						}
						val, err = evalWindowAggregate(fc, frameEnvs)
					}
					if err != nil {
						return nil, err
					}
				}
				if err != nil {
					return nil, err
				}
				vals[ci] = val
			}
		}
		results[fc] = vals
	}
	return results, nil
}

func ntileBucket(pos, total, buckets int) int {
	if buckets >= total {
		return pos + 1
	}
	base := total / buckets
	rem := total % buckets
	// first rem buckets have base+1 rows.
	if pos < rem*(base+1) {
		return pos/(base+1) + 1
	}
	return rem + (pos-rem*(base+1))/base + 1
}

func evalWindowAggregateEmpty(name string) (any, error) {
	switch strings.ToUpper(name) {
	case "COUNT", "BIT_OR", "BIT_XOR":
		return int64(0), nil
	case "BIT_AND":
		return int64(-1), nil
	default:
		return nil, nil
	}
}

func evalWindowAggregate(fc *query.FuncCall, frameEnvs []*evalCtx) (any, error) {
	name := strings.ToUpper(fc.Name)
	evalArg := func(env *evalCtx, i int) (any, error) {
		if i >= len(fc.Args) {
			return nil, nil
		}
		return evalWindowForEnv(env, fc.Args[i])
	}
	switch name {
	case "COUNT":
		if fc.Star {
			return int64(len(frameEnvs)), nil
		}
		seen := map[string]bool{}
		var cnt int64
		for _, env := range frameEnvs {
			if fc.Distinct {
				vals := make([]any, 0, len(fc.Args))
				hasNull := false
				for i := range fc.Args {
					v, err := evalArg(env, i)
					if err != nil {
						return nil, err
					}
					if v == nil {
						hasNull = true
					}
					vals = append(vals, v)
				}
				if hasNull {
					continue
				}
				k := valuesEqualKey(vals)
				if seen[k] {
					continue
				}
				seen[k] = true
				cnt++
				continue
			}
			allOK := true
			for i := range fc.Args {
				v, err := evalArg(env, i)
				if err != nil {
					return nil, err
				}
				if v == nil {
					allOK = false
					break
				}
			}
			if allOK {
				cnt++
			}
		}
		return cnt, nil
	case "SUM", "AVG", "MIN", "MAX":
		if len(fc.Args) != 1 {
			return nil, fmt.Errorf("%s requires 1 argument", name)
		}
		var argType ColumnType
		if len(frameEnvs) > 0 {
			if t, ok := exprColumnType(frameEnvs[0], fc.Args[0]); ok {
				argType = t
			}
		}
		enumArg := isEnumOrSetType(argType)
		var sumF float64
		var sumI int64
		allInt := true
		cnt := int64(0)
		var best any
		seen := map[string]bool{}
		for _, env := range frameEnvs {
			v, err := evalArg(env, 0)
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			if fc.Distinct {
				k := valuesEqualKey([]any{v})
				if seen[k] {
					continue
				}
				seen[k] = true
			}
			switch name {
			case "MIN", "MAX":
				if best == nil {
					best = v
				} else if c, n, err := compareSQL(v, best); err == nil && !n {
					if (name == "MIN" && c < 0) || (name == "MAX" && c > 0) {
						best = v
					}
				}
			default:
				if enumArg {
					if nv, ok := enumNumericValue(argType, v); ok {
						v = nv
					}
				}
				f, ok := floatSQL(v)
				if !ok {
					continue
				}
				sumF += f
				if i, ok := intSQL(v); ok && isIntValue(v) {
					sumI += i
				} else {
					allInt = false
				}
				cnt++
			}
		}
		if name == "MIN" || name == "MAX" {
			return best, nil
		}
		if cnt == 0 {
			return nil, nil
		}
		if name == "AVG" {
			return sumF / float64(cnt), nil
		}
		if allInt {
			return sumI, nil
		}
		return sumF, nil
	case "GROUP_CONCAT":
		sep := fc.Separator
		if sep == "" {
			sep = ","
		}
		seen := map[string]bool{}
		var parts []string
		for _, env := range frameEnvs {
			var rowParts []string
			allNull := true
			for i := range fc.Args {
				v, err := evalArg(env, i)
				if err != nil {
					return nil, err
				}
				if v == nil {
					rowParts = append(rowParts, "")
					continue
				}
				allNull = false
				rowParts = append(rowParts, stringSQL(v))
			}
			if allNull {
				continue
			}
			s := strings.Join(rowParts, "")
			if fc.Distinct {
				if seen[s] {
					continue
				}
				seen[s] = true
			}
			parts = append(parts, s)
		}
		if len(parts) == 0 {
			return nil, nil
		}
		return strings.Join(parts, sep), nil
	case "BIT_AND", "BIT_OR", "BIT_XOR":
		var acc uint64
		if name == "BIT_AND" {
			acc = ^uint64(0)
		}
		cnt := 0
		for _, env := range frameEnvs {
			v, err := evalArg(env, 0)
			if err != nil {
				return nil, err
			}
			if v == nil {
				continue
			}
			n, _ := intSQL(v)
			u := uint64(n)
			switch name {
			case "BIT_AND":
				acc &= u
			case "BIT_OR":
				acc |= u
			case "BIT_XOR":
				acc ^= u
			}
			cnt++
		}
		if cnt == 0 {
			if name == "BIT_AND" {
				return int64(-1), nil
			}
			return int64(0), nil
		}
		return int64(acc), nil
	case "JSON_ARRAYAGG":
		var arr []any
		for _, env := range frameEnvs {
			v, err := evalArg(env, 0)
			if err != nil {
				return nil, err
			}
			arr = append(arr, jsonArgValue(env, fc, 0, v))
		}
		return jsonMarshalMySQL(arr), nil
	case "JSON_OBJECTAGG":
		obj := map[string]any{}
		for _, env := range frameEnvs {
			k, err := evalArg(env, 0)
			if err != nil {
				return nil, err
			}
			if k == nil {
				return nil, &mysqlDiagnosticError{code: 3158, state: "22032", message: "JSON documents may not contain NULL member names."}
			}
			v, err := evalArg(env, 1)
			if err != nil {
				return nil, err
			}
			obj[stringSQL(k)] = jsonArgValue(env, fc, 1, v)
		}
		return jsonMarshalMySQL(obj), nil
	case "ANY_VALUE":
		if len(frameEnvs) == 0 {
			return nil, nil
		}
		return evalArg(frameEnvs[0], 0)
	}
	return nil, fmt.Errorf("unsupported window aggregate %s", name)
}

func frameExcludeMode(spec *query.WindowSpec) string {
	toks := make([]string, len(spec.Frame))
	for i, t := range spec.Frame {
		toks[i] = strings.ToUpper(t)
	}
	for i := 0; i < len(toks); i++ {
		if toks[i] == "EXCLUDE" && i+1 < len(toks) {
			rest := strings.Join(toks[i+1:], " ")
			switch {
			case strings.HasPrefix(rest, "CURRENT ROW"):
				return "CURRENT ROW"
			case strings.HasPrefix(rest, "GROUP"):
				return "GROUP"
			case strings.HasPrefix(rest, "TIES"):
				return "TIES"
			case strings.HasPrefix(rest, "NO OTHERS"):
				return "NO OTHERS"
			}
			return "NO OTHERS"
		}
	}
	return ""
}

func windowFramePositions(spec *query.WindowSpec, pos, n int, orderKeys [][]any, peerStart, peerEnd []int, env *evalCtx) []int {
	lo, hi := windowFrameBounds(spec, pos, n, orderKeys, peerStart, peerEnd, env)
	if lo > hi || n == 0 {
		return nil
	}
	mode := frameExcludeMode(spec)
	positions := make([]int, 0, hi-lo+1)
	for p := lo; p <= hi; p++ {
		switch mode {
		case "CURRENT ROW":
			if p == pos {
				continue
			}
		case "GROUP":
			if p >= peerStart[pos] && p <= peerEnd[pos] {
				continue
			}
		case "TIES":
			if p != pos && p >= peerStart[pos] && p <= peerEnd[pos] {
				continue
			}
		}
		positions = append(positions, p)
	}
	return positions
}

func addIntervalToTime(tm time.Time, off int64, unit string) time.Time {
	switch strings.ToUpper(unit) {
	case "MICROSECOND":
		return tm.Add(time.Duration(off) * time.Microsecond)
	case "SECOND":
		return tm.Add(time.Duration(off) * time.Second)
	case "MINUTE":
		return tm.Add(time.Duration(off) * time.Minute)
	case "HOUR":
		return tm.Add(time.Duration(off) * time.Hour)
	case "DAY":
		return tm.AddDate(0, 0, int(off))
	case "WEEK":
		return tm.AddDate(0, 0, int(off)*7)
	case "MONTH":
		return tm.AddDate(0, int(off), 0)
	case "QUARTER":
		return tm.AddDate(0, int(off)*3, 0)
	case "YEAR":
		return tm.AddDate(int(off), 0, 0)
	}
	return tm.Add(time.Duration(off) * time.Second)
}

func windowFrameBounds(spec *query.WindowSpec, pos, n int, orderKeys [][]any, peerStart, peerEnd []int, env *evalCtx) (int, int) {
	if len(spec.Frame) == 0 {
		if len(spec.OrderBy) == 0 {
			return 0, n - 1
		}
		// RANGE UNBOUNDED PRECEDING .. CURRENT ROW includes peers.
		return 0, peerEnd[pos]
	}
	// Strip EXCLUDE clause tokens before parsing frame bounds.
	frameToks := make([]string, 0, len(spec.Frame))
	for _, t := range spec.Frame {
		if strings.EqualFold(t, "EXCLUDE") {
			break
		}
		frameToks = append(frameToks, strings.ToUpper(t))
	}
	tokens := make([]string, 0, len(frameToks))
	for _, t := range frameToks {
		tokens = append(tokens, strings.ToUpper(t))
	}
	isRange := strings.EqualFold(spec.Unit, "RANGE")
	isGroups := strings.EqualFold(spec.Unit, "GROUPS")
	// Split BETWEEN start AND end, or single bound.
	var startToks, endToks []string
	if len(tokens) > 0 && tokens[0] == "BETWEEN" {
		ai := -1
		for i := 1; i < len(tokens); i++ {
			if tokens[i] == "AND" {
				ai = i
				break
			}
		}
		if ai > 0 {
			startToks = tokens[1:ai]
			endToks = tokens[ai+1:]
		} else {
			startToks = tokens[1:]
		}
	} else {
		startToks = tokens
		endToks = []string{"CURRENT", "ROW"}
	}
	bound := func(toks []string, isStart bool) int {
		if len(toks) == 0 {
			if isStart {
				return 0
			}
			return n - 1
		}
		joined := strings.Join(toks, " ")
		switch {
		case strings.HasPrefix(joined, "UNBOUNDED PRECEDING"):
			return 0
		case strings.HasPrefix(joined, "UNBOUNDED FOLLOWING"):
			return n - 1
		case strings.HasPrefix(joined, "CURRENT ROW"):
			if isRange || isGroups {
				if isStart {
					return peerStart[pos]
				}
				return peerEnd[pos]
			}
			return pos
		}
		// RANGE INTERVAL <n> <unit> PRECEDING/FOLLOWING for temporal order keys.
		if isRange && len(spec.OrderBy) == 1 && len(orderKeys) > pos {
			intervalPos := -1
			for i, t := range toks {
				if t == "INTERVAL" {
					intervalPos = i
					break
				}
			}
			if intervalPos >= 0 && intervalPos+2 < len(toks) {
				off, perr := strconv.ParseInt(toks[intervalPos+1], 10, 64)
				unit := strings.Trim(toks[intervalPos+2], "'\"")
				following := false
				for _, t := range toks {
					if t == "PRECEDING" {
						following = false
						break
					}
					if t == "FOLLOWING" {
						following = true
						break
					}
				}
				if perr == nil {
					curT, tok := parseTimeSQL(orderKeys[pos][0])
					if tok {
						if !following {
							off = -off
						}
						target := addIntervalToTime(curT, off, unit)
						if isStart {
							lo := 0
							for p := 0; p < n; p++ {
								v, ok := parseTimeSQL(orderKeys[p][0])
								if ok && !v.Before(target) {
									lo = p
									break
								}
							}
							return lo
						}
						hi := n - 1
						for p := n - 1; p >= 0; p-- {
							v, ok := parseTimeSQL(orderKeys[p][0])
							if ok && !v.After(target) {
								hi = p
								break
							}
						}
						return hi
					}
				}
			}
		}
		if isGroups {
			off, perr := strconv.ParseInt(toks[0], 10, 64)
			if perr != nil && len(toks) > 0 {
				off, perr = strconv.ParseInt(toks[len(toks)-2], 10, 64)
			}
			following := false
			for _, t := range toks {
				if t == "FOLLOWING" {
					following = true
				}
			}
			if perr == nil {
				p := pos
				steps := int(off)
				for s := 0; s < steps; s++ {
					if following {
						if peerEnd[p] >= n-1 {
							p = n
							break
						}
						p = peerEnd[p] + 1
					} else {
						if peerStart[p] <= 0 {
							p = -1
							break
						}
						p = peerStart[p] - 1
					}
				}
				if p < 0 {
					if isStart {
						return 0
					}
					return -1
				}
				if p >= n {
					if isStart {
						return n
					}
					return n - 1
				}
				if isStart {
					return peerStart[p]
				}
				return peerEnd[p]
			}
		}
		// <N> PRECEDING / FOLLOWING
		for i, t := range toks {
			if t == "PRECEDING" || t == "FOLLOWING" {
				numStr := ""
				for j := i - 1; j >= 0; j-- {
					if strings.HasPrefix(toks[j], "'") || strings.HasPrefix(toks[j], "\"") {
						numStr = strings.Trim(toks[j], "'\"")
						break
					}
					if _, err := strconv.ParseFloat(toks[j], 64); err == nil {
						numStr = toks[j]
						break
					}
				}
				if numStr == "" && i > 0 {
					numStr = toks[0]
				}
				off, err := strconv.ParseInt(numStr, 10, 64)
				if err != nil {
					off = int64(pos)
				}
				if isRange && len(spec.OrderBy) == 1 && len(orderKeys) > pos {
					cur, ok := floatSQL(orderKeys[pos][0])
					if ok {
						delta := float64(off)
						if t == "PRECEDING" {
							delta = -delta
						}
						target := cur + delta
						if isStart {
							lo := 0
							for p := 0; p < n; p++ {
								v, ok := floatSQL(orderKeys[p][0])
								if ok && v >= target {
									lo = p
									break
								}
							}
							return lo
						}
						hi := n - 1
						for p := n - 1; p >= 0; p-- {
							v, ok := floatSQL(orderKeys[p][0])
							if ok && v <= target {
								hi = p
								break
							}
						}
						return hi
					}
				}
				delta := int(off)
				if t == "PRECEDING" {
					delta = -delta
				}
				return pos + delta
			}
		}
		if isStart {
			return 0
		}
		return n - 1
	}
	lo := bound(startToks, true)
	hi := bound(endToks, false)
	if lo < 0 {
		lo = 0
	}
	if hi >= n {
		hi = n - 1
	}
	return lo, hi
}
