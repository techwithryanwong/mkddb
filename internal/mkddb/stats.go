package mkddb

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// MCVEntry is a most-common-value frequency entry.
type MCVEntry struct {
	Value any    `json:"value"`
	Count uint64 `json:"count"`
}

// HistBucket is one equi-depth histogram bucket [Lo, Hi] with Count rows.
type HistBucket struct {
	Lo    any    `json:"lo"`
	Hi    any    `json:"hi"`
	Count uint64 `json:"count"`
}

// ColumnStats holds per-column statistics collected by ANALYZE TABLE:
// nulls, NDV, min/max, most-common values (MCVs) and an equi-depth histogram.
type ColumnStats struct {
	Nulls       uint64       `json:"nulls"`
	Distinct    uint64       `json:"distinct"`
	Min         any          `json:"min,omitempty"`
	Max         any          `json:"max,omitempty"`
	MCVs        []MCVEntry   `json:"mcvs,omitempty"`
	Histogram   []HistBucket `json:"histogram,omitempty"`
	Approximate bool         `json:"approximate,omitempty"`
}

// TableStats is the ANALYZE TABLE result for one table.
type TableStats struct {
	RowCount    uint64
	Columns     map[string]ColumnStats
	DataVersion uint64
}

func statsValueKey(v any) string {
	switch x := v.(type) {
	case nil:
		return "N"
	case string:
		return "string:" + x
	case []byte:
		return "B:" + string(x)
	case int64:
		return "int64:" + strconv.FormatInt(x, 10)
	case int:
		return "int:" + strconv.Itoa(x)
	case int32:
		return "int32:" + strconv.FormatInt(int64(x), 10)
	case int16:
		return "int16:" + strconv.FormatInt(int64(x), 10)
	case int8:
		return "int8:" + strconv.FormatInt(int64(x), 10)
	case uint64:
		return "uint64:" + strconv.FormatUint(x, 10)
	case uint32:
		return "uint32:" + strconv.FormatUint(uint64(x), 10)
	case uint16:
		return "uint16:" + strconv.FormatUint(uint64(x), 10)
	case uint8:
		return "uint8:" + strconv.FormatUint(uint64(x), 10)
	case bool:
		if x {
			return "bool:true"
		}
		return "bool:false"
	case float64:
		return "float64:" + strconv.FormatFloat(x, 'g', -1, 64)
	case float32:
		return "float32:" + strconv.FormatFloat(float64(x), 'g', -1, 32)
	default:
		return fmt.Sprintf("%T:%v", v, v)
	}
}

const (
	statsExactRowLimit = 4096
	statsSampleTarget  = 4096
)

type statsValCount struct {
	val   any
	count uint64
}

func statsSampleHit(slot, slotCount, target uint64) bool {
	if slotCount <= target {
		return true
	}
	// SplitMix64 deterministic hash over the slot index, spread evenly without
	// aliasing periodic column patterns (slot stride sampling would alias i%2).
	z := slot + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z ^= z >> 31
	return z%slotCount < target
}

func (db *DB) analyzeTableLocked(t *Table) *TableStats {
	s := t.Schema
	cols := len(s.Columns)
	nulls := make([]uint64, cols)
	var rowCount uint64
	stats := &TableStats{Columns: make(map[string]ColumnStats, cols)}
	slotCount := t.SlotCount()
	if slotCount <= statsExactRowLimit {
		freq := make([]map[string]*statsValCount, cols)
		order := make([][]string, cols)
		for i := range freq {
			freq[i] = map[string]*statsValCount{}
		}
		_ = t.Scan(func(slot uint64, raw []byte) error {
			if raw[0] != StatusLive {
				return nil
			}
			rowCount++
			for ci := 0; ci < cols; ci++ {
				v, err := DecodeColumn(s, ci, raw)
				if err != nil {
					continue
				}
				if v == nil {
					nulls[ci]++
					continue
				}
				k := statsValueKey(v)
				if vc, ok := freq[ci][k]; ok {
					vc.count++
				} else {
					freq[ci][k] = &statsValCount{val: v, count: 1}
					order[ci] = append(order[ci], k)
				}
			}
			return nil
		})
		stats.RowCount = rowCount
		for ci := range s.Columns {
			name := strings.ToLower(s.Columns[ci].Name)
			cs := ColumnStats{Nulls: nulls[ci], Distinct: uint64(len(freq[ci]))}
			vals := make([]*statsValCount, 0, len(order[ci]))
			for _, k := range order[ci] {
				vals = append(vals, freq[ci][k])
			}
			if len(vals) > 0 {
				sort.Slice(vals, func(i, j int) bool {
					c := cmpSecondaryValue(vals[i].val, vals[j].val)
					if c != 0 {
						return c < 0
					}
					return statsValueKey(vals[i].val) < statsValueKey(vals[j].val)
				})
				cs.Min = vals[0].val
				cs.Max = vals[len(vals)-1].val
				cs.Histogram = buildHistogramFromCounts(vals)
				mcvs := append([]*statsValCount(nil), vals...)
				sort.SliceStable(mcvs, func(i, j int) bool {
					if mcvs[i].count != mcvs[j].count {
						return mcvs[i].count > mcvs[j].count
					}
					return cmpSecondaryValue(mcvs[i].val, mcvs[j].val) < 0
				})
				lim := len(mcvs)
				if lim > 10 {
					lim = 10
				}
				for _, vc := range mcvs[:lim] {
					cs.MCVs = append(cs.MCVs, MCVEntry{Value: vc.val, Count: vc.count})
				}
			}
			stats.Columns[name] = cs
		}
	} else {
		sampleFreq := make([]map[string]*statsValCount, cols)
		sampleOrder := make([][]string, cols)
		for i := range sampleFreq {
			sampleFreq[i] = map[string]*statsValCount{}
		}
		var sampled uint64
		_ = t.Scan(func(slot uint64, raw []byte) error {
			if raw[0] != StatusLive {
				return nil
			}
			rowCount++
			for ci := 0; ci < cols; ci++ {
				if columnIsNull(raw, ci) {
					nulls[ci]++
				}
			}
			if !statsSampleHit(slot, slotCount, statsSampleTarget) {
				return nil
			}
			sampled++
			for ci := 0; ci < cols; ci++ {
				v, err := DecodeColumn(s, ci, raw)
				if err != nil || v == nil {
					continue
				}
				k := statsValueKey(v)
				if sc, ok := sampleFreq[ci][k]; ok {
					sc.count++
				} else {
					sampleFreq[ci][k] = &statsValCount{val: v, count: 1}
					sampleOrder[ci] = append(sampleOrder[ci], k)
				}
			}
			return nil
		})
		stats.RowCount = rowCount
		if sampled == 0 {
			sampled = 1
		}
		for ci := range s.Columns {
			name := strings.ToLower(s.Columns[ci].Name)
			cs := ColumnStats{Nulls: nulls[ci], Approximate: true}
			vals := make([]*statsValCount, 0, len(sampleOrder[ci]))
			for _, k := range sampleOrder[ci] {
				vals = append(vals, sampleFreq[ci][k])
			}
			if len(vals) > 0 {
				sort.Slice(vals, func(i, j int) bool {
					c := cmpSecondaryValue(vals[i].val, vals[j].val)
					if c != 0 {
						return c < 0
					}
					return statsValueKey(vals[i].val) < statsValueKey(vals[j].val)
				})
				var f1, f2 uint64
				for _, vc := range vals {
					if vc.count == 1 {
						f1++
					} else if vc.count == 2 {
						f2++
					}
				}
				distinct := float64(len(vals))
				if f1 > 0 {
					if f2 > 0 {
						distinct += float64(f1*f1) / (2 * float64(f2))
					} else {
						distinct += float64(f1*(f1-1)) / 2
					}
				}
				if distinct < float64(len(vals)) {
					distinct = float64(len(vals))
				}
				if distinct > float64(rowCount) {
					distinct = float64(rowCount)
				}
				cs.Distinct = uint64(distinct + 0.5)
				if cs.Distinct == 0 {
					cs.Distinct = 1
				}
				cs.Min = vals[0].val
				cs.Max = vals[len(vals)-1].val
				approxCounts := make([]uint64, len(vals))
				scale := float64(rowCount) / float64(sampled)
				for i, vc := range vals {
					c := uint64(float64(vc.count)*scale + 0.5)
					if c == 0 {
						c = 1
					}
					approxCounts[i] = c
				}
				cs.Histogram = buildHistogramFromValues(vals, approxCounts, rowCount)
				mcvs := append([]*statsValCount(nil), vals...)
				sort.SliceStable(mcvs, func(i, j int) bool {
					if mcvs[i].count != mcvs[j].count {
						return mcvs[i].count > mcvs[j].count
					}
					return cmpSecondaryValue(mcvs[i].val, mcvs[j].val) < 0
				})
				lim := len(mcvs)
				if lim > 10 {
					lim = 10
				}
				for _, vc := range mcvs[:lim] {
					c := uint64(float64(vc.count)*scale + 0.5)
					if c == 0 {
						c = 1
					}
					cs.MCVs = append(cs.MCVs, MCVEntry{Value: vc.val, Count: c})
				}
			}
			stats.Columns[name] = cs
		}
	}
	stats.DataVersion = db.versionSnapshot()
	if db.stats == nil {
		db.stats = map[string]*TableStats{}
	}
	db.stats[strings.ToLower(s.Name)] = stats
	db.noteStatsKnown(s.Name)
	if db.core != nil {
		db.core.statsGen.Add(1)
	}
	persistTableStatsSidecar(db.dir, s, stats)
	db.compactSecondaryIndexesForTable(s.Name, false)
	return stats
}

// buildHistogramFromCounts builds up to 32 equi-depth buckets from exact
// value/count entries.
func buildHistogramFromCounts(vals []*statsValCount) []HistBucket {
	counts := make([]uint64, len(vals))
	for i, v := range vals {
		counts[i] = v.count
	}
	return buildHistogramFromValues(vals, counts, 0)
}

func buildHistogramFromValues(vals []*statsValCount, counts []uint64, totalRows uint64) []HistBucket {
	const maxBuckets = 32
	if len(vals) == 0 || len(counts) != len(vals) {
		return nil
	}
	total := totalRows
	if total == 0 {
		for _, c := range counts {
			total += c
		}
	}
	if total == 0 {
		return nil
	}
	nb := len(vals)
	if nb > maxBuckets {
		nb = maxBuckets
	}
	target := (total + uint64(nb) - 1) / uint64(nb)
	out := make([]HistBucket, 0, nb)
	var cur HistBucket
	var curCount uint64
	flush := func() {
		if curCount > 0 {
			cur.Count = curCount
			out = append(out, cur)
			cur = HistBucket{}
			curCount = 0
		}
	}
	for i, vc := range vals {
		if curCount == 0 {
			cur.Lo = vc.val
		}
		cur.Hi = vc.val
		curCount += counts[i]
		if curCount >= target && len(out) < nb-1 {
			flush()
		}
	}
	flush()
	return out
}

// SetAutoAnalyzeThreshold configures how many autocommit DML statements per
// table trigger an automatic ANALYZE refresh (0 disables auto-refresh).
func (db *DB) SetAutoAnalyzeThreshold(n int) {
	if db == nil || db.core == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	db.core.statsMu.Lock()
	db.core.autoStatsThreshold = n
	db.core.statsMu.Unlock()
	db.autoAnalyze = n > 0
}

func collectTableAliasLeaves(te query.TableExpr, out map[string]string, order *[]string) {
	switch x := te.(type) {
	case *query.TableName:
		name := cleanTableToken(x.Name)
		if name == "" || name == "dual" {
			return
		}
		alias := name
		if x.HasAlias && x.Alias != "" {
			alias = cleanTableToken(x.Alias)
		}
		if _, exists := out[alias]; !exists {
			out[alias] = name
			*order = append(*order, alias)
		}
		if alias != name {
			if _, exists := out[name]; !exists {
				out[name] = name
				*order = append(*order, name)
			}
		}
	case *query.JoinedTable:
		if x == nil {
			return
		}
		collectTableAliasLeaves(x.Left, out, order)
		collectTableAliasLeaves(x.Right, out, order)
	case *query.DerivedTable:
		if x != nil && x.HasAlias && x.Alias != "" {
			alias := cleanTableToken(x.Alias)
			if _, exists := out[alias]; !exists {
				out[alias] = ""
				*order = append(*order, alias)
			}
		}
	}
}

// autoRefreshTargetTables returns only tables modified by the statement, not
// tables merely referenced in subqueries/join filters.
func autoRefreshTargetTables(st *query.Statement) []string {
	if st == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	add := func(name string) {
		name = cleanTableToken(name)
		if name == "" || name == "dual" || seen[name] {
			return
		}
		seen[name] = true
		out = append(out, name)
	}
	switch st.Kind {
	case "insert", "replace":
		if st.Insert != nil && st.Insert.Unsupported == "" {
			add(st.Insert.Table)
		}
	case "update":
		u := st.Update
		if u == nil {
			return nil
		}
		if u.Table != "" {
			add(u.Table)
			break
		}
		if u.From == nil {
			return nil
		}
		leaves := map[string]string{}
		var order []string
		collectTableAliasLeaves(u.From, leaves, &order)
		for _, a := range u.Assignments {
			if len(a.Qualifiers) > 0 {
				q := cleanTableToken(a.Qualifiers[len(a.Qualifiers)-1])
				if tbl := leaves[q]; tbl != "" {
					add(tbl)
				}
				continue
			}
			if len(order) == 1 {
				add(leaves[order[0]])
			} else {
				for _, al := range order {
					add(leaves[al])
				}
			}
		}
	case "delete":
		d := st.Delete
		if d == nil {
			return nil
		}
		if d.Table != "" {
			add(d.Table)
			break
		}
		if len(d.Targets) > 0 {
			leaves := map[string]string{}
			var order []string
			collectTableAliasLeaves(d.FromTables, leaves, &order)
			for _, tg := range d.Targets {
				q := cleanTableToken(strings.TrimSuffix(tg, ".*"))
				if tbl := leaves[q]; tbl != "" {
					add(tbl)
				}
			}
		}
		if d.Using && d.UsingTarget != nil {
			leaves := map[string]string{}
			var order []string
			collectTableAliasLeaves(d.UsingTarget, leaves, &order)
			for _, al := range order {
				add(leaves[al])
			}
		}
	}
	return out
}

func (db *DB) noteStatsKnown(table string) {
	if db != nil && db.core != nil && table != "" {
		db.core.autoStatsKnown.Store(strings.ToLower(table), struct{}{})
	}
}

func (db *DB) forgetStatsKnown(table string) {
	if db != nil && db.core != nil && table != "" {
		db.core.autoStatsKnown.Delete(strings.ToLower(table))
	}
}

func (db *DB) statsKnownFor(table string) bool {
	if db == nil || db.core == nil || table == "" {
		return false
	}
	_, ok := db.core.autoStatsKnown.Load(strings.ToLower(table))
	return ok
}

// autoRefreshSingleTable returns the target table for the common direct
// INSERT/UPDATE/DELETE forms without building the multi-table target map.
func autoRefreshSingleTable(st *query.Statement) (string, bool) {
	var raw string
	switch st.Kind {
	case "insert", "replace":
		if st.Insert != nil && st.Insert.Unsupported == "" {
			raw = st.Insert.Table
		}
	case "update":
		if st.Update != nil {
			raw = st.Update.Table
		}
	case "delete":
		if st.Delete != nil {
			raw = st.Delete.Table
		}
	}
	if raw == "" {
		return "", false
	}
	name := cleanTableToken(raw)
	if name == "" || name == "dual" {
		return "", false
	}
	return name, true
}

func (db *DB) autoAnalyzeTables(need []string) {
	db.catMu.Lock()
	defer db.catMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, tb := range need {
		if tb == "" {
			continue
		}
		if db.stats != nil {
			if _, has := db.stats[strings.ToLower(tb)]; has {
				// Statistics already exist (persisted from prepare/ANALYZE or a
				// prior auto-refresh). Avoid paying a full table scan inside the
				// timed write path on every threshold window; explicit ANALYZE
				// TABLE still refreshes them on demand.
				db.noteStatsKnown(tb)
				continue
			}
		}
		if t := db.tableOrNil(tb); t != nil {
			db.analyzeTableLocked(t)
		}
	}
}

// autoRefreshStats increments per-table write counters after an autocommit DML
// statement and runs ANALYZE when the configured threshold is reached.
func (db *DB) autoRefreshStats(st *query.Statement) {
	if db == nil || db.core == nil || !db.autoAnalyze || db.txActive || st == nil {
		return
	}
	if tb, ok := autoRefreshSingleTable(st); ok {
		if db.statsKnownFor(tb) {
			return
		}
		db.core.statsMu.Lock()
		if db.core.autoStatsThreshold <= 0 {
			db.core.statsMu.Unlock()
			return
		}
		if db.core.autoStatsPending == nil {
			db.core.autoStatsPending = map[string]int{}
		}
		db.core.autoStatsPending[tb]++
		due := db.core.autoStatsPending[tb] >= db.core.autoStatsThreshold
		if due {
			db.core.autoStatsPending[tb] = 0
		}
		db.core.statsMu.Unlock()
		if due {
			db.autoAnalyzeTables([]string{tb})
		}
		return
	}
	tables := autoRefreshTargetTables(st)
	if len(tables) == 0 {
		return
	}
	unknown := tables[:0]
	for _, tb := range tables {
		if tb == "" || db.statsKnownFor(tb) {
			continue
		}
		unknown = append(unknown, tb)
	}
	tables = unknown
	if len(tables) == 0 {
		return
	}
	db.core.statsMu.Lock()
	if db.core.autoStatsThreshold <= 0 {
		db.core.statsMu.Unlock()
		return
	}
	if db.core.autoStatsPending == nil {
		db.core.autoStatsPending = map[string]int{}
	}
	need := make([]string, 0, len(tables))
	for _, tb := range tables {
		db.core.autoStatsPending[tb]++
		if db.core.autoStatsPending[tb] >= db.core.autoStatsThreshold {
			need = append(need, tb)
			db.core.autoStatsPending[tb] = 0
		}
	}
	db.core.statsMu.Unlock()
	if len(need) == 0 {
		return
	}
	db.autoAnalyzeTables(need)
}

// AnalyzeTablesFromSQL handles ANALYZE TABLE t1, t2 (other table-admin verbs
// remain no-ops).
func (db *DB) analyzeTablesFromSQL(sql string) (bool, error) {
	up := strings.ToUpper(strings.TrimSpace(sql))
	if !strings.HasPrefix(up, "ANALYZE") {
		return false, nil
	}
	// Extract table list after the optional modifiers and TABLE keyword.
	trimmed := strings.TrimSpace(sql)
	rest := trimmed
	if idx := strings.Index(strings.ToUpper(rest), "TABLE"); idx >= 0 {
		rest = strings.TrimSpace(rest[idx+len("TABLE"):])
	} else {
		return true, nil
	}
	// Drop common ANALYZE options after the table list.
	for _, opt := range []string{" QUICK", " FAST", " MEDIUM", " EXTENDED", " CHANGED", " FOR UPGRADE", " PARTITION"} {
		if idx := strings.Index(strings.ToUpper(rest), opt); idx >= 0 {
			rest = rest[:idx]
		}
	}
	for _, part := range strings.Split(rest, ",") {
		name := cleanTableToken(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		t, err := db.table(name)
		if err != nil {
			return true, err
		}
		db.analyzeTableLocked(t)
		db.warmTableSecondaryIndexesLocked(strings.ToLower(t.Schema.Name), t.Schema)
	}
	return true, nil
}

// warmTableSecondaryIndexesLocked eagerly builds the base B+tree caches for
// every declared secondary/composite index of an analyzed table. Otherwise the
// first query touching each index pays a cold full-table scan and sort inside
// query time (often tens of milliseconds on the first statement of a corpus).
// Build errors are ignored: the normal lazy path still handles those indexes.
func (db *DB) warmTableSecondaryIndexesLocked(table string, s *Schema) {
	if db == nil || s == nil || db.isTempTable(table) {
		return
	}
	seen := map[string]bool{}
	warm := func(cols []*Column) {
		if len(cols) == 0 {
			return
		}
		key := secondaryIndexCacheKey(cols)
		if seen[key] {
			return
		}
		seen[key] = true
		db.secIdxMu.Lock()
		warmOK := false
		if m := db.secIdx[table]; m != nil {
			if c := m[key]; c != nil && c.spec == nil {
				if t := db.tableOrNil(table); t != nil {
					curSeq := t.WriteSeq()
					c.mu.RLock()
					warmOK = !c.closed && c.schemaHash == s.SchemaHash && c.colsKey == key && c.writeSeq == curSeq
					c.mu.RUnlock()
				}
			}
		}
		db.secIdxMu.Unlock()
		if warmOK {
			return
		}
		_, _ = db.secondaryIndexForLocked(table, cols)
	}
	for _, cols := range secondaryIndexes(s) {
		warm(cols)
	}
	for _, group := range compositeUniqueGroups(s) {
		warm(compositeGroupColumns(s, group))
	}
	// Warm implicit FK lookup indexes on child tables that reference this
	// table, so the first referential cascade does not pay a cold B-tree build.
	if db.cat != nil {
		warmedImplicit := map[string]bool{}
		for _, childSchema := range db.cat.Tables {
			if childSchema == nil || db.isTempTable(childSchema.Name) {
				continue
			}
			for _, fk := range childSchema.ForeignKeys {
				if strings.ToLower(cleanTableToken(fk.RefTable)) != strings.ToLower(s.Name) {
					continue
				}
				cols := db.implicitFKIndexColumnsForWarm(childSchema, fk)
				if len(cols) == 0 {
					continue
				}
				key := strings.ToLower(childSchema.Name) + "\x00" + secondaryIndexCacheKey(cols)
				if warmedImplicit[key] {
					continue
				}
				warmedImplicit[key] = true
				if db.tableOrNil(childSchema.Name) == nil {
					continue
				}
				_, _ = db.secondaryIndexForLocked(childSchema.Name, cols)
			}
		}
	}
}

// TableStats returns collected ANALYZE statistics for a table, if any.
func (db *DB) TableStats(name string) (*TableStats, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	st, ok := db.stats[strings.ToLower(name)]
	return st, ok
}
