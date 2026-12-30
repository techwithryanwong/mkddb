package mkddb

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const statsSidecarFormatVersion = 1

// tableStatsPath returns the rebuildable per-table ANALYZE statistics sidecar.
// Like the other derived sidecars (.used/.btree/.hist) it can be safely deleted
// and recreated by ANALYZE TABLE.
func tableStatsPath(dir, table string) string {
	return filepath.Join(dir, fileBase(strings.ToLower(table))+".stats")
}

// statsEncodedValue preserves the Go dynamic type of a decoded column value so
// persisted MCV/histogram bounds compare identically after a reopen. Plain JSON
// would turn int64 into float64 and []byte into a base64 string.
type statsEncodedValue struct {
	Kind      string  `json:"kind"`
	Int       int64   `json:"i,omitempty"`
	Uint      uint64  `json:"u,omitempty"`
	Float     float64 `json:"f,omitempty"`
	Bool      bool    `json:"b,omitempty"`
	Str       string  `json:"s,omitempty"`
	Bytes     []byte  `json:"x,omitempty"`
	Scaled    int64   `json:"scaled,omitempty"`
	Scale     int     `json:"scale,omitempty"`
	Precision int     `json:"precision,omitempty"`
}

func encodeStatsValue(v any) statsEncodedValue {
	switch x := v.(type) {
	case nil:
		return statsEncodedValue{Kind: "nil"}
	case int:
		return statsEncodedValue{Kind: "int64", Int: int64(x)}
	case int64:
		return statsEncodedValue{Kind: "int64", Int: x}
	case int32:
		return statsEncodedValue{Kind: "int64", Int: int64(x)}
	case int16:
		return statsEncodedValue{Kind: "int64", Int: int64(x)}
	case int8:
		return statsEncodedValue{Kind: "int64", Int: int64(x)}
	case uint:
		return statsEncodedValue{Kind: "uint64", Uint: uint64(x)}
	case uint64:
		return statsEncodedValue{Kind: "uint64", Uint: x}
	case uint32:
		return statsEncodedValue{Kind: "uint64", Uint: uint64(x)}
	case uint16:
		return statsEncodedValue{Kind: "uint64", Uint: uint64(x)}
	case uint8:
		return statsEncodedValue{Kind: "uint64", Uint: uint64(x)}
	case float64:
		return statsEncodedValue{Kind: "float64", Float: x}
	case float32:
		return statsEncodedValue{Kind: "float64", Float: float64(x)}
	case bool:
		return statsEncodedValue{Kind: "bool", Bool: x}
	case string:
		return statsEncodedValue{Kind: "string", Str: x}
	case []byte:
		return statsEncodedValue{Kind: "bytes", Bytes: append([]byte(nil), x...)}
	case Decimal:
		return statsEncodedValue{Kind: "decimal", Scaled: x.Scaled, Scale: x.Scale, Precision: x.Precision}
	default:
		return statsEncodedValue{Kind: "string", Str: fmt.Sprint(v)}
	}
}

func decodeStatsValue(v statsEncodedValue) any {
	switch v.Kind {
	case "", "nil":
		return nil
	case "int64":
		return v.Int
	case "uint64":
		return v.Uint
	case "float64":
		return v.Float
	case "bool":
		return v.Bool
	case "string":
		return v.Str
	case "bytes":
		return append([]byte(nil), v.Bytes...)
	case "decimal":
		return Decimal{Scaled: v.Scaled, Scale: v.Scale, Precision: v.Precision}
	default:
		return nil
	}
}

type persistedMCVEntry struct {
	Value statsEncodedValue `json:"value"`
	Count uint64            `json:"count"`
}

type persistedHistBucket struct {
	Lo    statsEncodedValue `json:"lo"`
	Hi    statsEncodedValue `json:"hi"`
	Count uint64            `json:"count"`
}

type persistedColumnStats struct {
	Nulls       uint64                `json:"nulls"`
	Distinct    uint64                `json:"distinct"`
	Min         statsEncodedValue     `json:"min"`
	Max         statsEncodedValue     `json:"max"`
	MCVs        []persistedMCVEntry   `json:"mcvs,omitempty"`
	Histogram   []persistedHistBucket `json:"histogram,omitempty"`
	Approximate bool                  `json:"approximate,omitempty"`
}

type persistedTableStats struct {
	RowCount    uint64                          `json:"row_count"`
	DataVersion uint64                          `json:"data_version"`
	Columns     map[string]persistedColumnStats `json:"columns"`
}

type persistedStatsSidecar struct {
	FormatVersion int                 `json:"format_version"`
	Table         string              `json:"table"`
	SchemaHash    string              `json:"schema_hash"`
	Stats         persistedTableStats `json:"stats"`
}

func encodeTableStats(st *TableStats) persistedTableStats {
	out := persistedTableStats{
		RowCount:    st.RowCount,
		DataVersion: st.DataVersion,
		Columns:     make(map[string]persistedColumnStats, len(st.Columns)),
	}
	for name, cs := range st.Columns {
		pcs := persistedColumnStats{
			Nulls:       cs.Nulls,
			Distinct:    cs.Distinct,
			Min:         encodeStatsValue(cs.Min),
			Max:         encodeStatsValue(cs.Max),
			Approximate: cs.Approximate,
		}
		for _, m := range cs.MCVs {
			pcs.MCVs = append(pcs.MCVs, persistedMCVEntry{Value: encodeStatsValue(m.Value), Count: m.Count})
		}
		for _, h := range cs.Histogram {
			pcs.Histogram = append(pcs.Histogram, persistedHistBucket{
				Lo:    encodeStatsValue(h.Lo),
				Hi:    encodeStatsValue(h.Hi),
				Count: h.Count,
			})
		}
		out.Columns[name] = pcs
	}
	return out
}

func decodeTableStats(p persistedTableStats) *TableStats {
	st := &TableStats{
		RowCount:    p.RowCount,
		DataVersion: p.DataVersion,
		Columns:     make(map[string]ColumnStats, len(p.Columns)),
	}
	for name, pcs := range p.Columns {
		cs := ColumnStats{
			Nulls:       pcs.Nulls,
			Distinct:    pcs.Distinct,
			Min:         decodeStatsValue(pcs.Min),
			Max:         decodeStatsValue(pcs.Max),
			Approximate: pcs.Approximate,
		}
		for _, m := range pcs.MCVs {
			cs.MCVs = append(cs.MCVs, MCVEntry{Value: decodeStatsValue(m.Value), Count: m.Count})
		}
		for _, h := range pcs.Histogram {
			cs.Histogram = append(cs.Histogram, HistBucket{
				Lo:    decodeStatsValue(h.Lo),
				Hi:    decodeStatsValue(h.Hi),
				Count: h.Count,
			})
		}
		st.Columns[name] = cs
	}
	return st
}

func persistTableStatsSidecar(dir string, s *Schema, st *TableStats) {
	if dir == "" || s == nil || st == nil {
		return
	}
	doc := persistedStatsSidecar{
		FormatVersion: statsSidecarFormatVersion,
		Table:         strings.ToLower(s.Name),
		SchemaHash:    s.SchemaHash,
		Stats:         encodeTableStats(st),
	}
	b, err := json.MarshalIndent(&doc, "", "  ")
	if err != nil {
		return
	}
	path := tableStatsPath(dir, s.Name)
	tmp, err := os.CreateTemp(dir, ".stats-*.tmp")
	if err != nil {
		return
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		cleanup()
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
	}
}

func loadTableStatsSidecar(dir string, s *Schema, currentVersion uint64) (*TableStats, bool) {
	if dir == "" || s == nil {
		return nil, false
	}
	b, err := os.ReadFile(tableStatsPath(dir, s.Name))
	if err != nil {
		return nil, false
	}
	var doc persistedStatsSidecar
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, false
	}
	if doc.FormatVersion != statsSidecarFormatVersion {
		return nil, false
	}
	if strings.ToLower(doc.Table) != strings.ToLower(s.Name) {
		return nil, false
	}
	if doc.SchemaHash == "" || doc.SchemaHash != s.SchemaHash {
		return nil, false
	}
	if doc.Stats.DataVersion != currentVersion {
		return nil, false
	}
	st := decodeTableStats(doc.Stats)
	if st.Columns == nil {
		st.Columns = map[string]ColumnStats{}
	}
	return st, true
}

// loadPersistedStats installs valid per-table ANALYZE sidecars during Open().
// Sidecars whose schema hash or data version no longer match are ignored and
// will be overwritten by the next ANALYZE TABLE.
func (db *DB) loadPersistedStats() {
	if db == nil || db.core == nil {
		return
	}
	if db.stats == nil {
		db.stats = map[string]*TableStats{}
	}
	version := db.core.version
	for name, t := range db.tables {
		if t == nil || t.Schema == nil || db.isTempTable(name) {
			continue
		}
		if st, ok := loadTableStatsSidecar(db.dir, t.Schema, version); ok {
			db.stats[strings.ToLower(name)] = st
			db.noteStatsKnown(name)
			db.core.statsGen.Add(1)
		}
	}
}

// preloadPersistedSecondaryIndexes mmaps valid persisted B+tree sidecars at
// Open(). Indexes are validated against the just-opened database version; once
// loaded they are maintained incrementally by the normal delta hook, so later
// writes do not make a still-valid table sidecar look stale. Without this,
// the first FK cascade or DML plan after restart sees a cold cache and falls
// back to a full table scan.
func (db *DB) preloadPersistedSecondaryIndexes() {
	if db == nil || db.core == nil {
		return
	}
	names := make([]string, 0, len(db.tables))
	for name := range db.tables {
		names = append(names, name)
	}
	// Deterministic order keeps startup I/O and mmap address reuse stable.
	sort.Strings(names)
	for _, name := range names {
		t := db.tables[name]
		if t == nil || t.Schema == nil || db.isTempTable(name) {
			continue
		}
		s := t.Schema
		seen := map[string]bool{}
		load := func(cols []*Column) {
			if len(cols) == 0 {
				return
			}
			key := secondaryIndexCacheKey(cols)
			if seen[key] {
				return
			}
			seen[key] = true
			// secondaryIndexCacheReady loads a matching persisted B-tree via
			// mmap and returns false without building when no sidecar exists.
			db.secondaryIndexCacheReady(name, cols)
		}
		for _, cols := range secondaryIndexes(s) {
			load(cols)
		}
		for _, group := range compositeUniqueGroups(s) {
			load(compositeGroupColumns(s, group))
		}
		for _, fk := range s.ForeignKeys {
			if cols := db.implicitFKIndexColumnsForWarm(s, fk); len(cols) > 0 {
				load(cols)
			}
		}
	}
}

// invalidateTableStatsLocked removes both the in-memory statistics and the
// persisted sidecar after a schema change, truncate, drop or rebuild. Caller
// holds db.mu / catalog write latch.
func (db *DB) invalidateTableStatsLocked(table string) {
	if db == nil {
		return
	}
	table = strings.ToLower(table)
	if db.stats != nil {
		delete(db.stats, table)
	}
	db.forgetStatsKnown(table)
	if db.core != nil {
		db.core.statsGen.Add(1)
	}
	if db.dir != "" {
		_ = os.Remove(tableStatsPath(db.dir, table))
	}
}
