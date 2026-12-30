package mkddb

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// normalizeFKAction canonicalizes a referential action string as written in
// CREATE TABLE / ALTER TABLE. Empty means "use the MySQL default" (RESTRICT).
func normalizeFKAction(a string) string {
	switch strings.ToUpper(strings.TrimSpace(a)) {
	case "CASCADE":
		return "CASCADE"
	case "SET NULL":
		return "SET NULL"
	case "SET DEFAULT":
		return "SET DEFAULT"
	case "NO ACTION":
		return "NO ACTION"
	case "RESTRICT":
		return "RESTRICT"
	}
	return ""
}

// fkActionFor returns the effective action for ON DELETE (update=false) or ON
// UPDATE (update=true). MySQL treats NO ACTION like RESTRICT.
func fkActionFor(fk ForeignKey, update bool) string {
	a := fk.OnDelete
	if update {
		a = fk.OnUpdate
	}
	a = normalizeFKAction(a)
	if a == "" || a == "NO ACTION" {
		return "RESTRICT"
	}
	return a
}

func fkRefColumns(fk ForeignKey, parent *Schema) []string {
	if len(fk.RefColumns) > 0 {
		return fk.RefColumns
	}
	if parent != nil {
		if parent.PrimaryKey != "" {
			return []string{parent.PrimaryKey}
		}
		if len(parent.PrimaryColumns) > 0 {
			return parent.PrimaryColumns
		}
	}
	return nil
}

func fkQuotedColumns(cols []string) string {
	parts := make([]string, len(cols))
	for i, c := range cols {
		parts[i] = "`" + c + "`"
	}
	return strings.Join(parts, ", ")
}

// fkConstraintError builds the MySQL-shaped ER_ROW_IS_REFERENCED_2 (1451) /
// ER_NO_REFERENCED_ROW_2 (1452) diagnostic.
func (db *DB) fkConstraintError(child *Schema, fk ForeignKey, parent *Schema, parentSide bool) error {
	title := "Cannot add or update a child row: a foreign key constraint fails"
	code := 1452
	if parentSide {
		title = "Cannot delete or update a parent row: a foreign key constraint fails"
		code = 1451
	}
	dbName := baseDirName(db.dir)
	name := fk.Name
	if name == "" {
		name = child.Name + "_ibfk_1"
	}
	parentName := fk.RefTable
	refCols := fk.RefColumns
	if parent != nil {
		if parentName == "" {
			parentName = parent.Name
		}
		refCols = fkRefColumns(fk, parent)
	}
	actionSuffix := ""
	if a := strings.ToUpper(strings.TrimSpace(fk.OnDelete)); a != "" {
		actionSuffix += " ON DELETE " + a
	}
	if a := strings.ToUpper(strings.TrimSpace(fk.OnUpdate)); a != "" {
		actionSuffix += " ON UPDATE " + a
	}
	msg := fmt.Sprintf("%s (`%s`.`%s`, CONSTRAINT `%s` FOREIGN KEY (%s) REFERENCES `%s` (%s)%s)",
		title, dbName, child.Name, name, fkQuotedColumns(fk.Columns), parentName, fkQuotedColumns(refCols), actionSuffix)
	return &mysqlDiagnosticError{code: code, message: msg}
}

func copyRowVals(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

type fkWriteOp struct {
	schema  *Schema
	slot    uint64
	oldVals map[string]any
	newVals map[string]any // nil for deletes
	row     []byte
	deleted bool
}

type fkPlan struct {
	db              *DB
	ops             map[string]*fkWriteOp
	byTable         map[string]map[string]*fkWriteOp
	inbound         map[string][]fkInboundRef
	schemas         map[string]*Schema
	processed       map[string]bool
	deleteProcessed map[string]bool
}

type fkInboundRef struct {
	childSchema *Schema
	fk          ForeignKey
}

func fkPlanKey(table string, slot uint64) string {
	return table + "\x00" + strconv.FormatUint(slot, 10)
}

func newFKPlan(db *DB) *fkPlan {
	return &fkPlan{
		db:              db,
		ops:             make(map[string]*fkWriteOp),
		byTable:         make(map[string]map[string]*fkWriteOp),
		processed:       make(map[string]bool),
		deleteProcessed: make(map[string]bool),
	}
}

func (p *fkPlan) get(table string, slot uint64) *fkWriteOp {
	return p.ops[fkPlanKey(table, slot)]
}

func (p *fkPlan) recordOp(schema *Schema, key string, op *fkWriteOp) {
	p.ops[key] = op
	tname := strings.ToLower(schema.Name)
	if p.byTable == nil {
		p.byTable = make(map[string]map[string]*fkWriteOp)
	}
	m := p.byTable[tname]
	if m == nil {
		m = make(map[string]*fkWriteOp)
		p.byTable[tname] = m
	}
	m[key] = op
}

func (p *fkPlan) addDelete(schema *Schema, slot uint64, oldVals map[string]any, raw []byte) {
	row := make([]byte, len(raw))
	copy(row, raw)
	row[0] = StatusDeleted
	key := fkPlanKey(schema.Name, slot)
	p.recordOp(schema, key, &fkWriteOp{schema: schema, slot: slot, oldVals: oldVals, row: row, deleted: true})
}

func (p *fkPlan) addUpdate(schema *Schema, slot uint64, oldVals, newVals map[string]any, row []byte) {
	key := fkPlanKey(schema.Name, slot)
	p.recordOp(schema, key, &fkWriteOp{schema: schema, slot: slot, oldVals: oldVals, newVals: newVals, row: row})
}

func (p *fkPlan) opsForTable(table string) map[string]*fkWriteOp {
	if p == nil {
		return nil
	}
	return p.byTable[strings.ToLower(table)]
}

func (p *fkPlan) tableTouched(table string) bool {
	return len(p.opsForTable(table)) > 0
}

func (p *fkPlan) schemaForLocked(db *DB, table string) (*Schema, error) {
	if p == nil {
		return db.tableSchemaLocked(table)
	}
	if p.schemas == nil {
		p.schemas = make(map[string]*Schema)
	}
	key := strings.ToLower(cleanTableToken(table))
	if s, ok := p.schemas[key]; ok {
		return s, nil
	}
	s, err := db.tableSchemaLocked(table)
	if err != nil {
		return nil, err
	}
	p.schemas[key] = s
	return s, nil
}

func (p *fkPlan) inboundForTable(db *DB, table string) []fkInboundRef {
	if p == nil || db == nil {
		return nil
	}
	target := strings.ToLower(cleanTableToken(table))
	if p.inbound != nil {
		if refs, ok := p.inbound[target]; ok {
			return refs
		}
	} else {
		p.inbound = make(map[string][]fkInboundRef)
	}
	var refs []fkInboundRef
	for _, cs := range db.cat.Tables {
		for _, fk := range cs.ForeignKeys {
			if strings.EqualFold(cleanTableToken(fk.RefTable), target) {
				refs = append(refs, fkInboundRef{childSchema: cs, fk: fk})
			}
		}
	}
	if len(refs) > 1 {
		sort.Slice(refs, func(i, j int) bool { return refs[i].childSchema.Name < refs[j].childSchema.Name })
	}
	p.inbound[target] = refs
	return refs
}

// fkCatalogSchemasLocked returns the catalog schemas sorted by table name.
func (db *DB) fkCatalogSchemasLocked() []*Schema {
	out := make([]*Schema, 0, len(db.cat.Tables))
	for _, s := range db.cat.Tables {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// fkCurrentValsLocked returns the current planned values for a row (after any
// planned update), or (nil, false) if the row is planned for deletion.
func (db *DB) fkCurrentValsLocked(schema *Schema, t *Table, slot uint64, raw []byte, plan *fkPlan) (map[string]any, bool, error) {
	if plan != nil {
		if op := plan.get(schema.Name, slot); op != nil {
			if op.deleted {
				return nil, false, nil
			}
			if op.newVals != nil {
				return op.newVals, true, nil
			}
		}
	}
	vals, err := DecodeRow(schema, raw)
	if err != nil {
		return nil, false, err
	}
	return vals, true, nil
}

func (db *DB) fkColumnDefaultValue(c *Column) (any, error) {
	if c == nil || !c.HasDefault {
		return nil, nil
	}
	env := newEvalCtx(db, nil, nil).withRow(&rowCtx{rel: &relation{}, vals: nil})
	v, err := evalSQLExpr(env, c.DefaultSQL)
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, nil
	}
	nv, err := db.prepareColumnWrite(c, v, 0)
	if err != nil {
		return nil, err
	}
	return nv, nil
}

// checkFKInsertWithPlanLocked validates outbound foreign keys, honoring
// planned row updates/deletes in the same statement.
func (db *DB) checkFKInsertWithPlanLocked(schema *Schema, values map[string]any, plan *fkPlan) error {
	err := db.checkFKInsertWithPlanPendingLocked(schema, values, plan, nil)
	if db.core != nil {
		db.core.noteFKTime(0)
	}
	return err
}

// checkFKInsertWithPlanPendingLocked also considers earlier rows inserted by
// the same multi-row INSERT statement (needed for self-referencing tables).
func (db *DB) fkRowColumnsChanged(columns []string, oldVals, newVals map[string]any) bool {
	if oldVals == nil {
		return true
	}
	for _, cn := range columns {
		name := strings.ToLower(strings.TrimSpace(cn))
		ov, nv := oldVals[name], newVals[name]
		if ov == nil || nv == nil {
			if ov == nil && nv == nil {
				continue
			}
			return true
		}
		c, hasNull, err := compareSQL(ov, nv)
		if err != nil || hasNull || c != 0 {
			return true
		}
	}
	return false
}

// checkFKUpdateWithPlanLocked validates outbound foreign keys on an UPDATE,
// skipping unchanged references unless the same statement also modifies the
// referenced parent table.
func (db *DB) checkFKUpdateWithPlanLocked(schema *Schema, oldVals, newVals map[string]any, plan *fkPlan) error {
	if db.suppressFKCheck {
		return nil
	}
	var err error
	for _, fk := range schema.ForeignKeys {
		if oldVals != nil && !plan.tableTouched(fk.RefTable) && !db.fkRowColumnsChanged(fk.Columns, oldVals, newVals) {
			continue
		}
		if err = db.checkFKRefWithPlanPendingLocked(schema, fk, newVals, plan, nil); err != nil {
			break
		}
	}
	if db.core != nil {
		db.core.noteFKTime(0)
	}
	return err
}

func (db *DB) checkFKRefWithPlanPendingLocked(schema *Schema, fk ForeignKey, values map[string]any, plan *fkPlan, pending []map[string]any) error {
	lv, ok, err := fkValueSet(schema, fk.Columns, values)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	refSchema, err := plan.schemaForLocked(db, fk.RefTable)
	if err != nil {
		return db.fkConstraintError(schema, fk, nil, false)
	}
	refCols := fkRefColumns(fk, refSchema)
	if len(refCols) != len(lv) {
		return db.fkConstraintError(schema, fk, refSchema, false)
	}
	found := false
	if refSchema.Name == schema.Name {
		for _, pv := range pending {
			rvv, ok, err := fkValueSet(refSchema, refCols, pv)
			if err != nil {
				return err
			}
			if ok && len(rvv) == len(lv) && fkValuesEqual(rvv, lv) {
				found = true
				break
			}
		}
	}
	t := db.tableOrNil(refSchema.Name)
	if t == nil {
		return db.fkConstraintError(schema, fk, refSchema, false)
	}
	// Check planned row values for the referenced table only; unrelated plan
	// rows cannot satisfy this reference.
	if plan != nil {
		for _, op := range plan.opsForTable(refSchema.Name) {
			if op.deleted || op.newVals == nil {
				continue
			}
			rvv, ok, err := fkValueSet(refSchema, refCols, op.newVals)
			if err != nil {
				return err
			}
			if ok && len(rvv) == len(lv) && fkValuesEqual(rvv, lv) {
				found = true
				break
			}
		}
	}
	if !found {
		slot, handled := db.fkParentSlotLookupLocked(refSchema, refCols, lv)
		if handled {
			if slot < t.SlotCount() {
				ok, err := db.fkParentMatchesPlanOrRowLocked(refSchema, t, slot, refCols, lv, plan)
				if err != nil {
					return err
				}
				found = ok
			}
		} else {
			scanErr := t.Scan(func(rslot uint64, raw []byte) error {
				if found || raw[0] != StatusLive {
					return nil
				}
				if plan != nil {
					if op := plan.get(refSchema.Name, rslot); op != nil {
						if op.deleted {
							return nil
						}
						if op.newVals != nil {
							rvv, ok, err := fkValueSet(refSchema, refCols, op.newVals)
							if err != nil {
								return err
							}
							if ok && len(rvv) == len(lv) && fkValuesEqual(rvv, lv) {
								found = true
							}
							return nil
						}
					}
				}
				rv, err := DecodeRow(refSchema, raw)
				if err != nil {
					return err
				}
				rvv, ok, err := fkValueSet(refSchema, refCols, rv)
				if err != nil {
					return err
				}
				if ok && len(rvv) == len(lv) && fkValuesEqual(rvv, lv) {
					found = true
				}
				return nil
			})
			if scanErr != nil {
				return scanErr
			}
		}
	}
	if !found {
		return db.fkConstraintError(schema, fk, refSchema, false)
	}
	return nil
}

func (db *DB) checkFKInsertWithPlanPendingLocked(schema *Schema, values map[string]any, plan *fkPlan, pending []map[string]any) error {
	if db.suppressFKCheck {
		return nil
	}
	for _, fk := range schema.ForeignKeys {
		if err := db.checkFKRefWithPlanPendingLocked(schema, fk, values, plan, pending); err != nil {
			return err
		}
	}
	return nil
}

// fkParentSlotLookupLocked maps an FK reference tuple to a unique slot using
// the parent's rowid PK, single-column hash index, or composite unique index.
// handled=false means the caller must fall back to a scan.
func (db *DB) fkParentSlotLookupLocked(refSchema *Schema, refCols []string, lv []any) (uint64, bool) {
	if refSchema == nil || len(refCols) != len(lv) || len(lv) == 0 {
		return 0, false
	}
	if len(refCols) == 1 {
		col := refSchema.ColumnByName(strings.ToLower(refCols[0]))
		if col == nil {
			return 0, false
		}
		if refSchema.PKMode == "rowid" && strings.EqualFold(refSchema.PrimaryKey, col.Name) {
			id, ok := asInt(lv[0])
			if !ok || id < 1 {
				return 0, true
			}
			return uint64(id - 1), true
		}
		if (col.Primary && refSchema.PKMode == "index") || col.Unique {
			key, err := keyBytesForColumn(col, lv[0])
			if err != nil {
				return 0, false
			}
			if idx := db.indexesForTable(refSchema.Name)[col.Name]; idx != nil {
				slot, found := idx.Find(key)
				if !found {
					return 0, true
				}
				return slot, true
			}
		}
	}
	if len(refCols) > 1 {
		for _, group := range compositeUniqueGroups(refSchema) {
			if compositeGroupKey(group) != compositeGroupKey(refCols) {
				continue
			}
			idx := db.lookupCompositeIndex(refSchema, group)
			if idx == nil {
				return 0, false
			}
			vals := make(map[string]any, len(group))
			for i, cn := range group {
				vals[strings.ToLower(cn)] = lv[i]
			}
			key, err := keyValuesForGroup(refSchema, group, vals)
			if err != nil || key == nil {
				return 0, false
			}
			slot, found := idx.Find(key)
			if !found {
				return 0, true
			}
			return slot, true
		}
	}
	return 0, false
}

func (db *DB) fkParentRowLive(t *Table, slot uint64) (bool, error) {
	if slot >= t.SlotCount() {
		return false, nil
	}
	live := false
	err := t.WithRawRow(slot, func(raw []byte) error {
		vis := db.visibleRawLocked(t, slot, raw)
		if len(vis) > 0 && vis[0] == StatusLive {
			live = true
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return live, nil
}

func (db *DB) fkParentMatchesPlanOrRowLocked(refSchema *Schema, t *Table, slot uint64, refCols []string, lv []any, plan *fkPlan) (bool, error) {
	if plan != nil {
		if op := plan.get(refSchema.Name, slot); op != nil {
			if op.deleted {
				return false, nil
			}
			if op.newVals != nil {
				rvv, ok, err := fkValueSet(refSchema, refCols, op.newVals)
				if err != nil {
					return false, err
				}
				return ok && len(rvv) == len(lv) && fkValuesEqual(rvv, lv), nil
			}
		}
	}
	if refSchema.PKMode == "rowid" && len(refCols) == 1 && strings.EqualFold(refSchema.PrimaryKey, refCols[0]) {
		// A rowid primary key maps directly to its slot and is immutable, so
		// verifying that the derived slot is live proves the referenced key
		// exists without decoding the full parent row.
		id, ok := asInt(lv[0])
		if !ok || id < 1 || uint64(id-1) != slot {
			return false, nil
		}
		return db.fkParentRowLive(t, slot)
	}
	raw, err := db.readVisibleRow(t, slot)
	if err != nil {
		return false, err
	}
	if raw[0] != StatusLive {
		return false, nil
	}
	vals, err := DecodeRow(refSchema, raw)
	if err != nil {
		return false, err
	}
	rvv, ok, err := fkValueSet(refSchema, refCols, vals)
	if err != nil {
		return false, err
	}
	return ok && len(rvv) == len(lv) && fkValuesEqual(rvv, lv), nil
}

func fkValuesEqual(a, b []any) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		c, h, err := compareSQL(a[i], b[i])
		if err != nil || h || c != 0 {
			return false
		}
	}
	return true
}

func fkRefValuesFingerprint(vals []any) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = fmt.Sprintf("%T:%v", v, v)
	}
	return strings.Join(parts, ",")
}

type fkChildMatch struct {
	slot uint64
	vals map[string]any
}

// fkChildMatchesLocked finds child rows whose FK columns equal refVals. It
// uses rowid/hash direct lookups for single-column PK/unique cases and the lazy
// ordered index for general FK column sets; handled=false asks the caller to
// fall back to a table scan.
func (db *DB) fkChildMatchesLocked(childSchema *Schema, ct *Table, fk ForeignKey, refVals []any, plan *fkPlan) ([]fkChildMatch, bool, error) {
	if db == nil || childSchema == nil || ct == nil || len(fk.Columns) == 0 || db.isTempTable(childSchema.Name) {
		return nil, false, nil
	}
	cols := make([]*Column, len(fk.Columns))
	for i, name := range fk.Columns {
		col := childSchema.ColumnByName(strings.ToLower(name))
		if col == nil {
			return nil, false, nil
		}
		cols[i] = col
	}
	if len(cols) == 1 {
		c := cols[0]
		if childSchema.PKMode == "rowid" && strings.EqualFold(childSchema.PrimaryKey, c.Name) {
			id, ok := asInt(refVals[0])
			if !ok || id < 1 {
				return nil, true, nil
			}
			slot := uint64(id - 1)
			if slot >= ct.SlotCount() {
				return nil, true, nil
			}
			raw, err := db.readVisibleRow(ct, slot)
			if err != nil {
				return nil, true, err
			}
			if raw[0] != StatusLive {
				return nil, true, nil
			}
			cur, live, err := db.fkCurrentValsLocked(childSchema, ct, slot, raw, plan)
			if err != nil || !live {
				return nil, true, err
			}
			lvv, ok, err := fkValueSet(childSchema, fk.Columns, cur)
			if err != nil {
				return nil, true, err
			}
			if ok && fkValuesEqual(lvv, refVals) {
				return []fkChildMatch{{slot: slot, vals: cur}}, true, nil
			}
			return nil, true, nil
		}
		if c.Unique || (c.Primary && childSchema.PKMode == "index") {
			idx := db.indexesForTable(childSchema.Name)[c.Name]
			if idx != nil {
				key, err := keyBytesForColumn(c, refVals[0])
				if err != nil {
					return nil, false, nil
				}
				slot, found := idx.Find(key)
				if !found || slot >= ct.SlotCount() {
					return nil, true, nil
				}
				raw, err := db.readVisibleRow(ct, slot)
				if err != nil {
					return nil, true, err
				}
				if raw[0] != StatusLive {
					return nil, true, nil
				}
				cur, live, err := db.fkCurrentValsLocked(childSchema, ct, slot, raw, plan)
				if err != nil || !live {
					return nil, true, err
				}
				lvv, ok, err := fkValueSet(childSchema, fk.Columns, cur)
				if err != nil {
					return nil, true, err
				}
				if ok && fkValuesEqual(lvv, refVals) {
					return []fkChildMatch{{slot: slot, vals: cur}}, true, nil
				}
				return nil, true, nil
			}
		}
	}
	slots, handled, ierr := db.fkChildIndexSlotsLocked(childSchema, fk.Columns, refVals)
	if ierr != nil {
		return nil, true, ierr
	}
	if !handled {
		return nil, false, nil
	}
	var out []fkChildMatch
	for _, slot := range slots {
		raw, rerr := db.readVisibleRow(ct, slot)
		if rerr != nil {
			return nil, true, rerr
		}
		if raw[0] != StatusLive {
			continue
		}
		cur, live, cerr := db.fkCurrentValsLocked(childSchema, ct, slot, raw, plan)
		if cerr != nil || !live {
			if cerr != nil {
				return nil, true, cerr
			}
			continue
		}
		lvv, ok, ferr := fkValueSet(childSchema, fk.Columns, cur)
		if ferr != nil {
			return nil, true, ferr
		}
		if ok && fkValuesEqual(lvv, refVals) {
			out = append(out, fkChildMatch{slot: slot, vals: cur})
		}
	}
	return out, true, nil
}

// fkChildIndexSlotsLocked resolves child rows whose FK columns equal refVals
// using, in order: the leading prefix of an ordered composite PK/UNIQUE group,
// a metadata secondary index whose leading columns match the FK columns, or an
// implicit managed FK index over exactly the FK columns. The implicit index is
// stored only in the derived sidecar cache (never in user-visible schema DDL)
// and is maintained incrementally by the central secondary-index delta hook.
func (db *DB) fkChildIndexSlotsLocked(childSchema *Schema, fkCols []string, refVals []any) ([]uint64, bool, error) {
	if childSchema == nil || len(fkCols) == 0 || len(fkCols) != len(refVals) || db.isTempTable(childSchema.Name) {
		return nil, false, nil
	}
	conds, ok := secondaryIndexEqualityConds(refVals)
	if !ok {
		return nil, true, nil
	}
	// 1. Leading prefix of an ordered composite PK/UNIQUE index.
	for _, group := range compositeUniqueGroups(childSchema) {
		if len(group) < len(fkCols) {
			continue
		}
		match := true
		for i, cn := range fkCols {
			if !strings.EqualFold(strings.TrimSpace(group[i]), strings.TrimSpace(cn)) {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		oi, err := db.compositeOrderedIndexForLocked(childSchema, group)
		if err != nil {
			return nil, true, err
		}
		if oi == nil {
			continue
		}
		entries, qerr := db.secondaryIndexQueryEntries(oi.cache, oi.cols, conds, nil, false)
		if qerr != nil {
			return nil, true, qerr
		}
		return secondaryEntriesToSlots(entries), true, nil
	}
	// 2. Metadata secondary index with matching leading prefix.
	for _, scols := range secondaryIndexes(childSchema) {
		if len(scols) < len(fkCols) {
			continue
		}
		match := true
		for i, cn := range fkCols {
			if !strings.EqualFold(scols[i].Name, strings.TrimSpace(cn)) {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		if !db.secondaryIndexCacheReady(childSchema.Name, scols) {
			return nil, false, nil
		}
		cache, err := db.secondaryIndexForLocked(childSchema.Name, scols)
		if err != nil {
			return nil, true, err
		}
		if cache == nil {
			continue
		}
		entries, qerr := db.secondaryIndexQueryEntries(cache, scols, conds, nil, false)
		if qerr != nil {
			return nil, true, qerr
		}
		return secondaryEntriesToSlots(entries), true, nil
	}
	// 3. Implicit managed FK index over exactly the FK columns.
	cols := make([]*Column, len(fkCols))
	for i, cn := range fkCols {
		col := childSchema.ColumnByName(strings.ToLower(strings.TrimSpace(cn)))
		if col == nil {
			return nil, false, nil
		}
		cols[i] = col
	}
	cache, err := db.secondaryIndexForLocked(childSchema.Name, cols)
	if err != nil {
		return nil, true, err
	}
	if cache == nil {
		return nil, false, nil
	}
	entries, qerr := db.secondaryIndexQueryEntries(cache, cols, conds, nil, false)
	if qerr != nil {
		return nil, true, qerr
	}
	return secondaryEntriesToSlots(entries), true, nil
}

// implicitFKIndexColumnsForWarm returns the FK columns whose lookup falls
// through to the implicit managed FK index, or nil when an existing direct hash
// or declared secondary/composite index already serves the constraint.
func (db *DB) implicitFKIndexColumnsForWarm(childSchema *Schema, fk ForeignKey) []*Column {
	if childSchema == nil || len(fk.Columns) == 0 {
		return nil
	}
	cols := make([]*Column, len(fk.Columns))
	for i, cn := range fk.Columns {
		col := childSchema.ColumnByName(strings.ToLower(strings.TrimSpace(cn)))
		if col == nil {
			return nil
		}
		cols[i] = col
	}
	if len(cols) == 1 {
		c := cols[0]
		if childSchema.PKMode == "rowid" && strings.EqualFold(childSchema.PrimaryKey, c.Name) {
			return nil
		}
		if c.Unique || (c.Primary && childSchema.PKMode == "index") {
			if idx := db.indexesForTable(childSchema.Name)[c.Name]; idx != nil {
				return nil
			}
		}
	}
	prefixMatches := func(group []string) bool {
		if len(group) < len(fk.Columns) {
			return false
		}
		for i, cn := range fk.Columns {
			if !strings.EqualFold(strings.TrimSpace(group[i]), strings.TrimSpace(cn)) {
				return false
			}
		}
		return true
	}
	for _, group := range compositeUniqueGroups(childSchema) {
		if prefixMatches(group) {
			return nil
		}
	}
	for _, scols := range secondaryIndexes(childSchema) {
		if len(scols) < len(fk.Columns) {
			continue
		}
		ok := true
		for i, cn := range fk.Columns {
			if !strings.EqualFold(scols[i].Name, strings.TrimSpace(cn)) {
				ok = false
				break
			}
		}
		if ok {
			return nil
		}
	}
	return cols
}

func (db *DB) fkScanChildMatchesLocked(childSchema *Schema, ct *Table, fk ForeignKey, refVals []any, plan *fkPlan) ([]fkChildMatch, error) {
	var matches []fkChildMatch
	scanErr := ct.Scan(func(cslot uint64, craw []byte) error {
		if craw[0] != StatusLive {
			return nil
		}
		cur, live, err := db.fkCurrentValsLocked(childSchema, ct, cslot, craw, plan)
		if err != nil || !live {
			return err
		}
		lvv, ok, err := fkValueSet(childSchema, fk.Columns, cur)
		if err != nil {
			return err
		}
		if !ok || !fkValuesEqual(lvv, refVals) {
			return nil
		}
		matches = append(matches, fkChildMatch{slot: cslot, vals: cur})
		return nil
	})
	return matches, scanErr
}

// planFKDelete adds a planned delete for (schema, slot) and recursively applies
// inline referential actions for all tables referencing it.
func (db *DB) planFKDelete(schema *Schema, slot uint64, oldVals map[string]any, plan *fkPlan) error {
	key := fkPlanKey(schema.Name, slot)
	existing := plan.ops[key]
	if existing != nil {
		if existing.deleted {
			if plan.deleteProcessed[key] {
				return nil
			}
			plan.deleteProcessed[key] = true
			oldVals = existing.oldVals
		} else {
			// A prior cascade updated this row; fold the latest values in.
			oldVals = existing.newVals
			t := db.tableOrNil(schema.Name)
			if t == nil {
				return nil
			}
			raw, err := t.ReadRow(slot)
			if err != nil {
				return err
			}
			if oldVals == nil {
				oldVals, err = DecodeRow(schema, raw)
				if err != nil {
					return err
				}
			}
			plan.addDelete(schema, slot, oldVals, raw)
			plan.deleteProcessed[key] = true
		}
	} else {
		t := db.tableOrNil(schema.Name)
		if t == nil {
			return nil
		}
		raw, err := t.ReadRow(slot)
		if err != nil {
			return err
		}
		if raw[0] != StatusLive {
			return nil
		}
		if oldVals == nil {
			oldVals, err = DecodeRow(schema, raw)
			if err != nil {
				return err
			}
		}
		plan.addDelete(schema, slot, oldVals, raw)
		plan.deleteProcessed[key] = true
	}

	for _, ref := range plan.inboundForTable(db, schema.Name) {
		childSchema, fk := ref.childSchema, ref.fk
		refCols := fkRefColumns(fk, schema)
		rvv, ok, err := fkValueSet(schema, refCols, oldVals)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		ct := db.tableOrNil(childSchema.Name)
		if ct == nil {
			continue
		}
		action := fkActionFor(fk, false)
		matches, handled, merr := db.fkChildMatchesLocked(childSchema, ct, fk, rvv, plan)
		if merr != nil {
			return merr
		}
		if !handled {
			matches, merr = db.fkScanChildMatchesLocked(childSchema, ct, fk, rvv, plan)
			if merr != nil {
				return merr
			}
		}
		if len(matches) == 0 {
			continue
		}
		if action == "RESTRICT" {
			return db.fkConstraintError(childSchema, fk, schema, true)
		}
		for _, m := range matches {
			switch action {
			case "CASCADE":
				if err := db.planFKDelete(childSchema, m.slot, m.vals, plan); err != nil {
					return err
				}
			case "SET NULL":
				nv := copyRowVals(m.vals)
				for _, cn := range fk.Columns {
					nv[strings.ToLower(cn)] = nil
				}
				if err := db.planFKUpdate(childSchema, m.slot, m.vals, nv, plan, true); err != nil {
					return err
				}
			case "SET DEFAULT":
				nv := copyRowVals(m.vals)
				for _, cn := range fk.Columns {
					col := childSchema.ColumnByName(cn)
					dv, err := db.fkColumnDefaultValue(col)
					if err != nil {
						return err
					}
					nv[strings.ToLower(cn)] = dv
				}
				if err := db.planFKUpdate(childSchema, m.slot, m.vals, nv, plan, true); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// planFKUpdate records a (possibly cascaded) update and recursively applies
// inbound ON UPDATE actions.
func (db *DB) planFKUpdate(schema *Schema, slot uint64, oldVals, newVals map[string]any, plan *fkPlan, cascade bool) error {
	key := fkPlanKey(schema.Name, slot)
	baseOld := oldVals
	if existing := plan.ops[key]; existing != nil {
		if existing.deleted {
			return nil
		}
		if existing.newVals != nil {
			baseOld = existing.oldVals
			merged := copyRowVals(existing.newVals)
			for k, v := range newVals {
				merged[k] = v
			}
			newVals = merged
		}
	}
	for _, col := range schema.Columns {
		if !col.Nullable && newVals[col.Name] == nil {
			return &mysqlDiagnosticError{code: 1048, message: fmt.Sprintf("Column '%s' cannot be null", col.Name)}
		}
	}
	if cascade {
		if err := db.prepareRowWrite(schema, newVals, int(slot)+1); err != nil {
			return err
		}
		if err := applyRowGenerationChecks(schema, newVals); err != nil {
			return err
		}
	}
	if err := db.checkFKUpdateWithPlanLocked(schema, baseOld, newVals, plan); err != nil {
		return err
	}
	if err := db.checkSpecialUniqueIndexesLocked(schema, newVals, slot, nil); err != nil {
		return err
	}
	if _, conflict, err := db.findConflictSlotLocked(schema, newVals, slot, nil); err != nil {
		return err
	} else if conflict {
		return &mysqlDiagnosticError{code: 1062, message: fmt.Sprintf("Duplicate entry for key in update of table %s", schema.Name)}
	}
	rowBytes, err := EncodeRow(schema, newVals, StatusLive)
	if err != nil {
		return err
	}
	plan.addUpdate(schema, slot, baseOld, newVals, rowBytes)
	return db.processFKUpdateInbound(schema, slot, baseOld, newVals, plan)
}

// processFKUpdateInbound handles all inbound foreign keys whose referenced
// parent key values changed between oldVals and newVals.
func (db *DB) processFKUpdateInbound(schema *Schema, slot uint64, oldVals, newVals map[string]any, plan *fkPlan) error {
	for _, ref := range plan.inboundForTable(db, schema.Name) {
		childSchema, fk := ref.childSchema, ref.fk
		refCols := fkRefColumns(fk, schema)
		ov, ok1, err := fkValueSet(schema, refCols, oldVals)
		if err != nil {
			return err
		}
		if !ok1 {
			continue
		}
		nv, ok2, err := fkValueSet(schema, refCols, newVals)
		if err != nil {
			return err
		}
		if ok2 && fkValuesEqual(ov, nv) {
			continue
		}
		sig := fmt.Sprintf("%s|%d|%s|%s|%s", schema.Name, slot, fk.Name, fkRefValuesFingerprint(ov), fkRefValuesFingerprint(nv))
		if plan.processed[sig] {
			continue
		}
		plan.processed[sig] = true
		ct := db.tableOrNil(childSchema.Name)
		if ct == nil {
			continue
		}
		action := fkActionFor(fk, true)
		matches, handled, merr := db.fkChildMatchesLocked(childSchema, ct, fk, ov, plan)
		if merr != nil {
			return merr
		}
		if !handled {
			matches, merr = db.fkScanChildMatchesLocked(childSchema, ct, fk, ov, plan)
			if merr != nil {
				return merr
			}
		}
		if len(matches) == 0 {
			continue
		}
		if action == "RESTRICT" {
			return db.fkConstraintError(childSchema, fk, schema, true)
		}
		for _, m := range matches {
			switch action {
			case "CASCADE":
				nv2 := copyRowVals(m.vals)
				for i, cn := range fk.Columns {
					if ok2 && i < len(nv) {
						nv2[strings.ToLower(cn)] = nv[i]
					} else {
						nv2[strings.ToLower(cn)] = nil
					}
				}
				if err := db.planFKUpdate(childSchema, m.slot, m.vals, nv2, plan, true); err != nil {
					return err
				}
			case "SET NULL":
				nv2 := copyRowVals(m.vals)
				for _, cn := range fk.Columns {
					nv2[strings.ToLower(cn)] = nil
				}
				if err := db.planFKUpdate(childSchema, m.slot, m.vals, nv2, plan, true); err != nil {
					return err
				}
			case "SET DEFAULT":
				nv2 := copyRowVals(m.vals)
				for _, cn := range fk.Columns {
					col := childSchema.ColumnByName(cn)
					dv, err := db.fkColumnDefaultValue(col)
					if err != nil {
						return err
					}
					nv2[strings.ToLower(cn)] = dv
				}
				if err := db.planFKUpdate(childSchema, m.slot, m.vals, nv2, plan, true); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// putTableOpsBatchLocked stages all row writes for one table through the
// transaction's WAL staging buffer. It preserves the same frames, pending
// after-images, history pre-images, trigger capture, and row-change recording
// as calling putRowUndoLocked per row, but avoids one syscall per frame.
func (db *DB) putTableOpsBatchLocked(t *Table, tx *Txn, ops []*fkWriteOp) error {
	if tx.closed {
		return fmt.Errorf("transaction closed")
	}
	if len(ops) == 0 {
		return nil
	}
	needTrigger := len(db.triggers) > 0 && db.triggerDepth < 8
	needRowChange := db.writeEval && db.core != nil && !db.replicaApplying
	rowWidth := t.Schema.RowWidth
	recordHistory := tx.recordsHistory()
	needOld := recordHistory || needTrigger || needRowChange
	if !tx.hasBegin {
		if err := tx.writeFrame(walBegin, 0, nil); err != nil {
			return err
		}
		tx.hasBegin = true
	}
	for _, op := range ops {
		if len(op.row) != rowWidth {
			return fmt.Errorf("row length %d != row_width %d", len(op.row), rowWidth)
		}
		t.noteOnlineRowWrite(op.slot)
		var oldRaw []byte
		if needOld {
			var err error
			oldRaw, err = tx.readPreimageCopy(op.slot)
			if err != nil {
				return err
			}
		}
		if needTrigger && oldRaw != nil {
			db.queueTriggerEventLocked(t, oldRaw, op.row)
		}
		if needRowChange && oldRaw != nil {
			db.recordRowChange(t.Schema, oldRaw, op.row)
		}
		if recordHistory {
			if err := tx.writeUndoFrame(op.slot, oldRaw); err != nil {
				return err
			}
		}
		histOld := oldRaw
		if !recordHistory {
			histOld = nil
		}
		rowCopy := tx.appendPendingRow(op.slot, op.row, histOld)
		if err := tx.writeRowFrame(op.slot, rowCopy); err != nil {
			return err
		}
		tx.hasRows = true
	}
	if tx.immediateWAL {
		return tx.flushWAL()
	}
	return nil
}

// applyFKPlan acquires row locks and persists all planned row writes,
// maintaining secondary indexes.
func (db *DB) applyFKPlan(plan *fkPlan) error {
	if len(plan.ops) == 0 {
		return nil
	}
	byTable := make(map[string][]*fkWriteOp)
	for _, op := range plan.ops {
		byTable[op.schema.Name] = append(byTable[op.schema.Name], op)
	}
	tables := make([]string, 0, len(byTable))
	for name := range byTable {
		tables = append(tables, name)
	}
	sort.Strings(tables)
	var specs []tableSlots
	for _, name := range tables {
		ops := byTable[name]
		sort.Slice(ops, func(i, j int) bool { return ops[i].slot < ops[j].slot })
		slots := make([]uint64, len(ops))
		for i, op := range ops {
			slots[i] = op.slot
		}
		specs = append(specs, tableSlots{table: name, slots: slots})
	}
	if err := db.acquireRowLocksMulti(specs); err != nil {
		return err
	}
	for _, name := range tables {
		ops := byTable[name]
		t := db.tableOrNil(name)
		if t == nil {
			continue
		}
		tx, err := db.beginTableTxn(t)
		if err != nil {
			return err
		}
		if db.txActive {
			for _, op := range ops {
				if err := db.putRowUndoLocked(t, tx, op.slot, op.row); err != nil {
					_ = tx.Rollback()
					return err
				}
			}
		} else if err := db.putTableOpsBatchLocked(t, tx, ops); err != nil {
			_ = tx.Rollback()
			return err
		}
		if err := db.commitDataTxn(tx); err != nil {
			return err
		}
		var freed []uint64
		for _, op := range ops {
			if op.deleted {
				freed = append(freed, op.slot)
			}
		}
		if len(freed) > 0 {
			t.noteSlotsFreed(freed)
		}
		schema := t.Schema
		if len(ops) == 1 {
			op := ops[0]
			if op.deleted {
				if err := db.updateIndexesForChangeLocked(schema, op.slot, op.oldVals, nil); err != nil {
					return err
				}
			} else if err := db.updateIndexesForChangeLocked(schema, op.slot, op.oldVals, op.newVals); err != nil {
				return err
			}
		} else {
			changes := make([]secondaryIndexChange, 0, len(ops))
			for _, op := range ops {
				if op.deleted {
					changes = append(changes, secondaryIndexChange{slot: op.slot, oldVals: op.oldVals})
				} else {
					changes = append(changes, secondaryIndexChange{slot: op.slot, oldVals: op.oldVals, newVals: op.newVals})
				}
			}
			if err := db.updateIndexesForChangesLocked(schema, changes); err != nil {
				return err
			}
		}
	}
	return nil
}
