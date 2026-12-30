package mkddb

import (
	"fmt"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type gapRange struct {
	lo uint64
	hi uint64
}

func (db *DB) hasInboundFK(target string) bool {
	for _, s := range db.cat.Tables {
		for _, fk := range s.ForeignKeys {
			if strings.EqualFold(fk.RefTable, target) {
				return true
			}
		}
	}
	return false
}

func (db *DB) updateTouchesInboundFK(u *query.Update, s *Schema) bool {
	if db == nil || u == nil || s == nil {
		return false
	}
	if len(db.cat.Tables) == 0 || len(u.Assignments) == 0 {
		return false
	}
	assigned := make([]string, 0, len(u.Assignments))
	for _, a := range u.Assignments {
		assigned = append(assigned, cleanTableToken(a.Column))
	}
	for _, child := range db.cat.Tables {
		if len(child.ForeignKeys) == 0 {
			continue
		}
		for _, fk := range child.ForeignKeys {
			if !strings.EqualFold(fk.RefTable, s.Name) {
				continue
			}
			refCols := fkRefColumns(fk, s)
			for _, ac := range assigned {
				for _, rc := range refCols {
					if strings.EqualFold(ac, rc) {
						return true
					}
				}
				if strings.EqualFold(ac, s.PrimaryKey) {
					return true
				}
			}
		}
	}
	return false
}

func schemaUniqueValuesChanged(s *Schema, oldVals, newVals map[string]any) bool {
	changed := func(raw string) bool {
		name := strings.ToLower(strings.TrimSpace(raw))
		ov, nv := oldVals[name], newVals[name]
		if ov == nil || nv == nil {
			return !(ov == nil && nv == nil)
		}
		cmp, hasNull, err := compareSQL(ov, nv)
		return err != nil || hasNull || cmp != 0
	}
	for i := range s.Columns {
		c := &s.Columns[i]
		if (c.Primary || c.Unique) && changed(c.Name) {
			return true
		}
	}
	for _, g := range s.UniqueGroups {
		for _, cn := range g {
			if changed(cn) {
				return true
			}
		}
	}
	for _, cn := range s.PrimaryColumns {
		if changed(cn) {
			return true
		}
	}
	return false
}

// prepareRowWriteColumns normalizes only the columns assigned by the statement;
// all other values come from the already-normalized decoded row.
func (db *DB) prepareRowWriteColumns(schema *Schema, values map[string]any, cols map[string]bool, rowNum int) error {
	if schema.Partition != nil && len(schema.Partition.Parts) > 0 {
		return db.prepareRowWrite(schema, values, rowNum)
	}
	for name := range cols {
		ci := schema.ColumnIndex(name)
		if ci < 0 {
			continue
		}
		col := &schema.Columns[ci]
		if col.GeneratedSQL != "" {
			continue
		}
		v, ok := values[col.Name]
		if !ok || v == nil {
			continue
		}
		nv, err := db.prepareColumnWrite(col, v, rowNum)
		if err != nil {
			return err
		}
		values[col.Name] = nv
	}
	return nil
}

func schemaNeedsGeneralUpdate(s *Schema) bool {
	if s.hasCompositeConstraints() || len(s.ForeignKeys) > 0 || len(s.CheckSQL) > 0 {
		return true
	}
	for i := range s.Columns {
		c := &s.Columns[i]
		if c.OnUpdateSQL != "" || c.GeneratedSQL != "" || c.DefaultSQL != "" {
			return true
		}
	}
	return false
}

func canUseLegacyUpdate(u *query.Update, db *DB, s *Schema) bool {
	if u == nil || u.Unsupported != "" || u.Table == "" {
		return false
	}
	if len(u.OrderBy) > 0 || u.Limit != nil || u.MultiTable || u.HasJoins {
		return false
	}
	if db != nil && db.updateTouchesInboundFK(u, s) {
		return false
	}
	return !schemaNeedsGeneralUpdate(s)
}

func (db *DB) execUpdate(u *query.Update, params []any) (Result, error) {
	if v, isView, verr := db.resolveUpdatableViewLocked(u.Table); isView {
		if verr != nil {
			return Result{}, fmt.Errorf("The target table of the UPDATE is not updatable: %w", verr)
		}
		cp := *u
		as, merr := v.mapAssignments(u.Assignments)
		if merr != nil {
			return Result{}, merr
		}
		cp.Table = v.base
		cp.Assignments = as
		cp.Where = andExpr(v.rewriteViewExpr(u.Where, strings.ToLower(u.Table)), v.where)
		return db.execUpdate(&cp, params)
	}
	table := strings.ToLower(u.Table)
	if table != "" {
		if i := strings.LastIndexByte(table, '.'); i >= 0 {
			table = table[i+1:]
		}
		t, err := db.table(table)
		if err != nil {
			return Result{}, err
		}
		if res, handled, rawErr := db.tryExecUpdateGeneralRaw(t, t.Schema, u, params); handled {
			return res, rawErr
		}
		if canUseLegacyUpdate(u, db, t.Schema) {
			return db.execUpdateLegacy(u, params)
		}
	}
	return db.execUpdateGeneral(u, params)
}

// reorderDMLJoin applies the cost-based join optimizer to a multi-table DML
// FROM tree so selective tables drive the join instead of being index-probed
// once per row of a full scan.
func (db *DB) reorderDMLJoin(from query.TableExpr, where query.Expr, params []any) query.TableExpr {
	if from == nil || db == nil {
		return from
	}
	if _, ok := from.(*query.JoinedTable); !ok {
		return from
	}
	fake := &query.Select{From: from, Where: where, Star: true, Items: []query.SelectItem{{Star: true}}}
	if nf, _, ok := db.optimizeSelectJoin(fake, params); ok && nf != nil {
		return nf
	}
	return from
}

func (db *DB) execUpdateGeneral(u *query.Update, params []any) (Result, error) {
	ctx := newEvalCtx(db, params, nil)
	ctx.mutationTables = mutationTargetNames(u.Table, u.From)
	roots := make([]query.Expr, 0, len(u.Assignments)+1)
	if u.Where != nil {
		roots = append(roots, u.Where)
	}
	for _, a := range u.Assignments {
		if a.Expr != nil {
			roots = append(roots, a.Expr)
		}
	}
	ctx.prepareSubqueryCaches(roots, optimizerHintSet{})
	var rel *relation
	var err error
	if u.From != nil {
		from := db.reorderDMLJoin(u.From, u.Where, params)
		if tn, ok := from.(*query.TableName); ok && !u.HasJoins && !u.MultiTable {
			rel, err = ctx.evalDMLTableSourceOpts(tn, u.Where, u.OrderBy, u.Limit)
		} else {
			ctx.setupSelectWherePushdown(from, u.Where)
			rel, err = ctx.evalTableExpr(from)
		}
	} else if u.Table != "" {
		rel, err = ctx.evalDMLTableSourceOpts(&query.TableName{Name: u.Table}, u.Where, u.OrderBy, u.Limit)
	} else {
		return Result{}, fmt.Errorf("UPDATE requires a table")
	}
	if err != nil {
		return Result{}, err
	}
	if len(u.Assignments) == 0 {
		return Result{}, fmt.Errorf("UPDATE requires at least one assignment")
	}
	var selected []int
	for ri, row := range rel.rows {
		if u.Where != nil && !rel.whereApplied {
			env := ctx.withRow(&rowCtx{rel: rel, vals: row})
			v, err := evalE(env, u.Where)
			if err != nil {
				return Result{}, err
			}
			ok, err := truthySQL(v)
			if err != nil {
				return Result{}, err
			}
			if !ok {
				continue
			}
		}
		selected = append(selected, ri)
	}
	if len(u.OrderBy) > 0 {
		selected, err = sortRowIndicesForDML(ctx, rel, selected, u.OrderBy)
		if err != nil {
			return Result{}, err
		}
	}
	if u.Limit != nil {
		lv, err := evalE(ctx, u.Limit)
		if err != nil {
			return Result{}, err
		}
		n, ok := intSQL(lv)
		if !ok || n < 0 {
			return Result{}, fmt.Errorf("invalid UPDATE LIMIT")
		}
		if int(n) < len(selected) {
			selected = selected[:n]
		}
	}
	ctx.outerRowHint = len(selected)
	ctx.precomputeCorrelatedAggregates()

	type change struct {
		table   string
		slot    uint64
		oldVals map[string]any
		newVals map[string]any
		row     []byte
	}
	type targetKey struct {
		table string
		alias string
		slot  uint64
	}
	changes := map[string][]change{}
	seenTarget := map[targetKey]bool{}
	targetTables := map[string]*Table{}
	simpleSource := false
	if u.From == nil && u.Table != "" {
		simpleSource = true
	} else if tn, ok := u.From.(*query.TableName); ok && !u.HasJoins && !u.MultiTable {
		simpleSource = true
		_ = tn
	}
	var affected, matched int64

	for _, ri := range selected {
		srcRow := rel.rows[ri]
		var origins []rowOrigin
		if ri < len(rel.origins) {
			origins = rel.origins[ri]
		}
		for _, orig := range origins {
			key := targetKey{table: orig.Table, alias: orig.Alias, slot: orig.Slot}
			if seenTarget[key] {
				continue
			}
			targeted := false
			for _, a := range u.Assignments {
				if assignmentAppliesTo(a, orig, rel, len(origins) == 1) {
					targeted = true
					break
				}
			}
			if !targeted {
				continue
			}
			t := targetTables[orig.Table]
			if t == nil {
				t = db.tableOrNil(orig.Table)
				if t != nil {
					targetTables[orig.Table] = t
				}
			}
			if t == nil || t.Schema == nil {
				return Result{}, fmt.Errorf("table %q does not exist", orig.Table)
			}
			schema := t.Schema
			var oldVals map[string]any
			if simpleSource && len(origins) == 1 && len(srcRow) == len(schema.Columns) {
				oldVals = make(map[string]any, len(schema.Columns))
				for ci := range schema.Columns {
					oldVals[schema.Columns[ci].Name] = srcRow[ci]
				}
			} else {
				oldRaw, err := t.ReadRow(orig.Slot)
				if err != nil {
					return Result{}, err
				}
				if oldRaw[0] != StatusLive {
					continue
				}
				oldVals, err = DecodeRow(schema, oldRaw)
				if err != nil {
					return Result{}, err
				}
			}
			newVals := make(map[string]any, len(oldVals))
			for k, v := range oldVals {
				newVals[k] = v
			}
			evalVals := append([]any(nil), srcRow...)
			explicitCols := map[string]bool{}
			applied := false
			for _, a := range u.Assignments {
				if !assignmentAppliesTo(a, orig, rel, len(origins) == 1) {
					continue
				}
				col := strings.ToLower(a.Column)
				if i := strings.LastIndexByte(col, '.'); i >= 0 {
					col = col[i+1:]
				}
				ci := schema.ColumnIndex(col)
				if ci < 0 {
					return Result{}, fmt.Errorf("unknown column %q in table %s", a.Column, schema.Name)
				}
				if schema.Columns[ci].Primary && schema.PKMode == "rowid" {
					return Result{}, fmt.Errorf("updating primary key column %s is unsupported (fixed slot addressing)", col)
				}
				rc := &rowCtx{rel: rel, vals: evalVals}
				env := ctx.withRow(rc)
				env.defaultLookup = defaultLookupForSchema(schema, env)
				v, err := evalE(env, a.Expr)
				if err != nil {
					return Result{}, fmt.Errorf("UPDATE assignment %s: %w", a.Column, err)
				}
				newVals[col] = v
				explicitCols[col] = true
				applied = true
				// Reflect the new target value in the joined evaluation row so
				// later assignments observe it (MySQL left-to-right semantics).
				for j, rcCol := range rel.cols {
					if strings.ToLower(rcCol.Name) == col &&
						(strings.ToLower(rcCol.Table) == strings.ToLower(orig.Alias) || strings.ToLower(rcCol.OrgTable) == schema.Name) {
						if j < len(evalVals) {
							evalVals[j] = v
						}
					}
				}
			}
			if !applied {
				continue
			}
			if err := db.prepareRowWriteColumns(schema, newVals, explicitCols, int(orig.Slot)+1); err != nil {
				return Result{}, err
			}
			if err := db.runBeforeTriggersLocked(schema, "update", oldVals, newVals); err != nil {
				return Result{}, err
			}
			seenTarget[key] = true
			matched++
			var unchanged bool
			if len(db.triggers) == 0 && len(db.pendingTriggers) == 0 {
				unchanged, err = updateValuesEqualColumns(schema, oldVals, newVals, explicitCols)
			} else {
				unchanged, err = updateValuesEqual(schema, oldVals, newVals)
			}
			if err != nil {
				return Result{}, err
			}
			if unchanged {
				continue
			}
			// ON UPDATE columns fire for columns not explicitly assigned.
			for i := range schema.Columns {
				c := &schema.Columns[i]
				if c.OnUpdateSQL == "" || explicitCols[c.Name] {
					continue
				}
				rel2, row2 := schemaValsRow(schema, newVals)
				env2 := ctx.withRow(&rowCtx{rel: rel2, vals: row2})
				vv, err := evalSQLExpr(env2, c.OnUpdateSQL)
				if err != nil {
					return Result{}, err
				}
				newVals[c.Name] = vv
			}
			if err := applyRowGenerationChecks(schema, newVals); err != nil {
				return Result{}, err
			}
			checkUnique := schemaUniqueValuesChanged(schema, oldVals, newVals)
			if !checkUnique {
				for _, idx := range schema.Indexes {
					if idx.Unique && indexHasSpecialParts(idx) {
						checkUnique = true
						break
					}
				}
			}
			if checkUnique {
				if err := db.checkSpecialUniqueIndexesLocked(schema, newVals, orig.Slot, nil); err != nil {
					return Result{}, err
				}
				if _, conflict, err := db.findConflictSlotLocked(schema, newVals, orig.Slot, nil); err != nil {
					return Result{}, err
				} else if conflict {
					return Result{}, bestDuplicateError(schema, newVals)
				}
			}
			rowBytes, err := EncodeRow(schema, newVals, StatusLive)
			if err != nil {
				return Result{}, err
			}
			changes[schema.Name] = append(changes[schema.Name], change{
				table: schema.Name, slot: orig.Slot, oldVals: oldVals, newVals: newVals, row: rowBytes,
			})
			affected++
		}
	}
	if affected == 0 {
		return Result{RowsMatched: matched, Message: "0 row(s) updated"}, nil
	}
	plan := newFKPlan(db)
	tableNames := make([]string, 0, len(changes))
	for tableName := range changes {
		tableNames = append(tableNames, tableName)
	}
	sort.Strings(tableNames)
	directSchemas := make(map[string]*Schema, len(tableNames))
	for _, tableName := range tableNames {
		schema, err := db.tableSchemaLocked(tableName)
		if err != nil {
			return Result{}, err
		}
		directSchemas[tableName] = schema
		list := changes[tableName]
		sort.Slice(list, func(i, j int) bool { return list[i].slot < list[j].slot })
		for _, ch := range list {
			plan.addUpdate(schema, ch.slot, ch.oldVals, ch.newVals, ch.row)
		}
	}
	for _, tableName := range tableNames {
		schema := directSchemas[tableName]
		for _, ch := range changes[tableName] {
			if err := db.checkFKUpdateWithPlanLocked(schema, ch.oldVals, ch.newVals, plan); err != nil {
				return Result{}, err
			}
		}
	}
	for _, tableName := range tableNames {
		schema := directSchemas[tableName]
		for _, ch := range changes[tableName] {
			if err := db.processFKUpdateInbound(schema, ch.slot, ch.oldVals, ch.newVals, plan); err != nil {
				return Result{}, err
			}
		}
	}
	if err := db.applyFKPlan(plan); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: affected, RowsMatched: matched, Message: fmt.Sprintf("%d row(s) updated", affected)}, nil
}

func assignmentAppliesTo(a query.Assignment, orig rowOrigin, rel *relation, soleOrigin bool) bool {
	if len(a.Qualifiers) == 0 {
		if soleOrigin {
			return true
		}
		// If the unqualified column exists in exactly one origin schema, MySQL
		// permits it; otherwise it is ambiguous. We check by table aliases later
		// through resolver; here allow when not multiple distinct aliases match.
		count := 0
		seen := map[string]bool{}
		for _, c := range rel.cols {
			if strings.EqualFold(c.Name, a.Column) {
				al := c.Table + "|" + c.OrgTable
				if !seen[al] {
					seen[al] = true
					count++
				}
			}
		}
		return count <= 1
	}
	q := strings.ToLower(a.Qualifiers[len(a.Qualifiers)-1])
	return q == strings.ToLower(orig.Alias) || q == strings.ToLower(orig.Table)
}

func (db *DB) checkFKUpdateInboundLocked(schema *Schema, slot uint64, oldVals, newVals map[string]any) error {
	// If any key referenced by another table changed, enforce inbound references.
	changed := false
	for _, otherSchema := range db.cat.Tables {
		for _, fk := range otherSchema.ForeignKeys {
			if strings.ToLower(fk.RefTable) != schema.Name {
				continue
			}
			refCols := fk.RefColumns
			if len(refCols) == 0 {
				if schema.PrimaryKey != "" {
					refCols = []string{schema.PrimaryKey}
				} else {
					refCols = schema.PrimaryColumns
				}
			}
			ov, ok1, _ := fkValueSet(schema, refCols, oldVals)
			nv, ok2, _ := fkValueSet(schema, refCols, newVals)
			if !ok1 || !ok2 || len(ov) != len(nv) {
				continue
			}
			for i := range ov {
				c, hn, err := compareSQL(ov[i], nv[i])
				if err != nil || hn || c != 0 {
					changed = true
				}
			}
		}
	}
	if !changed {
		return nil
	}
	return db.checkFKDeleteLocked(schema, oldVals, schema.Name, slot)
}

func canUseLegacyDelete(d *query.Delete, db *DB, schema *Schema) bool {
	if d == nil || d.Unsupported != "" || d.Table == "" || len(d.OrderBy) > 0 || d.Limit != nil || d.MultiTable || d.Using {
		return false
	}
	if db.hasInboundFK(schema.Name) {
		return false
	}
	if schema.hasCompositeConstraints() {
		return false
	}
	return true
}

func (db *DB) execDelete(d *query.Delete, params []any) (Result, error) {
	if v, isView, verr := db.resolveUpdatableViewLocked(d.Table); isView {
		if verr != nil {
			return Result{}, fmt.Errorf("The target table of the DELETE is not updatable: %w", verr)
		}
		if d.MultiTable || d.HasJoins || d.Using {
			return Result{}, fmt.Errorf("multi-table DELETE from view is not supported")
		}
		cp := *d
		if d.FromTables != nil {
			if _, ok := d.FromTables.(*query.TableName); !ok {
				return Result{}, fmt.Errorf("multi-table DELETE from view is not supported")
			}
			cp.FromTables = nil
		}
		cp.Targets = nil
		cp.Table = v.base
		cp.Where = andExpr(v.rewriteViewExpr(d.Where, strings.ToLower(d.Table)), v.where)
		return db.execDelete(&cp, params)
	}
	table := strings.ToLower(d.Table)
	if table != "" {
		if i := strings.LastIndexByte(table, '.'); i >= 0 {
			table = table[i+1:]
		}
		if t, err := db.table(table); err == nil {
			if res, handled, rawErr := db.tryExecDeleteGeneralRaw(t, t.Schema, d, params); handled {
				return res, rawErr
			}
			if canUseLegacyDelete(d, db, t.Schema) {
				return db.execDeleteLegacy(d, params)
			}
		}
	}
	return db.execDeleteGeneral(d, params)
}

type deleteTarget struct {
	Alias string
	Table string
}

func collectDeleteTargets(d *query.Delete, rel *relation) []deleteTarget {
	var names []string
	if len(d.Targets) > 0 {
		for _, t := range d.Targets {
			t = strings.TrimSuffix(strings.ToLower(t), ".*")
			if i := strings.LastIndexByte(t, '.'); i >= 0 {
				t = t[i+1:]
			}
			names = append(names, t)
		}
	} else if d.Using && d.UsingTarget != nil {
		names = append(names, tableExprAliases(d.UsingTarget)...)
	} else if d.Table != "" {
		names = append(names, strings.ToLower(d.Table))
	} else if d.FromTables != nil {
		names = append(names, tableExprAliases(d.FromTables)...)
	}
	var out []deleteTarget
	seen := map[string]bool{}
	add := func(alias, table string) {
		k := alias + "\x00" + table
		if seen[k] {
			return
		}
		seen[k] = true
		out = append(out, deleteTarget{Alias: alias, Table: table})
	}
	// Resolve against origins present in relation first.
	for _, rowOrigins := range rel.origins {
		for _, o := range rowOrigins {
			for _, n := range names {
				if n == strings.ToLower(o.Alias) || n == strings.ToLower(o.Table) {
					add(strings.ToLower(o.Alias), strings.ToLower(o.Table))
				}
			}
		}
	}
	if len(names) == 0 && d.UsingTarget == nil && d.Table == "" {
		// Fall back to all base origins for permissive parser forms.
		for _, rowOrigins := range rel.origins {
			for _, o := range rowOrigins {
				add(strings.ToLower(o.Alias), strings.ToLower(o.Table))
			}
		}
	}
	return out
}

func tableExprAliases(te query.TableExpr) []string {
	var out []string
	switch x := te.(type) {
	case *query.TableName:
		if x.HasAlias && x.Alias != "" {
			out = append(out, strings.ToLower(x.Alias))
		} else {
			out = append(out, strings.ToLower(x.Name))
		}
	case *query.JoinedTable:
		out = append(out, tableExprAliases(x.Left)...)
		out = append(out, tableExprAliases(x.Right)...)
	case *query.DerivedTable:
		if x.HasAlias {
			out = append(out, strings.ToLower(x.Alias))
		}
	}
	return out
}

func mutationTargetNames(table string, te query.TableExpr) map[string]bool {
	out := map[string]bool{}
	add := func(name string) {
		n := strings.ToLower(cleanTableToken(strings.TrimSpace(name)))
		if i := strings.LastIndexByte(n, '.'); i >= 0 {
			n = n[i+1:]
		}
		if n != "" {
			out[n] = true
		}
	}
	if table != "" {
		add(table)
	}
	var walk func(query.TableExpr)
	walk = func(expr query.TableExpr) {
		switch x := expr.(type) {
		case *query.TableName:
			add(x.Name)
		case *query.JoinedTable:
			walk(x.Left)
			walk(x.Right)
		case *query.DerivedTable:
			if x.Query != nil {
				walk(x.Query.From)
			}
		}
	}
	if te != nil {
		walk(te)
	}
	return out
}

func (db *DB) execDeleteGeneral(d *query.Delete, params []any) (Result, error) {
	ctx := newEvalCtx(db, params, nil)
	ctx.mutationTables = mutationTargetNames(d.Table, d.FromTables)
	if d.Where != nil {
		ctx.prepareSubqueryCaches([]query.Expr{d.Where}, optimizerHintSet{})
	}
	var rel *relation
	var err error
	if d.FromTables != nil {
		from := db.reorderDMLJoin(d.FromTables, d.Where, params)
		if tn, ok := from.(*query.TableName); ok && !d.HasJoins && !d.MultiTable && !d.Using {
			rel, err = ctx.evalDMLTableSourceOpts(tn, d.Where, d.OrderBy, d.Limit)
		} else {
			ctx.setupSelectWherePushdown(from, d.Where)
			rel, err = ctx.evalTableExpr(from)
		}
	} else if d.Table != "" {
		tn := &query.TableName{Name: d.Table}
		if d.Alias != "" {
			tn.Alias = d.Alias
			tn.HasAlias = true
		}
		rel, err = ctx.evalDMLTableSourceOpts(tn, d.Where, d.OrderBy, d.Limit)
	} else {
		return Result{}, fmt.Errorf("DELETE requires a table")
	}
	if err != nil {
		return Result{}, err
	}
	ctx.outerRowHint = len(rel.rows)
	ctx.precomputeCorrelatedAggregates()
	var selected []int
	for ri, row := range rel.rows {
		if d.Where != nil && !rel.whereApplied {
			env := ctx.withRow(&rowCtx{rel: rel, vals: row})
			v, err := evalE(env, d.Where)
			if err != nil {
				return Result{}, err
			}
			ok, err := truthySQL(v)
			if err != nil {
				return Result{}, err
			}
			if !ok {
				continue
			}
		}
		selected = append(selected, ri)
	}
	if len(d.OrderBy) > 0 {
		selected, err = sortRowIndicesForDML(ctx, rel, selected, d.OrderBy)
		if err != nil {
			return Result{}, err
		}
	}
	if d.Limit != nil {
		lv, err := evalE(ctx, d.Limit)
		if err != nil {
			return Result{}, err
		}
		n, ok := intSQL(lv)
		if !ok || n < 0 {
			return Result{}, fmt.Errorf("invalid DELETE LIMIT")
		}
		if int(n) < len(selected) {
			selected = selected[:n]
		}
	}
	targets := collectDeleteTargets(d, rel)
	targetMatch := func(orig rowOrigin) bool {
		for _, tg := range targets {
			if tg.Alias == strings.ToLower(orig.Alias) || tg.Table == strings.ToLower(orig.Table) {
				return true
			}
		}
		return false
	}
	type delTargetRow struct {
		schema  *Schema
		slot    uint64
		oldVals map[string]any
		raw     []byte
	}
	type delKey struct {
		table string
		slot  uint64
	}
	var direct []delTargetRow
	seen := map[delKey]bool{}
	targetTables := map[string]*Table{}
	for _, ri := range selected {
		if ri >= len(rel.origins) {
			continue
		}
		for _, orig := range rel.origins[ri] {
			if len(targets) > 0 && !targetMatch(orig) {
				continue
			}
			key := delKey{table: orig.Table, slot: orig.Slot}
			if seen[key] {
				continue
			}
			t := targetTables[orig.Table]
			if t == nil {
				t = db.tableOrNil(orig.Table)
				if t != nil {
					targetTables[orig.Table] = t
				}
			}
			if t == nil || t.Schema == nil {
				continue
			}
			schema := t.Schema
			raw, err := t.ReadRow(orig.Slot)
			if err != nil {
				return Result{}, err
			}
			if raw[0] != StatusLive {
				continue
			}
			oldVals, err := DecodeRow(schema, raw)
			if err != nil {
				return Result{}, err
			}
			seen[key] = true
			direct = append(direct, delTargetRow{schema: schema, slot: orig.Slot, oldVals: oldVals, raw: raw})
		}
	}
	if len(direct) == 0 {
		return Result{RowsAffected: 0, Message: "0 row(s) deleted"}, nil
	}
	sort.Slice(direct, func(i, j int) bool {
		if direct[i].schema.Name != direct[j].schema.Name {
			return direct[i].schema.Name < direct[j].schema.Name
		}
		return direct[i].slot < direct[j].slot
	})
	plan := newFKPlan(db)
	for _, dr := range direct {
		plan.addDelete(dr.schema, dr.slot, dr.oldVals, dr.raw)
	}
	for _, dr := range direct {
		if err := db.planFKDelete(dr.schema, dr.slot, dr.oldVals, plan); err != nil {
			return Result{}, err
		}
	}
	if err := db.applyFKPlan(plan); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: int64(len(direct)), Message: fmt.Sprintf("%d row(s) deleted", len(direct))}, nil
}
