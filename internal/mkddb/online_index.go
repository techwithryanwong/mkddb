package mkddb

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"world.local/playground/internal/mkddb/query"
)

// onlineIndexBuild collects row slots written while an index build scans a
// consistent MVCC snapshot so those rows can be re-applied before install.
type onlineIndexBuild struct {
	mu    sync.Mutex
	slots map[uint64]struct{}
}

func (b *onlineIndexBuild) addSlot(slot uint64) {
	b.mu.Lock()
	if b.slots == nil {
		b.slots = map[uint64]struct{}{}
	}
	b.slots[slot] = struct{}{}
	b.mu.Unlock()
}

func (b *onlineIndexBuild) takeSlots() []uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]uint64, 0, len(b.slots))
	for s := range b.slots {
		out = append(out, s)
	}
	b.slots = map[uint64]struct{}{}
	return out
}

// noteOnlineRowWrite records slot mutations for active online index builds.
func (t *Table) noteOnlineRowWrite(slot uint64) {
	if t == nil || t.onlineActive.Load() == 0 {
		return
	}
	t.onlineMu.Lock()
	for b := range t.onlineBuilds {
		b.addSlot(slot)
	}
	t.onlineMu.Unlock()
}

func (t *Table) registerOnlineBuild(b *onlineIndexBuild) {
	t.onlineMu.Lock()
	if t.onlineBuilds == nil {
		t.onlineBuilds = map[*onlineIndexBuild]struct{}{}
	}
	t.onlineBuilds[b] = struct{}{}
	t.onlineMu.Unlock()
	t.onlineActive.Add(1)
}

func (t *Table) unregisterOnlineBuild(b *onlineIndexBuild) {
	t.onlineMu.Lock()
	delete(t.onlineBuilds, b)
	t.onlineMu.Unlock()
	if n := t.onlineActive.Add(-1); n < 0 {
		t.onlineActive.Store(0)
	}
}

func (t *Table) writeHeaderSchemaHash(hash string) error {
	if t.dataFile == nil {
		return fmt.Errorf("table is closed")
	}
	if len(hash) != 64 {
		return fmt.Errorf("invalid schema hash length %d", len(hash))
	}
	_, err := t.dataFile.WriteAt([]byte(hash), 24)
	return err
}

// SetOnlineIndexBuildHook installs a test/telemetry callback invoked after an
// online index build snapshot is registered and before its scan begins.
func (db *DB) SetOnlineIndexBuildHook(fn func(table string)) {
	db.mu.Lock()
	db.onlineBuildHook = fn
	db.mu.Unlock()
}

type onlineIndexRequest struct {
	table       string
	idx         IndexMeta
	messageFmt  string
	messageArgs []string
}

func parseOnlineIndexRequest(st *query.Statement, sql string) (onlineIndexRequest, bool) {
	var req onlineIndexRequest
	if st == nil {
		return req, false
	}
	raw := stripSQLComments(sql)
	switch st.Kind {
	case "create_index":
		m := reCreateIndex.FindStringSubmatch(raw)
		if m == nil {
			return req, false
		}
		mods := strings.ToLower(m[1])
		cols, exprs, prefixes := splitIndexColumnParts(m[4])
		n := len(cols)
		if len(exprs) > n {
			n = len(exprs)
		}
		if len(prefixes) > n {
			n = len(prefixes)
		}
		if n == 0 {
			return req, false
		}
		cols = padStringSlice(cols, n)
		exprs = padStringSlice(exprs, n)
		prefixes = padIntSlice(prefixes, n)
		for i := 0; i < n; i++ {
			cols[i] = strings.ToLower(cleanTableToken(cols[i]))
			exprs[i] = strings.TrimSpace(exprs[i])
			if cols[i] == "" && exprs[i] == "" {
				return req, false
			}
		}
		nameTok, _ := splitFirstToken(strings.TrimSpace(m[2]))
		idxName := cleanTableToken(nameTok)
		if idxName == "" {
			idxName = cols[0]
			if idxName == "" {
				idxName = "functional_index"
			}
		}
		req.table = cleanTableToken(m[3])
		req.idx = IndexMeta{
			Name:        idxName,
			Columns:     cols,
			Expressions: exprs,
			PrefixLen:   prefixes,
			Unique:      strings.Contains(mods, "unique"),
			Fulltext:    strings.Contains(mods, "fulltext"),
			Spatial:     strings.Contains(mods, "spatial"),
		}
		req.messageFmt = "index %s created on %s"
		req.messageArgs = []string{idxName, req.table}
		return req, true
	case "alter_table":
		table, specs, err := splitAlterTable(raw)
		if err != nil {
			return req, false
		}
		var meaningful []string
		for _, sp := range specs {
			t := strings.TrimSpace(sp)
			if t == "" {
				continue
			}
			up := strings.ToUpper(t)
			if strings.HasPrefix(up, "ALGORITHM") || strings.HasPrefix(up, "LOCK") {
				continue
			}
			meaningful = append(meaningful, t)
		}
		if len(meaningful) != 1 {
			return req, false
		}
		sp := meaningful[0]
		up := strings.ToUpper(sp)
		if !strings.HasPrefix(up, "ADD ") {
			return req, false
		}
		rest := strings.TrimSpace(sp[len("ADD"):])
		restUp := strings.ToUpper(rest)
		if restUp == "" || strings.HasPrefix(restUp, "COLUMN") || strings.HasPrefix(restUp, "PARTITION") ||
			strings.HasPrefix(restUp, "FOREIGN") || strings.HasPrefix(restUp, "CHECK") ||
			strings.HasPrefix(restUp, "CONSTRAINT") || strings.HasPrefix(restUp, "PRIMARY") {
			return req, false
		}
		// Parse the ADD INDEX/UNIQUE INDEX/... specification with the CREATE
		// TABLE table-constraint grammar.
		fake, err := query.Parse("CREATE TABLE __alter (__dummy INT, " + rest + ")")
		if err != nil || fake.Kind != "create_table" || fake.Create == nil || len(fake.Create.Indexes) != 1 {
			return req, false
		}
		id := fake.Create.Indexes[0]
		n := len(id.Columns)
		if len(id.Expressions) > n {
			n = len(id.Expressions)
		}
		if len(id.PrefixLen) > n {
			n = len(id.PrefixLen)
		}
		if n == 0 {
			return req, false
		}
		cols := padStringSlice(id.Columns, n)
		exprs := padStringSlice(id.Expressions, n)
		prefixes := padIntSlice(id.PrefixLen, n)
		for i := 0; i < n; i++ {
			cols[i] = strings.ToLower(cleanTableToken(cols[i]))
			exprs[i] = strings.TrimSpace(exprs[i])
			if cols[i] == "" && exprs[i] == "" {
				return req, false
			}
		}
		idxName := strings.ToLower(cleanTableToken(id.Name))
		if idxName == "" {
			idxName = cols[0]
			if idxName == "" {
				idxName = "functional_index"
			}
		}
		req.table = cleanTableToken(table)
		req.idx = IndexMeta{Name: idxName, Columns: cols, Expressions: exprs, PrefixLen: prefixes, Unique: id.Unique, Fulltext: id.Fulltext, Spatial: id.Spatial}
		req.messageFmt = "table %s altered"
		req.messageArgs = []string{req.table}
		return req, true
	}
	return req, false
}

func padStringSlice(in []string, n int) []string {
	out := make([]string, n)
	copy(out, in)
	return out
}

func padIntSlice(in []int, n int) []int {
	out := make([]int, n)
	copy(out, in)
	return out
}

func (db *DB) tryOnlineIndexBuild(st *query.Statement, sql string, params []any) (Result, bool, error) {
	if st == nil || db.txActive || db.readOnly || db.core == nil {
		return Result{}, false, nil
	}
	req, ok := parseOnlineIndexRequest(st, sql)
	if !ok {
		return Result{}, false, nil
	}
	tableName := strings.ToLower(req.table)
	idx := req.idx
	partCount := len(idx.Columns)
	if len(idx.Expressions) > partCount {
		partCount = len(idx.Expressions)
	}
	if partCount == 0 || idx.Name == "" {
		return Result{}, false, nil
	}
	if (idx.Fulltext || idx.Spatial) && partCount != 1 {
		return Result{}, false, nil
	}

	// Validate against the current schema and register the build before taking
	// the snapshot so no concurrent row write can be missed.
	db.mu.RLock()
	t := db.tables[tableName]
	if t == nil || db.isTempTable(tableName) {
		db.mu.RUnlock()
		return Result{}, false, nil
	}
	baseSchema := t.Schema
	spec, specOK := indexKeySpecForMeta(baseSchema, idx)
	if !specOK {
		db.mu.RUnlock()
		return Result{}, false, nil
	}
	for i := 0; i < spec.parts; i++ {
		if i < len(spec.cols) && spec.cols[i] != nil {
			ci := baseSchema.ColumnIndex(spec.cols[i].Name)
			if ci < 0 {
				db.mu.RUnlock()
				return Result{}, false, nil
			}
			continue
		}
		if i < len(spec.exprs) && spec.exprs[i] != "" {
			if spec.exprNodes[i] == nil {
				node, perr := parseExprSQL(spec.exprs[i])
				if perr != nil {
					db.mu.RUnlock()
					return Result{}, false, nil
				}
				spec.exprNodes[i] = node
			}
			if err := validateExprColumns(spec.exprNodes[i], baseSchema); err != nil {
				db.mu.RUnlock()
				return Result{}, false, nil
			}
			continue
		}
		db.mu.RUnlock()
		return Result{}, false, nil
	}
	for _, ex := range baseSchema.Indexes {
		if strings.EqualFold(ex.Name, idx.Name) {
			db.mu.RUnlock()
			return Result{}, false, nil
		}
	}
	build := &onlineIndexBuild{slots: map[uint64]struct{}{}}
	version := db.versionSnapshot()
	t.registerOnlineBuild(build)
	snap := db.snapshotViewLocked(version)
	hook := db.onlineBuildHook
	db.mu.RUnlock()

	cleanupErrPath := func() {
		snap.ReleaseSnapshot()
		t.unregisterOnlineBuild(build)
	}

	if hook != nil {
		hook(tableName)
	}

	// Snapshot scan/build phase (no DB.mu held; concurrent writers proceed).
	snapT := snap.tables[tableName]
	colIdx := make([]int, len(idx.Columns))
	for i, cn := range idx.Columns {
		if cn != "" {
			colIdx[i] = baseSchema.ColumnIndex(cn)
		} else {
			colIdx[i] = -1
		}
	}
	computeSecondaryVals := func(vals map[string]any) ([]any, error) {
		if spec.special {
			return db.evalSpecKeys(baseSchema, &spec, vals)
		}
		tv := make([]any, len(colIdx))
		for i, ci := range colIdx {
			if ci < 0 || ci >= len(baseSchema.Columns) {
				tv[i] = nil
				continue
			}
			tv[i] = vals[baseSchema.Columns[ci].Name]
		}
		return tv, nil
	}
	isUnique := idx.Unique && !idx.Fulltext && !idx.Spatial
	buildSecondary := !idx.Fulltext && !idx.Spatial && !isUnique
	var (
		keySlots   map[string]map[uint64]struct{}
		slotKey    map[uint64]string
		keyDisplay map[string]string
		slotVals   map[uint64][]any
	)
	if isUnique {
		keySlots = map[string]map[uint64]struct{}{}
		slotKey = map[uint64]string{}
		keyDisplay = map[string]string{}
	} else if buildSecondary {
		slotVals = map[uint64][]any{}
	}
	computeUniqueKey := func(vals map[string]any) (string, string, bool, error) {
		if spec.special {
			keys, err := db.evalSpecKeys(baseSchema, &spec, vals)
			if err != nil {
				return "", "", false, err
			}
			allSet := true
			for _, k := range keys {
				if k == nil {
					allSet = false
					break
				}
			}
			if !allSet {
				return "", "", false, nil
			}
			return indexKeyTupleKey(keys), indexKeyDisplay(keys), true, nil
		}
		if len(idx.Columns) == 1 {
			col := baseSchema.ColumnByName(idx.Columns[0])
			v := vals[col.Name]
			if v == nil {
				return "", "", false, nil
			}
			kb, err := keyBytesForColumn(col, v)
			if err != nil {
				return "", "", false, err
			}
			return string(kb), stringSQL(v), true, nil
		}
		kb, err := keyValuesForGroup(baseSchema, idx.Columns, vals)
		if err != nil {
			return "", "", false, err
		}
		if kb == nil {
			return "", "", false, nil
		}
		disp := make([]string, len(idx.Columns))
		for i, cn := range idx.Columns {
			disp[i] = stringSQL(vals[cn])
		}
		return string(kb), strings.Join(disp, "-"), true, nil
	}
	if snapT != nil && (isUnique || buildSecondary) {
		err := snapT.Scan(func(slot uint64, raw []byte) error {
			if len(raw) == 0 || raw[0] != StatusLive {
				return nil
			}
			vals, err := DecodeRow(baseSchema, raw)
			if err != nil {
				return err
			}
			if isUnique {
				kb, disp, ok, err := computeUniqueKey(vals)
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
				if keySlots[kb] == nil {
					keySlots[kb] = map[uint64]struct{}{}
					keyDisplay[kb] = disp
				}
				keySlots[kb][slot] = struct{}{}
				slotKey[slot] = kb
				return nil
			}
			tv, verr := computeSecondaryVals(vals)
			if verr != nil {
				return verr
			}
			slotVals[slot] = tv
			return nil
		})
		if err != nil {
			cleanupErrPath()
			return Result{}, true, err
		}
	}

	// Release the snapshot (prunes history) before taking the write lock.
	snap.ReleaseSnapshot()

	// Final merge/commit under sessionMu -> catMu -> DB.mu so writers are
	// quiesced and catalog readers are excluded.
	db.sessionMu.Lock()
	db.catMu.Lock()
	db.mu.Lock()
	unlocked := false
	unlockAll := func() {
		if unlocked {
			return
		}
		unlocked = true
		db.mu.Unlock()
		db.catMu.Unlock()
		db.sessionMu.Unlock()
	}
	defer func() {
		if !unlocked {
			// Ensure build is unregistered and locks released on panic paths.
			t.unregisterOnlineBuild(build)
			unlockAll()
		}
	}()
	if db.tables[tableName] != t {
		t.unregisterOnlineBuild(build)
		unlockAll()
		return Result{}, true, fmt.Errorf("table %q was dropped during online index build", tableName)
	}
	if t.Schema.SchemaHash != baseSchema.SchemaHash {
		t.unregisterOnlineBuild(build)
		unlockAll()
		return Result{}, true, fmt.Errorf("table %q schema changed during online index build", tableName)
	}
	t.unregisterOnlineBuild(build)
	changed := build.takeSlots()
	for _, slot := range changed {
		raw, err := t.ReadRow(slot)
		live := err == nil && len(raw) >= baseSchema.RowWidth && raw[0] == StatusLive
		if live && (len(t.rowHist) > 0 || db.activeTxCount() > 0) {
			if vis := db.visibleRawLocked(t, slot, raw); len(vis) >= baseSchema.RowWidth {
				raw = vis
				live = raw[0] == StatusLive
			}
		}
		var vals map[string]any
		if live {
			vals, err = DecodeRow(baseSchema, raw)
			if err != nil {
				unlockAll()
				return Result{}, true, err
			}
		}
		if isUnique {
			if oldK, ok := slotKey[slot]; ok {
				if set := keySlots[oldK]; set != nil {
					delete(set, slot)
					if len(set) == 0 {
						delete(keySlots, oldK)
						delete(keyDisplay, oldK)
					}
				}
				delete(slotKey, slot)
			}
			if live {
				kb, disp, ok, kerr := computeUniqueKey(vals)
				if kerr != nil {
					unlockAll()
					return Result{}, true, kerr
				}
				if ok {
					if keySlots[kb] == nil {
						keySlots[kb] = map[uint64]struct{}{}
						keyDisplay[kb] = disp
					}
					keySlots[kb][slot] = struct{}{}
					slotKey[slot] = kb
				}
			}
		} else if buildSecondary {
			if live {
				tv, verr := computeSecondaryVals(vals)
				if verr != nil {
					unlockAll()
					return Result{}, true, verr
				}
				slotVals[slot] = tv
			} else {
				delete(slotVals, slot)
			}
		}
	}
	if isUnique {
		keyList := make([]string, 0, len(keySlots))
		for k := range keySlots {
			keyList = append(keyList, k)
		}
		sort.Strings(keyList)
		for _, k := range keyList {
			if len(keySlots[k]) > 1 {
				unlockAll()
				return Result{}, true, &mysqlDiagnosticError{code: 1062, state: "23000", message: fmt.Sprintf("Duplicate entry '%s' for key '%s'", keyDisplay[k], idx.Name)}
			}
		}
	}

	// Prepare new schema and installable in-memory indexes.
	newSchema := cloneSchema(baseSchema)
	newSchema.Indexes = append(newSchema.Indexes, idx)
	if isUnique && !spec.special {
		if len(idx.Columns) == 1 {
			if c := newSchema.ColumnByName(idx.Columns[0]); c != nil {
				c.Unique = true
			}
		} else {
			newSchema.UniqueGroups = append(newSchema.UniqueGroups, append([]string(nil), idx.Columns...))
		}
	}
	if err := recomputeSchema(newSchema); err != nil {
		unlockAll()
		return Result{}, true, err
	}
	var newHashIdx *HashIndex
	var hashColName string
	if isUnique && !spec.special && len(idx.Columns) == 1 {
		col := newSchema.ColumnByName(idx.Columns[0])
		newHashIdx = newHashIndex(db.dir, newSchema, col)
		for k, set := range keySlots {
			for slot := range set {
				if err := newHashIdx.Insert([]byte(k), slot); err != nil {
					unlockAll()
					return Result{}, true, err
				}
			}
		}
		_ = newHashIdx.Save()
		hashColName = col.Name
	}
	var newSecondary *secondaryIndexCache
	var newCols []*Column
	var newSecondaryKey string
	if buildSecondary {
		entries := make([]secondaryIndexEntry, 0, len(slotVals))
		for slot, vals := range slotVals {
			entries = append(entries, secondaryIndexEntry{vals: vals, slot: slot})
		}
		var sortCols []*Column
		if spec.special {
			sortCols = spec.cols
		} else {
			for _, cn := range idx.Columns {
				sortCols = append(sortCols, newSchema.ColumnByName(cn))
			}
		}
		sort.SliceStable(entries, func(i, j int) bool {
			c := cmpSecondaryTupleTyped(entries[i].vals, entries[j].vals, sortCols)
			if c != 0 {
				return c < 0
			}
			return entries[i].slot < entries[j].slot
		})
		if spec.special {
			specCopy := spec
			newSecondary = &secondaryIndexCache{spec: &specCopy, entries: entries}
			newSecondaryKey = specCopy.key
		} else {
			newCols = make([]*Column, len(idx.Columns))
			for i, cn := range idx.Columns {
				newCols[i] = newSchema.ColumnByName(cn)
			}
			newSecondary = &secondaryIndexCache{cols: newCols, entries: entries}
			newSecondaryKey = secondaryIndexCacheKey(newCols)
			btEntries := make([]btreeEntry, len(entries))
			for i, e := range entries {
				btEntries[i] = btreeEntry{tuple: encodeIndexTuple(newCols, e.vals), slot: e.slot}
			}
			sort.SliceStable(btEntries, func(i, j int) bool {
				if string(btEntries[i].tuple) != string(btEntries[j].tuple) {
					return string(btEntries[i].tuple) < string(btEntries[j].tuple)
				}
				return btEntries[i].slot < btEntries[j].slot
			})
			path := secondaryBTreePath(db.dir, tableName, newCols)
			if bf, data, berr := buildBTree(newCols, btEntries, db.versionSnapshot(), t.SlotCount()); berr == nil {
				newSecondary.tree = bf
				if werr := writeColdSidecar(path, data); werr == nil {
					newSecondary.path = path
				}
			}
		}
		newSecondary.gen = db.tableGenValue(tableName)
		if newSecondary.spec == nil {
			newSecondary.stateVersion = db.versionSnapshot()
		}
		if newSecondary.spec == nil {
			newSecondary.colsKey = newSecondaryKey
			newSecondary.schemaHash = newSchema.SchemaHash
			newSecondary.writeSeq = t.WriteSeq()
			newSecondary.baseVersion = db.versionSnapshot()
			newSecondary.baseSlotCount = t.SlotCount()
		}
	}

	// Commit schema header + catalog.
	oldSchema := t.Schema
	oldHash := oldSchema.SchemaHash
	if err := t.writeHeaderSchemaHash(newSchema.SchemaHash); err != nil {
		unlockAll()
		return Result{}, true, err
	}
	t.Schema = newSchema
	db.cat.Tables[tableName] = newSchema
	if err := writeCatalog(db.dir, db.cat); err != nil {
		t.Schema = oldSchema
		db.cat.Tables[tableName] = oldSchema
		_ = t.writeHeaderSchemaHash(oldHash)
		unlockAll()
		return Result{}, true, err
	}
	if newHashIdx != nil {
		if db.indexes[tableName] == nil {
			db.indexes[tableName] = map[string]*HashIndex{}
		}
		db.indexes[tableName][hashColName] = newHashIdx
	}
	if newSecondary != nil {
		db.secIdxMu.Lock()
		if db.secIdx == nil {
			db.secIdx = map[string]map[string]*secondaryIndexCache{}
		}
		if db.secIdx[tableName] == nil {
			db.secIdx[tableName] = map[string]*secondaryIndexCache{}
		}
		if old := db.secIdx[tableName][newSecondaryKey]; old != nil && old != newSecondary {
			old.close()
		}
		db.secIdx[tableName][newSecondaryKey] = newSecondary
		db.secIdxMu.Unlock()
	}
	db.bumpQueryCacheForExecLocked(st, sql)
	unlockAll()

	args := make([]any, len(req.messageArgs))
	for i, a := range req.messageArgs {
		args[i] = a
	}
	return Result{Message: fmt.Sprintf(req.messageFmt, args...)}, true, nil
}
