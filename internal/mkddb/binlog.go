package mkddb

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	binlogDefaultFile    = "binlog.000001"
	binlogChecksumCRC32  = "CRC32"
	binlogChecksumNone   = "NONE"
	defaultBinlogMaxSize = int64(1) << 30
)

type binlogEntry struct {
	GTID   string                     `json:"gtid"`
	SQL    string                     `json:"sql"`
	TS     int64                      `json:"ts"`
	Rows   []binlogRowChange          `json:"rows,omitempty"`
	Tables map[string]binlogTableMeta `json:"tables,omitempty"`
}

type binlogRowChange struct {
	Table   string            `json:"table"`
	Op      string            `json:"op"`
	Old     string            `json:"old,omitempty"`
	New     string            `json:"new,omitempty"`
	OldVals map[string]string `json:"old_vals,omitempty"`
	NewVals map[string]string `json:"new_vals,omitempty"`
}

type binlogColumnMeta struct {
	Name        string   `json:"name"`
	Kind        int      `json:"kind"`
	Length      int      `json:"length,omitempty"`
	Precision   int      `json:"precision,omitempty"`
	Scale       int      `json:"scale,omitempty"`
	Values      []string `json:"values,omitempty"`
	SubType     string   `json:"subtype,omitempty"`
	Unsigned    bool     `json:"unsigned,omitempty"`
	Nullable    bool     `json:"nullable,omitempty"`
	IsTimestamp bool     `json:"is_timestamp,omitempty"`
	Offset      int      `json:"offset"`
	Width       int      `json:"width"`
	Charset     string   `json:"charset,omitempty"`
	Collation   string   `json:"collation,omitempty"`
}

type binlogTableMeta struct {
	Columns     []binlogColumnMeta `json:"columns"`
	NullBytes   int                `json:"null_bytes"`
	RowWidth    int                `json:"row_width"`
	Charset     string             `json:"charset,omitempty"`
	Collation   string             `json:"collation,omitempty"`
	PrimaryCols []int              `json:"primary_cols,omitempty"`
}

type rawRowChange struct {
	schema *Schema
	table  string
	op     string
	oldRaw []byte
	newRaw []byte
}

type txBinlogItem struct {
	gtid string
	sql  string
	rows []binlogRowChange
	tabs map[string]binlogTableMeta
}

func serverUUIDForDir(dir string) string {
	abs, _ := filepath.Abs(dir)
	h := sha256.Sum256([]byte("mkddb-server:" + abs))
	hexs := hex.EncodeToString(h[:16])
	return fmt.Sprintf("%s-%s-%s-%s-%s", hexs[0:8], hexs[8:12], hexs[12:16], hexs[16:20], hexs[20:32])
}

func gtidExecutedPath(dir string) string { return filepath.Join(dir, "gtid_executed") }
func gtidPurgedPath(dir string) string   { return filepath.Join(dir, "gtid_purged") }
func binlogIndexPath(dir string) string  { return filepath.Join(dir, "binlog.index") }
func binlogPath(dir string) string {
	// Legacy accessor: returns the active binlog file path, creating the name
	// used for a fresh directory when the core has not initialized yet.
	return filepath.Join(dir, binlogDefaultFile)
}

func binlogFileName(seq int64) string {
	return fmt.Sprintf("binlog.%06d", seq)
}

func isBinlogFileName(name string) bool {
	if !strings.HasPrefix(name, "binlog.") || len(name) != len("binlog.000001") {
		return false
	}
	for i := len("binlog."); i < len(name); i++ {
		if name[i] < '0' || name[i] > '9' {
			return false
		}
	}
	return true
}

func parseBinlogFileSeq(name string) int64 {
	if !isBinlogFileName(name) {
		return 0
	}
	n, err := strconv.ParseInt(name[len("binlog."):], 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func listBinlogFiles(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if isBinlogFileName(e.Name()) {
			out = append(out, e.Name())
		}
	}
	sort.Strings(out)
	return out
}

func writeBinlogIndex(dir string, files []string) error {
	var b strings.Builder
	for _, f := range files {
		b.WriteString(f)
		b.WriteByte('\n')
	}
	return atomicWriteFile(binlogIndexPath(dir), []byte(b.String()))
}

// loadGTIDSetFile reads either a canonical single-line GTID set or the legacy
// newline-per-GTID format.
func loadGTIDSetFile(path string) *gtidSet {
	out := newGTIDSet()
	b, err := os.ReadFile(path)
	if err != nil {
		return out
	}
	text := strings.TrimSpace(string(b))
	if text == "" {
		return out
	}
	if strings.ContainsAny(text, "\n\r") {
		lines := strings.Fields(text)
		text = strings.Join(lines, ",")
	}
	if parsed, err := parseGTIDSet(text); err == nil {
		return parsed
	}
	return out
}

func persistGTIDSet(dir, path string, g *gtidSet) {
	_ = atomicWriteFile(path, []byte(g.String()+"\n"))
}

// gtidJournalCompactBytes bounds the append-only gtid_executed file before it
// is compacted back to a single canonical GTID set line.
const gtidJournalCompactBytes = 4 << 20

// appendGTIDJournalLocked appends one GTID to the append-only gtid_executed
// journal under binlogMu. Replacing the per-statement atomicWriteFile (temp
// file + fsync + rename) removes ~20 ms of APFS durability cost per autocommit
// statement; the append is ordered with a cheap barrier and periodically
// compacted/full-synced.
func (c *dbCore) appendGTIDJournalLocked(dir, gtid string) {
	if c.gtidJournal == nil {
		c.openGTIDJournalLocked(dir)
	}
	if c.gtidJournal == nil {
		persistGTIDSet(dir, gtidExecutedPath(dir), c.gtidExecuted)
		return
	}
	appendStart := time.Now()
	line := append([]byte(gtid), '\n')
	n, werr := c.gtidJournal.Write(line)
	if c.gtidExecuted != nil {
		c.gtidAppendNS.Add(time.Since(appendStart).Nanoseconds())
		c.gtidAppendBytes.Add(int64(n))
	}
	if werr != nil {
		return
	}
	syncStart := time.Now()
	var serr error
	if c.orderedWALSync.Load() {
		serr = syncOrdered(c.gtidJournal)
	} else {
		serr = c.gtidJournal.Sync()
	}
	if c.gtidExecuted != nil {
		c.gtidSyncNS.Add(time.Since(syncStart).Nanoseconds())
		c.gtidSyncCalls.Add(1)
	}
	_ = serr
	c.gtidJournalBytes += int64(n)
	if c.gtidJournalBytes >= gtidJournalCompactBytes {
		c.compactGTIDJournalLocked(dir)
	}
}

func (c *dbCore) openGTIDJournalLocked(dir string) {
	f, err := os.OpenFile(gtidExecutedPath(dir), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err == nil {
		c.gtidJournal = f
		c.gtidJournalBytes = 0
		if st, serr := f.Stat(); serr == nil {
			c.gtidJournalBytes = st.Size()
		}
	}
}

func (c *dbCore) compactGTIDJournalLocked(dir string) {
	if c.gtidJournal != nil {
		_ = c.gtidJournal.Close()
		c.gtidJournal = nil
	}
	persistGTIDSet(dir, gtidExecutedPath(dir), c.gtidExecuted)
	c.openGTIDJournalLocked(dir)
}

func (c *dbCore) closeGTIDJournalLocked(dir string) {
	if c.gtidJournal == nil {
		return
	}
	_ = c.gtidJournal.Sync()
	_ = c.gtidJournal.Close()
	c.gtidJournal = nil
	c.gtidJournalBytes = 0
	// Leave a canonical single-line gtid_executed file on clean shutdown.
	persistGTIDSet(dir, gtidExecutedPath(dir), c.gtidExecuted)
}

// syncBinlogFilesLocked force-syncs the GTID journal and active binlog file to
// stable storage (called by the periodic durability flusher). Caller holds binlogMu.
func (c *dbCore) syncBinlogFilesLocked() error {
	if c.gtidJournal != nil {
		if err := c.gtidJournal.Sync(); err != nil {
			return err
		}
	}
	if c.binlogCurFile != "" {
		f, err := os.OpenFile(filepath.Join(c.dir, c.binlogCurFile), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		serr := f.Sync()
		cerr := f.Close()
		if serr != nil {
			return serr
		}
		return cerr
	}
	return nil
}

func (c *dbCore) initBinlog(dir string) {
	c.binlogMu.Lock()
	defer c.binlogMu.Unlock()
	c.serverUUID = serverUUIDForDir(dir)
	if c.serverID == 0 {
		c.serverID = 1
	}
	if c.gtidMode == "" {
		c.gtidMode = "ON"
	}
	if c.binlogChecksum == "" {
		c.binlogChecksum = binlogChecksumCRC32
	}
	if c.binlogRowMetadata == "" {
		c.binlogRowMetadata = "MINIMAL"
	}
	if c.binlogMaxSize <= 0 {
		c.binlogMaxSize = defaultBinlogMaxSize
	}
	c.gtidExecuted = loadGTIDSetFile(gtidExecutedPath(dir))
	c.gtidPurged = loadGTIDSetFile(gtidPurgedPath(dir))
	c.openGTIDJournalLocked(dir)
	for _, ivs := range c.gtidExecuted.intervals[c.serverUUID] {
		if ivs.end > c.gtidSeq {
			c.gtidSeq = ivs.end
		}
	}
	files := listBinlogFiles(dir)
	if len(files) == 0 {
		// Old single-file databases (or fresh directories) start at 000001.
		files = []string{binlogDefaultFile}
	}
	c.binlogFiles = files
	c.binlogFileSeq = parseBinlogFileSeq(files[len(files)-1])
	c.binlogCurFile = files[len(files)-1]
	curPath := filepath.Join(dir, c.binlogCurFile)
	if f, err := os.OpenFile(curPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
		_ = f.Close()
	}
	_ = writeBinlogIndex(dir, files)
}

func (c *dbCore) currentBinlogNameLocked() string {
	if c.binlogCurFile == "" {
		c.binlogCurFile = binlogDefaultFile
		c.binlogFileSeq = 1
	}
	return c.binlogCurFile
}

func (c *dbCore) binlogFilePath(dir string) string {
	return filepath.Join(dir, c.currentBinlogNameLocked())
}

// rotateBinlogLocked closes the current binlog file and opens the next one.
// Caller holds binlogMu.
func (c *dbCore) rotateBinlogLocked(dir string) error {
	name := c.currentBinlogNameLocked()
	if len(c.binlogFiles) == 0 || c.binlogFiles[len(c.binlogFiles)-1] != name {
		c.binlogFiles = append(c.binlogFiles, name)
	}
	c.binlogFileSeq++
	next := binlogFileName(c.binlogFileSeq)
	f, err := os.OpenFile(filepath.Join(dir, next), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_ = f.Close()
	c.binlogCurFile = next
	c.binlogFiles = append(c.binlogFiles, next)
	_ = writeBinlogIndex(dir, c.binlogFiles)
	return nil
}

func (c *dbCore) maybeRotateBinlogLocked(dir string, addSize int) error {
	if c.binlogMaxSize <= 0 {
		return nil
	}
	st, err := os.Stat(c.binlogFilePath(dir))
	if err != nil {
		return nil
	}
	if st.Size() > 0 && st.Size()+int64(addSize)+1 > c.binlogMaxSize {
		return c.rotateBinlogLocked(dir)
	}
	return nil
}

// appendBinlogEntryLocked writes one entry (called while holding db.mu or
// binlogMu via appendBinlogEntry). Caller holds binlogMu.
func (c *dbCore) appendBinlogEntryLocked(dir, sql string, rows []binlogRowChange, tables map[string]binlogTableMeta, gtidOverride string) (string, error) {
	if c == nil || c.binlogDisabled {
		return "", nil
	}
	gtid := ""
	if gtidOverride != "" && gtidOverride != "AUTOMATIC" {
		if strings.Contains(gtidOverride, "-") {
			// GTID_NEXT may be "uuid:gno" or a tagged GTID; validate basic form.
			uuid, _, nerr := parseSingleGTID(gtidOverride)
			if nerr == nil && uuid != "" {
				gtid = gtidOverride
			}
		}
	}
	if gtid == "" {
		c.gtidSeq++
		gtid = fmt.Sprintf("%s:%d", c.serverUUID, c.gtidSeq)
	}
	if c.serverUUID == "" {
		c.serverUUID = serverUUIDForDir(dir)
	}
	if !strings.HasPrefix(gtid, c.serverUUID+":") {
		// A replica-applied or manually assigned GTID still counts as executed
		// locally, but does not advance our auto sequence.
		if _, gno, err := parseSingleGTID(gtid); err == nil && gno > c.gtidSeq && strings.HasPrefix(gtid, c.serverUUID+":") {
			c.gtidSeq = gno
		}
	}
	entry := binlogEntry{GTID: gtid, SQL: sql, TS: time.Now().Unix(), Rows: rows, Tables: tables}
	b, err := json.Marshal(entry)
	if err != nil {
		return "", err
	}
	if c.gtidExecuted == nil {
		c.gtidExecuted = newGTIDSet()
	}
	// Rotate if needed before writing the entry.
	if rerr := c.maybeRotateBinlogLocked(dir, len(b)); rerr != nil {
		return "", rerr
	}
	f, err := os.OpenFile(c.binlogFilePath(dir), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return "", err
	}
	_, werr := f.Write(append(append([]byte(nil), b...), '\n'))
	cerr := f.Close()
	if werr != nil {
		return "", werr
	}
	if cerr != nil {
		return "", cerr
	}
	if err := c.gtidExecuted.addGTID(gtid); err == nil {
		c.appendGTIDJournalLocked(dir, gtid)
	}
	return gtid, nil
}

// appendBinlogEntry is the legacy 4-argument helper retained for callers that
// do not override GTID_NEXT.
func (c *dbCore) appendBinlogEntry(dir, sql string, rows []binlogRowChange, tables map[string]binlogTableMeta) (string, error) {
	return c.appendBinlogEntryLocked(dir, sql, rows, tables, "")
}

func shouldBinlogStatement(stKind, sql string) bool {
	switch stKind {
	case "insert", "replace", "update", "delete",
		"create_table", "drop_table", "alter_table", "create_index", "drop_index",
		"create_view", "drop_view", "alter_view", "truncate", "truncaterow", "rename_table",
		"create_procedure", "create_function", "drop_routine", "call":
		up := strings.ToUpper(strings.TrimSpace(sql))
		if strings.Contains(up, "TEMPORARY TABLE") || strings.HasPrefix(up, "XA ") {
			return false
		}
		return true
	}
	return false
}

// recordRowChange records a row-level change from DML write paths for MySQL
// row-based binlog events.
func (db *DB) recordRowChange(schema *Schema, oldRaw, newRaw []byte) {
	if db == nil || db.core == nil || db.replicaApplying || db.core.binlogDisabled || !db.writeEval || schema == nil {
		return
	}
	oldLive := len(oldRaw) > 0 && oldRaw[0] == StatusLive
	newLive := len(newRaw) > 0 && newRaw[0] == StatusLive
	op := ""
	switch {
	case oldLive && newLive:
		op = "update"
	case !oldLive && newLive:
		op = "insert"
	case oldLive && !newLive:
		op = "delete"
	default:
		return
	}
	rc := rawRowChange{schema: schema, table: schema.Name, op: op}
	if oldLive {
		rc.oldRaw = append([]byte(nil), oldRaw...)
	}
	if newLive {
		rc.newRaw = append([]byte(nil), newRaw...)
	}
	db.stmtRowChanges = append(db.stmtRowChanges, rc)
}

func tableMetaFromSchema(s *Schema) binlogTableMeta {
	m := binlogTableMeta{NullBytes: s.NullBitmapBytes, RowWidth: s.RowWidth, Charset: s.Charset, Collation: s.Collation}
	pkSet := map[int]bool{}
	if s.PrimaryKey != "" {
		if idx := s.ColumnIndex(s.PrimaryKey); idx >= 0 {
			pkSet[idx] = true
		}
	}
	for _, n := range s.PrimaryColumns {
		if idx := s.ColumnIndex(n); idx >= 0 {
			pkSet[idx] = true
		}
	}
	for i, c := range s.Columns {
		if c.Primary {
			pkSet[i] = true
		}
		if pkSet[i] {
			m.PrimaryCols = append(m.PrimaryCols, i)
		}
		m.Columns = append(m.Columns, binlogColumnMeta{
			Name: c.Name, Kind: int(c.Type.Kind), Length: c.Type.Length,
			Precision: c.Type.Precision, Scale: c.Type.Scale, Values: append([]string(nil), c.Type.Values...), SubType: c.Type.SubType, Unsigned: c.Unsigned,
			Nullable: c.Nullable, IsTimestamp: c.Type.IsTimestamp, Offset: c.Offset, Width: c.Width,
			Charset: c.Charset, Collation: c.Collation,
		})
	}
	return m
}

func schemaHasVarLen(s *Schema) bool {
	if s == nil {
		return false
	}
	for i := range s.Columns {
		if s.Columns[i].Type.isTextFamily() {
			return true
		}
	}
	return false
}

// captureVarVals decodes variable-length column values for binlog row-event
// encoding. Binary kinds are base64-encoded so they survive JSON persistence;
// character kinds are stored as text.
func captureVarVals(s *Schema, raw []byte) map[string]string {
	if s == nil || len(raw) == 0 || raw[0] != StatusLive {
		return nil
	}
	vals, err := DecodeRow(s, raw)
	if err != nil {
		return nil
	}
	out := map[string]string{}
	for i := range s.Columns {
		c := &s.Columns[i]
		if !c.Type.isTextFamily() {
			continue
		}
		v := vals[c.Name]
		if v == nil {
			continue
		}
		switch c.Type.Kind {
		case TypeBlob, TypeGeometry:
			out[c.Name] = base64.StdEncoding.EncodeToString(byteSQL(v))
		default:
			out[c.Name] = stringSQL(v)
		}
	}
	return out
}

func (db *DB) takeRowChangesForBinlog() ([]binlogRowChange, map[string]binlogTableMeta) {
	if len(db.stmtRowChanges) == 0 {
		return nil, nil
	}
	tables := map[string]binlogTableMeta{}
	var rows []binlogRowChange
	for _, rc := range db.stmtRowChanges {
		if _, ok := tables[rc.table]; !ok {
			tables[rc.table] = tableMetaFromSchema(rc.schema)
		}
		br := binlogRowChange{Table: rc.table, Op: rc.op}
		if len(rc.oldRaw) > 0 {
			br.Old = base64.StdEncoding.EncodeToString(rc.oldRaw)
		}
		if len(rc.newRaw) > 0 {
			br.New = base64.StdEncoding.EncodeToString(rc.newRaw)
		}
		if schemaHasVarLen(rc.schema) {
			if len(rc.oldRaw) > 0 {
				br.OldVals = captureVarVals(rc.schema, rc.oldRaw)
			}
			if len(rc.newRaw) > 0 {
				br.NewVals = captureVarVals(rc.schema, rc.newRaw)
			}
		}
		rows = append(rows, br)
	}
	db.stmtRowChanges = nil
	return rows, tables
}

func (db *DB) recordBinlogTop(stKind, sql string) {
	if db == nil || db.core == nil || db.replicaApplying || db.core.binlogDisabled || !shouldBinlogStatement(stKind, sql) {
		db.stmtRowChanges = nil
		return
	}
	rows, tables := db.takeRowChangesForBinlog()
	gtidNext := db.gtidNext
	if gtidNext != "" && gtidNext != "AUTOMATIC" {
		db.gtidNext = ""
	}
	if db.txActive {
		db.txBinlog = append(db.txBinlog, txBinlogItem{gtid: gtidNext, sql: sql, rows: rows, tabs: tables})
		return
	}
	db.core.binlogMu.Lock()
	gtid, _ := db.core.appendBinlogEntryLocked(db.dir, sql, rows, tables, gtidNext)
	db.core.binlogMu.Unlock()
	if gtid != "" {
		db.groupAfterLocalCommit(binlogEntry{GTID: gtid, SQL: sql, TS: time.Now().Unix(), Rows: rows, Tables: tables})
	}
}

func (db *DB) flushTxBinlogLocked() {
	if db == nil || db.core == nil || db.core.binlogDisabled {
		db.txBinlog = nil
		return
	}
	if len(db.txBinlog) == 0 {
		return
	}
	var rows []binlogRowChange
	tabs := map[string]binlogTableMeta{}
	sqls := make([]string, 0, len(db.txBinlog))
	gtidOverride := ""
	for _, item := range db.txBinlog {
		if gtidOverride == "" && item.gtid != "" {
			gtidOverride = item.gtid
		}
		rows = append(rows, item.rows...)
		for k, tm := range item.tabs {
			if _, exists := tabs[k]; !exists {
				tabs[k] = tm
			}
		}
		if item.sql != "" {
			sqls = append(sqls, strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(item.sql), ";")))
		}
	}
	sql := strings.Join(sqls, "; ")
	if sql == "" {
		sql = "BEGIN"
	}
	db.core.binlogMu.Lock()
	gtid, _ := db.core.appendBinlogEntryLocked(db.dir, sql, rows, tabs, gtidOverride)
	db.core.binlogMu.Unlock()
	db.txBinlog = nil
	if gtid != "" {
		db.groupAfterLocalCommit(binlogEntry{GTID: gtid, SQL: sql, TS: time.Now().Unix(), Rows: rows, Tables: tabs})
	}
}

func (db *DB) clearTxBinlogLocked() {
	db.txBinlog = nil
}

// purgeBinlogLocked removes binlog files up to (but not including) keepFile,
// or before the given timestamp when purgeBefore is non-zero.
func (c *dbCore) purgeBinlogLocked(dir, keepFile string, purgeBefore int64) (int, error) {
	if c.binlogCurFile == "" {
		return 0, nil
	}
	removed := 0
	keepSeq := int64(0)
	if keepFile != "" {
		keepSeq = parseBinlogFileSeq(keepFile)
		if keepSeq == 0 {
			return 0, &mysqlDiagnosticError{code: 1105, message: fmt.Sprintf("Unknown binlog file %q", keepFile)}
		}
	}
	var remaining []string
	for _, f := range c.binlogFiles {
		seq := parseBinlogFileSeq(f)
		drop := false
		if keepSeq > 0 && seq < keepSeq {
			drop = true
		}
		if purgeBefore > 0 {
			if st, err := os.Stat(filepath.Join(dir, f)); err == nil && st.ModTime().Unix() < purgeBefore {
				drop = true
			}
		}
		if f == c.binlogCurFile {
			drop = false
		}
		if drop {
			_ = os.Remove(filepath.Join(dir, f))
			removed++
		} else {
			remaining = append(remaining, f)
		}
	}
	c.binlogFiles = remaining
	_ = writeBinlogIndex(dir, remaining)
	return removed, nil
}

// resetBinlogLocked deletes all binlog files and GTID state and starts again
// at binlog.000001.
func (c *dbCore) resetBinlogLocked(dir string) error {
	for _, f := range c.binlogFiles {
		_ = os.Remove(filepath.Join(dir, f))
	}
	for _, f := range listBinlogFiles(dir) {
		_ = os.Remove(filepath.Join(dir, f))
	}
	c.binlogFiles = []string{binlogDefaultFile}
	c.binlogFileSeq = 1
	c.binlogCurFile = binlogDefaultFile
	c.gtidSeq = 0
	c.gtidExecuted = newGTIDSet()
	c.gtidPurged = newGTIDSet()
	f, err := os.OpenFile(filepath.Join(dir, binlogDefaultFile), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_ = f.Close()
	_ = writeBinlogIndex(dir, c.binlogFiles)
	if c.gtidJournal != nil {
		_ = c.gtidJournal.Close()
		c.gtidJournal = nil
	}
	persistGTIDSet(dir, gtidExecutedPath(dir), c.gtidExecuted)
	persistGTIDSet(dir, gtidPurgedPath(dir), c.gtidPurged)
	c.openGTIDJournalLocked(dir)
	return nil
}

func (db *DB) binlogFileSize() int64 {
	if db == nil || db.core == nil {
		return 0
	}
	db.core.binlogMu.Lock()
	name := db.core.currentBinlogNameLocked()
	db.core.binlogMu.Unlock()
	st, err := os.Stat(filepath.Join(db.dir, name))
	if err != nil {
		return 0
	}
	return st.Size()
}

func (db *DB) binlogFileSizeOf(file string) int64 {
	st, err := os.Stat(filepath.Join(db.dir, file))
	if err != nil {
		return 0
	}
	return st.Size()
}

// binlogEventsFrom returns rows for SHOW BINLOG EVENTS backed by the same
// logical event stream positions that COM_BINLOG_DUMP emits.
func (db *DB) binlogEventsFrom(file string, fromPos uint64) ([][]any, error) {
	if file == "" {
		file = db.currentBinlogFile()
	}
	if parseBinlogFileSeq(file) == 0 {
		return nil, nil
	}
	if _, err := os.Stat(filepath.Join(db.dir, file)); err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	evs, err := db.binlogFileEventRows(file)
	if err != nil {
		return nil, err
	}
	var out [][]any
	for _, ev := range evs {
		if ev.endPos <= uint32(fromPos) && ev.startPos < uint32(fromPos) {
			continue
		}
		out = append(out, []any{file, int64(ev.startPos), ev.eventType, int64(db.core.serverIDLocked()), int64(ev.endPos), ev.info})
	}
	return out, nil
}

func (c *dbCore) serverIDLocked() uint32 {
	if c == nil || c.serverID == 0 {
		return 1
	}
	return c.serverID
}

func (db *DB) currentBinlogFile() string {
	if db == nil || db.core == nil {
		return binlogDefaultFile
	}
	db.core.binlogMu.Lock()
	defer db.core.binlogMu.Unlock()
	return db.core.currentBinlogNameLocked()
}

func readBinlogEntriesFromFile(dir, file string) ([]binlogEntry, error) {
	data, err := os.ReadFile(filepath.Join(dir, file))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var entries []binlogEntry
	for _, line := range strings.Split(string(data), "\n") {
		if line == "" {
			continue
		}
		var e binlogEntry
		if json.Unmarshal([]byte(line), &e) == nil {
			entries = append(entries, e)
		}
	}
	return entries, nil
}

// readBinlogEntriesWithPos returns JSON binlog entries paired with their
// logical file positions (starting at magic position 4).
func readBinlogEntriesWithPos(dir string) ([]binlogEntry, []uint64, error) {
	files := listBinlogFiles(dir)
	if len(files) == 0 {
		return nil, nil, nil
	}
	var entries []binlogEntry
	var positions []uint64
	pos := uint64(binlogMagicSz)
	entries, err := readBinlogEntriesFromFile(dir, files[len(files)-1])
	if err != nil {
		return nil, nil, err
	}
	for i := range entries {
		positions = append(positions, pos)
		pos += uint64(len(entries[i].SQL) + 32)
	}
	return entries, positions, nil
}
