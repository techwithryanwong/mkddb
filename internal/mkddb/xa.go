package mkddb

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

var reXAStmt = regexp.MustCompile(`(?is)^\s*xa\s+(start|begin|end|prepare|commit|rollback|recover)\b\s*(.*)$`)

func xaDir(dir string) string { return filepath.Join(dir, "xa") }

type xaRecord struct {
	XID      string `json:"xid"` // canonical key used for file naming
	GTrid    string `json:"gtrid,omitempty"`
	BQual    string `json:"bqual,omitempty"`
	Prepared string `json:"prepared_at"`
	FormatID int64  `json:"format_id"`
	GTridLen int    `json:"gtrid_length"`
	BQualLen int    `json:"bqual_length"`
}

func xaRecordPath(dir, xid string) string {
	var b strings.Builder
	for i := 0; i < len(xid); i++ {
		b.WriteString(fmt.Sprintf("%02x", xid[i]))
	}
	if b.Len() == 0 {
		b.WriteString("empty")
	}
	return filepath.Join(xaDir(dir), b.String()+".json")
}

func writeXARecord(dir string, xid xaParsedXID) error {
	if err := os.MkdirAll(xaDir(dir), 0o755); err != nil {
		return err
	}
	rec := xaRecord{
		XID:      xid.key,
		GTrid:    xid.gtrid,
		BQual:    xid.bqual,
		Prepared: time.Now().UTC().Format(time.RFC3339),
		FormatID: xid.formatID,
		GTridLen: len(xid.gtrid),
		BQualLen: len(xid.bqual),
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return atomicWriteFile(xaRecordPath(dir, xid.key), b)
}

func removeXARecord(dir, xid string) {
	_ = os.Remove(xaRecordPath(dir, xid))
}

func loadXARecords(dir string) []xaRecord {
	entries, err := os.ReadDir(xaDir(dir))
	if err != nil {
		return nil
	}
	var out []xaRecord
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(xaDir(dir), e.Name()))
		if err != nil {
			continue
		}
		var rec xaRecord
		if json.Unmarshal(b, &rec) == nil && rec.XID != "" {
			if rec.GTrid == "" {
				rec.GTrid = rec.XID
				rec.GTridLen = len(rec.GTrid)
			}
			if rec.FormatID == 0 {
				rec.FormatID = 1
			}
			out = append(out, rec)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].XID < out[j].XID })
	return out
}

type xaParsedXID struct {
	key      string
	gtrid    string
	bqual    string
	formatID int64
}

func parseQuotedXA(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 3 && (s[0] == 'x' || s[0] == 'X') && (s[1] == '\'' || s[1] == '"') && s[len(s)-1] == s[1] {
		// X'hex' XID form: hex-encoded gtrid.
		hexs := strings.ReplaceAll(s[2:len(s)-1], " ", "")
		return strings.ToLower(hexs)
	}
	if len(s) >= 2 && (s[0] == '\'' || s[0] == '"') && s[len(s)-1] == s[0] {
		q := s[0]
		var b strings.Builder
		for i := 1; i < len(s)-1; i++ {
			if s[i] == q && i+1 < len(s)-1 && s[i+1] == q {
				b.WriteByte(q)
				i++
				continue
			}
			b.WriteByte(s[i])
		}
		return b.String()
	}
	return s
}

// splitXAParts splits an XID specification into up to three comma-separated
// parts while respecting quoted strings.
func splitXAParts(s string) []string {
	var parts []string
	var cur strings.Builder
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			cur.WriteByte(c)
			if c == quote {
				if i+1 < len(s) && s[i+1] == quote {
					cur.WriteByte(s[i+1])
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
			cur.WriteByte(c)
			continue
		}
		if c == ',' {
			parts = append(parts, strings.TrimSpace(cur.String()))
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	parts = append(parts, strings.TrimSpace(cur.String()))
	return parts
}

func parseXIDStruct(rest string) (xaParsedXID, bool) {
	r := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(rest), ";"))
	if r == "" {
		return xaParsedXID{}, false
	}
	parts := splitXAParts(r)
	out := xaParsedXID{formatID: 1}
	if len(parts) == 1 {
		out.gtrid = parseQuotedXA(parts[0])
	} else {
		out.gtrid = parseQuotedXA(parts[0])
		if len(parts) >= 2 {
			out.bqual = parseQuotedXA(parts[1])
		}
		if len(parts) >= 3 {
			var fid int64 = 1
			if _, err := fmt.Sscanf(strings.TrimSpace(parts[2]), "%d", &fid); err == nil {
				out.formatID = fid
			}
		}
	}
	if out.gtrid == "" {
		return xaParsedXID{}, false
	}
	if out.bqual == "" && out.formatID == 1 && len(parts) == 1 {
		out.key = out.gtrid
	} else {
		out.key = fmt.Sprintf("%d:%s:%s", out.formatID, out.gtrid, out.bqual)
	}
	return out, true
}

func parseXID(rest string) string {
	x, ok := parseXIDStruct(rest)
	if !ok {
		return ""
	}
	return x.key
}

func (db *DB) execXASQL(sql string) (Result, bool, error) {
	trimmed := strings.TrimSpace(stripSQLComments(sql))
	up := strings.ToUpper(trimmed)
	if !strings.HasPrefix(up, "XA") {
		return Result{}, false, nil
	}
	m := reXAStmt.FindStringSubmatch(trimmed)
	if m == nil {
		return Result{}, true, &mysqlDiagnosticError{code: 1064, message: "invalid XA statement"}
	}
	action := strings.ToLower(m[1])
	rest := strings.TrimSpace(m[2])
	onePhase := false
	if strings.HasSuffix(strings.ToUpper(rest), " ONE PHASE") {
		onePhase = true
		rest = strings.TrimSpace(rest[:len(rest)-len(" ONE PHASE")])
	}
	parsed, okXID := parseXIDStruct(rest)
	if action == "recover" {
		return Result{Message: "XA RECOVER completed"}, true, nil
	}
	xid := parsed.key
	switch action {
	case "start", "begin":
		if db.txActive || db.xaState != "" {
			return Result{}, true, &mysqlDiagnosticError{code: 1400, message: "XAER_OUTSIDE: Some work is done outside global transaction"}
		}
		if !okXID {
			return Result{}, true, &mysqlDiagnosticError{code: 1397, message: "XAER_NOTA: Unknown XID"}
		}
		if err := db.BeginTransaction(); err != nil {
			return Result{}, true, err
		}
		db.xaXID = xid
		db.xaState = "ACTIVE"
		db.xaParsed = parsed
		return Result{Message: "XA START completed"}, true, nil
	case "end":
		if db.xaState != "ACTIVE" || (xid != "" && xid != db.xaXID) {
			return Result{}, true, &mysqlDiagnosticError{code: 1398, message: "XAER_PROTO: XA protocol error"}
		}
		db.xaState = "IDLE"
		return Result{Message: "XA END completed"}, true, nil
	case "prepare":
		if (db.xaState != "IDLE" && db.xaState != "ACTIVE") || (xid != "" && xid != db.xaXID) {
			return Result{}, true, &mysqlDiagnosticError{code: 1398, message: "XAER_PROTO: XA protocol error"}
		}
		if db.xaState == "ACTIVE" {
			return Result{}, true, &mysqlDiagnosticError{code: 1398, message: "XAER_PROTO: XA protocol error"}
		}
		realXID := db.xaXID
		if db.core != nil {
			db.core.xaMu.Lock()
			if db.core.xaPrepared == nil {
				db.core.xaPrepared = map[string]*DB{}
			}
			db.core.xaPrepared[realXID] = db
			db.core.xaMu.Unlock()
		}
		xp := db.xaParsed
		if xp.key == "" {
			xp = parsed
		}
		if xp.gtrid == "" {
			xp.gtrid = realXID
		}
		xp.key = realXID
		_ = writeXARecord(db.dir, xp)
		db.xaState = "PREPARED"
		return Result{Message: "XA PREPARE completed"}, true, nil
	case "commit", "rollback":
		isCommit := action == "commit"
		if (db.xaState == "PREPARED" || db.xaState == "IDLE" || db.xaState == "ACTIVE") && (xid == "" || xid == db.xaXID) {
			if db.xaState == "ACTIVE" && !onePhase {
				return Result{}, true, &mysqlDiagnosticError{code: 1398, message: "XAER_PROTO: XA protocol error"}
			}
			if db.xaState == "IDLE" && !onePhase {
				return Result{}, true, &mysqlDiagnosticError{code: 1398, message: "XAER_PROTO: XA protocol error"}
			}
			_ = db.finishXA(isCommit)
			return Result{Message: "XA " + strings.ToUpper(action) + " completed"}, true, nil
		}
		// Prepared branch may live on another session/connection.
		var owner *DB
		if db.core != nil {
			db.core.xaMu.Lock()
			if db.core.xaPrepared != nil {
				owner = db.core.xaPrepared[xid]
				delete(db.core.xaPrepared, xid)
			}
			db.core.xaMu.Unlock()
		}
		if owner != nil {
			err := owner.finishXA(isCommit)
			if err != nil {
				return Result{}, true, err
			}
			return Result{Message: "XA " + strings.ToUpper(action) + " completed"}, true, nil
		}
		// Recovered-but-not-in-memory branch: allow terminal command and clean up.
		if db.core != nil {
			db.core.xaMu.Lock()
			rec := db.core.xaRecovered[xid]
			if rec {
				delete(db.core.xaRecovered, xid)
			}
			db.core.xaMu.Unlock()
			if rec {
				removeXARecord(db.dir, xid)
				return Result{Message: "XA " + strings.ToUpper(action) + " completed"}, true, nil
			}
		}
		if onePhase {
			return Result{}, true, &mysqlDiagnosticError{code: 1397, message: "XAER_NOTA: Unknown XID"}
		}
		return Result{}, true, &mysqlDiagnosticError{code: 1397, message: "XAER_NOTA: Unknown XID"}
	}
	return Result{}, true, &mysqlDiagnosticError{code: 1398, message: "XAER_PROTO: XA protocol error"}
}

func (db *DB) finishXA(commit bool) error {
	xid := db.xaXID
	var err error
	if commit {
		err = db.CommitTransaction()
	} else {
		err = db.RollbackTransaction()
	}
	if db.core != nil && xid != "" {
		db.core.xaMu.Lock()
		delete(db.core.xaPrepared, xid)
		db.core.xaMu.Unlock()
	}
	removeXARecord(db.dir, xid)
	db.xaXID = ""
	db.xaState = ""
	db.xaParsed = xaParsedXID{}
	if err != nil {
		return err
	}
	return nil
}

type xaRecoverRow struct {
	formatID int64
	gtridLen int
	bqualLen int
	data     string
}

func (db *DB) xaRecoverResult() *ResultSet {
	var rows []xaRecoverRow
	seen := map[string]bool{}
	if db.core != nil {
		db.core.xaMu.Lock()
		for xid, owner := range db.core.xaPrepared {
			if xid == "" || seen[xid] {
				continue
			}
			seen[xid] = true
			gtrid, bqual, fid := xid, "", int64(1)
			if owner != nil && owner.xaParsed.key != "" && owner.xaParsed.key == xid {
				gtrid, bqual, fid = owner.xaParsed.gtrid, owner.xaParsed.bqual, owner.xaParsed.formatID
			}
			rows = append(rows, xaRecoverRow{fid, len(gtrid), len(bqual), gtrid + bqual})
		}
		for xid := range db.core.xaRecovered {
			if xid == "" || seen[xid] {
				continue
			}
			seen[xid] = true
			rows = append(rows, xaRecoverRow{1, len(xid), 0, xid})
		}
		db.core.xaMu.Unlock()
	}
	for _, rec := range loadXARecords(db.dir) {
		if seen[rec.XID] {
			continue
		}
		seen[rec.XID] = true
		gtrid := rec.GTrid
		if gtrid == "" {
			gtrid = rec.XID
		}
		rows = append(rows, xaRecoverRow{rec.FormatID, len(gtrid), len(rec.BQual), gtrid + rec.BQual})
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].data < rows[j].data })
	out := make([][]any, 0, len(rows))
	for _, r := range rows {
		out = append(out, []any{r.formatID, int64(r.gtridLen), int64(r.bqualLen), r.data})
	}
	return &ResultSet{Columns: []string{"formatID", "gtrid_length", "bqual_length", "data"}, Rows: out}
}
