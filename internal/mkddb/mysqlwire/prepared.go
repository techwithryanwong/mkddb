package mysqlwire

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"

	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/query"
)

type paramTypeWire struct {
	typ      byte
	unsigned bool
}

type preparedStmt struct {
	id           uint32
	sql          string
	stmt         *query.Statement
	numParams    uint16
	resultNames  []string
	resultMeta   []mkddb.ColumnMeta
	paramTypes   []paramTypeWire
	paramNames   []string
	longData     map[uint16][]byte
	cursorActive bool
	cursorCols   []columnDef
	cursorRows   [][]any
	cursorPos    int
}

func trimSQL(raw string) string {
	s := strings.TrimSpace(raw)
	for strings.HasSuffix(s, ";") {
		s = strings.TrimSpace(strings.TrimSuffix(s, ";"))
	}
	return s
}

func (sess *session) handleStmtPrepare(seq byte, raw string) error {
	sql := trimSQL(raw)
	if sql == "" {
		return sess.writeErrPacket(seq, 1065, "42000", "Query was empty")
	}
	sess.currentSQL = sql
	st, err := query.Parse(sql)
	if err != nil {
		return sess.writeErrPacket(seq, 1064, "42000", canonicalSyntaxErrorMessage(err, sql))
	}
	if st.PlaceholderCount > 65535 {
		return sess.writeErrPacket(seq, 1390, "HY000", "Too many placeholders")
	}
	sess.nextStmt++
	if sess.nextStmt == 0 {
		sess.nextStmt = 1
	}
	id := sess.nextStmt
	resultNames := sess.deriveResultNames(st)
	meta := sess.db.DescribeStatementColumns(st)
	if len(meta) != len(resultNames) {
		meta = nil
	}
	ps := &preparedStmt{
		id:          id,
		sql:         sql,
		stmt:        st,
		numParams:   uint16(st.PlaceholderCount),
		resultNames: resultNames,
		resultMeta:  meta,
	}
	sess.stmts[id] = ps

	payload := make([]byte, 0, 12)
	payload = append(payload, 0x00)
	var b4 [4]byte
	binary.LittleEndian.PutUint32(b4[:], id)
	payload = append(payload, b4[:]...)
	var b2 [2]byte
	binary.LittleEndian.PutUint16(b2[:], uint16(len(resultNames)))
	payload = append(payload, b2[:]...)
	binary.LittleEndian.PutUint16(b2[:], ps.numParams)
	payload = append(payload, b2[:]...)
	payload = append(payload, 0x00)       // reserved filler
	payload = append(payload, 0x00, 0x00) // warning count
	cur := seq
	if err := sess.pc.writePacket(cur, payload); err != nil {
		return err
	}
	cur++
	omitMeta := sess.resultsetMetadataOmitted()
	sendBlockTerminator := func() error {
		if sess.clientCaps&capDeprecateEOF == 0 {
			if err := sess.pc.writePacket(cur, eofPacket(sess.responseStatus(), sess.warningCount())); err != nil {
				return err
			}
			cur++
		}
		return nil
	}
	if ps.numParams > 0 {
		if omitMeta {
			// resultset_metadata=NONE suppresses both result and parameter
			// metadata blocks in COM_STMT_PREPARE.
			if err := sendBlockTerminator(); err != nil {
				return err
			}
		} else {
			cols := make([]columnDef, ps.numParams)
			for i := range cols {
				cols[i] = columnDef{Name: "?", Charset: charsetUtf8mb4General, Length: 1024, Type: typeVarString}
			}
			if err := sess.sendFieldDefinitions(&cur, cols); err != nil {
				return err
			}
		}
	}
	if len(resultNames) > 0 {
		if omitMeta {
			// Without CLIENT_DEPRECATE_EOF MySQL still sends a block
			// terminator EOF packet for each non-empty metadata block.
			if err := sendBlockTerminator(); err != nil {
				return err
			}
		} else {
			cols := make([]columnDef, len(resultNames))
			for i, name := range resultNames {
				cols[i] = columnDef{Name: name, Charset: charsetUtf8mb4General, Length: 1024, Type: typeVarString}
				if i < len(meta) && meta[i].HasType {
					cols[i] = columnDefFromMeta(meta[i])
					if cols[i].Name == "" {
						cols[i].Name = name
					}
					if cols[i].OrgName == "" {
						cols[i].OrgName = name
					}
				}
			}
			if err := sess.sendFieldDefinitions(&cur, cols); err != nil {
				return err
			}
		}
	}
	return sess.pc.flush()
}

func (sess *session) deriveResultNames(st *query.Statement) []string {
	switch st.Kind {
	case "select":
		sel := st.Select
		if sel == nil {
			return nil
		}
		if sel.CountStar {
			return []string{"COUNT(*)"}
		}
		if sel.Star {
			table := sel.Table
			if table == "" {
				if tn, ok := sel.From.(*query.TableName); ok {
					table = tn.Name
				}
			}
			if table == "" {
				return nil
			}
			schema, err := sess.db.TableSchema(table)
			if err != nil {
				return nil
			}
			names := make([]string, len(schema.Columns))
			for i, c := range schema.Columns {
				names[i] = c.Name
			}
			return names
		}
		if len(sel.Columns) > 0 {
			return append([]string(nil), sel.Columns...)
		}
		if len(sel.Items) > 0 {
			names := make([]string, 0, len(sel.Items))
			for _, it := range sel.Items {
				if it.Star || it.Expr == nil {
					return nil
				}
				names = append(names, wireItemName(it))
			}
			return names
		}
	case "explain":
		return []string{"plan"}
	}
	return nil
}

func (sess *session) handleStmtExecute(seq byte, data []byte) error {
	if len(data) < 9 {
		return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to mysqld_stmt_execute")
	}
	id := binary.LittleEndian.Uint32(data[0:4])
	st, ok := sess.stmts[id]
	if !ok {
		return sess.writeErrPacket(seq, 1243, "HY000", fmt.Sprintf("Unknown prepared statement handler (%d) given to mysqld_stmt_execute", id))
	}
	flags := data[4]
	var params []any
	var queryAttrs map[string]string
	var err error
	sess.db.ClearQueryAttributes()
	if sess.clientCaps&capQueryAttributes != 0 && (st.numParams > 0 || flags&0x08 != 0) {
		params, queryAttrs, err = decodeExecuteParamsWithAttrs(st, data[9:], flags)
		if queryAttrs != nil {
			sess.db.SetQueryAttributes(queryAttrs)
		}
	} else {
		params, err = decodeExecuteParams(st, data[9:])
	}
	if err != nil {
		return sess.writeErrPacket(seq, 1210, "HY000", fmt.Sprintf("Incorrect arguments to mysqld_stmt_execute: %v", err))
	}
	st.longData = nil
	if err := sess.db.AuthorizeStatement(sess.user, sess.currentRole, st.stmt, st.sql); err != nil {
		return sess.writeMappedError(&seq, err)
	}
	cursorMode := flags&0x01 != 0
	st.cursorActive = false
	st.cursorCols = nil
	st.cursorRows = nil
	st.cursorPos = 0
	if wireIsTxStatementKind(st.stmt.Kind) {
		if len(params) > 0 {
			return sess.sqlError(&seq, 1235, "42000", "bind parameters are not supported in transaction control")
		}
		return sess.handleTransactionCommand(&seq, st.sql, st.stmt)
	}
	sess.bindParams = params
	defer func() { sess.bindParams = nil }()

	if wireIsQueryKind(st.stmt.Kind) {
		if st.stmt.Select != nil && (st.stmt.Kind == "select" || st.stmt.Kind == "with_select" || st.stmt.Kind == "values") && !st.stmt.Select.SelectsValues() {
			if names, rows, ok := sess.evalTrivialSelect(st.stmt.Select); ok {
				if len(st.resultNames) > 0 && len(st.resultNames) != len(names) {
					return sess.sqlError(&seq, 1105, "HY000", "prepared result metadata mismatch")
				}
				if cursorMode {
					return sess.openCursor(&seq, st, names, rows, st.resultMeta)
				}
				return sess.writeBinaryResultSetMeta(&seq, names, rows, st.resultMeta)
			}
		}
		qctx, cancel := sess.queryContext()
		defer cancel()
		rs, err := sess.db.QueryStatementContext(qctx, st.stmt, st.sql, params...)
		if err != nil {
			return sess.writeQueryError(&seq, qctx, err)
		}
		if len(st.resultNames) > 0 && len(st.resultNames) != len(rs.Columns) {
			return sess.sqlError(&seq, 1105, "HY000",
				fmt.Sprintf("prepared result metadata mismatch: prepare had %d columns, execute produced %d", len(st.resultNames), len(rs.Columns)))
		}
		meta := rs.ColMeta
		if len(meta) != len(rs.Columns) {
			meta = st.resultMeta
		}
		if cursorMode {
			return sess.openCursor(&seq, st, rs.Columns, rs.Rows, meta)
		}
		return sess.writeBinaryResultSetMeta(&seq, rs.Columns, rs.Rows, meta)
	}
	res, err := sess.db.ExecStatement(st.stmt, st.sql, params...)
	if err != nil {
		return sess.writeMappedError(&seq, err)
	}
	switch st.stmt.Kind {
	case "set":
		sess.applySet(st.sql)
	case "use":
		if name := extractAfterKeyword(st.sql, "USE"); name != "" {
			sess.currentDB = cleanIdentifier(name)
			if sess.db != nil {
				sess.db.SetCurrentDatabase(sess.currentDB)
			}
		}
	case "transaction", "savepoint", "release":
		sess.applyTransaction(st.sql)
	}
	affected := sess.resultAffectedRows(res)
	if affected < 0 {
		affected = 0
	}
	lastID := res.LastInsertID
	if lastID < 0 {
		lastID = 0
	}
	return sess.writeOK(seq, uint64(affected), uint64(lastID))
}

func (sess *session) openCursor(seq *byte, st *preparedStmt, names []string, rows [][]any, meta []mkddb.ColumnMeta) error {
	var cols []columnDef
	if len(meta) == len(names) && len(meta) > 0 {
		for i := range names {
			if meta[i].HasType {
				cols = append(cols, columnDefFromMeta(meta[i]))
			} else {
				cols = append(cols, columnDef{Name: names[i], OrgName: names[i], Charset: charsetUtf8mb4General, Length: 1024, Type: typeVarString})
			}
		}
	} else {
		cols = inferColumns(names, rows)
	}
	st.cursorCols = cols
	st.cursorRows = rows
	st.cursorPos = 0
	st.cursorActive = true
	include, err := sess.writeResultsetColumnCount(seq, len(cols))
	if err != nil {
		return err
	}
	if include {
		for _, c := range cols {
			if err := sess.pc.writePacket(*seq, columnDefPacket(c)); err != nil {
				return err
			}
			*seq++
		}
	}
	status := sess.responseStatus() | serverStatusCursorExists
	if err := sess.pc.writePacket(*seq, sess.eofOrOK(status, sess.warningCount())); err != nil {
		return err
	}
	*seq++
	return sess.pc.flush()
}

func (sess *session) handleStmtFetch(seq byte, data []byte) error {
	if len(data) < 8 {
		return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to mysqld_stmt_fetch")
	}
	id := binary.LittleEndian.Uint32(data[0:4])
	want := int(binary.LittleEndian.Uint32(data[4:8]))
	st, ok := sess.stmts[id]
	if !ok {
		return sess.writeErrPacket(seq, 1243, "HY000", fmt.Sprintf("Unknown prepared statement handler (%d) given to mysqld_stmt_fetch", id))
	}
	if !st.cursorActive {
		return sess.writeErrPacket(seq, 1325, "HY000", "Cursor is not open")
	}
	remaining := len(st.cursorRows) - st.cursorPos
	take := want
	if take > remaining {
		take = remaining
	}
	if take < 0 {
		take = 0
	}
	cur := seq
	for i := 0; i < take; i++ {
		row := st.cursorRows[st.cursorPos]
		st.cursorPos++
		sess.rowBuf = appendBinaryRow(sess.rowBuf[:0], st.cursorCols, row)
		if err := sess.pc.writePacket(cur, sess.rowBuf); err != nil {
			return err
		}
		cur++
	}
	status := sess.responseStatus()
	if st.cursorPos >= len(st.cursorRows) {
		status |= serverStatusLastRowSent
	} else {
		status |= serverStatusCursorExists
	}
	if err := sess.pc.writePacket(cur, sess.eofOrOK(status, sess.warningCount())); err != nil {
		return err
	}
	return sess.pc.flush()
}

func decodeExecuteParams(st *preparedStmt, args []byte) ([]any, error) {
	n := int(st.numParams)
	if n == 0 {
		return nil, nil
	}
	off := 0
	maskLen := (n + 7) / 8
	if len(args) < maskLen+1 {
		return nil, fmt.Errorf("truncated parameter null bitmap")
	}
	nullMask := args[off : off+maskLen]
	off += maskLen
	bound := args[off]
	off++
	switch bound {
	case 1:
		if len(args) < off+2*n {
			return nil, fmt.Errorf("truncated parameter type array")
		}
		types := make([]paramTypeWire, n)
		for i := 0; i < n; i++ {
			types[i] = paramTypeWire{typ: args[off], unsigned: args[off+1]&0x80 != 0}
			off += 2
		}
		st.paramTypes = types
	case 0:
		if len(st.paramTypes) != n {
			return nil, fmt.Errorf("parameter types not previously bound")
		}
	default:
		return nil, fmt.Errorf("invalid new_params_bound_flag %d", bound)
	}
	params := make([]any, n)
	for i := 0; i < n; i++ {
		if ld, ok := st.longData[uint16(i)]; ok {
			params[i] = string(ld)
			continue
		}
		if nullMask[i/8]&(1<<uint(i%8)) != 0 {
			params[i] = nil
			continue
		}
		v, next, err := decodeParamValue(st.paramTypes[i], args, off)
		if err != nil {
			return nil, fmt.Errorf("parameter %d: %w", i+1, err)
		}
		params[i] = v
		off = next
	}
	return params, nil
}

func decodeParamValue(pt paramTypeWire, b []byte, off int) (any, int, error) {
	need := func(n int) error {
		if off+n > len(b) {
			return fmt.Errorf("truncated value for type 0x%02x", pt.typ)
		}
		return nil
	}
	switch pt.typ {
	case typeNull:
		return nil, off, nil
	case typeTiny:
		if err := need(1); err != nil {
			return nil, off, err
		}
		if pt.unsigned {
			return int64(b[off]), off + 1, nil
		}
		return int64(int8(b[off])), off + 1, nil
	case typeShort, typeYear:
		if err := need(2); err != nil {
			return nil, off, err
		}
		u := binary.LittleEndian.Uint16(b[off:])
		if pt.unsigned {
			return int64(u), off + 2, nil
		}
		return int64(int16(u)), off + 2, nil
	case typeLong, typeInt24:
		if err := need(4); err != nil {
			return nil, off, err
		}
		u := binary.LittleEndian.Uint32(b[off:])
		if pt.unsigned {
			return int64(u), off + 4, nil
		}
		return int64(int32(u)), off + 4, nil
	case typeLongLong:
		if err := need(8); err != nil {
			return nil, off, err
		}
		u := binary.LittleEndian.Uint64(b[off:])
		if pt.unsigned && u > math.MaxInt64 {
			return u, off + 8, nil
		}
		return int64(u), off + 8, nil
	case typeFloat:
		if err := need(4); err != nil {
			return nil, off, err
		}
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(b[off:]))), off + 4, nil
	case typeDouble:
		if err := need(8); err != nil {
			return nil, off, err
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b[off:])), off + 8, nil
	case typeDate:
		return decodeBinaryDate(b, off, false)
	case typeDateTime, typeTimestamp:
		return decodeBinaryDate(b, off, true)
	case typeTime:
		return decodeBinaryTime(b, off)
	case typeDecimal, typeNewDecimal, typeString, typeVarString, typeVarchar,
		typeTinyBlob, typeMediumBlob, typeLongBlob, typeBlob, typeJSON,
		typeEnum, typeSet, typeBit, typeGeometry:
		data, next, ok := readLenEncString(b, off)
		if !ok {
			return nil, off, fmt.Errorf("truncated string value")
		}
		return string(data), next, nil
	default:
		return nil, off, fmt.Errorf("unsupported parameter type 0x%02x", pt.typ)
	}
}

func decodeBinaryDate(b []byte, off int, withTime bool) (any, int, error) {
	if off >= len(b) {
		return nil, off, fmt.Errorf("truncated date value")
	}
	n := int(b[off])
	off++
	if off+n > len(b) {
		return nil, off, fmt.Errorf("truncated date payload")
	}
	if n == 0 {
		if withTime {
			return "0000-00-00 00:00:00", off, nil
		}
		return "0000-00-00", off, nil
	}
	if n != 4 && n != 7 && n != 11 {
		return nil, off, fmt.Errorf("invalid date payload length %d", n)
	}
	year := binary.LittleEndian.Uint16(b[off : off+2])
	month := b[off+2]
	day := b[off+3]
	if !withTime {
		return fmt.Sprintf("%04d-%02d-%02d", year, month, day), off + n, nil
	}
	hour, minute, second := 0, 0, 0
	if n >= 7 {
		hour = int(b[off+4])
		minute = int(b[off+5])
		second = int(b[off+6])
	}
	micro := 0
	if n == 11 {
		micro = int(binary.LittleEndian.Uint32(b[off+7 : off+11]))
	}
	s := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", year, month, day, hour, minute, second)
	if micro > 0 {
		s += fmt.Sprintf(".%06d", micro)
	}
	return s, off + n, nil
}

func decodeBinaryTime(b []byte, off int) (any, int, error) {
	if off >= len(b) {
		return nil, off, fmt.Errorf("truncated time value")
	}
	n := int(b[off])
	off++
	if off+n > len(b) {
		return nil, off, fmt.Errorf("truncated time payload")
	}
	if n == 0 {
		return "00:00:00", off, nil
	}
	if n != 8 && n != 12 {
		return nil, off, fmt.Errorf("invalid time payload length %d", n)
	}
	neg := b[off] != 0
	days := binary.LittleEndian.Uint32(b[off+1 : off+5])
	hour := int(b[off+5])
	minute := int(b[off+6])
	second := int(b[off+7])
	micro := 0
	if n == 12 {
		micro = int(binary.LittleEndian.Uint32(b[off+8 : off+12]))
	}
	totalHours := int(days)*24 + hour
	sign := ""
	if neg {
		sign = "-"
	}
	s := fmt.Sprintf("%s%02d:%02d:%02d", sign, totalHours, minute, second)
	if micro > 0 {
		s += fmt.Sprintf(".%06d", micro)
	}
	return s, off + n, nil
}
