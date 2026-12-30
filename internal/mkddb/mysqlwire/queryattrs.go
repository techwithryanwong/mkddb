package mysqlwire

import (
	"fmt"
	"strings"
)

func readLenEncUint64(b []byte, off int) (uint64, int, bool) {
	if off >= len(b) {
		return 0, off, false
	}
	c := b[off]
	off++
	switch {
	case c < 0xfb:
		return uint64(c), off, true
	case c == 0xfc:
		if off+2 > len(b) {
			return 0, off, false
		}
		return uint64(b[off]) | uint64(b[off+1])<<8, off + 2, true
	case c == 0xfd:
		if off+3 > len(b) {
			return 0, off, false
		}
		return uint64(b[off]) | uint64(b[off+1])<<8 | uint64(b[off+2])<<16, off + 3, true
	case c == 0xfe:
		if off+8 > len(b) {
			return 0, off, false
		}
		var v uint64
		for i := 7; i >= 0; i-- {
			v = v<<8 | uint64(b[off+i])
		}
		return v, off + 8, true
	default:
		return 0, off, false
	}
}

func formatQueryAttrValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case fmt.Stringer:
		return x.String()
	default:
		return fmt.Sprintf("%v", v)
	}
}

// parseBindBody decodes a CLIENT_QUERY_ATTRIBUTES parameter block:
// null bitmap, new_params_bound_flag, optional types+names, then values.
func parseBindBody(data []byte, off int, count int, named bool, st *preparedStmt) (vals []any, names []string, types []paramTypeWire, next int, err error) {
	maskLen := (count + 7) / 8
	if off+maskLen+1 > len(data) {
		return nil, nil, nil, off, fmt.Errorf("truncated parameter null bitmap")
	}
	nullMask := data[off : off+maskLen]
	off += maskLen
	newFlag := data[off]
	off++
	types = make([]paramTypeWire, count)
	names = make([]string, count)
	if newFlag != 0 {
		if off+2*count > len(data) {
			return nil, nil, nil, off, fmt.Errorf("truncated parameter type array")
		}
		for i := 0; i < count; i++ {
			types[i] = paramTypeWire{typ: data[off], unsigned: data[off+1]&0x80 != 0}
			off += 2
		}
		if named {
			for i := 0; i < count; i++ {
				s, nx, ok := readLenEncString(data, off)
				if !ok {
					return nil, nil, nil, off, fmt.Errorf("truncated parameter name")
				}
				names[i] = string(s)
				off = nx
			}
		}
	} else {
		if !named {
			return nil, nil, nil, off, nil
		}
		if st == nil || len(st.paramTypes) < count {
			return nil, nil, nil, off, fmt.Errorf("parameter types not previously bound")
		}
		for i := 0; i < count; i++ {
			types[i] = st.paramTypes[i]
			if i < len(st.paramNames) {
				names[i] = st.paramNames[i]
			}
		}
	}
	vals = make([]any, count)
	for i := 0; i < count; i++ {
		if nullMask[i/8]&(1<<uint(i%8)) != 0 {
			vals[i] = nil
			continue
		}
		v, nx, derr := decodeParamValue(types[i], data, off)
		if derr != nil {
			return nil, nil, nil, off, fmt.Errorf("parameter %d: %w", i+1, derr)
		}
		vals[i] = v
		off = nx
	}
	return vals, names, types, off, nil
}

func (sess *session) parseCOMQueryAttrs(data []byte) (sql string, attrs map[string]string, err error) {
	if sess.clientCaps&capQueryAttributes == 0 {
		return string(data), nil, nil
	}
	off := 0
	count, nx, ok := readLenEncUint64(data, off)
	if !ok {
		return "", nil, errProtocol
	}
	off = nx
	sets, nx, ok := readLenEncUint64(data, off)
	if !ok || sets != 1 {
		return "", nil, errProtocol
	}
	off = nx
	attrs = map[string]string{}
	if count > 0 {
		if count > 65535 {
			return "", nil, errProtocol
		}
		vals, names, _, nx2, berr := parseBindBody(data, off, int(count), true, nil)
		if berr != nil {
			return "", nil, errProtocol
		}
		for i, n := range names {
			if n != "" && vals[i] != nil {
				attrs[n] = formatQueryAttrValue(vals[i])
			}
		}
		off = nx2
	}
	if off > len(data) {
		return "", nil, errProtocol
	}
	sql = string(data[off:])
	sql = strings.TrimRight(sql, "\x00")
	return sql, attrs, nil
}

// decodeExecuteParamsWithAttrs parses COM_STMT_EXECUTE arguments when the
// CLIENT_QUERY_ATTRIBUTES capability has been negotiated.
func decodeExecuteParamsWithAttrs(st *preparedStmt, args []byte, flags byte) (params []any, attrs map[string]string, err error) {
	needCount := st.numParams > 0 || (flags&0x08 != 0)
	if !needCount {
		return nil, nil, nil
	}
	off := 0
	count, nx, ok := readLenEncUint64(args, 0)
	if !ok {
		return nil, nil, fmt.Errorf("truncated parameter count")
	}
	off = nx
	if count == 0 {
		return nil, nil, nil
	}
	if count > 65535 {
		return nil, nil, fmt.Errorf("too many parameters")
	}
	vals, names, types, _, berr := parseBindBody(args, off, int(count), true, st)
	if berr != nil {
		return nil, nil, berr
	}
	st.paramTypes = types
	st.paramNames = names
	if int(count) < int(st.numParams) {
		return nil, nil, fmt.Errorf("not enough parameters supplied")
	}
	params = make([]any, st.numParams)
	copy(params, vals[:st.numParams])
	attrs = map[string]string{}
	for i, n := range names {
		if n != "" && vals[i] != nil {
			attrs[n] = formatQueryAttrValue(vals[i])
		}
	}
	return params, attrs, nil
}

// handleStmtBulkExecute implements COM_STMT_BULK_EXECUTE (MariaDB-compatible
// compact bulk protocol, command code 0xfa).
func (sess *session) handleStmtBulkExecute(seq byte, data []byte) error {
	if len(data) < 6 {
		return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to mysqld_stmt_bulk_execute")
	}
	id := uint32(data[0]) | uint32(data[1])<<8 | uint32(data[2])<<16 | uint32(data[3])<<24
	st, ok := sess.stmts[id]
	if !ok {
		return sess.writeErrPacket(seq, 1243, "HY000", fmt.Sprintf("Unknown prepared statement handler (%d) given to mysqld_stmt_bulk_execute", id))
	}
	flags := uint16(data[4]) | uint16(data[5])<<8
	off := 6
	nParams := int(st.numParams)
	var types []paramTypeWire
	if flags&128 != 0 {
		if off+2*nParams > len(data) {
			return sess.writeErrPacket(seq, 1210, "HY000", "Incorrect arguments to mysqld_stmt_bulk_execute: truncated types")
		}
		types = make([]paramTypeWire, nParams)
		for i := 0; i < nParams; i++ {
			types[i] = paramTypeWire{typ: data[off], unsigned: data[off+1]&0x80 != 0}
			off += 2
		}
		st.paramTypes = types
	} else {
		if len(st.paramTypes) < nParams {
			return sess.writeErrPacket(seq, 1210, "HY000", "parameter types not previously bound")
		}
		types = st.paramTypes[:nParams]
	}
	if nParams == 0 {
		return sess.writeErrPacket(seq, 1210, "HY000", "bulk execute requires a statement with parameters")
	}
	if err := sess.db.AuthorizeStatement(sess.user, sess.currentRole, st.stmt, st.sql); err != nil {
		return sess.writeMappedError(&seq, err)
	}
	var totalAffected uint64
	var lastID uint64
	var unitRows [][]any
	sets := 0
	for off < len(data) {
		params := make([]any, nParams)
		for i := 0; i < nParams; i++ {
			if off >= len(data) {
				return sess.writeErrPacket(seq, 1210, "HY000", "truncated bulk parameter indicator")
			}
			ind := data[off]
			off++
			switch ind {
			case 0:
				v, nx, derr := decodeParamValue(types[i], data, off)
				if derr != nil {
					return sess.writeErrPacket(seq, 1210, "HY000", fmt.Sprintf("Incorrect arguments to mysqld_stmt_bulk_execute: %v", derr))
				}
				params[i] = v
				off = nx
			case 1, 2, 3:
				params[i] = nil
			default:
				return sess.writeErrPacket(seq, 1210, "HY000", fmt.Sprintf("invalid bulk parameter indicator %d", ind))
			}
		}
		res, err := sess.db.ExecStatement(st.stmt, st.sql, params...)
		if err != nil {
			return sess.writeMappedError(&seq, err)
		}
		aff := uint64(0)
		if sess.resultAffectedRows(res) > 0 {
			aff = uint64(sess.resultAffectedRows(res))
		}
		lid := uint64(0)
		if res.LastInsertID > 0 {
			lid = uint64(res.LastInsertID)
		}
		totalAffected += aff
		if lid > lastID {
			lastID = lid
		}
		if flags&64 != 0 {
			unitRows = append(unitRows, []any{int64(aff), int64(lid)})
		}
		sets++
	}
	if sets == 0 {
		return sess.writeErrPacket(seq, 1210, "HY000", "empty bulk execute payload")
	}
	if flags&64 != 0 {
		cur := seq
		return sess.writeTextResultSet(&cur, []string{"Affected rows", "Last insert id"}, unitRows)
	}
	return sess.writeOK(seq, totalAffected, lastID)
}
