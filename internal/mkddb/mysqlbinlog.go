package mkddb

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// mysqlBinlogEvent is one wire-ready MySQL binary log event (header + payload
// + optional CRC32 checksum).
type mysqlBinlogEvent struct {
	typ      byte
	data     []byte
	startPos uint32
	endPos   uint32
	info     string
}

const (
	mtDecimal    = 0x00
	mtTiny       = 0x01
	mtShort      = 0x02
	mtLong       = 0x03
	mtFloat      = 0x04
	mtDouble     = 0x05
	mtTimestamp  = 0x07
	mtLongLong   = 0x08
	mtInt24      = 0x09
	mtDate       = 0x0a
	mtTime       = 0x0b
	mtDateTime   = 0x0c
	mtYear       = 0x0d
	mtVarchar    = 0x0f
	mtBit        = 0x10
	mtTimestamp2 = 0x11
	mtDatetime2  = 0x12
	mtTime2      = 0x13
	mtJSON       = 0xf5
	mtNewDecimal = 0xf6
	mtEnum       = 0xf7
	mtSet        = 0xf8
	mtBlob       = 0xfc
	mtVarString  = 0xfd
	mtString     = 0xfe
	mtGeometry   = 0xff

	evQuery         = 2
	evRotate        = 4
	evFormatDesc    = 15
	evXID           = 16
	evTableMap      = 19
	evWriteRows     = 30
	evUpdateRows    = 31
	evDeleteRows    = 32
	evGTID          = 33
	evAnonymousGTID = 34
	evPreviousGtids = 35

	binlogHeader  = 19
	binlogMagicSz = 4
)

// mysqlFDEPostHeaderLengths mirrors MySQL 8.4's FORMAT_DESCRIPTION_EVENT
// post-header length table for event types 1..42.
var mysqlFDEPostHeaderLengths = []byte{
	0, 13, 0, 8, 0, 0, 0, 0, 4, 0, 4, 0, 0, 0, 99, 0, 4, 26, 8, 0,
	0, 0, 0, 0, 0, 2, 0, 0, 0, 10, 10, 10, 42, 42, 0, 18, 52, 0, 10, 40,
	0, 0,
}

func binlogEventTypeName(typ byte) string {
	switch typ {
	case 2:
		return "Query"
	case 4:
		return "Rotate"
	case 15:
		return "Format_desc"
	case 16:
		return "Xid"
	case 19:
		return "Table_map"
	case 30:
		return "Write_rows"
	case 31:
		return "Update_rows"
	case 32:
		return "Delete_rows"
	case 33:
		return "Gtid"
	case 34:
		return "Anonymous_Gtid"
	case 35:
		return "Previous_gtids"
	}
	return fmt.Sprintf("Unknown(%d)", typ)
}

type mysqlRowCol struct {
	typ       byte
	maxLen    int
	nullable  bool
	kind      TypeKind
	lenBytes  int
	unsigned  bool
	precision int
	scale     int
	fsp       int
	name      string
	charsetID int
	binlogCol []byte // full column metadata for this column
}

type mysqlBinlogBuilder struct {
	pos           uint32
	serverID      uint32
	dbName        string
	filename      string
	checksum      bool
	lastCommitted uint64
	seqNumber     uint64
	xid           uint64
	tableIDs      map[string]uint32
	nextTableID   uint32
}

func newMySQLBinlogBuilder() *mysqlBinlogBuilder {
	return &mysqlBinlogBuilder{pos: binlogMagicSz, serverID: 1, nextTableID: 1, tableIDs: map[string]uint32{}}
}

func (b *mysqlBinlogBuilder) emit(ts uint32, typ byte, payload []byte) mysqlBinlogEvent {
	start := b.pos
	total := binlogHeader + len(payload)
	if b.checksum {
		total += 4
	}
	size := uint32(total)
	b.pos += size
	var hdr [binlogHeader]byte
	binary.LittleEndian.PutUint32(hdr[0:4], ts)
	hdr[4] = typ
	binary.LittleEndian.PutUint32(hdr[5:9], b.serverID)
	binary.LittleEndian.PutUint32(hdr[9:13], size)
	binary.LittleEndian.PutUint32(hdr[13:17], b.pos)
	binary.LittleEndian.PutUint16(hdr[17:19], 0)
	data := make([]byte, 0, total)
	data = append(data, hdr[:]...)
	data = append(data, payload...)
	if b.checksum {
		sum := crc32.ChecksumIEEE(data)
		var cs [4]byte
		binary.LittleEndian.PutUint32(cs[:], sum)
		data = append(data, cs[:]...)
	}
	return mysqlBinlogEvent{typ: typ, data: data, startPos: start, endPos: b.pos}
}

func appendLenEncInt(dst []byte, v uint64) []byte {
	switch {
	case v < 251:
		return append(dst, byte(v))
	case v < 1<<16:
		return append(dst, 0xfc, byte(v), byte(v>>8))
	case v < 1<<24:
		return append(dst, 0xfd, byte(v), byte(v>>8), byte(v>>16))
	default:
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], v)
		dst = append(dst, 0xfe)
		return append(dst, tmp[:]...)
	}
}

func (b *mysqlBinlogBuilder) rotateEvent(filename string, pos uint64, ts uint32) mysqlBinlogEvent {
	rot := make([]byte, 8)
	binary.LittleEndian.PutUint64(rot, pos)
	rot = append(rot, []byte(filename)...)
	ev := b.emit(ts, evRotate, rot)
	ev.info = filename
	return ev
}

func (b *mysqlBinlogBuilder) initialEvents(filename string, createTS uint32) []mysqlBinlogEvent {
	if filename == "" {
		filename = binlogDefaultFile
	}
	// Fake Rotate event so consumers know the log file name and start position.
	out := []mysqlBinlogEvent{b.rotateEvent(filename, binlogMagicSz, 0)}

	// Format description event paired with MySQL 8.4's event type count.
	fde := make([]byte, 0, 104)
	fde = append(fde, 4, 0) // binlog version 4
	ver := make([]byte, 50)
	copy(ver, "8.4.13-mkddb")
	fde = append(fde, ver...)
	ts := createTS
	var t4 [4]byte
	binary.LittleEndian.PutUint32(t4[:], ts)
	fde = append(fde, t4[:]...)
	fde = append(fde, binlogHeader)
	fde = append(fde, mysqlFDEPostHeaderLengths...)
	if b.checksum {
		fde = append(fde, 1) // CRC32
	} else {
		fde = append(fde, 0) // NONE
	}
	ev := b.emit(ts, evFormatDesc, fde)
	ev.info = "start: binlog v 4, server v 8.4.13-mkddb"
	out = append(out, ev)
	return out
}

func uuidToBytes(uuid string) [16]byte {
	var out [16]byte
	parts := strings.Split(strings.TrimSpace(uuid), "-")
	if len(parts) != 5 {
		return out
	}
	hexStr := strings.Join(parts, "")
	if len(hexStr) != 32 {
		return out
	}
	v, err := strconv.ParseUint(hexStr[0:16], 16, 64)
	if err != nil {
		return out
	}
	binary.BigEndian.PutUint64(out[0:8], v)
	v, err = strconv.ParseUint(hexStr[16:32], 16, 64)
	if err != nil {
		return out
	}
	binary.BigEndian.PutUint64(out[8:16], v)
	return out
}

func (b *mysqlBinlogBuilder) gtidEvent(gtid string, ts uint32) (mysqlBinlogEvent, bool) {
	idx := strings.LastIndexByte(gtid, ':')
	if idx < 0 {
		return mysqlBinlogEvent{}, false
	}
	sid := uuidToBytes(gtid[:idx])
	gno, err := strconv.ParseUint(gtid[idx+1:], 10, 64)
	if err != nil || gno == 0 {
		return mysqlBinlogEvent{}, false
	}
	payload := make([]byte, 0, 42)
	payload = append(payload, 1) // flags
	payload = append(payload, sid[:]...)
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], gno)
	payload = append(payload, tmp[:]...)
	payload = append(payload, 2) // logical timestamp type
	lc := b.lastCommitted
	b.seqNumber++
	sn := b.seqNumber
	binary.LittleEndian.PutUint64(tmp[:], lc)
	payload = append(payload, tmp[:]...)
	binary.LittleEndian.PutUint64(tmp[:], sn)
	payload = append(payload, tmp[:]...)
	b.lastCommitted = gno
	ev := b.emit(ts, evGTID, payload)
	ev.info = gtid
	return ev, true
}

func (b *mysqlBinlogBuilder) queryEvent(sql string, ts uint32) mysqlBinlogEvent {
	dbName := b.dbName
	payload := make([]byte, 0, 13+len(dbName)+1+len(sql))
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], 1) // thread id
	payload = append(payload, tmp[:]...)
	binary.LittleEndian.PutUint32(tmp[:], 0) // exec time
	payload = append(payload, tmp[:]...)
	payload = append(payload, byte(len(dbName)))
	payload = append(payload, 0, 0) // error code (2)
	payload = append(payload, 0, 0) // status vars len (2)
	payload = append(payload, []byte(dbName)...)
	payload = append(payload, 0)
	payload = append(payload, []byte(sql)...)
	ev := b.emit(ts, evQuery, payload)
	ev.info = sql
	return ev
}

func (b *mysqlBinlogBuilder) xidEvent(ts uint32) mysqlBinlogEvent {
	b.xid++
	payload := make([]byte, 8)
	binary.LittleEndian.PutUint64(payload, b.xid)
	ev := b.emit(ts, evXID, payload)
	ev.info = strconv.FormatUint(b.xid, 10)
	return ev
}

func (b *mysqlBinlogBuilder) tableID(name string) uint32 {
	if id, ok := b.tableIDs[name]; ok {
		return id
	}
	id := b.nextTableID
	b.nextTableID++
	if id == 0 {
		id = 1
		b.nextTableID = 2
	}
	b.tableIDs[name] = id
	return id
}

func isNumericKind(kind TypeKind) bool {
	switch kind {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeInt, TypeBigInt, TypeMediumInt,
		TypeFloat, TypeDouble, TypeDecimal, TypeYear:
		return true
	}
	return false
}

func isStringKind(kind TypeKind) bool {
	return kind == TypeChar || kind == TypeVarchar || kind == TypeBinary || kind == TypeVarBinary ||
		kind == TypeText || kind == TypeBlob || kind == TypeJSON || kind == TypeEnum || kind == TypeSet || kind == TypeGeometry
}

func blobPackLenFor(maxLen int) int {
	switch {
	case maxLen <= 0xFF:
		return 1
	case maxLen <= 0xFFFF:
		return 2
	case maxLen <= 0xFFFFFF:
		return 3
	default:
		return 4
	}
}

func setMaskFromLabels(labels []string, sv string) uint64 {
	var mask uint64
	if strings.TrimSpace(sv) == "" {
		return 0
	}
	for _, part := range strings.Split(sv, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		for i, lab := range labels {
			if i < 64 && strings.EqualFold(strings.TrimSpace(lab), part) {
				mask |= 1 << uint(i)
				break
			}
		}
	}
	return mask
}

func maxSetOutputLen(vals []string) int {
	n := 0
	for i, v := range vals {
		if i > 0 {
			n++
		}
		n += len(v)
	}
	if n == 0 {
		return 1
	}
	return n
}

func columnResolvedCharset(cm binlogColumnMeta, tableMeta binlogTableMeta) string {
	kind := TypeKind(cm.Kind)
	if kind == TypeBinary || kind == TypeVarBinary || kind == TypeBlob || kind == TypeGeometry {
		return "binary"
	}
	for _, c := range []string{cm.Collation, cm.Charset, tableMeta.Collation, tableMeta.Charset} {
		c = strings.ToLower(strings.TrimSpace(c))
		if c == "" {
			continue
		}
		if info, ok := lookupCollationInfo(c); ok && info.Charset != "" {
			return info.Charset
		}
		if c == "utf8" {
			return "utf8mb3"
		}
		if _, ok := charsetInfoByName[c]; ok {
			return c
		}
	}
	return "utf8mb4"
}

func columnMaxBytesLen(cm binlogColumnMeta, tableMeta binlogTableMeta) int {
	n := cm.Length
	if n <= 0 {
		n = 255
	}
	cs := columnResolvedCharset(cm, tableMeta)
	if info, ok := charsetInfoByName[cs]; ok && info.MaxLen > 1 {
		n *= info.MaxLen
	}
	return n
}

func mysqlRowColFor(cm binlogColumnMeta, tableMeta binlogTableMeta) mysqlRowCol {
	kind := TypeKind(cm.Kind)
	col := mysqlRowCol{kind: kind, nullable: cm.Nullable, unsigned: cm.Unsigned,
		precision: cm.Precision, scale: cm.Scale, fsp: cm.Precision, name: cm.Name}
	col.fsp = 0
	col.charsetID = columnCharsetID(cm, tableMeta)
	switch kind {
	case TypeBool, TypeTinyInt:
		col.typ = mtTiny
	case TypeSmallInt:
		col.typ = mtShort
	case TypeMediumInt:
		col.typ = mtInt24
	case TypeInt:
		col.typ = mtLong
	case TypeBigInt:
		col.typ = mtLongLong
	case TypeYear:
		col.typ = mtYear
	case TypeFloat:
		col.typ = mtFloat
	case TypeDouble:
		col.typ = mtDouble
	case TypeDate:
		col.typ = mtDate
	case TypeDateTime:
		if cm.IsTimestamp {
			col.typ = mtTimestamp2
		} else {
			col.typ = mtDatetime2
		}
		col.fsp = cm.Precision
	case TypeTime:
		col.typ = mtTime2
		col.fsp = cm.Precision
	case TypeDecimal:
		col.typ = mtNewDecimal
	case TypeChar, TypeBinary:
		col.typ = mtString
		col.maxLen = columnMaxBytesLen(cm, tableMeta)
		if col.maxLen < 256 {
			col.lenBytes = 1
		} else {
			col.lenBytes = 2
		}
	case TypeVarchar, TypeVarBinary:
		col.typ = mtVarchar
		col.maxLen = columnMaxBytesLen(cm, tableMeta)
		if col.maxLen < 256 {
			col.lenBytes = 1
		} else {
			col.lenBytes = 2
		}
	case TypeText, TypeBlob:
		col.typ = mtBlob
		col.maxLen = cm.Length
		if col.maxLen <= 0 {
			col.maxLen = 65535
		}
		col.lenBytes = blobPackLenFor(col.maxLen)
	case TypeJSON:
		col.typ = mtJSON
		col.maxLen = 0xFFFFFFFF
		col.lenBytes = 4
	case TypeEnum:
		// ENUM is logged as MYSQL_TYPE_STRING with metadata [ENUM, pack_len];
		// the row image stores the 1-based enum index in little-endian order.
		col.typ = mtString
		col.lenBytes = 1
		if len(cm.Values) > 255 {
			col.lenBytes = 2
		}
		col.maxLen = col.lenBytes
	case TypeSet:
		// SET is logged as MYSQL_TYPE_STRING with metadata [SET, pack_len];
		// the row image stores the member bitmask in little-endian order.
		col.typ = mtString
		switch n := len(cm.Values); {
		case n <= 8:
			col.lenBytes = 1
		case n <= 16:
			col.lenBytes = 2
		case n <= 24:
			col.lenBytes = 3
		case n <= 32:
			col.lenBytes = 4
		default:
			col.lenBytes = 8
		}
		col.maxLen = col.lenBytes
	case TypeGeometry:
		col.typ = mtGeometry
		col.maxLen = 0xFFFFFFFF
		col.lenBytes = 4
	default:
		col.typ = mtVarchar
		col.maxLen = 255
		col.lenBytes = 1
	}
	if col.fsp < 0 || col.fsp > 6 {
		col.fsp = 0
	}
	return col
}

func columnCharsetID(cm binlogColumnMeta, tableMeta binlogTableMeta) int {
	kind := TypeKind(cm.Kind)
	if kind == TypeBlob || kind == TypeJSON || kind == TypeGeometry {
		return 63
	}
	if kind != TypeChar && kind != TypeVarchar && kind != TypeText && kind != TypeEnum && kind != TypeSet &&
		kind != TypeBinary && kind != TypeVarBinary {
		return 0
	}
	if kind == TypeBinary || kind == TypeVarBinary {
		return 63
	}
	coll := cm.Collation
	if coll == "" {
		coll = cm.Charset
	}
	if coll == "" {
		coll = tableMeta.Collation
	}
	if coll == "" {
		coll = tableMeta.Charset
	}
	if coll == "" {
		return 45 // utf8mb4_general_ci
	}
	if info, ok := lookupCollationInfo(coll); ok {
		return info.ID
	}
	if cs, ok := charsetInfoByName[coll]; ok {
		if info, ok2 := lookupCollationInfo(cs.DefaultCollation); ok2 {
			return info.ID
		}
	}
	return 45
}

func (b *mysqlBinlogBuilder) tableMapEvent(table string, meta binlogTableMeta, ts uint32) (mysqlBinlogEvent, []mysqlRowCol) {
	id := b.tableID(table)
	cols := make([]mysqlRowCol, len(meta.Columns))
	types := make([]byte, len(meta.Columns))
	var colMeta []byte
	for i, cm := range meta.Columns {
		rc := mysqlRowColFor(cm, meta)
		cols[i] = rc
		types[i] = rc.typ
		switch rc.typ {
		case mtString:
			cmKind := TypeKind(cm.Kind)
			if cmKind == TypeEnum || cmKind == TypeSet {
				realType := byte(mtEnum)
				if cmKind == TypeSet {
					realType = mtSet
				}
				pack := rc.lenBytes
				if pack < 1 {
					pack = 1
				}
				colMeta = append(colMeta, realType, byte(pack))
				break
			}
			n := rc.maxLen
			if n < 0 {
				n = 0
			}
			if n > 0x3FF {
				n = 0x3FF
			}
			first := byte(0xFE ^ ((n & 0x300) >> 4))
			colMeta = append(colMeta, first, byte(n&0xFF))
		case mtVarchar:
			var m2 [2]byte
			maxLen := rc.maxLen
			if maxLen > 0xffff {
				maxLen = 0xffff
			}
			binary.LittleEndian.PutUint16(m2[:], uint16(maxLen))
			colMeta = append(colMeta, m2[:]...)
		case mtBlob, mtJSON, mtGeometry:
			pack := rc.lenBytes
			if pack < 1 || pack > 4 {
				pack = 1
			}
			colMeta = append(colMeta, byte(pack))
		case mtNewDecimal:
			colMeta = append(colMeta, byte(cm.Precision), byte(cm.Scale))
		case mtDatetime2, mtTime2, mtTimestamp2:
			colMeta = append(colMeta, byte(rc.fsp))
		case mtFloat:
			colMeta = append(colMeta, 4)
		case mtDouble:
			colMeta = append(colMeta, 8)
		}
	}
	payload := make([]byte, 0, 64+len(types)+len(colMeta)+len(meta.Columns))
	var tid [6]byte
	for i := 0; i < 6; i++ {
		tid[i] = byte(uint64(id) >> (8 * i))
	}
	payload = append(payload, tid[:]...)
	payload = append(payload, 1, 0) // flags: TM_BIT_LEN_EXACT_F
	dbName := b.dbName
	payload = append(payload, byte(len(dbName)))
	payload = append(payload, []byte(dbName)...)
	payload = append(payload, 0)
	payload = append(payload, byte(len(table)))
	payload = append(payload, []byte(table)...)
	payload = append(payload, 0)
	payload = appendLenEncInt(payload, uint64(len(cols)))
	payload = append(payload, types...)
	payload = appendLenEncInt(payload, uint64(len(colMeta)))
	payload = append(payload, colMeta...)
	nullBytes := (len(cols) + 7) / 8
	nullBitmap := make([]byte, nullBytes)
	for i, rc := range cols {
		if rc.nullable {
			nullBitmap[i/8] |= 1 << uint(i%8)
		}
	}
	payload = append(payload, nullBitmap...)

	// Optional metadata: SIGNEDNESS (MSB-first one bit per numeric column),
	// then DEFAULT_CHARSET with per-column overrides.
	appendOpt := func(typ byte, data []byte) {
		payload = append(payload, typ)
		payload = appendLenEncInt(payload, uint64(len(data)))
		payload = append(payload, data...)
	}
	var numericIdx []int
	for i, rc := range cols {
		if isNumericKind(rc.kind) {
			numericIdx = append(numericIdx, i)
		}
	}
	if len(numericIdx) > 0 {
		sb := make([]byte, (len(numericIdx)+7)/8)
		for j, ci := range numericIdx {
			if cols[ci].unsigned || cols[ci].kind == TypeYear {
				sb[j/8] |= 0x80 >> uint(j%8)
			}
		}
		appendOpt(1, sb)
	}
	isCharCol := func(kind TypeKind) bool {
		switch kind {
		case TypeChar, TypeVarchar, TypeBinary, TypeVarBinary, TypeText, TypeBlob:
			return true
		}
		return false
	}
	firstString := -1
	for i, rc := range cols {
		if isCharCol(rc.kind) {
			firstString = i
			break
		}
	}
	if firstString >= 0 {
		def := cols[firstString].charsetID
		charsetData := appendLenEncInt(nil, uint64(def))
		charColIdx := 0
		for _, rc := range cols {
			if !isCharCol(rc.kind) {
				continue
			}
			if rc.charsetID != def {
				charsetData = appendLenEncInt(charsetData, uint64(charColIdx))
				charsetData = appendLenEncInt(charsetData, uint64(rc.charsetID))
			}
			charColIdx++
		}
		appendOpt(2, charsetData)
	}
	firstEnumOrSet := -1
	for i, rc := range cols {
		if rc.kind == TypeEnum || rc.kind == TypeSet {
			firstEnumOrSet = i
			break
		}
	}
	if firstEnumOrSet >= 0 {
		def := cols[firstEnumOrSet].charsetID
		charsetData := appendLenEncInt(nil, uint64(def))
		ord := 0
		for _, rc := range cols {
			if rc.kind != TypeEnum && rc.kind != TypeSet {
				continue
			}
			if rc.charsetID != def {
				charsetData = appendLenEncInt(charsetData, uint64(ord))
				charsetData = appendLenEncInt(charsetData, uint64(rc.charsetID))
			}
			ord++
		}
		appendOpt(10, charsetData)
	}
	var enumStrData, setStrData []byte
	for _, cm := range meta.Columns {
		cmKind := TypeKind(cm.Kind)
		if cmKind != TypeEnum && cmKind != TypeSet {
			continue
		}
		dst := &setStrData
		if cmKind == TypeEnum {
			dst = &enumStrData
		}
		*dst = appendLenEncInt(*dst, uint64(len(cm.Values)))
		for _, v := range cm.Values {
			*dst = appendLenEncInt(*dst, uint64(len(v)))
			*dst = append(*dst, []byte(v)...)
		}
	}
	if len(enumStrData) > 0 {
		appendOpt(6, enumStrData)
	}
	if len(setStrData) > 0 {
		appendOpt(5, setStrData)
	}
	var geomTypeData []byte
	for _, cm := range meta.Columns {
		if TypeKind(cm.Kind) == TypeGeometry {
			geomTypeData = appendLenEncInt(geomTypeData, geometrySubtypeCode(cm.SubType))
		}
	}
	if len(geomTypeData) > 0 {
		appendOpt(7, geomTypeData)
	}
	ev := b.emit(ts, evTableMap, payload)
	ev.info = table
	return ev, cols
}

func trimPaddingZeros(b []byte) []byte {
	end := len(b)
	for end > 0 && b[end-1] == 0 {
		end--
	}
	return b[:end]
}

func decodeSignedField(field []byte, unsigned bool) uint64 {
	var u uint64
	for i := 0; i < len(field) && i < 8; i++ {
		u |= uint64(field[i]) << (8 * uint(i))
	}
	if unsigned {
		return u
	}
	// Sign-extend according to field width.
	var signed int64
	switch len(field) {
	case 1:
		signed = int64(int8(u))
	case 2:
		signed = int64(int16(u))
	case 3:
		if u&0x800000 != 0 {
			signed = int64(int32(u | 0xFF000000))
		} else {
			signed = int64(u)
		}
	case 4:
		signed = int64(int32(u))
	default:
		signed = int64(u)
	}
	return uint64(signed)
}

func appendBigEndian(dst []byte, v uint64, n int) []byte {
	for i := n - 1; i >= 0; i-- {
		dst = append(dst, byte(v>>(8*uint(i))))
	}
	return dst
}

func quantizeFractionMicros(micro int64, fsp int) int64 {
	if fsp >= 6 {
		return micro
	}
	if fsp < 0 {
		fsp = 0
	}
	div := int64(ipow10(6 - fsp))
	return (micro / div) * div
}

// encodeRowImageFromMeta builds one MySQL binary row image (row null bitmap +
// column values) from mkddb's fixed-width raw row bytes. Variable-length
// columns are sourced from vals (populated at binlog capture time) instead of
// the 16-byte row descriptor.
func encodeRowImageFromMeta(cols []mysqlRowCol, meta []binlogColumnMeta, raw []byte, vals map[string]string) []byte {
	n := len(cols)
	nullBitmap := make([]byte, (n+7)/8)
	var body []byte
	rawLive := len(raw) > 0
	if rawLive {
		raw = append([]byte(nil), raw...)
		raw[0] = StatusLive
	}
	for i, c := range cols {
		var cm binlogColumnMeta
		if i < len(meta) {
			cm = meta[i]
		}
		if !rawLive || (i < len(meta) && raw[1+i/8]&(1<<uint(i%8)) != 0) {
			nullBitmap[i/8] |= 1 << uint(i%8)
			continue
		}
		if c.kind == TypeEnum || c.kind == TypeSet {
			sv := ""
			if vals != nil {
				sv = vals[cm.Name]
			}
			var val uint64
			if c.kind == TypeEnum {
				for idx, lab := range cm.Values {
					if strings.EqualFold(lab, sv) {
						val = uint64(idx + 1)
						break
					}
				}
			} else {
				val = setMaskFromLabels(cm.Values, sv)
			}
			body = appendBigEndianLE(body, val, c.lenBytes)
			continue
		}
		if c.kind.isTextFamily() {
			var payload []byte
			if sv, ok := vals[cm.Name]; ok {
				switch c.kind {
				case TypeBlob:
					if dec, err := base64.StdEncoding.DecodeString(sv); err == nil {
						payload = dec
					} else {
						payload = []byte(sv)
					}
				case TypeGeometry:
					var raw []byte
					if dec, err := base64.StdEncoding.DecodeString(sv); err == nil {
						raw = dec
					} else {
						raw = []byte(sv)
					}
					if blob, gerr := geometryValueToMySQLBlob(raw); gerr == nil {
						payload = blob
					} else {
						payload = raw
					}
				case TypeJSON:
					if bin, jerr := jsonTextToMySQLBinary(sv); jerr == nil {
						payload = bin
					} else {
						payload = []byte(sv)
					}
				default:
					payload = []byte(sv)
				}
			}
			ln := uint64(len(payload))
			for j := 0; j < c.lenBytes; j++ {
				body = append(body, byte(ln>>(8*uint(j))))
			}
			body = append(body, payload...)
			continue
		}
		end := cm.Offset + cm.Width
		if cm.Offset < 0 || end > len(raw) || cm.Width <= 0 {
			nullBitmap[i/8] |= 1 << uint(i%8)
			continue
		}
		field := raw[cm.Offset:end]
		switch c.typ {
		case mtTiny:
			body = append(body, byte(decodeSignedField(field[:1], c.unsigned)))
		case mtShort:
			body = appendBigEndianLE(body, decodeSignedField(field[:2], c.unsigned), 2)
		case mtInt24:
			body = appendBigEndianLE(body, decodeSignedField(field[:3], c.unsigned), 3)
		case mtLong:
			body = appendBigEndianLE(body, decodeSignedField(field[:4], c.unsigned), 4)
		case mtLongLong:
			body = appendBigEndianLE(body, decodeSignedField(field[:8], c.unsigned), 8)
		case mtYear:
			u := uint64(binary.LittleEndian.Uint16(field[:2]))
			if u == 0 || u < 1901 || u > 2155 {
				body = append(body, 0)
			} else {
				body = append(body, byte(u-1900))
			}
		case mtFloat:
			body = append(body, field[:4]...)
		case mtDouble:
			body = append(body, field[:8]...)
		case mtNewDecimal:
			body = append(body, encodeBinaryDecimalFromRaw(field, cm.Precision, cm.Scale)...)
		case mtDate:
			days := int32(binary.LittleEndian.Uint32(field[:4]))
			var packed uint32
			if days != 0 && days != zeroDateSentinel {
				tm := time.Unix(int64(days)*86400, 0).UTC()
				packed = uint32(tm.Year()*16*32 + int(tm.Month())*32 + tm.Day())
			}
			body = append(body, byte(packed), byte(packed>>8), byte(packed>>16))
		case mtDatetime2:
			us := int64(binary.LittleEndian.Uint64(field[:8]))
			if us == 0 {
				body = appendBigEndian(body, uint64(0x8000000000), 5)
				body = appendBigEndian(body, 0, fractionalBytes(c.fsp))
				break
			}
			tm := time.UnixMicro(us).UTC()
			y, mo, d := tm.Year(), int(tm.Month()), tm.Day()
			h, mi, sec := tm.Hour(), tm.Minute(), tm.Second()
			frac := quantizeFractionMicros(int64(us%1000000), c.fsp)
			ymd := ((y*13 + mo) << 5) | d
			hms := (h << 12) | (mi << 6) | sec
			intpart := int64((ymd << 17) | hms)
			body = appendBigEndian(body, uint64(intpart)+0x8000000000, 5)
			body = appendFracBytes(body, frac, c.fsp)
		case mtTimestamp2:
			us := int64(binary.LittleEndian.Uint64(field[:8]))
			var sec int64
			var frac int64
			if us > 0 {
				sec = us / 1_000_000
				frac = quantizeFractionMicros(us%1_000_000, c.fsp)
			} else if us < 0 {
				sec = us / 1_000_000
				frac = quantizeFractionMicros(us%1_000_000, c.fsp)
			}
			body = appendBigEndian(body, uint64(uint32(sec)), 4)
			body = appendFracBytes(body, frac, c.fsp)
		case mtTime2:
			us := int64(binary.LittleEndian.Uint64(field[:8]))
			neg := us < 0
			abs := us
			if neg {
				abs = -abs
			}
			totalSec := abs / 1_000_000
			micro := quantizeFractionMicros(abs%1_000_000, c.fsp)
			hour := totalSec / 3600
			minute := (totalSec % 3600) / 60
			sec := totalSec % 60
			hms := (hour << 12) | (minute << 6) | sec
			packed := (hms << 24) + micro
			if neg {
				packed = -packed
			}
			if c.fsp >= 5 {
				body = appendBigEndian(body, uint64(packed+0x800000000000), 6)
				break
			}
			intpart := packed >> 24
			frac := packed % (1 << 24)
			body = appendBigEndian(body, uint64(intpart+0x800000), 3)
			body = appendFracBytes(body, frac, c.fsp)
		case mtString, mtVarchar:
			var payload []byte
			if c.kind == TypeChar || c.kind == TypeVarchar {
				payload = trimPaddingZeros(field)
			} else {
				payload = trimPaddingZeros(field)
			}
			if c.typ == mtString && len(field) > 0xFF {
				// Field length >255 still uses max_bytes-defined prefix size.
			}
			if c.lenBytes == 1 {
				ln := len(payload)
				if ln > 255 {
					ln = 255
				}
				body = append(body, byte(ln))
				body = append(body, payload[:ln]...)
			} else {
				ln := len(payload)
				if ln > 65535 {
					ln = 65535
				}
				body = append(body, byte(ln), byte(ln>>8))
				body = append(body, payload[:ln]...)
			}
		default:
			payload := trimPaddingZeros(field)
			body = append(body, byte(len(payload)))
			body = append(body, payload...)
		}
	}
	out := make([]byte, 0, len(nullBitmap)+len(body))
	out = append(out, nullBitmap...)
	out = append(out, body...)
	return out
}

func appendBigEndianLE(dst []byte, v uint64, n int) []byte {
	for i := 0; i < n; i++ {
		dst = append(dst, byte(v>>(8*uint(i))))
	}
	return dst
}

func fractionalBytes(fsp int) int {
	switch {
	case fsp <= 0:
		return 0
	case fsp <= 2:
		return 1
	case fsp <= 4:
		return 2
	default:
		return 3
	}
}

func appendFracBytes(dst []byte, frac int64, fsp int) []byte {
	switch {
	case fsp <= 0:
		return dst
	case fsp <= 2:
		return append(dst, byte(frac/10000))
	case fsp <= 4:
		return appendBigEndian(dst, uint64(frac/100), 2)
	default:
		return appendBigEndian(dst, uint64(frac), 3)
	}
}

func (b *mysqlBinlogBuilder) rowsEvent(change binlogRowChange, meta binlogTableMeta, cols []mysqlRowCol, ts uint32) (mysqlBinlogEvent, error) {
	id := b.tableID(change.Table)
	decodeRaw := func(s string) ([]byte, error) {
		if s == "" {
			return nil, nil
		}
		raw, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			return nil, err
		}
		if len(raw) > 0 {
			raw[0] = StatusLive
		}
		return raw, nil
	}
	var beforeRaw, afterRaw []byte
	var err error
	switch change.Op {
	case "insert":
		afterRaw, err = decodeRaw(change.New)
	case "delete":
		beforeRaw, err = decodeRaw(change.Old)
	case "update":
		if beforeRaw, err = decodeRaw(change.Old); err == nil {
			afterRaw, err = decodeRaw(change.New)
		}
	}
	if err != nil {
		return mysqlBinlogEvent{}, err
	}
	typ := byte(evWriteRows)
	if change.Op == "update" {
		typ = evUpdateRows
	} else if change.Op == "delete" {
		typ = evDeleteRows
	}
	payload := make([]byte, 0, 64)
	var tid [6]byte
	for i := 0; i < 6; i++ {
		tid[i] = byte(uint64(id) >> (8 * i))
	}
	payload = append(payload, tid[:]...)
	payload = append(payload, 1, 0) // flags: STMT_END_F
	payload = append(payload, 2, 0) // v2 extra data length (includes itself)
	payload = appendLenEncInt(payload, uint64(len(cols)))
	bm := presentBitmap(len(cols))
	payload = append(payload, bm...)
	if change.Op == "update" {
		payload = append(payload, bm...)
		payload = append(payload, encodeRowImageFromMeta(cols, meta.Columns, beforeRaw, change.OldVals)...)
		payload = append(payload, encodeRowImageFromMeta(cols, meta.Columns, afterRaw, change.NewVals)...)
	} else if change.Op == "delete" {
		payload = append(payload, encodeRowImageFromMeta(cols, meta.Columns, beforeRaw, change.OldVals)...)
	} else {
		payload = append(payload, encodeRowImageFromMeta(cols, meta.Columns, afterRaw, change.NewVals)...)
	}
	ev := b.emit(ts, typ, payload)
	ev.info = change.Table
	return ev, nil
}

func presentBitmap(n int) []byte {
	b := make([]byte, (n+7)/8)
	for i := 0; i < n; i++ {
		b[i/8] |= 1 << uint(i%8)
	}
	return b
}

func schemaFromBinlogMeta(meta binlogTableMeta) *Schema {
	s := &Schema{NullBitmapBytes: meta.NullBytes, RowWidth: meta.RowWidth, Charset: meta.Charset, Collation: meta.Collation}
	s.Columns = make([]Column, len(meta.Columns))
	pk := map[int]bool{}
	for _, ci := range meta.PrimaryCols {
		pk[ci] = true
	}
	for i, cm := range meta.Columns {
		ct := ColumnType{Kind: TypeKind(cm.Kind), Length: cm.Length, Precision: cm.Precision, Scale: cm.Scale, Values: append([]string(nil), cm.Values...), SubType: cm.SubType, IsTimestamp: cm.IsTimestamp}
		col := Column{Name: strings.ToLower(cm.Name), Type: ct, Unsigned: cm.Unsigned, Nullable: cm.Nullable, Offset: cm.Offset, Width: cm.Width, Charset: cm.Charset, Collation: cm.Collation}
		if pk[i] {
			col.Primary = true
			if s.PrimaryKey == "" {
				s.PrimaryKey = col.Name
			}
			s.PrimaryColumns = append(s.PrimaryColumns, col.Name)
		}
		s.Columns[i] = col
	}
	return s
}

func (b *mysqlBinlogBuilder) eventsForEntry(e binlogEntry, ts uint32, tableMapCache map[string][]mysqlRowCol) []mysqlBinlogEvent {
	var out []mysqlBinlogEvent
	if ev, ok := b.gtidEvent(e.GTID, ts); ok {
		out = append(out, ev)
	}
	if len(e.Rows) > 0 {
		out = append(out, b.queryEvent("BEGIN", ts))
		// Emit one TABLE_MAP per table referenced by the statement.
		emitted := map[string]bool{}
		var cols []mysqlRowCol
		for _, rc := range e.Rows {
			meta, ok := e.Tables[rc.Table]
			if !ok {
				continue
			}
			if !emitted[rc.Table] {
				tmEv, cs := b.tableMapEvent(rc.Table, meta, ts)
				out = append(out, tmEv)
				cols = cs
				tableMapCache[rc.Table] = cs
				emitted[rc.Table] = true
			} else if cs, ok := tableMapCache[rc.Table]; ok {
				cols = cs
			}
			if len(cols) != len(meta.Columns) {
				if cs, ok := tableMapCache[rc.Table]; ok {
					cols = cs
				} else {
					_, cols = b.tableMapEvent(rc.Table, meta, ts)
				}
			}
			rowEv, err := b.rowsEvent(rc, meta, cols, ts)
			if err == nil {
				rowEv.info = rc.Table
				out = append(out, rowEv)
			}
		}
		out = append(out, b.xidEvent(ts))
		return out
	}
	if strings.TrimSpace(e.SQL) != "" {
		out = append(out, b.queryEvent(e.SQL, ts))
	}
	return out
}

func (db *DB) newBinlogBuilderFor(file string, checksum bool) *mysqlBinlogBuilder {
	b := newMySQLBinlogBuilder()
	b.filename = file
	b.dbName = baseDirName(db.dir)
	b.checksum = checksum
	if db != nil && db.core != nil {
		db.core.binlogMu.Lock()
		if db.core.serverID != 0 {
			b.serverID = db.core.serverID
		}
		db.core.binlogMu.Unlock()
	}
	return b
}

type binlogEventInfo struct {
	startPos  uint32
	endPos    uint32
	typ       byte
	eventType string
	info      string
}

func (db *DB) binlogChecksumEnabled() bool {
	if db == nil || db.core == nil {
		return false
	}
	db.core.binlogMu.Lock()
	defer db.core.binlogMu.Unlock()
	return !strings.EqualFold(db.core.binlogChecksum, binlogChecksumNone)
}

// binlogFileEventRows returns every logical event in file with MySQL stream
// positions (starting at offset 4 with the initial Rotate + FDE).
func (db *DB) binlogFileEventRows(file string) ([]binlogEventInfo, error) {
	entries, err := readBinlogEntriesFromFile(db.dir, file)
	if err != nil {
		return nil, err
	}
	builder := db.newBinlogBuilderFor(file, db.binlogChecksumEnabled())
	var createTS uint32
	if len(entries) > 0 && entries[0].TS > 0 {
		createTS = uint32(entries[0].TS)
	}
	var out []binlogEventInfo
	for _, ev := range builder.initialEvents(file, createTS) {
		out = append(out, binlogEventInfo{startPos: ev.startPos, endPos: ev.endPos, typ: ev.typ, eventType: binlogEventTypeName(ev.typ), info: ev.info})
	}
	tableMapCache := map[string][]mysqlRowCol{}
	for _, e := range entries {
		ts := uint32(e.TS)
		if ts == 0 {
			ts = uint32(time.Now().Unix())
		}
		for _, ev := range builder.eventsForEntry(e, ts, tableMapCache) {
			out = append(out, binlogEventInfo{startPos: ev.startPos, endPos: ev.endPos, typ: ev.typ, eventType: binlogEventTypeName(ev.typ), info: ev.info})
		}
	}
	return out, nil
}

// Debug helper used by binlog-dump diagnostics.
func (e mysqlBinlogEvent) String() string {
	return fmt.Sprintf("event{type=%d len=%d}", e.typ, len(e.data))
}

// StreamBinlogDump streams MySQL binary log events for COM_BINLOG_DUMP.
// Each callback event is the raw event bytes (header + payload); the wire
// handler prepends the 0x00 OK header marker.
func (db *DB) StreamBinlogDump(filename string, fromPos uint64, send func([]byte) error, stop func() bool) error {
	return db.streamBinlogDump(filename, fromPos, nil, false, send, stop)
}

// StreamBinlogDumpNonBlock streams existing events and returns without
// waiting for new commits (COM_BINLOG_DUMP with BINLOG_DUMP_NON_BLOCK).
func (db *DB) StreamBinlogDumpNonBlock(filename string, fromPos uint64, send func([]byte) error) error {
	return db.streamBinlogDump(filename, fromPos, nil, true, send, nil)
}

// StreamBinlogDumpGTID implements COM_BINLOG_DUMP_GTID: transactions whose
// GTID appears in clientGTIDs (or gtid_purged) are skipped after replaying
// their events through the builder to keep stream positions consistent.
func (db *DB) StreamBinlogDumpGTID(filename string, fromPos uint64, clientGTIDs *gtidSet, send func([]byte) error, stop func() bool) error {
	return db.streamBinlogDump(filename, fromPos, clientGTIDs, false, send, stop)
}

func (db *DB) binlogFileListSnapshot() ([]string, string) {
	if db == nil || db.core == nil {
		return nil, ""
	}
	db.core.binlogMu.Lock()
	defer db.core.binlogMu.Unlock()
	files := append([]string(nil), db.core.binlogFiles...)
	cur := db.core.currentBinlogNameLocked()
	return files, cur
}

func (db *DB) gtidPurgedSnapshot() *gtidSet {
	if db == nil || db.core == nil {
		return newGTIDSet()
	}
	db.core.binlogMu.Lock()
	defer db.core.binlogMu.Unlock()
	if db.core.gtidPurged == nil {
		return newGTIDSet()
	}
	return db.core.gtidPurged.clone()
}

func (db *DB) streamBinlogDump(filename string, fromPos uint64, clientGTIDs *gtidSet, nonBlock bool, send func([]byte) error, stop func() bool) error {
	if fromPos == 0 {
		fromPos = binlogMagicSz
	}
	files, curFile := db.binlogFileListSnapshot()
	if filename == "" {
		if clientGTIDs != nil && len(files) > 0 {
			// Auto-position starts from the earliest retained binlog file;
			// already-executed transactions are filtered by GTID below.
			filename = files[0]
		} else {
			filename = curFile
			if filename == "" {
				filename = binlogDefaultFile
			}
		}
	}
	// Verify the requested file exists.
	if _, err := os.Stat(filepath.Join(db.dir, filename)); err != nil {
		if os.IsNotExist(err) {
			return &mysqlDiagnosticError{code: 1236, state: "HY000", message: "Could not find first log file name in binary log index file"}
		}
		return err
	}
	// Determine starting position in the file list.
	startIdx := -1
	for i, f := range files {
		if f == filename {
			startIdx = i
			break
		}
	}
	if startIdx < 0 {
		// File exists on disk but is not in the index (e.g. removed); still
		// stream it, then continue with the current file.
		files = append([]string{filename}, files...)
		startIdx = 0
	}
	cur := filename
	curIdxInList := startIdx
	entryIdx := 0
	purged := db.gtidPurgedSnapshot()
	checksumEnabled := db.binlogChecksumEnabled()
	var builder *mysqlBinlogBuilder
	var tableMapCache map[string][]mysqlRowCol
	initPos := uint32(fromPos)
	initOne := func(name string) error {
		builder = db.newBinlogBuilderFor(name, checksumEnabled)
		tableMapCache = map[string][]mysqlRowCol{}
		entries, _ := readBinlogEntriesFromFile(db.dir, name)
		var createTS uint32
		if len(entries) > 0 && entries[0].TS > 0 {
			createTS = uint32(entries[0].TS)
		}
		if send != nil {
			for _, ev := range builder.initialEvents(name, createTS) {
				if err := send(ev.data); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := initOne(cur); err != nil {
		return err
	}

	for {
		if stop != nil && stop() {
			return nil
		}
		entries, err := readBinlogEntriesFromFile(db.dir, cur)
		if err != nil {
			return err
		}
		if entryIdx < len(entries) {
			for entryIdx < len(entries) {
				e := entries[entryIdx]
				entryIdx++
				ts := uint32(e.TS)
				if ts == 0 {
					ts = uint32(time.Now().Unix())
				}
				skipGTID := false
				if e.GTID != "" && clientGTIDs != nil && clientGTIDs.containsGTID(e.GTID) {
					skipGTID = true
				}
				if e.GTID != "" && purged.containsGTID(e.GTID) {
					skipGTID = true
				}
				evs := builder.eventsForEntry(e, ts, tableMapCache)
				for _, ev := range evs {
					if skipGTID {
						continue
					}
					if curIdxInList == startIdx && ev.endPos <= initPos {
						continue
					}
					if send != nil {
						if serr := send(ev.data); serr != nil {
							return serr
						}
					}
				}
			}
			continue
		}
		// No new entries in the current file: follow rotation if a newer file
		// exists in the index.
		snap, curName := db.binlogFileListSnapshot()
		nextFile := ""
		for i, f := range snap {
			if f == cur {
				if i+1 < len(snap) {
					nextFile = snap[i+1]
				}
				break
			}
		}
		if nextFile != "" {
			cur = nextFile
			for i, f := range snap {
				if f == nextFile {
					curIdxInList = i
					break
				}
			}
			entryIdx = 0
			// Emit a fresh Rotate + FDE for the new file (positions reset to
			// that file's logical positions).
			if err := initOne(cur); err != nil {
				return err
			}
			continue
		}
		if nonBlock && cur == curName {
			// Catch any final entries appended while we polled once more.
			ents, _ := readBinlogEntriesFromFile(db.dir, cur)
			if entryIdx >= len(ents) {
				return nil
			}
			continue
		}
		if stop != nil && stop() {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
}

var _ = json.Marshal
var _ = math.MaxInt64
