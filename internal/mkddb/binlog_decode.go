package mkddb

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"strconv"
	"strings"
	"time"
)

// mysqlTableMap caches a decoded TABLE_MAP_EVENT definition.
type mysqlTableMap struct {
	ID          uint32
	DB          string
	Table       string
	Cols        []mysqlBinlogCol
	NullBytes   int
	PrimaryCols []int
	ColumnNames []string
	EnumValues  [][]string
	SetValues   [][]string
	GeometryTyp []int
}

type mysqlBinlogCol struct {
	Typ         byte
	Kind        TypeKind
	MaxLen      int
	BlobPackLen int
	Precision   int
	Scale       int
	Fsp         int
	Unsigned    bool
	Nullable    bool
	CharsetID   int
	IsString    bool
	IsNumeric   bool
	Name        string
}

type binlogDecodedEvent struct {
	Typ       byte
	Timestamp uint32
	ServerID  uint32
	EventSize uint32
	LogPos    uint32
	Flags     uint16
	Payload   []byte
}

type binlogRowImage struct {
	NullBool []bool
	Vals     []any
	Ops      []bool // true when column present
}

type binlogRowChangeDecoded struct {
	Table  *mysqlTableMap
	Op     string // insert / update / delete
	Before *binlogRowImage
	After  *binlogRowImage
}

// binlogStreamDecoder decodes MySQL binlog events from a replication stream
// (both mkddb-generated and standard MySQL 8.x binary log event formats).
type binlogStreamDecoder struct {
	checksumAlg byte
	tables      map[uint32]*mysqlTableMap
	lastTable   *mysqlTableMap
	curGTID     string
	curBegin    bool
}

func newBinlogStreamDecoder() *binlogStreamDecoder {
	return &binlogStreamDecoder{tables: map[uint32]*mysqlTableMap{}}
}

func decodeEventPayload(eventSize uint32, raw []byte, hasChecksum bool) ([]byte, error) {
	if len(raw) < binlogHeader || int(eventSize) > len(raw) {
		return nil, fmt.Errorf("short binlog event: len=%d size=%d", len(raw), eventSize)
	}
	payloadEnd := len(raw)
	if hasChecksum {
		if len(raw) < 4 {
			return nil, fmt.Errorf("short checksummed event")
		}
		payloadEnd -= 4
	}
	if payloadEnd < binlogHeader {
		return nil, fmt.Errorf("empty event payload")
	}
	return raw[binlogHeader:payloadEnd], nil
}

func (d *binlogStreamDecoder) Decode(raw []byte) (*binlogDecodedEvent, error) {
	if len(raw) < binlogHeader {
		return nil, fmt.Errorf("short binlog header")
	}
	ev := &binlogDecodedEvent{
		Timestamp: binary.LittleEndian.Uint32(raw[0:4]),
		Typ:       raw[4],
		ServerID:  binary.LittleEndian.Uint32(raw[5:9]),
		EventSize: binary.LittleEndian.Uint32(raw[9:13]),
		LogPos:    binary.LittleEndian.Uint32(raw[13:17]),
		Flags:     binary.LittleEndian.Uint16(raw[17:19]),
	}
	if int(ev.EventSize) != len(raw) {
		return nil, fmt.Errorf("binlog event size mismatch: header=%d actual=%d", ev.EventSize, len(raw))
	}
	hasChecksum := d.checksumAlg != 0
	if ev.Typ == evFormatDesc {
		// FDE carries the checksum algorithm byte at the end of the payload
		// (before the trailing checksum when present).
		if len(raw) < binlogHeader+1 {
			return nil, fmt.Errorf("short format description event")
		}
		// The last byte of the raw event is either the algorithm byte (when
		// checksum is NONE) or the last byte of the CRC32 trailer.
		// Determine checksum presence from the known FDE layout length.
		payloadLen := len(raw) - binlogHeader
		algPos := len(raw) - 1
		if payloadLen >= 2+50+4+1+len(mysqlFDEPostHeaderLengths)+1+4 {
			candidate := raw[len(raw)-5]
			if candidate == 1 || candidate == 0 {
				// Ambiguous for alg=0 with trailing bytes; MySQL only supports
				// NONE/CRC32, and a CRC32 trailer makes the layout exact.
				if candidate != 0 || payloadLen == 2+50+4+1+len(mysqlFDEPostHeaderLengths)+1+4 {
					algPos = len(raw) - 5
				}
			}
		}
		alg := raw[algPos]
		d.checksumAlg = alg
		hasChecksum = alg != 0
		if hasChecksum {
			if len(raw) < binlogHeader+4 {
				return nil, fmt.Errorf("short checksummed FDE")
			}
			want := binary.LittleEndian.Uint32(raw[len(raw)-4:])
			got := crc32.ChecksumIEEE(raw[:len(raw)-4])
			if want != got {
				return nil, fmt.Errorf("FDE checksum mismatch")
			}
			ev.Payload = raw[binlogHeader : len(raw)-4]
		} else {
			ev.Payload = raw[binlogHeader:]
		}
		return ev, nil
	}
	if hasChecksum && d.checksumAlg == 1 {
		want := binary.LittleEndian.Uint32(raw[len(raw)-4:])
		got := crc32.ChecksumIEEE(raw[:len(raw)-4])
		if want != got {
			return nil, fmt.Errorf("binlog event checksum mismatch on event type %d pos %d", ev.Typ, ev.LogPos)
		}
	}
	payload, err := decodeEventPayload(ev.EventSize, raw, hasChecksum)
	if err != nil {
		return nil, err
	}
	ev.Payload = payload
	return ev, nil
}

func binlogReadLenEnc(b []byte, off int) (uint64, int, bool) {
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
		return uint64(binary.LittleEndian.Uint16(b[off:])), off + 2, true
	case c == 0xfd:
		if off+3 > len(b) {
			return 0, off, false
		}
		return uint64(b[off]) | uint64(b[off+1])<<8 | uint64(b[off+2])<<16, off + 3, true
	case c == 0xfe:
		if off+8 > len(b) {
			return 0, off, false
		}
		return binary.LittleEndian.Uint64(b[off:]), off + 8, true
	}
	return 0, off, false
}

func binlogReadLenEncStr(b []byte, off int) ([]byte, int, bool) {
	n, next, ok := binlogReadLenEnc(b, off)
	if !ok || next+int(n) > len(b) {
		return nil, off, false
	}
	return b[next : next+int(n)], next + int(n), true
}

// ParseGTIDEvent extracts the GTID from a GTID/ANONYMOUS_GTID event payload.
func parseGTIDEventPayload(payload []byte) string {
	if len(payload) < 25 {
		return ""
	}
	// flags (1) + SID (16) + GNO (8)
	flags := payload[0]
	if flags&0x01 != 0 {
		// STANDALONE/ANONYMOUS flag; SID may be zero for anonymous events.
	}
	uuid := bytesToUUID(payload[1:17])
	gno := binary.LittleEndian.Uint64(payload[17:25])
	if gno == 0 {
		return ""
	}
	return fmt.Sprintf("%s:%d", uuid, gno)
}

func parseQueryEventPayload(payload []byte) (db, sql string, ok bool) {
	if len(payload) < 13 {
		return "", "", false
	}
	dbLen := int(payload[8])
	statusLen := int(binary.LittleEndian.Uint16(payload[11:13]))
	off := 13 + statusLen
	if off+dbLen+1 > len(payload) {
		return "", "", false
	}
	db = string(payload[off : off+dbLen])
	off += dbLen + 1
	return db, string(payload[off:]), true
}

func decodeTableMapEvent(payload []byte, dec *binlogStreamDecoder) (*mysqlTableMap, error) {
	if len(payload) < 8 {
		return nil, fmt.Errorf("short table map event")
	}
	id := uint32(0)
	for i := 0; i < 6; i++ {
		id |= uint32(payload[i]) << (8 * uint(i))
	}
	off := 8
	dbLen := int(payload[off])
	off++
	if off+dbLen+1 > len(payload) {
		return nil, fmt.Errorf("short table map db name")
	}
	db := string(payload[off : off+dbLen])
	off += dbLen + 1
	tblLen := int(payload[off])
	off++
	if off+tblLen+1 > len(payload) {
		return nil, fmt.Errorf("short table map table name")
	}
	table := string(payload[off : off+tblLen])
	off += tblLen + 1
	colCnt, next, ok := binlogReadLenEnc(payload, off)
	if !ok || next+int(colCnt) > len(payload) {
		return nil, fmt.Errorf("short table map column count")
	}
	off = next
	types := payload[off : off+int(colCnt)]
	off += int(colCnt)
	metaLen, next, ok := binlogReadLenEnc(payload, off)
	if !ok || next+int(metaLen) > len(payload) {
		return nil, fmt.Errorf("short table map metadata")
	}
	off = next
	meta := payload[off : off+int(metaLen)]
	off += int(metaLen)
	nullBytes := (int(colCnt) + 7) / 8
	if off+nullBytes > len(payload) {
		return nil, fmt.Errorf("short table map null bitmap")
	}
	nullBits := payload[off : off+nullBytes]
	off += nullBytes
	opt := payload[off:]

	tm := &mysqlTableMap{ID: id, DB: db, Table: table, NullBytes: nullBytes,
		Cols: make([]mysqlBinlogCol, colCnt)}
	mo := 0
	for i, typ := range types {
		col := &tm.Cols[i]
		col.Typ = typ
		col.Nullable = nullBits[i/8]&(1<<uint(i%8)) != 0
		switch typ {
		case mtTiny:
			col.Kind = TypeTinyInt
			col.IsNumeric = true
		case mtShort:
			col.Kind = TypeSmallInt
			col.IsNumeric = true
		case mtInt24:
			col.Kind = TypeMediumInt
			col.IsNumeric = true
		case mtLong:
			col.Kind = TypeInt
			col.IsNumeric = true
		case mtLongLong:
			col.Kind = TypeBigInt
			col.IsNumeric = true
		case mtYear:
			col.Kind = TypeYear
			col.IsNumeric = true
		case mtFloat:
			col.Kind = TypeFloat
			col.IsNumeric = true
			if mo < len(meta) {
				mo++ // pack length
			}
		case mtDouble:
			col.Kind = TypeDouble
			col.IsNumeric = true
			if mo < len(meta) {
				mo++
			}
		case mtNewDecimal:
			col.Kind = TypeDecimal
			col.IsNumeric = true
			if mo+2 <= len(meta) {
				col.Precision = int(meta[mo])
				col.Scale = int(meta[mo+1])
				mo += 2
			}
		case mtDate:
			col.Kind = TypeDate
		case mtDatetime2:
			col.Kind = TypeDateTime
			if mo < len(meta) {
				col.Fsp = int(meta[mo])
				mo++
			}
		case mtTimestamp2:
			col.Kind = TypeDateTime
			if mo < len(meta) {
				col.Fsp = int(meta[mo])
				mo++
			}
		case mtTime2:
			col.Kind = TypeTime
			if mo < len(meta) {
				col.Fsp = int(meta[mo])
				mo++
			}
		case mtDateTime:
			col.Kind = TypeDateTime
		case mtTimestamp:
			col.Kind = TypeDateTime
		case mtTime:
			col.Kind = TypeTime
		case mtString:
			if mo+2 <= len(meta) {
				b0, b1 := meta[mo], meta[mo+1]
				if b0 == mtEnum || b0 == mtSet {
					if b0 == mtEnum {
						col.Kind = TypeEnum
					} else {
						col.Kind = TypeSet
					}
					col.BlobPackLen = int(b1)
					if col.BlobPackLen < 1 || col.BlobPackLen > 8 {
						col.BlobPackLen = 1
					}
					col.MaxLen = col.BlobPackLen
					col.IsString = false
				} else {
					col.Kind = TypeChar
					col.IsString = true
					hi := int(b0 ^ 0xFE)
					col.MaxLen = int(b1) | (hi << 8)
					if col.MaxLen <= 0 {
						col.MaxLen = int(b1)
					}
				}
				mo += 2
			} else {
				col.Kind = TypeChar
				col.IsString = true
			}
		case mtVarchar, mtVarString:
			col.Kind = TypeVarchar
			col.IsString = true
			if mo+2 <= len(meta) {
				col.MaxLen = int(binary.LittleEndian.Uint16(meta[mo:]))
				mo += 2
				if col.MaxLen <= 0 {
					col.MaxLen = 255
				}
			}
		case mtBlob, mtJSON, mtGeometry:
			if typ == mtJSON {
				col.Kind = TypeJSON
			} else if typ == mtGeometry {
				col.Kind = TypeGeometry
			} else {
				col.Kind = TypeVarchar
			}
			col.IsString = typ == mtBlob
			if mo < len(meta) {
				col.BlobPackLen = int(meta[mo])
				mo++
			}
			if col.BlobPackLen < 1 || col.BlobPackLen > 4 {
				if typ == mtJSON || typ == mtGeometry {
					col.BlobPackLen = 4
				} else {
					col.BlobPackLen = 1
				}
			}
		}
	}
	// Nullability of the table's columns is stored in the null bitmap.
	// Parse optional metadata TLVs.
	colNameCount := 0
	for o := 0; o < len(opt); {
		typ := opt[o]
		o++
		ln, n2, ok := binlogReadLenEnc(opt, o)
		if !ok || n2+int(ln) > len(opt) {
			break
		}
		o = n2
		val := opt[o : o+int(ln)]
		o += int(ln)
		switch typ {
		case 1: // SIGNEDNESS: MSB-first across numeric columns only
			ni := 0
			for ci := range tm.Cols {
				if !tm.Cols[ci].IsNumeric {
					continue
				}
				byteIdx := ni / 8
				if byteIdx < len(val) {
					if val[byteIdx]&(0x80>>uint(ni%8)) != 0 {
						tm.Cols[ci].Unsigned = true
					}
				}
				ni++
			}
		case 2: // DEFAULT_CHARSET: lenenc default + (lenenc char-col-index, lenenc cs)*
			cs, n3, ok3 := binlogReadLenEnc(val, 0)
			if ok3 {
				for ci := range tm.Cols {
					if tm.Cols[ci].IsString {
						tm.Cols[ci].CharsetID = int(cs)
					}
				}
				po := n3
				for po < len(val) {
					charIdx, n4, ok4 := binlogReadLenEnc(val, po)
					if !ok4 {
						break
					}
					cs2, n5, ok5 := binlogReadLenEnc(val, n4)
					if !ok5 {
						break
					}
					// Column index is the ordinal among character (string)
					// columns, not the overall column position.
					sidx := 0
					for ci := range tm.Cols {
						if !tm.Cols[ci].IsString {
							continue
						}
						if sidx == int(charIdx) {
							tm.Cols[ci].CharsetID = int(cs2)
							break
						}
						sidx++
					}
					po = n5
				}
			}
		case 3: // COLUMN_CHARSET: one lenenc per string column
			po := 0
			for ci := range tm.Cols {
				if !tm.Cols[ci].IsString {
					continue
				}
				cs, n4, ok4 := binlogReadLenEnc(val, po)
				if !ok4 {
					break
				}
				tm.Cols[ci].CharsetID = int(cs)
				po = n4
			}
		case 4: // COLUMN_NAME: lenenc strings per column
			po := 0
			for ci := range tm.Cols {
				name, n4, ok4 := binlogReadLenEncStr(val, po)
				if !ok4 {
					break
				}
				tm.Cols[ci].Name = string(name)
				tm.ColumnNames = append(tm.ColumnNames, string(name))
				po = n4
				colNameCount++
			}
		case 5: // SET_STR_VALUE: per SET column value list
			po := 0
			for ci := range tm.Cols {
				if tm.Cols[ci].Kind != TypeSet {
					continue
				}
				nvals, n4, ok4 := binlogReadLenEnc(val, po)
				if !ok4 {
					break
				}
				po = n4
				vals := make([]string, 0, nvals)
				for j := uint64(0); j < nvals; j++ {
					sv, n5, ok5 := binlogReadLenEncStr(val, po)
					if !ok5 {
						break
					}
					vals = append(vals, string(sv))
					po = n5
				}
				tm.SetValues = append(tm.SetValues, vals)
			}
		case 6: // ENUM_STR_VALUE: per ENUM column value list
			po := 0
			for ci := range tm.Cols {
				if tm.Cols[ci].Kind != TypeEnum {
					continue
				}
				nvals, n4, ok4 := binlogReadLenEnc(val, po)
				if !ok4 {
					break
				}
				po = n4
				vals := make([]string, 0, nvals)
				for j := uint64(0); j < nvals; j++ {
					sv, n5, ok5 := binlogReadLenEncStr(val, po)
					if !ok5 {
						break
					}
					vals = append(vals, string(sv))
					po = n5
				}
				tm.EnumValues = append(tm.EnumValues, vals)
			}
		case 7: // GEOMETRY_TYPE: one lenenc per geometry column
			po := 0
			for ci := range tm.Cols {
				if tm.Cols[ci].Kind != TypeGeometry {
					continue
				}
				gt, n4, ok4 := binlogReadLenEnc(val, po)
				if !ok4 {
					break
				}
				tm.GeometryTyp = append(tm.GeometryTyp, int(gt))
				po = n4
			}
		case 10: // ENUM_AND_SET_DEFAULT_CHARSET
			cs, n3, ok3 := binlogReadLenEnc(val, 0)
			if ok3 {
				for ci := range tm.Cols {
					if tm.Cols[ci].Kind == TypeEnum || tm.Cols[ci].Kind == TypeSet {
						tm.Cols[ci].CharsetID = int(cs)
					}
				}
				po := n3
				for po < len(val) {
					ord, n4, ok4 := binlogReadLenEnc(val, po)
					if !ok4 {
						break
					}
					cs2, n5, ok5 := binlogReadLenEnc(val, n4)
					if !ok5 {
						break
					}
					idx := 0
					for ci := range tm.Cols {
						if tm.Cols[ci].Kind != TypeEnum && tm.Cols[ci].Kind != TypeSet {
							continue
						}
						if idx == int(ord) {
							tm.Cols[ci].CharsetID = int(cs2)
							break
						}
						idx++
					}
					po = n5
				}
			}
		case 11: // ENUM_AND_SET_COLUMN_CHARSET
			po := 0
			for ci := range tm.Cols {
				if tm.Cols[ci].Kind != TypeEnum && tm.Cols[ci].Kind != TypeSet {
					continue
				}
				cs, n4, ok4 := binlogReadLenEnc(val, po)
				if !ok4 {
					break
				}
				tm.Cols[ci].CharsetID = int(cs)
				po = n4
			}
		case 8: // SIMPLE_PRIMARY_KEY: lenenc column indices
			po := 0
			for po < len(val) {
				idx, n4, ok4 := binlogReadLenEnc(val, po)
				if !ok4 {
					break
				}
				tm.PrimaryCols = append(tm.PrimaryCols, int(idx))
				po = n4
			}
		}
	}
	_ = colNameCount
	return tm, nil
}

func (c *mysqlBinlogCol) prefixBytes() int {
	if c.Typ == mtBlob || c.Typ == mtJSON || c.Typ == mtGeometry {
		if c.BlobPackLen >= 1 && c.BlobPackLen <= 4 {
			return c.BlobPackLen
		}
		if c.Typ == mtJSON || c.Typ == mtGeometry {
			return 4
		}
		return 1
	}
	if c.Typ == mtString {
		if c.MaxLen > 255 {
			return 2
		}
		return 1
	}
	if c.MaxLen > 255 {
		return 2
	}
	return 1
}

func binlogBytesToInt(b []byte, unsigned bool) any {
	var u uint64
	for i := 0; i < len(b); i++ {
		u |= uint64(b[i]) << (8 * uint(i))
	}
	if unsigned {
		if u <= uint64(1<<63-1) {
			return int64(u)
		}
		return u
	}
	var s int64
	switch len(b) {
	case 1:
		s = int64(int8(u))
	case 2:
		s = int64(int16(u))
	case 3:
		if u&0x800000 != 0 {
			s = int64(int32(u | 0xFF000000))
		} else {
			s = int64(u)
		}
	case 4:
		s = int64(int32(u))
	default:
		s = int64(u)
	}
	return s
}

func readBigEndian(b []byte) uint64 {
	var v uint64
	for i := 0; i < len(b); i++ {
		v = (v << 8) | uint64(b[i])
	}
	return v
}

func formatMicrosString(micro int64, fsp int) string {
	if fsp <= 0 || micro == 0 {
		return ""
	}
	neg := micro < 0
	if neg {
		micro = -micro
	}
	s := strconv.FormatInt(micro, 10)
	for len(s) < 6 {
		s = "0" + s
	}
	s = s[:fsp]
	s = strings.TrimRight(s, "0")
	if s == "" {
		return ""
	}
	if neg {
		return "-" + s
	}
	return s
}

func decodeRowImage(payload []byte, off int, tm *mysqlTableMap) (*binlogRowImage, int, error) {
	n := len(tm.Cols)
	nullBytes := (n + 7) / 8
	if off+nullBytes > len(payload) {
		return nil, off, fmt.Errorf("short row null bitmap")
	}
	nullBytesSlice := payload[off : off+nullBytes]
	off += nullBytes
	img := &binlogRowImage{NullBool: make([]bool, n), Vals: make([]any, n), Ops: make([]bool, n)}
	for i := 0; i < n; i++ {
		img.NullBool[i] = nullBytesSlice[i/8]&(1<<uint(i%8)) != 0
	}
	enumOrd := 0
	setOrd := 0
	for i := range tm.Cols {
		c := &tm.Cols[i]
		img.Ops[i] = true
		if img.NullBool[i] {
			if c.Kind == TypeEnum {
				enumOrd++
			} else if c.Kind == TypeSet {
				setOrd++
			}
			continue
		}
		switch c.Typ {
		case mtTiny:
			if off+1 > len(payload) {
				return nil, off, fmt.Errorf("short tiny")
			}
			img.Vals[i] = binlogBytesToInt(payload[off:off+1], c.Unsigned)
			off++
		case mtShort:
			if off+2 > len(payload) {
				return nil, off, fmt.Errorf("short short")
			}
			img.Vals[i] = binlogBytesToInt(payload[off:off+2], c.Unsigned)
			off += 2
		case mtInt24:
			if off+3 > len(payload) {
				return nil, off, fmt.Errorf("short int24")
			}
			img.Vals[i] = binlogBytesToInt(payload[off:off+3], c.Unsigned)
			off += 3
		case mtLong:
			if off+4 > len(payload) {
				return nil, off, fmt.Errorf("short long")
			}
			img.Vals[i] = binlogBytesToInt(payload[off:off+4], c.Unsigned)
			off += 4
		case mtLongLong:
			if off+8 > len(payload) {
				return nil, off, fmt.Errorf("short longlong")
			}
			img.Vals[i] = binlogBytesToInt(payload[off:off+8], c.Unsigned)
			off += 8
		case mtYear:
			if off+1 > len(payload) {
				return nil, off, fmt.Errorf("short year")
			}
			y := int64(payload[off])
			off++
			if y == 0 {
				img.Vals[i] = int64(0)
			} else {
				img.Vals[i] = y + 1900
			}
		case mtFloat:
			if off+4 > len(payload) {
				return nil, off, fmt.Errorf("short float")
			}
			img.Vals[i] = float64(mathFloat32(payload[off : off+4]))
			off += 4
		case mtDouble:
			if off+8 > len(payload) {
				return nil, off, fmt.Errorf("short double")
			}
			img.Vals[i] = mathFloat64(payload[off : off+8])
			off += 8
		case mtDate:
			if off+3 > len(payload) {
				return nil, off, fmt.Errorf("short date")
			}
			v := uint32(payload[off]) | uint32(payload[off+1])<<8 | uint32(payload[off+2])<<16
			off += 3
			y := v >> 9
			m := (v >> 5) & 0xF
			d := v & 0x1F
			img.Vals[i] = fmt.Sprintf("%04d-%02d-%02d", y, m, d)
		case mtDatetime2:
			if off+5 > len(payload) {
				return nil, off, fmt.Errorf("short datetime2")
			}
			raw := readBigEndian(payload[off:off+5]) - 0x8000000000
			off += 5
			fracMicros := int64(0)
			switch c.Fsp {
			case 0:
			default:
				fb := fractionalBytes(c.Fsp)
				if off+fb > len(payload) {
					return nil, off, fmt.Errorf("short datetime2 fraction")
				}
				rawFrac := readBigEndian(payload[off : off+fb])
				off += fb
				switch {
				case c.Fsp <= 2:
					fracMicros = int64(rawFrac) * 10000
				case c.Fsp <= 4:
					fracMicros = int64(rawFrac) * 100
				default:
					fracMicros = int64(rawFrac)
				}
			}
			intpart := int64(raw)
			ymdhms := intpart
			ymd := ymdhms >> 17
			ym := ymd >> 5
			hms := ymdhms & ((1 << 17) - 1)
			day := ymd & 31
			month := ym % 13
			year := ym / 13
			sec := hms & 63
			minute := (hms >> 6) & 63
			hour := hms >> 12
			s := fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", year, month, day, hour, minute, sec)
			if fspStr := formatMicrosString(fracMicros, c.Fsp); fspStr != "" {
				s += "." + fspStr
			}
			img.Vals[i] = s
		case mtTimestamp2:
			if off+4 > len(payload) {
				return nil, off, fmt.Errorf("short timestamp2")
			}
			sec := readBigEndian(payload[off : off+4])
			off += 4
			fracMicros := int64(0)
			if c.Fsp > 0 {
				fb := fractionalBytes(c.Fsp)
				if off+fb > len(payload) {
					return nil, off, fmt.Errorf("short timestamp2 fraction")
				}
				rawFrac := readBigEndian(payload[off : off+fb])
				off += fb
				switch {
				case c.Fsp <= 2:
					fracMicros = int64(rawFrac) * 10000
				case c.Fsp <= 4:
					fracMicros = int64(rawFrac) * 100
				default:
					fracMicros = int64(rawFrac)
				}
			}
			tm := time.Unix(int64(sec), 0).UTC()
			s := tm.Format("2006-01-02 15:04:05")
			if fspStr := formatMicrosString(fracMicros, c.Fsp); fspStr != "" {
				s += "." + fspStr
			}
			img.Vals[i] = s
		case mtDateTime:
			if off+8 > len(payload) {
				return nil, off, fmt.Errorf("short datetime")
			}
			v := binary.LittleEndian.Uint64(payload[off : off+8])
			off += 8
			img.Vals[i] = fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d",
				v/10000000000, (v/100000000)%100, (v/1000000)%100,
				(v/10000)%100, (v/100)%100, v%100)
		case mtTimestamp:
			if off+4 > len(payload) {
				return nil, off, fmt.Errorf("short timestamp")
			}
			sec := binary.LittleEndian.Uint32(payload[off : off+4])
			off += 4
			img.Vals[i] = time.Unix(int64(sec), 0).UTC().Format("2006-01-02 15:04:05")
		case mtTime2:
			if off+3 > len(payload) {
				return nil, off, fmt.Errorf("short time2")
			}
			rawInt := int64(readBigEndian(payload[off:off+3])) - 0x800000
			off += 3
			var rawFrac int64
			scale := int64(1)
			if c.Fsp > 0 {
				fb := fractionalBytes(c.Fsp)
				if off+fb > len(payload) {
					return nil, off, fmt.Errorf("short time2 fraction")
				}
				rawFrac = int64(readBigEndian(payload[off : off+fb]))
				off += fb
				switch {
				case c.Fsp <= 2:
					scale = 10000
				case c.Fsp <= 4:
					scale = 100
				}
			}
			intPart := rawInt
			fracVal := rawFrac
			if intPart < 0 && fracVal != 0 {
				intPart++
				fracVal -= int64(1) << (8 * uint(fractionalBytes(c.Fsp)))
			}
			packed := (intPart << 24) + fracVal*scale
			neg := packed < 0
			if neg {
				packed = -packed
			}
			hms := packed >> 24
			micro := packed % (1 << 24)
			hour := (hms >> 12) & 0x3FF
			minute := (hms >> 6) & 0x3F
			sec := hms & 0x3F
			sign := ""
			if neg {
				sign = "-"
			}
			s := fmt.Sprintf("%s%02d:%02d:%02d", sign, hour, minute, sec)
			if fspStr := formatMicrosString(micro, c.Fsp); fspStr != "" {
				s += "." + fspStr
			}
			img.Vals[i] = s
		case mtNewDecimal:
			size := binaryDecimalSize(c.Precision, c.Scale)
			if off+size > len(payload) {
				return nil, off, fmt.Errorf("short decimal")
			}
			ds, err := decodeBinaryDecimal(payload[off:off+size], c.Precision, c.Scale)
			if err != nil {
				return nil, off, err
			}
			off += size
			img.Vals[i] = ds
		case mtString, mtVarchar, mtVarString, mtBlob, mtJSON, mtGeometry:
			if c.Kind == TypeEnum || c.Kind == TypeSet {
				pb := c.BlobPackLen
				if pb < 1 || pb > 8 {
					pb = 1
				}
				if off+pb > len(payload) {
					return nil, off, fmt.Errorf("short enum/set value")
				}
				var v uint64
				for j := 0; j < pb; j++ {
					v |= uint64(payload[off+j]) << (8 * uint(j))
				}
				off += pb
				if c.Kind == TypeEnum {
					var labels []string
					if enumOrd < len(tm.EnumValues) {
						labels = tm.EnumValues[enumOrd]
					}
					enumOrd++
					if v == 0 {
						img.Vals[i] = ""
					} else if v <= uint64(len(labels)) {
						img.Vals[i] = labels[v-1]
					} else if v <= math.MaxInt64 {
						img.Vals[i] = int64(v)
					} else {
						img.Vals[i] = v
					}
				} else {
					var labels []string
					if setOrd < len(tm.SetValues) {
						labels = tm.SetValues[setOrd]
					}
					setOrd++
					if len(labels) > 0 {
						parts := make([]string, 0)
						for bi, lab := range labels {
							if bi < 64 && v&(uint64(1)<<uint(bi)) != 0 {
								parts = append(parts, lab)
							}
						}
						img.Vals[i] = strings.Join(parts, ",")
					} else if v <= math.MaxInt64 {
						img.Vals[i] = int64(v)
					} else {
						img.Vals[i] = v
					}
				}
				continue
			}
			pb := c.prefixBytes()
			if off+pb > len(payload) {
				return nil, off, fmt.Errorf("short string length")
			}
			var ln int
			for j := 0; j < pb; j++ {
				ln |= int(payload[off+j]) << (8 * uint(j))
			}
			off += pb
			if off+ln > len(payload) {
				return nil, off, fmt.Errorf("short string data")
			}
			raw := append([]byte(nil), payload[off:off+ln]...)
			off += ln
			if c.Typ == mtJSON || c.Kind == TypeJSON {
				if txt, jerr := mysqlBinaryJSONToText(raw); jerr == nil {
					img.Vals[i] = txt
				} else {
					img.Vals[i] = string(raw)
				}
			} else if c.Typ == mtGeometry || c.Kind == TypeGeometry {
				if wkt, gerr := mysqlBlobToGeometryWKT(raw); gerr == nil {
					img.Vals[i] = wkt
				} else {
					img.Vals[i] = raw
				}
			} else if c.CharsetID == 63 {
				img.Vals[i] = raw
			} else {
				img.Vals[i] = string(raw)
			}
		default:
			return nil, off, fmt.Errorf("unsupported row column type 0x%02x", c.Typ)
		}
	}
	return img, off, nil
}

func decodeRowsEventPayload(ev *binlogDecodedEvent, dec *binlogStreamDecoder) ([]binlogRowChangeDecoded, error) {
	p := ev.Payload
	if len(p) < 8 {
		return nil, fmt.Errorf("short rows event")
	}
	id := uint32(0)
	for i := 0; i < 6; i++ {
		id |= uint32(p[i]) << (8 * uint(i))
	}
	tm := dec.tables[id]
	if tm == nil {
		return nil, fmt.Errorf("rows event for unknown table id %d", id)
	}
	off := 8
	flags := binary.LittleEndian.Uint16(p[6:8])
	_ = flags
	if ev.Typ == evWriteRows || ev.Typ == evUpdateRows || ev.Typ == evDeleteRows {
		// v2 rows events include a 2-byte extra-data-length field.
		if off+2 > len(p) {
			return nil, fmt.Errorf("short rows event extra data")
		}
		extraLen := int(binary.LittleEndian.Uint16(p[off:]))
		off += 2
		if extraLen > 2 {
			if off+extraLen-2 > len(p) {
				return nil, fmt.Errorf("short rows event extra data body")
			}
			off += extraLen - 2
		}
	}
	colCnt, next, ok := binlogReadLenEnc(p, off)
	if !ok {
		return nil, fmt.Errorf("short rows event column count")
	}
	off = next
	n := int(colCnt)
	bm := (n + 7) / 8
	var presentBefore, presentAfter []byte
	if ev.Typ == evUpdateRows {
		if off+2*bm > len(p) {
			return nil, fmt.Errorf("short update rows bitmaps")
		}
		presentBefore = p[off : off+bm]
		presentAfter = p[off+bm : off+2*bm]
		off += 2 * bm
	} else {
		if off+bm > len(p) {
			return nil, fmt.Errorf("short rows bitmap")
		}
		presentBefore = p[off : off+bm]
		off += bm
		presentAfter = presentBefore
	}
	_ = presentBefore
	_ = presentAfter
	var changes []binlogRowChangeDecoded
	for off < len(p) {
		switch ev.Typ {
		case evWriteRows:
			img, n2, err := decodeRowImage(p, off, tm)
			if err != nil {
				return nil, err
			}
			off = n2
			changes = append(changes, binlogRowChangeDecoded{Table: tm, Op: "insert", After: img})
		case evDeleteRows:
			img, n2, err := decodeRowImage(p, off, tm)
			if err != nil {
				return nil, err
			}
			off = n2
			changes = append(changes, binlogRowChangeDecoded{Table: tm, Op: "delete", Before: img})
		case evUpdateRows:
			before, n2, err := decodeRowImage(p, off, tm)
			if err != nil {
				return nil, err
			}
			after, n3, err := decodeRowImage(p, n2, tm)
			if err != nil {
				return nil, err
			}
			off = n3
			changes = append(changes, binlogRowChangeDecoded{Table: tm, Op: "update", Before: before, After: after})
		default:
			return changes, nil
		}
	}
	return changes, nil
}

// DecodeForReplica advances decoder state for one event. Returns table map or
// row changes for events that the applier must apply.
func (d *binlogStreamDecoder) DecodeForReplica(raw []byte) (dec *binlogDecodedEvent, changes []binlogRowChangeDecoded, err error) {
	ev, err := d.Decode(raw)
	if err != nil {
		return nil, nil, err
	}
	switch ev.Typ {
	case evFormatDesc:
		// checksum algorithm already captured
	case evRotate:
		// filename handled by caller from payload
	case evGTID, evAnonymousGTID:
		d.curGTID = parseGTIDEventPayload(ev.Payload)
		d.curBegin = true
	case evQuery:
		_, sql, _ := parseQueryEventPayload(ev.Payload)
		up := strings.ToUpper(strings.TrimSpace(sql))
		if up == "BEGIN" {
			d.curBegin = true
		}
	case evTableMap:
		tm, terr := decodeTableMapEvent(ev.Payload, d)
		if terr != nil {
			return ev, nil, terr
		}
		d.tables[tm.ID] = tm
		d.lastTable = tm
	case evWriteRows, evUpdateRows, evDeleteRows:
		ch, cerr := decodeRowsEventPayload(ev, d)
		if cerr != nil {
			return ev, nil, cerr
		}
		changes = ch
	case evXID:
		// transaction end marker
	}
	return ev, changes, nil
}

func parseRotateEventPayload(payload []byte) (string, uint64, bool) {
	if len(payload) < 8 {
		return "", 0, false
	}
	pos := binary.LittleEndian.Uint64(payload[:8])
	name := string(payload[8:])
	if i := strings.IndexByte(name, 0); i >= 0 {
		name = name[:i]
	}
	if name == "" {
		return "", 0, false
	}
	return name, pos, true
}

func mathFloat32(b []byte) float32 {
	return math.Float32frombits(binary.LittleEndian.Uint32(b))
}

func mathFloat64(b []byte) float64 {
	return math.Float64frombits(binary.LittleEndian.Uint64(b))
}
