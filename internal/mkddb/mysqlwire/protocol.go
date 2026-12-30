package mysqlwire

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"world.local/playground/internal/mkddb"
)

// MySQL capability flags used by this server.
const (
	capLongPassword               = 0x00000001
	capFoundRows                  = 0x00000002
	capLongFlag                   = 0x00000004
	capConnectWithDB              = 0x00000008
	capCompress                   = 0x00000020
	capSSL                        = 0x00000800
	capProtocol41                 = 0x00000200
	capTransactions               = 0x00002000
	capSecureConnection           = 0x00008000
	capPluginAuth                 = 0x00080000
	capPluginAuthLenencClientData = 0x00200000
	capConnectAttrs               = 0x00100000
	capMultiStatements            = 0x00010000
	capMultiResults               = 0x00020000
	capDeprecateEOF               = 0x01000000
	capOptionalResultsetMetadata  = 0x02000000
	capZstdCompression            = 0x04000000
	capSessionTrack               = 0x00800000
	capQueryAttributes            = 0x08000000

	serverCaps = capLongPassword | capFoundRows | capLongFlag | capConnectWithDB | capProtocol41 |
		capTransactions | capSecureConnection | capPluginAuth | capMultiStatements | capMultiResults |
		capCompress | capConnectAttrs | capDeprecateEOF | capOptionalResultsetMetadata |
		capZstdCompression | capSessionTrack | capQueryAttributes

	serverStatusAutocommit          = 0x0002
	serverStatusInTrans             = 0x0001
	serverStatusMoreResultsExists   = 0x0008
	serverStatusSessionStateChanged = 0x4000
)

// MySQL protocol type codes.
const (
	typeDecimal    = 0x00
	typeTiny       = 0x01
	typeShort      = 0x02
	typeLong       = 0x03
	typeFloat      = 0x04
	typeDouble     = 0x05
	typeNull       = 0x06
	typeTimestamp  = 0x07
	typeLongLong   = 0x08
	typeInt24      = 0x09
	typeDate       = 0x0a
	typeTime       = 0x0b
	typeDateTime   = 0x0c
	typeYear       = 0x0d
	typeVarchar    = 0x0f
	typeBit        = 0x10
	typeJSON       = 0xf5
	typeNewDecimal = 0xf6
	typeEnum       = 0xf7
	typeSet        = 0xf8
	typeTinyBlob   = 0xf9
	typeMediumBlob = 0xfa
	typeLongBlob   = 0xfb
	typeBlob       = 0xfc
	typeVarString  = 0xfd
	typeString     = 0xfe
	typeGeometry   = 0xff

	charsetUtf8mb4General = 45
	charsetBinary         = 63

	flagNotNull  = 0x0001
	flagUnsigned = 0x0020
	flagBinary   = 0x0080
	flagEnum     = 0x0100
	flagSet      = 0x0800
)

var errProtocol = errors.New("mysql wire protocol error")

// packetConn wraps a TCP connection with MySQL packet framing. When
// compression is enabled it transparently wraps/flattens normal packets in
// the MySQL compressed packet protocol (zlib, 7-byte compressed header).
type packetConn struct {
	conn      net.Conn
	br        *bufio.Reader
	bw        *bufio.Writer
	autoFlush bool

	compress bool
	compAlgo string // "zlib" or "zstd"
	compSeq  byte
	decBuf   []byte // decompressed bytes awaiting inner packet framing
	innerBuf []byte // buffered inner packets awaiting compressed flush
	outBuf   []byte // buffered framed packets for a non-compressed response

	onRead    func(bytes, ops int64, dur time.Duration)
	onWrite   func(bytes, ops int64, dur time.Duration)
	pendingBW int64 // compressed bytes queued in bw awaiting flush
}

func (p *packetConn) noteRead(bytes, ops int64, dur time.Duration) {
	if p.onRead != nil && bytes > 0 {
		p.onRead(bytes, ops, dur)
	}
}

func (p *packetConn) noteWrite(bytes, ops int64, dur time.Duration) {
	if p.onWrite != nil && bytes > 0 {
		p.onWrite(bytes, ops, dur)
	}
}

func newPacketConn(c net.Conn) *packetConn {
	return &packetConn{conn: c, br: bufio.NewReaderSize(c, 64<<10), bw: bufio.NewWriterSize(c, 64<<10), autoFlush: true}
}

const maxPacketPayload = 64 << 20

// enableCompression switches the connection to the MySQL compressed packet
// protocol after the handshake authentication response has been sent. The
// optional algorithm is "zlib" (default) or "zstd".
func (p *packetConn) enableCompression(algo ...string) {
	p.compress = true
	p.compAlgo = "zlib"
	if len(algo) > 0 && algo[0] != "" {
		p.compAlgo = algo[0]
	}
	p.compSeq = 0
	p.decBuf = nil
	p.innerBuf = nil
}

func (p *packetConn) readExact(n int) ([]byte, error) {
	if !p.compress {
		buf := make([]byte, n)
		got, err := io.ReadFull(p.br, buf)
		if got > 0 {
			p.noteRead(int64(got), 1, 0)
		}
		if err != nil {
			return nil, err
		}
		return buf, nil
	}
	for len(p.decBuf) < n {
		if err := p.readCompressedBlock(); err != nil {
			return nil, err
		}
	}
	out := make([]byte, n)
	copy(out, p.decBuf[:n])
	p.decBuf = p.decBuf[n:]
	return out, nil
}

func (p *packetConn) readCompressedBlock() error {
	var chdr [7]byte
	start := time.Now()
	if _, err := io.ReadFull(p.br, chdr[:]); err != nil {
		return err
	}
	compLen := int(chdr[0]) | int(chdr[1])<<8 | int(chdr[2])<<16
	seq := chdr[3]
	uncompLen := int(chdr[4]) | int(chdr[5])<<8 | int(chdr[6])<<16
	if compLen <= 0 || compLen > maxPacketPayload || uncompLen > maxPacketPayload {
		return fmt.Errorf("%w: invalid compressed packet length %d/%d", errProtocol, compLen, uncompLen)
	}
	comp := make([]byte, compLen)
	if _, err := io.ReadFull(p.br, comp); err != nil {
		return err
	}
	p.noteRead(int64(7+compLen), 1, time.Since(start))
	p.compSeq = seq + 1
	if uncompLen == 0 {
		p.decBuf = append(p.decBuf, comp...)
		return nil
	}
	if p.compAlgo == "zstd" {
		plain, derr := zstdDecompress(comp)
		if derr != nil {
			return fmt.Errorf("%w: compressed packet zstd decode: %v", errProtocol, derr)
		}
		if len(plain) != uncompLen {
			return fmt.Errorf("%w: compressed packet uncompressed length %d != header %d", errProtocol, len(plain), uncompLen)
		}
		p.decBuf = append(p.decBuf, plain...)
		return nil
	}
	zr, err := zlib.NewReader(bytes.NewReader(comp))
	if err != nil {
		return fmt.Errorf("%w: compressed packet inflate: %v", errProtocol, err)
	}
	plain, rerr := io.ReadAll(io.LimitReader(zr, int64(uncompLen)+1))
	_ = zr.Close()
	if rerr != nil {
		return fmt.Errorf("%w: compressed packet inflate: %v", errProtocol, rerr)
	}
	if len(plain) != uncompLen {
		return fmt.Errorf("%w: compressed packet uncompressed length %d != header %d", errProtocol, len(plain), uncompLen)
	}
	p.decBuf = append(p.decBuf, plain...)
	return nil
}

func (p *packetConn) readPacket() (byte, []byte, error) {
	header, err := p.readExact(4)
	if err != nil {
		return 0, nil, err
	}
	length := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	seq := header[3]
	if length > maxPacketPayload {
		return 0, nil, fmt.Errorf("%w: invalid packet length %d", errProtocol, length)
	}
	payload, err := p.readExact(length)
	if err != nil {
		return 0, nil, err
	}
	// Handle multi-packet payloads (payload exactly 16MB-1 then continuation).
	if length == 0xffffff {
		var all []byte
		all = append(all, payload...)
		for {
			hdr2, err := p.readExact(4)
			if err != nil {
				return 0, nil, err
			}
			copy(header[:], hdr2)
			n := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
			if n > maxPacketPayload || len(all)+n > maxPacketPayload {
				return 0, nil, fmt.Errorf("%w: packet too large", errProtocol)
			}
			part, err := p.readExact(n)
			if err != nil {
				return 0, nil, err
			}
			seq = header[3]
			all = append(all, part...)
			if n < 0xffffff {
				break
			}
		}
		return seq, all, nil
	}
	return seq, payload, nil
}

func (p *packetConn) appendInnerPacket(seq byte, payload []byte) {
	length := len(payload)
	p.innerBuf = append(p.innerBuf, byte(length), byte(length>>8), byte(length>>16), seq)
	p.innerBuf = append(p.innerBuf, payload...)
}

func (p *packetConn) writePacket(seq byte, payload []byte) error {
	length := len(payload)
	if p.compress {
		if length == 0 {
			p.appendInnerPacket(seq, nil)
		} else {
			for off := 0; off < length; {
				chunk := length - off
				if chunk > 0xffffff {
					chunk = 0xffffff
				}
				p.appendInnerPacket(seq, payload[off:off+chunk])
				off += chunk
				seq++
			}
			if length%0xffffff == 0 {
				p.appendInnerPacket(seq, nil)
			}
		}
		if p.autoFlush {
			return p.flush()
		}
		return nil
	}
	if length == 0 {
		p.outBuf = append(p.outBuf, 0, 0, 0, seq)
	} else {
		for off := 0; off < length; {
			chunk := length - off
			if chunk > 0xffffff {
				chunk = 0xffffff
			}
			p.outBuf = append(p.outBuf, byte(chunk), byte(chunk>>8), byte(chunk>>16), seq)
			p.outBuf = append(p.outBuf, payload[off:off+chunk]...)
			off += chunk
			seq++
		}
		if length%0xffffff == 0 {
			p.outBuf = append(p.outBuf, 0, 0, 0, seq)
		}
	}
	if p.autoFlush {
		return p.flush()
	}
	return nil
}

// writeCompressedBlocks wraps the buffered inner packet stream into one or
// more compressed protocol packets. Payloads >= 512 bytes are zlib-compressed
// when that reduces size; otherwise the raw bytes are sent with uncompressed
// length 0 (the protocol's pass-through form).
func (p *packetConn) writeCompressedBlocks() error {
	const maxChunk = 0xffffff - 1024
	for len(p.innerBuf) > 0 {
		chunk := p.innerBuf
		if len(chunk) > maxChunk {
			chunk = chunk[:maxChunk]
		}
		uncompLen := 0
		var body []byte
		if len(chunk) >= 512 {
			if p.compAlgo == "zstd" {
				body = zstdCompress(chunk)
				uncompLen = len(chunk)
			} else {
				var buf bytes.Buffer
				zw := zlib.NewWriter(&buf)
				if _, err := zw.Write(chunk); err == nil {
					if cerr := zw.Close(); cerr == nil && buf.Len() < len(chunk) {
						body = buf.Bytes()
						uncompLen = len(chunk)
					}
				}
			}
		}
		if body == nil {
			body = chunk
		}
		var chdr [7]byte
		clen := len(body)
		chdr[0] = byte(clen)
		chdr[1] = byte(clen >> 8)
		chdr[2] = byte(clen >> 16)
		chdr[3] = p.compSeq
		chdr[4] = byte(uncompLen)
		chdr[5] = byte(uncompLen >> 8)
		chdr[6] = byte(uncompLen >> 16)
		p.compSeq++
		if _, err := p.bw.Write(chdr[:]); err != nil {
			return err
		}
		if _, err := p.bw.Write(body); err != nil {
			return err
		}
		p.pendingBW += int64(len(chdr) + len(body))
		p.innerBuf = p.innerBuf[len(chunk):]
	}
	return nil
}

func (p *packetConn) flush() error {
	if p.compress && len(p.innerBuf) > 0 {
		if err := p.writeCompressedBlocks(); err != nil {
			return err
		}
	}
	if len(p.outBuf) > 0 {
		written := 0
		var werr error
		for written < len(p.outBuf) {
			n, err := p.conn.Write(p.outBuf[written:])
			if n > 0 {
				written += n
			}
			if err != nil {
				werr = err
				break
			}
		}
		if written > 0 {
			p.noteWrite(int64(written), 1, 0)
		}
		p.outBuf = p.outBuf[:0]
		if werr != nil {
			return werr
		}
	}
	if p.pendingBW > 0 {
		err := p.bw.Flush()
		n := p.pendingBW
		p.pendingBW = 0
		if err != nil {
			return err
		}
		p.noteWrite(n, 1, 0)
		return nil
	}
	return nil
}

func appendLenEncInt(b []byte, n uint64) []byte {
	switch {
	case n < 251:
		return append(b, byte(n))
	case n < 1<<16:
		return append(b, 0xfc, byte(n), byte(n>>8))
	case n < 1<<24:
		return append(b, 0xfd, byte(n), byte(n>>8), byte(n>>16))
	default:
		b = append(b, 0xfe)
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], n)
		return append(b, tmp[:]...)
	}
}

func appendLenEncBytes(b []byte, data []byte) []byte {
	b = appendLenEncInt(b, uint64(len(data)))
	return append(b, data...)
}

func readLenEncInt(b []byte, off int) (uint64, int, bool) {
	if off >= len(b) {
		return 0, off, false
	}
	c := b[off]
	off++
	switch {
	case c < 0xfb:
		return uint64(c), off, true
	case c == 0xfb:
		return 0, off, false
	case c == 0xfc:
		if off+2 > len(b) {
			return 0, off, false
		}
		return uint64(binary.LittleEndian.Uint16(b[off:])), off + 2, true
	case c == 0xfd:
		if off+3 > len(b) {
			return 0, off, false
		}
		v := uint64(b[off]) | uint64(b[off+1])<<8 | uint64(b[off+2])<<16
		return v, off + 3, true
	case c == 0xfe:
		if off+8 > len(b) {
			return 0, off, false
		}
		return binary.LittleEndian.Uint64(b[off:]), off + 8, true
	default:
		return 0, off, false
	}
}

func readLenEncString(b []byte, off int) ([]byte, int, bool) {
	n, off2, ok := readLenEncInt(b, off)
	if !ok || n > uint64(len(b)-off2) {
		return nil, off2, false
	}
	end := off2 + int(n)
	return b[off2:end], end, true
}

func readNullString(b []byte, off int) (string, int, bool) {
	for i := off; i < len(b); i++ {
		if b[i] == 0 {
			return string(b[off:i]), i + 1, true
		}
	}
	return "", off, false
}

func okPacket(affectedRows, lastInsertID uint64, status, warnings uint16, info string) []byte {
	b := make([]byte, 0, 32)
	b = append(b, 0x00)
	b = appendLenEncInt(b, affectedRows)
	b = appendLenEncInt(b, lastInsertID)
	var tail [4]byte
	binary.LittleEndian.PutUint16(tail[0:2], status)
	binary.LittleEndian.PutUint16(tail[2:4], warnings)
	b = append(b, tail[:]...)
	if info != "" {
		b = append(b, info...)
	}
	return b
}

func errPacket(code uint16, sqlState, msg string) []byte {
	if len(sqlState) != 5 {
		sqlState = "HY000"
	}
	b := make([]byte, 0, 16+len(msg))
	b = append(b, 0xff)
	b = append(b, byte(code), byte(code>>8))
	b = append(b, '#')
	b = append(b, sqlState...)
	b = append(b, msg...)
	return b
}

func eofPacket(status, warnings uint16) []byte {
	b := make([]byte, 5)
	b[0] = 0xfe
	binary.LittleEndian.PutUint16(b[1:3], warnings)
	binary.LittleEndian.PutUint16(b[3:5], status)
	return b
}

// okEOFResultPacket is the OK packet variant (header 0xfe) used as a resultset
// terminator when CLIENT_DEPRECATE_EOF was negotiated.
func okEOFResultPacket(status, warnings uint16) []byte {
	b := make([]byte, 7)
	b[0] = 0xfe
	// affected_rows=0, last_insert_id=0 (lenenc single zero bytes)
	binary.LittleEndian.PutUint16(b[3:5], status)
	binary.LittleEndian.PutUint16(b[5:7], warnings)
	return b
}

// columnDef describes a result column in MySQL Protocol::ColumnDefinition41 form.
type columnDef struct {
	Schema   string
	Table    string
	OrgTable string
	Name     string
	OrgName  string
	Charset  uint16
	Length   uint32
	Type     byte
	Flags    uint16
	Decimals byte
}

func columnDefPacket(c columnDef) []byte {
	if c.Charset == 0 {
		c.Charset = charsetUtf8mb4General
	}
	if c.Length == 0 {
		c.Length = 1024
	}
	if c.Type == 0 {
		c.Type = typeVarString
	}
	if c.OrgName == "" {
		c.OrgName = c.Name
	}
	if c.OrgTable == "" {
		c.OrgTable = c.Table
	}
	b := make([]byte, 0, 64)
	b = appendLenEncBytes(b, []byte("def"))
	b = appendLenEncBytes(b, []byte(c.Schema))
	b = appendLenEncBytes(b, []byte(c.Table))
	b = appendLenEncBytes(b, []byte(c.OrgTable))
	b = appendLenEncBytes(b, []byte(c.Name))
	b = appendLenEncBytes(b, []byte(c.OrgName))
	b = append(b, 0x0c)
	var fixed [12]byte
	binary.LittleEndian.PutUint16(fixed[0:2], c.Charset)
	binary.LittleEndian.PutUint32(fixed[2:6], c.Length)
	fixed[6] = c.Type
	binary.LittleEndian.PutUint16(fixed[7:9], c.Flags)
	fixed[9] = c.Decimals
	// fixed[10:12] zero filler
	b = append(b, fixed[:]...)
	return b
}

func textValue(v any) []byte {
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		return []byte(x)
	case []byte:
		return x
	case int64:
		return strconv.AppendInt(nil, x, 10)
	case int:
		return strconv.AppendInt(nil, int64(x), 10)
	case int32:
		return strconv.AppendInt(nil, int64(x), 10)
	case int8:
		return strconv.AppendInt(nil, int64(x), 10)
	case uint64:
		return strconv.AppendUint(nil, x, 10)
	case uint32:
		return strconv.AppendUint(nil, uint64(x), 10)
	case bool:
		if x {
			return []byte("1")
		}
		return []byte("0")
	case mkddb.Decimal:
		return []byte(x.String())
	case float64:
		return []byte(strconv.FormatFloat(x, 'g', -1, 64))
	case float32:
		return []byte(strconv.FormatFloat(float64(x), 'g', -1, 32))
	default:
		return []byte(fmt.Sprint(v))
	}
}

func appendTextRow(dst []byte, vals []any) []byte {
	for _, v := range vals {
		dst = appendTextColumnValue(dst, v, nil)
	}
	return dst
}

func textRow(vals []any) []byte {
	b := make([]byte, 0, len(vals)*8)
	return appendTextRow(b, vals)
}

// inferColumns determines MySQL column metadata from result values.
func textColumns(names []string) []columnDef {
	cols := make([]columnDef, len(names))
	for i, name := range names {
		cols[i] = columnDef{Name: name, Charset: charsetUtf8mb4General, Length: 1024, Type: typeVarString}
	}
	return cols
}

// inferColumns chooses each column's binary type from its first non-nil value.
// Fixed-width table columns are homogeneous, so this avoids an O(rows*cols)
// pre-scan before sending result metadata.
func inferColumns(names []string, rows [][]any) []columnDef {
	cols := make([]columnDef, len(names))
	for i, name := range names {
		cols[i] = columnDef{Name: name, Charset: charsetUtf8mb4General, Length: 1024, Type: typeVarString}
	}
	for ci := range cols {
		sawInt, sawFloat, sawBytes, sawString := false, false, false, false
		for _, row := range rows {
			if ci >= len(row) || row[ci] == nil {
				continue
			}
			switch row[ci].(type) {
			case int64, int, int32, uint64, uint32, bool:
				sawInt = true
			case float64, float32:
				sawFloat = true
			case []byte:
				sawBytes = true
			case string:
				sawString = true
			}
			break
		}
		switch {
		case sawInt && !sawFloat && !sawBytes:
			cols[ci].Type = typeLongLong
			cols[ci].Charset = charsetBinary
			cols[ci].Length = 20
		case sawFloat && !sawInt && !sawBytes:
			cols[ci].Type = typeDouble
			cols[ci].Charset = charsetBinary
			cols[ci].Length = 22
		case sawBytes && !sawInt && !sawFloat && !sawString:
			cols[ci].Type = typeBlob
			cols[ci].Charset = charsetBinary
			cols[ci].Flags |= flagBinary
		}
	}
	return cols
}

func toBinaryInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x), true
		}
	case uint32:
		return int64(x), true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

func toBinaryFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	}
	return 0, false
}

func appendBinaryRow(dst []byte, cols []columnDef, vals []any) []byte {
	bitmapLen := (len(cols) + 7 + 2) / 8
	start := len(dst)
	for i := 0; i < 1+bitmapLen; i++ {
		dst = append(dst, 0)
	}
	dst[start] = 0x00
	for i := 0; i < len(cols); i++ {
		var v any
		if i < len(vals) {
			v = vals[i]
		}
		if v == nil {
			pos := i + 2
			dst[start+1+pos/8] |= 1 << uint(pos%8)
			continue
		}
		dst = appendBinaryValue(dst, cols[i], v)
	}
	return dst
}

func binaryRow(cols []columnDef, vals []any) []byte {
	return appendBinaryRow(make([]byte, 0, len(cols)*8), cols, vals)
}

func wireInt(v any) (int64, bool) {
	switch x := v.(type) {
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n, err == nil
	case []byte:
		n, err := strconv.ParseInt(strings.TrimSpace(string(x)), 10, 64)
		return n, err == nil
	}
	return 0, false
}

func wireFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	case []byte:
		f, err := strconv.ParseFloat(strings.TrimSpace(string(x)), 64)
		return f, err == nil
	}
	return 0, false
}

func readNullStringBytes(b []byte, off int) ([]byte, int, bool) {
	for i := off; i < len(b); i++ {
		if b[i] == 0 {
			return b[off:i], i + 1, true
		}
	}
	return nil, off, false
}
