package mysqlwire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"sync"
)

// zstdFullDecompress decodes one or more concatenated standard Zstandard
// frames, including compressed blocks (Huffman literals + FSE sequences).
func zstdFullDecompress(data []byte) ([]byte, error) {
	var out []byte
	for len(data) > 0 {
		if len(data) < 4 {
			return nil, errors.New("truncated zstd frame magic")
		}
		magic := binary.LittleEndian.Uint32(data[:4])
		if magic >= 0x184D2A50 && magic <= 0x184D2A5F {
			if len(data) < 8 {
				return nil, errors.New("truncated zstd skippable frame")
			}
			size := int(binary.LittleEndian.Uint32(data[4:8]))
			if size < 0 || len(data) < 8+size {
				return nil, errors.New("truncated zstd skippable frame")
			}
			data = data[8+size:]
			continue
		}
		if magic != zstdMagic {
			return nil, fmt.Errorf("bad zstd magic %x", data[:4])
		}
		n, frameOut, err := zstdDecodeFrame(data)
		if err != nil {
			return nil, err
		}
		out = append(out, frameOut...)
		data = data[n:]
	}
	return out, nil
}

func zstdDecodeFrame(data []byte) (int, []byte, error) {
	if len(data) < 5 {
		return 0, nil, errors.New("short zstd frame")
	}
	off := 4
	desc := data[off]
	off++
	singleSegment := desc&0x20 != 0
	checksum := desc&0x04 != 0
	windowSize := 0
	if !singleSegment {
		if off >= len(data) {
			return 0, nil, errors.New("short zstd window descriptor")
		}
		wd := data[off]
		off++
		exp := int(wd >> 3)
		mant := int(wd & 7)
		base := 1 << (10 + exp)
		windowSize = base + (base/8)*mant
	}
	dictFlag := desc & 3
	dictSize := [4]int{0, 1, 2, 4}[dictFlag]
	if off+dictSize > len(data) {
		return 0, nil, errors.New("truncated zstd header")
	}
	dictID := 0
	for i := 0; i < dictSize; i++ {
		dictID |= int(data[off+i]) << (8 * i)
	}
	off += dictSize
	if dictID != 0 {
		return 0, nil, errors.New("zstd dictionaries are unsupported")
	}
	fcsFlag := desc >> 6
	fcsSize := 0
	switch fcsFlag {
	case 0:
		if singleSegment {
			fcsSize = 1
		}
	case 1:
		fcsSize = 2
	case 2:
		fcsSize = 4
	case 3:
		fcsSize = 8
	}
	if off+fcsSize > len(data) {
		return 0, nil, errors.New("truncated zstd content size")
	}
	fcs := uint64(0)
	for i := 0; i < fcsSize; i++ {
		fcs |= uint64(data[off+i]) << (8 * i)
	}
	off += fcsSize
	if fcsFlag == 1 {
		fcs += 256
	}
	if singleSegment && windowSize == 0 && fcs <= (1<<31) {
		windowSize = int(fcs)
	}
	if windowSize <= 0 {
		windowSize = zstdMaxBlock
	}
	if windowSize > 512<<20 {
		return 0, nil, errors.New("zstd window size too large")
	}

	dec := &zstdFrameDec{
		windowSize:    windowSize,
		recentOffsets: [3]int{1, 4, 8},
	}
	for {
		if off+3 > len(data) {
			return 0, nil, errors.New("truncated zstd block header")
		}
		hdr := uint32(data[off]) | uint32(data[off+1])<<8 | uint32(data[off+2])<<16
		off += 3
		last := hdr&1 != 0
		btype := (hdr >> 1) & 3
		size := int(hdr >> 3)
		switch btype {
		case zstdBlockRaw:
			if size < 0 || off+size > len(data) {
				return 0, nil, errors.New("truncated zstd raw block")
			}
			dec.out = append(dec.out, data[off:off+size]...)
			off += size
		case zstdBlockRLE:
			if off >= len(data) {
				return 0, nil, errors.New("truncated zstd rle block")
			}
			b := data[off]
			off++
			for i := 0; i < size; i++ {
				dec.out = append(dec.out, b)
			}
		case zstdBlockComp:
			if size < 2 || off+size > len(data) {
				return 0, nil, errors.New("truncated zstd compressed block")
			}
			if err := dec.decodeCompressedBlock(data[off : off+size]); err != nil {
				return 0, nil, err
			}
			off += size
		default:
			return 0, nil, errors.New("zstd reserved block type")
		}
		if last {
			break
		}
	}
	if checksum {
		if off+4 > len(data) {
			return 0, nil, errors.New("truncated zstd content checksum")
		}
		off += 4
	}
	if fcsSize > 0 && uint64(len(dec.out)) != fcs {
		return 0, nil, fmt.Errorf("zstd content size mismatch: got %d want %d", len(dec.out), fcs)
	}
	return off, dec.out, nil
}

type zstdFrameDec struct {
	out           []byte
	windowSize    int
	recentOffsets [3]int
	huff          *zstdHuffTable
	seqTables     [3]*zstdFSETable
}

// ---- reverse bit reader (zstd bitstreams are read from the end) ----

type zstdRevBits struct {
	data   []byte
	bitPos int // absolute bit index (LSB of byte 0 is 0) of next bit to read
}

func newZstdRevBits(data []byte) (*zstdRevBits, error) {
	if len(data) < 1 {
		return nil, errors.New("zstd: empty bitstream")
	}
	last := data[len(data)-1]
	if last == 0 {
		return nil, errors.New("zstd: missing bitstream sentinel")
	}
	sb := bits.Len8(last) - 1
	sentinel := (len(data)-1)*8 + sb
	return &zstdRevBits{data: data, bitPos: sentinel - 1}, nil
}

func (b *zstdRevBits) readBit() uint32 {
	if b.bitPos < 0 {
		b.bitPos--
		return 0
	}
	v := uint32((b.data[b.bitPos>>3] >> uint(b.bitPos&7)) & 1)
	b.bitPos--
	return v
}

func (b *zstdRevBits) peekBits(n int) uint32 {
	pos := b.bitPos
	var v uint32
	for i := 0; i < n; i++ {
		var bit uint32
		if pos >= 0 {
			bit = uint32((b.data[pos>>3] >> uint(pos&7)) & 1)
		}
		v = (v << 1) | bit
		pos--
	}
	return v
}

func (b *zstdRevBits) readBits(n int) uint32 {
	if n <= 0 {
		return 0
	}
	var v uint32
	for i := 0; i < n; i++ {
		v = (v << 1) | b.readBit()
	}
	return v
}

func (b *zstdRevBits) atEnd() bool {
	return b.bitPos < 0
}

func (b *zstdRevBits) close() error {
	if b.bitPos != -1 {
		if b.bitPos < -1 {
			return errors.New("zstd: bitstream over-read")
		}
		return fmt.Errorf("zstd: %d extra bits in bitstream", b.bitPos+1)
	}
	return nil
}

// ---- forward little-endian bit reader for FSE table descriptions ----

type zstdFwdBits struct {
	data   []byte
	bitPos int
}

func (b *zstdFwdBits) peekBits(n int) uint32 {
	var v uint32
	for i := 0; i < n; i++ {
		pos := b.bitPos + i
		var bit uint32
		if pos>>3 < len(b.data) {
			bit = uint32((b.data[pos>>3] >> uint(pos&7)) & 1)
		}
		v |= bit << uint(i)
	}
	return v
}

func (b *zstdFwdBits) skip(n int) { b.bitPos += n }

// ---- FSE decoding tables ----

type zstdFSEEntry struct {
	symbol     uint8
	stateBits  uint8
	stateBase  uint16
	extraBits  uint8
	extraBase  uint32
	hasExtra   bool
	offsetCode uint8
}

type zstdFSETable struct {
	log     uint8
	entries []zstdFSEEntry
}

func zstdTableStep(tableSize uint32) uint32 {
	return (tableSize >> 1) + (tableSize >> 3) + 3
}

// zstdReadNCount reads an FSE normalized-count description from a forward
// little-endian bitstream.
func zstdReadNCount(data []byte, maxSymbol int) ([]int16, int, int, error) {
	r := &zstdFwdBits{data: data}
	tableLog := int(r.peekBits(4)) + 5
	if tableLog > 9 {
		return nil, 0, 0, errors.New("zstd: FSE tableLog too large")
	}
	r.skip(4)
	norm := make([]int16, 0, maxSymbol+1)
	remaining := int32((1 << tableLog) + 1)
	threshold := int32(1 << tableLog)
	gotTotal := int32(0)
	nbBits := tableLog + 1
	prevZero := false
	sym := 0
	for remaining > 1 && sym <= maxSymbol {
		if prevZero {
			n0 := sym
			for {
				v := int(r.peekBits(2))
				r.skip(2)
				n0 += v
				if v != 3 {
					break
				}
				if n0 > maxSymbol+1 {
					return nil, 0, 0, errors.New("zstd: too many zero FSE symbols")
				}
			}
			if n0 > maxSymbol+1 {
				return nil, 0, 0, errors.New("zstd: too many zero FSE symbols")
			}
			for sym < n0 {
				norm = append(norm, 0)
				sym++
			}
		}
		max := (2*threshold - 1) - remaining
		shifted := int32(r.peekBits(nbBits))
		var count int32
		if shifted&(threshold-1) < max {
			count = shifted & (threshold - 1)
			r.skip(nbBits - 1)
		} else {
			count = shifted & (2*threshold - 1)
			if count >= threshold {
				count -= max
			}
			r.skip(nbBits)
		}
		count--
		if count < 0 {
			remaining += count
			gotTotal -= count
		} else {
			remaining -= count
			gotTotal += count
		}
		if sym > maxSymbol {
			return nil, 0, 0, errors.New("zstd: FSE symbol overflow")
		}
		norm = append(norm, int16(count))
		sym++
		prevZero = count == 0
		for remaining < threshold {
			nbBits--
			threshold >>= 1
		}
	}
	if remaining != 1 || gotTotal != 1<<tableLog {
		return nil, 0, 0, fmt.Errorf("zstd: corrupt FSE distribution (remaining=%d total=%d)", remaining, gotTotal)
	}
	if sym <= 1 {
		return nil, 0, 0, errors.New("zstd: FSE symbolLen too small")
	}
	consumed := (r.bitPos + 7) / 8
	if consumed > len(data) {
		return nil, 0, 0, errors.New("zstd: truncated FSE table")
	}
	return norm, tableLog, consumed, nil
}

func zstdBuildFSETable(norm []int16, tableLog int) (*zstdFSETable, error) {
	tableSize := 1 << uint(tableLog)
	symbolNext := make([]uint16, len(norm))
	symbols := make([]uint8, tableSize)
	high := tableSize - 1
	for i, v := range norm {
		if v == -1 {
			symbols[high] = uint8(i)
			high--
			v = 1
		}
		symbolNext[i] = uint16(v)
	}
	step := zstdTableStep(uint32(tableSize))
	mask := tableSize - 1
	pos := 0
	for ss, v := range norm {
		for i := 0; i < int(v); i++ {
			symbols[pos] = uint8(ss)
			for {
				pos = (pos + int(step)) & mask
				if pos <= high {
					break
				}
			}
		}
	}
	if pos != 0 {
		return nil, errors.New("zstd: corrupt FSE spread")
	}
	entries := make([]zstdFSEEntry, tableSize)
	for u, sym := range symbols {
		next := int(symbolNext[sym])
		symbolNext[sym] = uint16(next + 1)
		nb := tableLog - (bits.Len(uint(next)) - 1)
		newState := (next << uint(nb)) - tableSize
		if newState < 0 || newState >= tableSize {
			return nil, errors.New("zstd: corrupt FSE newState")
		}
		entries[u] = zstdFSEEntry{
			symbol:    sym,
			stateBits: uint8(nb),
			stateBase: uint16(newState),
		}
	}
	return &zstdFSETable{log: uint8(tableLog), entries: entries}, nil
}

type zstdSymBase struct {
	base uint32
	bits uint8
}

var zstdLLBase []zstdSymBase
var zstdMLBase []zstdSymBase
var zstdOFBase []zstdSymBase

var zstdPredefTables [3]*zstdFSETable
var zstdPredefOnce sync.Once

func zstdFillBase(dst []zstdSymBase, base uint32, bitCounts ...uint8) {
	for i, bc := range bitCounts {
		dst[i] = zstdSymBase{base: base, bits: bc}
		base += 1 << bc
	}
}

func zstdInitTables() {
	zstdLLBase = make([]zstdSymBase, 36)
	for i := 0; i < 16; i++ {
		zstdLLBase[i] = zstdSymBase{base: uint32(i)}
	}
	zstdFillBase(zstdLLBase[16:], 16, 1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)

	zstdMLBase = make([]zstdSymBase, 53)
	for i := 0; i < 32; i++ {
		zstdMLBase[i] = zstdSymBase{base: uint32(i + 3)}
	}
	zstdFillBase(zstdMLBase[32:], 35, 1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16)

	zstdOFBase = make([]zstdSymBase, 31)
	zstdOFBase[0] = zstdSymBase{base: 0, bits: 0}
	zstdOFBase[1] = zstdSymBase{base: 1, bits: 1}
	for c := 2; c <= 30; c++ {
		zstdOFBase[c] = zstdSymBase{base: uint32((1 << uint(c)) - 3), bits: uint8(c)}
	}

	norms := [3][]int16{
		{4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1,
			2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1,
			-1, -1, -1, -1},
		{1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
			1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1},
		{1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
			1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
			1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1,
			-1, -1, -1, -1, -1},
	}
	logs := [3]int{6, 5, 6}
	for i := 0; i < 3; i++ {
		t, err := zstdBuildFSETable(norms[i], logs[i])
		if err != nil {
			panic(err)
		}
		zstdTransformTable(t, i)
		zstdPredefTables[i] = t
	}
}

func zstdTransformTable(t *zstdFSETable, kind int) error {
	var bases []zstdSymBase
	switch kind {
	case 0:
		bases = zstdLLBase
	case 1:
		bases = zstdOFBase
	case 2:
		bases = zstdMLBase
	}
	for i := range t.entries {
		e := &t.entries[i]
		if int(e.symbol) >= len(bases) {
			return fmt.Errorf("zstd: symbol %d out of range for table %d", e.symbol, kind)
		}
		sb := bases[e.symbol]
		e.extraBits = sb.bits
		e.extraBase = sb.base
		e.hasExtra = true
		if kind == 1 {
			e.offsetCode = sb.bits
		}
	}
	return nil
}

func zstdRLEFSETable(symbol int, kind int) (*zstdFSETable, error) {
	var bases []zstdSymBase
	switch kind {
	case 0:
		bases = zstdLLBase
	case 1:
		bases = zstdOFBase
	case 2:
		bases = zstdMLBase
	}
	if symbol < 0 || symbol >= len(bases) {
		return nil, fmt.Errorf("zstd: RLE symbol %d out of range", symbol)
	}
	sb := bases[symbol]
	e := zstdFSEEntry{
		symbol:    uint8(symbol),
		extraBits: sb.bits,
		extraBase: sb.base,
		hasExtra:  true,
	}
	if kind == 1 {
		e.offsetCode = sb.bits
	}
	return &zstdFSETable{log: 0, entries: []zstdFSEEntry{e}}, nil
}

// ---- Huffman decoding ----

type zstdHuffEntry struct {
	sym  uint8
	bits uint8
}

type zstdHuffTable struct {
	log     int
	entries []zstdHuffEntry
}

func zstdReadHuffTable(data []byte) (*zstdHuffTable, int, error) {
	if len(data) < 1 {
		return nil, 0, errors.New("zstd: empty Huffman table")
	}
	header := int(data[0])
	pos := 1
	var weights []uint8
	if header >= 128 {
		oSize := header - 127
		nbytes := (oSize + 1) / 2
		if pos+nbytes > len(data) {
			return nil, 0, errors.New("zstd: truncated Huffman weights")
		}
		weights = make([]uint8, oSize)
		for i := 0; i < oSize; i += 2 {
			b := data[pos+i/2]
			weights[i] = b >> 4
			if i+1 < oSize {
				weights[i+1] = b & 0xF
			}
		}
		pos += nbytes
	} else {
		iSize := header
		if pos+iSize > len(data) {
			return nil, 0, errors.New("zstd: truncated compressed Huffman weights")
		}
		w, err := zstdDecodeHuffWeights(data[pos : pos+iSize])
		if err != nil {
			return nil, 0, err
		}
		weights = w
		pos += iSize
	}
	table, err := zstdBuildHuffTable(weights)
	if err != nil {
		return nil, 0, err
	}
	return table, pos, nil
}

func zstdDecodeHuffWeights(payload []byte) ([]uint8, error) {
	norm, tableLog, consumed, err := zstdReadNCount(payload, 255)
	if err != nil {
		return nil, err
	}
	table, err := zstdBuildFSETable(norm, tableLog)
	if err != nil {
		return nil, err
	}
	if consumed >= len(payload) {
		return nil, errors.New("zstd: missing Huffman weight bitstream")
	}
	br, err := newZstdRevBits(payload[consumed:])
	if err != nil {
		return nil, err
	}
	dt := table.entries
	s1 := int(br.readBits(tableLog))
	s2 := int(br.readBits(tableLog))
	out := make([]uint8, 0, 128)
	for {
		if br.atEnd() && dt[s1].stateBits > 0 {
			if len(out)+2 > 255 {
				return nil, errors.New("zstd: Huffman weights overflow")
			}
			out = append(out, dt[s1].symbol, dt[s2].symbol)
			break
		}
		e1 := dt[s1]
		b1 := br.readBits(int(e1.stateBits))
		s1 = int(e1.stateBase) + int(b1)
		out = append(out, e1.symbol)
		if len(out) > 255 {
			return nil, errors.New("zstd: Huffman weights overflow")
		}
		if br.atEnd() && dt[s2].stateBits > 0 {
			if len(out)+2 > 255 {
				return nil, errors.New("zstd: Huffman weights overflow")
			}
			out = append(out, dt[s2].symbol, dt[s1].symbol)
			break
		}
		e2 := dt[s2]
		b2 := br.readBits(int(e2.stateBits))
		s2 = int(e2.stateBase) + int(b2)
		out = append(out, e2.symbol)
		if len(out) > 255 {
			return nil, errors.New("zstd: Huffman weights overflow")
		}
	}
	if err := br.close(); err != nil {
		return nil, err
	}
	return out, nil
}

func zstdBuildHuffTable(weights []uint8) (*zstdHuffTable, error) {
	if len(weights) == 0 {
		return nil, errors.New("zstd: empty Huffman weights")
	}
	var rankStats [16]uint32
	var weightTotal uint32
	for _, w := range weights {
		if w > 11 {
			return nil, errors.New("zstd: Huffman weight too large")
		}
		rankStats[w]++
		if w > 0 {
			weightTotal += uint32(1) << (w - 1)
		}
	}
	if weightTotal == 0 {
		return nil, errors.New("zstd: zero Huffman weights")
	}
	tableLog := bits.Len32(weightTotal)
	if tableLog > 11 {
		return nil, errors.New("zstd: Huffman tableLog too large")
	}
	total := uint32(1) << uint(tableLog)
	rest := total - weightTotal
	if rest == 0 || rest&(rest-1) != 0 {
		return nil, errors.New("zstd: invalid Huffman last weight")
	}
	lastWeight := uint8(bits.Len32(rest))
	weights = append(append([]uint8(nil), weights...), lastWeight)
	rankStats[lastWeight]++
	if rankStats[1] < 2 || rankStats[1]&1 != 0 {
		return nil, errors.New("zstd: invalid Huffman rank-1 count")
	}
	var rankStart [16]uint32
	var next uint32
	for n := 1; n <= tableLog; n++ {
		rankStart[n] = next
		next += rankStats[n] << (n - 1)
	}
	if next != total {
		return nil, errors.New("zstd: Huffman table rank overflow")
	}
	entries := make([]zstdHuffEntry, total)
	for sym, w := range weights {
		if w == 0 {
			continue
		}
		length := uint32(1) << (w - 1)
		e := zstdHuffEntry{sym: uint8(sym), bits: uint8(tableLog + 1 - int(w))}
		start := rankStart[w]
		if start+length > total {
			return nil, errors.New("zstd: Huffman table overflow")
		}
		for i := start; i < start+length; i++ {
			entries[i] = e
		}
		rankStart[w] += length
	}
	return &zstdHuffTable{log: tableLog, entries: entries}, nil
}

func zstdDecodeHuffStream(src []byte, dst []byte, table *zstdHuffTable) error {
	br, err := newZstdRevBits(src)
	if err != nil {
		return err
	}
	mask := uint32((1 << uint(table.log)) - 1)
	for i := 0; i < len(dst); i++ {
		idx := br.peekBits(table.log) & mask
		e := table.entries[idx]
		if e.bits == 0 {
			return errors.New("zstd: invalid Huffman code")
		}
		br.readBits(int(e.bits))
		dst[i] = e.sym
	}
	return br.close()
}

func zstdDecodeLiterals(in []byte, dec *zstdFrameDec) (literals, seqSection []byte, err error) {
	if len(in) < 2 {
		return nil, nil, errors.New("zstd: literal section too small")
	}
	litType := in[0] & 3
	sizeFormat := (in[0] >> 2) & 3
	var regen, comp int
	var fourStreams bool
	hdrSize := 0
	switch litType {
	case 0, 1:
		switch sizeFormat {
		case 0, 2:
			regen = int(in[0] >> 3)
			hdrSize = 1
		case 1:
			if len(in) < 2 {
				return nil, nil, errors.New("zstd: literal header too small")
			}
			regen = int(in[0]>>4) | int(in[1])<<4
			hdrSize = 2
		case 3:
			if len(in) < 3 {
				return nil, nil, errors.New("zstd: literal header too small")
			}
			regen = int(in[0]>>4) | int(in[1])<<4 | int(in[2])<<12
			hdrSize = 3
		}
	case 2, 3:
		switch sizeFormat {
		case 0, 1:
			if len(in) < 3 {
				return nil, nil, errors.New("zstd: literal header too small")
			}
			n := uint64(in[0]>>4) | uint64(in[1])<<4 | uint64(in[2])<<12
			regen = int(n & 1023)
			comp = int(n >> 10)
			fourStreams = sizeFormat == 1
			hdrSize = 3
		case 2:
			if len(in) < 4 {
				return nil, nil, errors.New("zstd: literal header too small")
			}
			n := uint64(in[0]>>4) | uint64(in[1])<<4 | uint64(in[2])<<12 | uint64(in[3])<<20
			regen = int(n & 16383)
			comp = int(n >> 14)
			fourStreams = true
			hdrSize = 4
		case 3:
			if len(in) < 5 {
				return nil, nil, errors.New("zstd: literal header too small")
			}
			n := uint64(in[0]>>4) | uint64(in[1])<<4 | uint64(in[2])<<12 | uint64(in[3])<<20 | uint64(in[4])<<28
			regen = int(n & 262143)
			comp = int(n >> 18)
			fourStreams = true
			hdrSize = 5
		}
	}
	if regen < 0 || regen > zstdMaxBlock || hdrSize > len(in) {
		return nil, nil, errors.New("zstd: invalid literal size")
	}
	switch litType {
	case 0: // raw
		if hdrSize+regen > len(in) {
			return nil, nil, errors.New("zstd: truncated raw literals")
		}
		literals = make([]byte, regen)
		copy(literals, in[hdrSize:hdrSize+regen])
		return literals, in[hdrSize+regen:], nil
	case 1: // RLE
		if hdrSize >= len(in) {
			return nil, nil, errors.New("zstd: truncated RLE literals")
		}
		literals = make([]byte, regen)
		for i := range literals {
			literals[i] = in[hdrSize]
		}
		return literals, in[hdrSize+1:], nil
	case 2, 3:
		if comp < 0 || hdrSize+comp > len(in) {
			return nil, nil, errors.New("zstd: truncated compressed literals")
		}
		payload := in[hdrSize : hdrSize+comp]
		var huff *zstdHuffTable
		if litType == 2 {
			t, consumed, terr := zstdReadHuffTable(payload)
			if terr != nil {
				return nil, nil, terr
			}
			dec.huff = t
			huff = t
			payload = payload[consumed:]
		} else {
			if dec.huff == nil {
				return nil, nil, errors.New("zstd: treeless literals without Huffman table")
			}
			huff = dec.huff
		}
		literals = make([]byte, regen)
		if fourStreams {
			if len(payload) < 10 {
				return nil, nil, errors.New("zstd: truncated 4-stream literals")
			}
			lens := [3]int{
				int(payload[0]) | int(payload[1])<<8,
				int(payload[2]) | int(payload[3])<<8,
				int(payload[4]) | int(payload[5])<<8,
			}
			start := 6
			chunk := (regen + 3) / 4
			outPos := 0
			for i := 0; i < 3; i++ {
				if lens[i] < 1 || start+lens[i] > len(payload) || outPos+chunk > regen {
					return nil, nil, errors.New("zstd: invalid literal stream size")
				}
				if derr := zstdDecodeHuffStream(payload[start:start+lens[i]], literals[outPos:outPos+chunk], huff); derr != nil {
					return nil, nil, derr
				}
				start += lens[i]
				outPos += chunk
			}
			lastLen := regen - outPos
			if lastLen < 0 || start >= len(payload) {
				return nil, nil, errors.New("zstd: invalid literal stream size")
			}
			if derr := zstdDecodeHuffStream(payload[start:], literals[outPos:], huff); derr != nil {
				return nil, nil, derr
			}
		} else {
			if derr := zstdDecodeHuffStream(payload, literals, huff); derr != nil {
				return nil, nil, derr
			}
		}
		return literals, in[hdrSize+comp:], nil
	}
	return nil, nil, errors.New("zstd: invalid literal type")
}

func (d *zstdFrameDec) decodeCompressedBlock(block []byte) error {
	literals, seqBytes, err := zstdDecodeLiterals(block, d)
	if err != nil {
		return err
	}
	if len(seqBytes) < 1 {
		return errors.New("zstd: missing sequences section")
	}
	p := 0
	b0 := seqBytes[p]
	nSeqs := 0
	switch {
	case b0 < 128:
		nSeqs = int(b0)
		p++
	case b0 < 255:
		if len(seqBytes) < 2 {
			return errors.New("zstd: truncated sequence count")
		}
		nSeqs = int(b0-128)<<8 | int(seqBytes[1])
		p += 2
	default:
		if len(seqBytes) < 3 {
			return errors.New("zstd: truncated sequence count")
		}
		nSeqs = 0x7F00 + int(seqBytes[1]) + int(seqBytes[2])<<8
		p += 3
	}
	if nSeqs == 0 {
		if p != len(seqBytes) {
			return errors.New("zstd: unexpected data with zero sequences")
		}
		d.out = append(d.out, literals...)
		return nil
	}
	if p >= len(seqBytes) {
		return errors.New("zstd: missing sequence compression modes")
	}
	modes := seqBytes[p]
	p++
	if modes&3 != 0 {
		return errors.New("zstd: reserved sequence mode bits")
	}
	zstdPredefOnce.Do(zstdInitTables)
	maxSyms := [3]int{35, 30, 52}
	for i := 0; i < 3; i++ {
		mode := (modes >> uint(6-2*i)) & 3
		switch mode {
		case 0: // predefined
			if d.seqTables[i] == nil || d.seqTables[i] != zstdPredefTables[i] {
				d.seqTables[i] = zstdPredefTables[i]
			}
		case 1: // RLE
			if p >= len(seqBytes) {
				return errors.New("zstd: truncated RLE sequence table")
			}
			sym := int(seqBytes[p])
			p++
			t, err := zstdRLEFSETable(sym, i)
			if err != nil {
				return err
			}
			d.seqTables[i] = t
		case 2: // FSE compressed
			norm, tlog, consumed, err := zstdReadNCount(seqBytes[p:], maxSyms[i])
			if err != nil {
				return err
			}
			if consumed <= 0 || p+consumed > len(seqBytes) {
				return errors.New("zstd: truncated sequence FSE table")
			}
			p += consumed
			t, err := zstdBuildFSETable(norm, tlog)
			if err != nil {
				return err
			}
			if err := zstdTransformTable(t, i); err != nil {
				return err
			}
			d.seqTables[i] = t
		case 3: // repeat
			if d.seqTables[i] == nil {
				return errors.New("zstd: repeat sequence table without previous table")
			}
		}
	}
	if p >= len(seqBytes) {
		return errors.New("zstd: missing sequence bitstream")
	}
	br, err := newZstdRevBits(seqBytes[p:])
	if err != nil {
		return err
	}
	llT, ofT, mlT := d.seqTables[0], d.seqTables[1], d.seqTables[2]
	if llT == nil || ofT == nil || mlT == nil {
		return errors.New("zstd: incomplete sequence tables")
	}
	states := [3]int{
		int(br.readBits(int(llT.log))),
		int(br.readBits(int(ofT.log))),
		int(br.readBits(int(mlT.log))),
	}
	prev := d.recentOffsets
	litPos := 0
	for s := 0; s < nSeqs; s++ {
		llE := llT.entries[states[0]]
		ofE := ofT.entries[states[1]]
		mlE := mlT.entries[states[2]]
		ofVal := int(ofE.extraBase) + int(br.readBits(int(ofE.extraBits)))
		ml := int(mlE.extraBase) + int(br.readBits(int(mlE.extraBits)))
		ll := int(llE.extraBase) + int(br.readBits(int(llE.extraBits)))
		if ll < 0 || litPos+ll > len(literals) {
			return errors.New("zstd: literal length out of range")
		}
		d.out = append(d.out, literals[litPos:litPos+ll]...)
		litPos += ll
		offCode := int(ofE.offsetCode)
		if offCode == 0 && ofE.extraBits > 1 {
			offCode = int(ofE.extraBits)
		}
		// Extra bits equal the offset code (0, 1, or >=2).
		offCode = int(ofE.extraBits)
		distance := zstdAdjustOffset(&prev, ofVal, ll, offCode)
		if ml < 3 || ml > 131074 {
			return fmt.Errorf("zstd: invalid match length %d", ml)
		}
		if distance <= 0 || distance > len(d.out) {
			return fmt.Errorf("zstd: invalid match offset %d at output %d", distance, len(d.out))
		}
		if distance > d.windowSize && d.windowSize > 0 {
			return fmt.Errorf("zstd: match offset %d exceeds window %d", distance, d.windowSize)
		}
		if err := d.copyMatch(distance, ml); err != nil {
			return err
		}
		if s != nSeqs-1 {
			bLL := br.readBits(int(llE.stateBits))
			states[0] = int(llE.stateBase) + int(bLL)
			bML := br.readBits(int(mlE.stateBits))
			states[2] = int(mlE.stateBase) + int(bML)
			bOF := br.readBits(int(ofE.stateBits))
			states[1] = int(ofE.stateBase) + int(bOF)
		}
	}
	d.recentOffsets = prev
	d.out = append(d.out, literals[litPos:]...)
	return br.close()
}

func (d *zstdFrameDec) copyMatch(distance, length int) error {
	for length > 0 {
		n := distance
		if n > length {
			n = length
		}
		start := len(d.out) - distance
		if start < 0 || start+n > len(d.out) {
			return errors.New("zstd: match copy out of range")
		}
		d.out = append(d.out, d.out[start:start+n]...)
		length -= n
	}
	return nil
}

func zstdAdjustOffset(prev *[3]int, offsetVal, litLen, offsetCode int) int {
	if offsetCode > 1 {
		prev[2] = prev[1]
		prev[1] = prev[0]
		prev[0] = offsetVal
		return offsetVal
	}
	off := offsetVal
	if litLen == 0 {
		off++
	}
	if off == 0 {
		return prev[0]
	}
	var temp int
	if off == 3 {
		temp = prev[0] - 1
	} else if off >= 1 && off < len(prev) {
		temp = prev[off]
	} else {
		return 0
	}
	if temp == 0 {
		temp = 1
	}
	if off != 1 {
		prev[2] = prev[1]
	}
	prev[1] = prev[0]
	prev[0] = temp
	return temp
}
