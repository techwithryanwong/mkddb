package mysqlwire

import (
	"encoding/binary"
	"errors"
	"sync"
)

type zstdReadVal struct {
	value uint32
	bits  uint8
}

type zstdFSEEncRev struct {
	state uint16
	bits  uint8
	ok    bool
}

type zstdFSEEncoder struct {
	log uint8
	rev [][]zstdFSEEncRev
}

var zstdEncOnce sync.Once
var zstdEncTables [3]*zstdFSEEncoder

func zstdInitEncoderTables() {
	zstdEncOnce.Do(func() {
		zstdPredefOnce.Do(zstdInitTables)
		maxSyms := [3]int{36, 31, 53}
		for i := 0; i < 3; i++ {
			t := zstdPredefTables[i]
			tableSize := 1 << uint(t.log)
			rev := make([][]zstdFSEEncRev, maxSyms[i])
			for s := range rev {
				rev[s] = make([]zstdFSEEncRev, tableSize)
			}
			for st, e := range t.entries {
				count := 1 << uint(e.stateBits)
				for b := 0; b < count; b++ {
					target := int(e.stateBase) + b
					if target < 0 || target >= tableSize {
						continue
					}
					if int(e.symbol) < len(rev) && !rev[e.symbol][target].ok {
						rev[e.symbol][target] = zstdFSEEncRev{state: uint16(st), bits: e.stateBits, ok: true}
					}
				}
			}
			zstdEncTables[i] = &zstdFSEEncoder{log: t.log, rev: rev}
		}
	})
}

func zstdEncodeSymbolValue(base []zstdSymBase, val uint32) (sym int, extra uint32, bits uint8, ok bool) {
	for i := range base {
		b := base[i]
		if val < b.base {
			continue
		}
		if b.bits == 0 {
			if val == b.base {
				return i, 0, 0, true
			}
			continue
		}
		limit := uint64(b.base) + (uint64(1) << b.bits)
		if uint64(val) < limit {
			return i, val - b.base, b.bits, true
		}
	}
	return 0, 0, 0, false
}

func zstdEncodeOffsetValue(dist uint32) (sym int, extra uint32, bits uint8, ok bool) {
	if dist == 0 {
		return 0, 0, 0, false
	}
	for c := 2; c <= 30; c++ {
		base := uint64(1)<<uint(c) - 3
		if uint64(dist) >= base && uint64(dist) < base+(uint64(1)<<uint(c)) {
			return c, uint32(uint64(dist) - base), uint8(c), true
		}
	}
	return 0, 0, 0, false
}

type zstdEncodedStream struct {
	states    []uint16
	trans     []uint32
	transBits []uint8
}

func (enc *zstdFSEEncoder) encodeStream(syms []int) (*zstdEncodedStream, error) {
	n := len(syms)
	if n == 0 {
		return nil, errors.New("zstd-enc: empty symbol stream")
	}
	table := zstdPredefTables[zstdEncoderIndexOf(enc)]
	if table == nil {
		return nil, errors.New("zstd-enc: missing predefined table")
	}
	out := &zstdEncodedStream{
		states:    make([]uint16, n),
		trans:     make([]uint32, n-1),
		transBits: make([]uint8, n-1),
	}
	lastState := -1
	for st, e := range table.entries {
		if int(e.symbol) == syms[n-1] {
			lastState = st
			break
		}
	}
	if lastState < 0 {
		return nil, errors.New("zstd-enc: symbol has no state")
	}
	out.states[n-1] = uint16(lastState)
	for i := n - 2; i >= 0; i-- {
		sym := syms[i]
		next := out.states[i+1]
		if sym < 0 || sym >= len(enc.rev) {
			return nil, errors.New("zstd-enc: symbol out of range")
		}
		r := enc.rev[sym][int(next)]
		if !r.ok {
			return nil, errors.New("zstd-enc: no reverse transition")
		}
		out.states[i] = r.state
		e := table.entries[r.state]
		if e.symbol != uint8(sym) {
			return nil, errors.New("zstd-enc: state symbol mismatch")
		}
		if int(next) < int(e.stateBase) {
			return nil, errors.New("zstd-enc: transition underflow")
		}
		bits := uint32(next) - uint32(e.stateBase)
		if e.stateBits < 32 && bits >= (uint32(1)<<e.stateBits) {
			return nil, errors.New("zstd-enc: transition overflow")
		}
		out.trans[i] = bits
		out.transBits[i] = e.stateBits
	}
	return out, nil
}

func zstdEncoderIndexOf(enc *zstdFSEEncoder) int {
	for i := 0; i < 3; i++ {
		if zstdEncTables[i] == enc {
			return i
		}
	}
	return 0
}

func zstdWriteRevBitstream(vals []zstdReadVal) []byte {
	total := 0
	for _, v := range vals {
		total += int(v.bits)
	}
	bits := make([]byte, total+1)
	pos := total - 1
	for _, v := range vals {
		n := int(v.bits)
		for j := 0; j < n; j++ {
			bit := byte((v.value >> uint(n-1-j)) & 1)
			if bit != 0 {
				bits[pos-j] = 1
			}
		}
		pos -= n
	}
	bits[total] = 1
	out := make([]byte, (total+1+7)/8)
	for i, b := range bits {
		if b != 0 {
			out[i>>3] |= 1 << uint(i&7)
		}
	}
	return out
}

func zstdHash4(b []byte) uint32 {
	v := binary.LittleEndian.Uint32(b)
	return (v * 2654435761) >> 17
}

type zstdSequence struct {
	litLen uint32
	match  uint32
	offset uint32
}

func zstdFindSequences(block []byte, window int) (seqs []zstdSequence, literals []byte) {
	if len(block) < 12 {
		return nil, block
	}
	const hashBits = 15
	table := make([]int, 1<<hashBits)
	for i := range table {
		table[i] = -1
	}
	pos := 0
	litStart := 0
	lits := make([]byte, 0, len(block))
	for pos+4 <= len(block) {
		h := zstdHash4(block[pos:pos+4]) & ((1 << hashBits) - 1)
		cand := table[h]
		table[h] = pos
		matched := false
		if cand >= 0 {
			dist := pos - cand
			if dist > 0 && dist <= window && block[cand] == block[pos] &&
				block[cand+1] == block[pos+1] && block[cand+2] == block[pos+2] &&
				block[cand+3] == block[pos+3] {
				ml := 4
				maxML := len(block) - pos
				if maxML > 131074 {
					maxML = 131074
				}
				for ml < maxML && block[cand+ml] == block[pos+ml] {
					ml++
				}
				if ml >= 3 {
					ll := pos - litStart
					lits = append(lits, block[litStart:pos]...)
					seqs = append(seqs, zstdSequence{litLen: uint32(ll), match: uint32(ml), offset: uint32(dist)})
					litStart = pos + ml
					// Seed a couple of positions inside the match for future lookups.
					for p := pos + 1; p < pos+ml && p+4 <= len(block); p += 4 {
						hh := zstdHash4(block[p:p+4]) & ((1 << hashBits) - 1)
						table[hh] = p
					}
					pos += ml
					matched = true
				}
			}
		}
		if !matched {
			pos++
		}
	}
	lits = append(lits, block[litStart:]...)
	return seqs, lits
}

func zstdAppendRawLiterals(out []byte, lits []byte) ([]byte, bool) {
	n := len(lits)
	if n > 262143 {
		return nil, false
	}
	allSame := n > 0
	for i := 1; i < n; i++ {
		if lits[i] != lits[0] {
			allSame = false
			break
		}
	}
	litType := byte(0)
	if allSame {
		litType = 1
	}
	switch {
	case n < 32:
		out = append(out, litType|byte(n<<3))
	case n < 4096:
		out = append(out, litType|(1<<2)|byte(n&0xF)<<4, byte(n>>4))
	default:
		out = append(out, litType|(3<<2)|byte(n&0xF)<<4, byte(n>>4), byte(n>>12))
	}
	if allSame {
		out = append(out, lits[0])
	} else {
		out = append(out, lits...)
	}
	return out, true
}

func zstdAppendSeqCount(dst []byte, n int) []byte {
	switch {
	case n < 128:
		return append(dst, byte(n))
	case n < 0x7F00:
		return append(dst, byte(128+(n>>8)), byte(n))
	default:
		v := n - 0x7F00
		return append(dst, 255, byte(v), byte(v>>8))
	}
}

func zstdEncodeCompressedBlock(block []byte) ([]byte, bool) {
	zstdInitEncoderTables()
	seqs, lits := zstdFindSequences(block, 128*1024)
	if len(seqs) == 0 {
		return nil, false
	}
	if len(seqs) > 50000 {
		return nil, false
	}
	llSyms := make([]int, len(seqs))
	mlSyms := make([]int, len(seqs))
	ofSyms := make([]int, len(seqs))
	llExtra := make([]uint32, len(seqs))
	mlExtra := make([]uint32, len(seqs))
	ofExtra := make([]uint32, len(seqs))
	llBits := make([]uint8, len(seqs))
	mlBits := make([]uint8, len(seqs))
	ofBits := make([]uint8, len(seqs))
	for i, sq := range seqs {
		s, e, b, ok := zstdEncodeSymbolValue(zstdLLBase, sq.litLen)
		if !ok {
			return nil, false
		}
		llSyms[i], llExtra[i], llBits[i] = s, e, b
		s, e, b, ok = zstdEncodeSymbolValue(zstdMLBase, sq.match)
		if !ok {
			return nil, false
		}
		mlSyms[i], mlExtra[i], mlBits[i] = s, e, b
		s, e, b, ok = zstdEncodeOffsetValue(sq.offset)
		if !ok {
			return nil, false
		}
		ofSyms[i], ofExtra[i], ofBits[i] = s, e, b
	}
	llSt, err := zstdEncTables[0].encodeStream(llSyms)
	if err != nil {
		return nil, false
	}
	ofSt, err := zstdEncTables[1].encodeStream(ofSyms)
	if err != nil {
		return nil, false
	}
	mlSt, err := zstdEncTables[2].encodeStream(mlSyms)
	if err != nil {
		return nil, false
	}
	body := make([]byte, 0, len(block)+32)
	body, ok := zstdAppendRawLiterals(body, lits)
	if !ok {
		return nil, false
	}
	body = zstdAppendSeqCount(body, len(seqs))
	body = append(body, 0x00) // all three streams use predefined FSE tables

	vals := make([]zstdReadVal, 0, 3+len(seqs)*6)
	vals = append(vals,
		zstdReadVal{value: uint32(llSt.states[0]), bits: zstdEncTables[0].log},
		zstdReadVal{value: uint32(ofSt.states[0]), bits: zstdEncTables[1].log},
		zstdReadVal{value: uint32(mlSt.states[0]), bits: zstdEncTables[2].log},
	)
	for i := range seqs {
		vals = append(vals,
			zstdReadVal{value: ofExtra[i], bits: ofBits[i]},
			zstdReadVal{value: mlExtra[i], bits: mlBits[i]},
			zstdReadVal{value: llExtra[i], bits: llBits[i]},
		)
		if i < len(seqs)-1 {
			vals = append(vals,
				zstdReadVal{value: llSt.trans[i], bits: llSt.transBits[i]},
				zstdReadVal{value: mlSt.trans[i], bits: mlSt.transBits[i]},
				zstdReadVal{value: ofSt.trans[i], bits: ofSt.transBits[i]},
			)
		}
	}
	body = append(body, zstdWriteRevBitstream(vals)...)
	if len(body) >= len(block) {
		return nil, false
	}
	return body, true
}
