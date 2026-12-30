package kv

import (
	"errors"
	"math"
	"math/big"
)

// BitFieldOpKind identifies a BITFIELD subcommand.
type BitFieldOpKind uint8

const (
	BitFieldGet BitFieldOpKind = iota
	BitFieldSet
	BitFieldIncrBy
)

// BitFieldOp is one parsed BITFIELD subcommand.
type BitFieldOp struct {
	Kind     BitFieldOpKind
	Signed   bool
	Bits     int
	Offset   uint64 // absolute bit offset
	Value    int64
	Overflow string // WRAP, SAT, FAIL (applies to INCRBY)
}

func bitFieldMask(bits int) *big.Int {
	m := new(big.Int).Lsh(big.NewInt(1), uint(bits))
	return m.Sub(m, big.NewInt(1))
}

func bitFieldSignedRange(bits int) (int64, int64) {
	if bits == 64 {
		return math.MinInt64, math.MaxInt64
	}
	half := int64(1) << uint(bits-1)
	return -half, half - 1
}

func bitFieldUnsignedMax(bits int) uint64 {
	if bits >= 64 {
		return math.MaxUint64
	}
	return (uint64(1) << uint(bits)) - 1
}

func bitFieldRef(buf []byte, op BitFieldOp) *big.Int {
	startBit := op.Offset
	var raw uint64
	for i := 0; i < op.Bits; i++ {
		raw <<= 1
		bitPos := startBit + uint64(i)
		byteIdx := bitPos / 8
		if byteIdx < uint64(len(buf)) {
			bit := (buf[byteIdx] >> (7 - uint(bitPos%8))) & 1
			raw |= uint64(bit)
		}
	}
	mask := bitFieldMask(op.Bits)
	v := new(big.Int).SetUint64(raw)
	v.And(v, mask)
	if op.Signed && op.Bits > 0 && v.Bit(op.Bits-1) == 1 {
		v.Sub(v, new(big.Int).Lsh(big.NewInt(1), uint(op.Bits)))
	}
	return v
}

func bitFieldWrite(buf []byte, op BitFieldOp, v *big.Int) []byte {
	mod := new(big.Int).Add(bitFieldMask(op.Bits), big.NewInt(1))
	u := new(big.Int).Mod(v, mod)
	if u.Sign() < 0 {
		u.Add(u, mod)
	}
	vals := u.Uint64()
	for i := 0; i < op.Bits; i++ {
		bitPos := op.Offset + uint64(i)
		byteIdx := bitPos / 8
		for uint64(len(buf)) <= byteIdx {
			buf = append(buf, 0)
		}
		shift := uint(op.Bits - 1 - i)
		bit := byte((vals >> shift) & 1)
		maskByte := byte(1 << (7 - uint(bitPos%8)))
		if bit != 0 {
			buf[byteIdx] |= maskByte
		} else {
			buf[byteIdx] &^= maskByte
		}
	}
	return buf
}

// BitField atomically executes a sequence of BITFIELD GET/SET/INCRBY
// operations against a string key.
func (s *Store) BitField(key []byte, ops []BitFieldOp) ([]any, error) {
	if err := s.checkKey(key); err != nil {
		return nil, err
	}
	for _, op := range ops {
		if op.Bits < 1 || op.Bits > 64 || (!op.Signed && op.Bits > 63) {
			return nil, errors.New("Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.")
		}
		if op.Offset > (1<<32)-1 || op.Offset+uint64(op.Bits) > (1<<32) {
			return nil, errors.New("bit offset is not an integer or out of range")
		}
	}
	sh := s.shardForBytes(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	k := string(key)
	e := s.liveLocked(sh, k)
	if e != nil && e.Type != TypeString {
		return nil, ErrWrongType
	}
	var original []byte
	if e != nil {
		original = e.Str
	}
	work := make([]byte, len(original))
	copy(work, original)
	changed := false
	results := make([]any, len(ops))
	for i, op := range ops {
		old := bitFieldRef(work, op)
		switch op.Kind {
		case BitFieldGet:
			results[i] = old.Int64()
		case BitFieldSet:
			candidate := big.NewInt(op.Value)
			work = bitFieldWrite(work, op, candidate)
			changed = true
			results[i] = old.Int64()
		case BitFieldIncrBy:
			sum := new(big.Int).Add(old, big.NewInt(op.Value))
			var minV, maxV *big.Int
			overflow := false
			if op.Signed {
				lo, hi := bitFieldSignedRange(op.Bits)
				minV = big.NewInt(lo)
				maxV = big.NewInt(hi)
			} else {
				minV = big.NewInt(0)
				maxV = new(big.Int).SetUint64(bitFieldUnsignedMax(op.Bits))
			}
			if sum.Cmp(minV) < 0 || sum.Cmp(maxV) > 0 {
				overflow = true
				switch op.Overflow {
				case "FAIL":
					results[i] = nil
					continue
				case "SAT":
					if sum.Cmp(minV) < 0 {
						sum = minV
					} else {
						sum = maxV
					}
				default: // WRAP
					mod := new(big.Int).Add(bitFieldMask(op.Bits), big.NewInt(1))
					sum = new(big.Int).Mod(sum, mod)
					if sum.Sign() < 0 {
						sum.Add(sum, mod)
					}
					if op.Signed && op.Bits < 64 && sum.Bit(op.Bits-1) == 1 {
						sum.Sub(sum, mod)
					}
				}
				_ = overflow
			}
			work = bitFieldWrite(work, op, sum)
			changed = true
			results[i] = sum.Int64()
		}
	}
	if changed {
		if len(work) == 0 {
			if e != nil {
				sh.entries.Delete(k)
			}
		} else {
			ne := &Entry{Type: TypeString, Str: work}
			if e != nil {
				ne.ExpireAt = e.ExpireAt
				ne.lastUse = e.lastUse
				ne.freq = e.freq
			}
			sh.entries.Set(k, ne)
			s.touchNewEntry(ne)
		}
	}
	return results, nil
}
