package rediswire

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
	"sort"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/kv"
)

// ---- bitmaps ----

func (sess *session) cmdSetBit(args [][]byte) {
	if len(args) != 4 {
		sess.wrongArity(string(args[0]))
		return
	}
	st := sess.srv.store
	off, ok := parseI64(args[2])
	if !ok || off < 0 {
		sess.writeError("ERR bit offset is not an integer or out of range")
		return
	}
	val, ok := parseI64(args[3])
	if !ok || (val != 0 && val != 1) {
		sess.writeError("ERR bit is not an integer or out of range")
		return
	}
	if off/8 > 1<<30 {
		sess.writeError("ERR bit offset is not an integer or out of range")
		return
	}
	byteIdx := off / 8
	bitPos := uint(7 - off%8)
	cur, _, err := st.Get(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	oldBit := int64(0)
	if byteIdx < int64(len(cur)) && (cur[byteIdx]&(1<<bitPos)) != 0 {
		oldBit = 1
	}
	need := int(byteIdx) + 1
	buf := make([]byte, need)
	copy(buf, cur)
	if val == 1 {
		buf[byteIdx] |= 1 << bitPos
	} else {
		buf[byteIdx] &^= 1 << bitPos
	}
	if _, _, _, err := st.Set(args[1], buf, kv.SetOptions{KeepTTL: true}); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(oldBit)
}

func (sess *session) cmdGetBit(args [][]byte) {
	if len(args) != 3 {
		sess.wrongArity(string(args[0]))
		return
	}
	off, ok := parseI64(args[2])
	if !ok || off < 0 {
		sess.writeError("ERR bit offset is not an integer or out of range")
		return
	}
	cur, _, err := sess.srv.store.Get(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	byteIdx := off / 8
	if byteIdx >= int64(len(cur)) {
		sess.writeInt(0)
		return
	}
	bitPos := uint(7 - off%8)
	if cur[byteIdx]&(1<<bitPos) != 0 {
		sess.writeInt(1)
	} else {
		sess.writeInt(0)
	}
}

func rangeByteIdx(lenVal int64, start, end int64) (int64, int64, bool) {
	if lenVal == 0 {
		return 0, -1, false
	}
	if start < 0 {
		start = lenVal + start
	}
	if end < 0 {
		end = lenVal + end
	}
	if start < 0 {
		start = 0
	}
	if end >= lenVal {
		end = lenVal - 1
	}
	if start > end || start >= lenVal || end < 0 {
		return 0, -1, false
	}
	return start, end, true
}

func (sess *session) cmdBitCount(args [][]byte) {
	if len(args) != 2 && len(args) != 4 && len(args) != 5 {
		sess.wrongArity(string(args[0]))
		return
	}
	cur, _, err := sess.srv.store.Get(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	start, end := int64(0), int64(len(cur)-1)
	bitMode := false
	if len(args) >= 4 {
		var ok1, ok2 bool
		start, ok1 = parseI64(args[2])
		end, ok2 = parseI64(args[3])
		if !ok1 || !ok2 {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
		if len(args) == 5 {
			switch parseUpper(args[4]) {
			case "BIT":
				bitMode = true
			case "BYTE":
			default:
				sess.writeError("ERR syntax error")
				return
			}
		}
	}
	if bitMode {
		totalBits := int64(len(cur)) * 8
		s, e, ok := rangeByteIdx(totalBits, start, end)
		if !ok {
			sess.writeInt(0)
			return
		}
		var count int64
		for i := s; i <= e; i++ {
			if cur[i/8]&(1<<uint(7-i%8)) != 0 {
				count++
			}
		}
		sess.writeInt(count)
		return
	}
	s, e, ok := rangeByteIdx(int64(len(cur)), start, end)
	if !ok {
		sess.writeInt(0)
		return
	}
	var count int64
	for i := s; i <= e; i++ {
		count += int64(popcount8(cur[i]))
	}
	sess.writeInt(count)
}

func popcount8(b byte) int {
	n := 0
	for b != 0 {
		b &= b - 1
		n++
	}
	return n
}

func (sess *session) cmdBitPos(args [][]byte) {
	if len(args) < 3 || len(args) > 6 {
		sess.wrongArity(string(args[0]))
		return
	}
	want, ok := parseI64(args[2])
	if !ok || (want != 0 && want != 1) {
		sess.writeError("ERR The bit argument must be 1 or 0")
		return
	}
	cur, _, err := sess.srv.store.Get(args[1])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	bitMode := false
	endSpecified := false
	var startArg, endArg int64
	if len(args) >= 4 {
		var ok1 bool
		startArg, ok1 = parseI64(args[3])
		if !ok1 {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
	}
	if len(args) >= 5 {
		endSpecified = true
		var ok2 bool
		endArg, ok2 = parseI64(args[4])
		if !ok2 {
			sess.writeError("ERR value is not an integer or out of range")
			return
		}
	}
	if len(args) == 6 {
		switch parseUpper(args[5]) {
		case "BIT":
			bitMode = true
		case "BYTE":
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	if len(cur) == 0 {
		if want == 0 && !endSpecified {
			sess.writeInt(0)
		} else {
			sess.writeInt(-1)
		}
		return
	}
	totalBits := int64(len(cur)) * 8
	rStart, rEnd := int64(0), totalBits-1
	if bitMode {
		if len(args) >= 4 {
			rStart = startArg
			if rStart < 0 {
				rStart = totalBits + rStart
			}
		}
		if endSpecified {
			rEnd = endArg
			if rEnd < 0 {
				rEnd = totalBits + rEnd
			}
		}
	} else {
		startB, endB := int64(0), int64(len(cur)-1)
		if len(args) >= 4 {
			startB = startArg
		}
		if endSpecified {
			endB = endArg
		}
		startB, endB, ok = rangeByteIdx(int64(len(cur)), startB, endB)
		if !ok {
			sess.writeInt(-1)
			return
		}
		rStart, rEnd = startB*8, (endB+1)*8-1
	}
	if rStart < 0 {
		rStart = 0
	}
	if rEnd >= totalBits {
		rEnd = totalBits - 1
	}
	if rStart > rEnd || rEnd < 0 || rStart >= totalBits {
		sess.writeInt(-1)
		return
	}
	for p := rStart; p <= rEnd; p++ {
		b := int64(0)
		if cur[p/8]&(1<<uint(7-p%8)) != 0 {
			b = 1
		}
		if b == want {
			sess.writeInt(p)
			return
		}
	}
	if want == 0 && !endSpecified {
		sess.writeInt(totalBits)
		return
	}
	sess.writeInt(-1)
}

func (sess *session) cmdBitOp(args [][]byte) {
	if len(args) < 4 {
		sess.wrongArity(string(args[0]))
		return
	}
	op := parseUpper(args[1])
	st := sess.srv.store
	dest := args[2]
	srcs := args[3:]
	if op == "NOT" && len(srcs) != 1 {
		sess.writeError("ERR BITOP NOT must be called with a single source key.")
		return
	}
	if op != "AND" && op != "OR" && op != "XOR" && op != "NOT" {
		sess.writeError("ERR syntax error")
		return
	}
	vals := make([][]byte, len(srcs))
	maxLen := 0
	for i, k := range srcs {
		v, _, err := st.Get(k)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		buf := append([]byte(nil), v...)
		vals[i] = buf
		if len(buf) > maxLen {
			maxLen = len(buf)
		}
	}
	out := make([]byte, maxLen)
	if op == "NOT" {
		for i := range out {
			if i < len(vals[0]) {
				out[i] = ^vals[0][i]
			} else {
				out[i] = 0xff
			}
		}
	} else {
		for i := 0; i < maxLen; i++ {
			var b byte
			if op == "AND" {
				b = 0xff
			}
			for _, v := range vals {
				var x byte
				if i < len(v) {
					x = v[i]
				}
				switch op {
				case "AND":
					b &= x
				case "OR":
					b |= x
				case "XOR":
					b ^= x
				}
			}
			out[i] = b
		}
	}
	if _, _, _, err := st.Set(dest, out, kv.SetOptions{KeepTTL: true}); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeInt(int64(len(out)))
}

// ---- HyperLogLog (string-compatible exact small-set representation) ----

var hllPrefix = []byte("HYLL1\x00")

func hllDecode(raw []byte) ([]uint64, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) < len(hllPrefix) || string(raw[:len(hllPrefix)]) != string(hllPrefix) || (len(raw)-len(hllPrefix))%8 != 0 {
		return nil, errors.New("INVALIDOBJ Corrupted HLL object detected")
	}
	n := (len(raw) - len(hllPrefix)) / 8
	out := make([]uint64, n)
	for i := 0; i < n; i++ {
		out[i] = binary.LittleEndian.Uint64(raw[len(hllPrefix)+i*8:])
	}
	return out, nil
}

func hllEncode(hashes []uint64) []byte {
	out := make([]byte, len(hllPrefix)+len(hashes)*8)
	copy(out, hllPrefix)
	for i, h := range hashes {
		binary.LittleEndian.PutUint64(out[len(hllPrefix)+i*8:], h)
	}
	return out
}

func hllHash(b []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(b)
	return h.Sum64()
}

func hllLoad(st *kv.Store, key []byte) ([]uint64, error) {
	raw, ok, err := st.Get(key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	return hllDecode(raw)
}

func (sess *session) cmdPFAdd(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity(string(args[0]))
		return
	}
	st := sess.srv.store
	hashes, err := hllLoad(st, args[1])
	if err != nil {
		if strings.HasPrefix(err.Error(), "INVALIDOBJ") {
			sess.writeError(err.Error())
		} else {
			sess.writeKVError(err)
		}
		return
	}
	seen := make(map[uint64]bool, len(hashes))
	for _, h := range hashes {
		seen[h] = true
	}
	added := false
	for _, el := range args[2:] {
		h := hllHash(el)
		if !seen[h] {
			hashes = append(hashes, h)
			seen[h] = true
			added = true
		}
	}
	if added || len(args) == 2 {
		sort.Slice(hashes, func(i, j int) bool { return hashes[i] < hashes[j] })
		if _, _, _, err := st.Set(args[1], hllEncode(hashes), kv.SetOptions{KeepTTL: true}); err != nil {
			sess.writeKVError(err)
			return
		}
	}
	if added {
		sess.writeInt(1)
	} else {
		sess.writeInt(0)
	}
}

func (sess *session) cmdPFCount(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity(string(args[0]))
		return
	}
	st := sess.srv.store
	seen := map[uint64]bool{}
	for _, k := range args[1:] {
		hashes, err := hllLoad(st, k)
		if err != nil {
			if strings.HasPrefix(err.Error(), "INVALIDOBJ") {
				sess.writeError(err.Error())
			} else {
				sess.writeKVError(err)
			}
			return
		}
		for _, h := range hashes {
			seen[h] = true
		}
	}
	sess.writeInt(int64(len(seen)))
}

func (sess *session) cmdPFMerge(args [][]byte) {
	if len(args) < 3 {
		sess.wrongArity(string(args[0]))
		return
	}
	st := sess.srv.store
	seen := map[uint64]bool{}
	for _, k := range args[1:] {
		hashes, err := hllLoad(st, k)
		if err != nil {
			if strings.HasPrefix(err.Error(), "INVALIDOBJ") {
				sess.writeError(err.Error())
			} else {
				sess.writeKVError(err)
			}
			return
		}
		for _, h := range hashes {
			seen[h] = true
		}
	}
	all := make([]uint64, 0, len(seen))
	for h := range seen {
		all = append(all, h)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	if _, _, _, err := st.Set(args[1], hllEncode(all), kv.SetOptions{KeepTTL: true}); err != nil {
		sess.writeKVError(err)
		return
	}
	sess.writeSimple("OK")
}

// ---- GEO ----

const (
	geoLatMin     = -85.05112878
	geoLatMax     = 85.05112878
	geoEarthMeter = 6372797.560856
)

func geoEncodeScore(lon, lat float64) uint64 {
	latOff := (lat - geoLatMin) / (geoLatMax - geoLatMin)
	lonOff := (lon + 180.0) / 360.0
	if latOff < 0 {
		latOff = 0
	}
	if latOff >= 1 {
		latOff = 0.999999999999
	}
	if lonOff < 0 {
		lonOff = 0
	}
	if lonOff >= 1 {
		lonOff = 0.999999999999
	}
	latBits := uint64(latOff * float64(uint64(1)<<26))
	lonBits := uint64(lonOff * float64(uint64(1)<<26))
	var score uint64
	for i := 25; i >= 0; i-- {
		score = (score << 1) | ((lonBits >> uint(i)) & 1)
		score = (score << 1) | ((latBits >> uint(i)) & 1)
	}
	return score
}

func geoDecodeScore(score uint64) (lon, lat float64) {
	var lonBits, latBits uint64
	for k := 0; k < 26; k++ {
		sh := uint(51 - 2*k)
		lonBits = (lonBits << 1) | ((score >> sh) & 1)
		latBits = (latBits << 1) | ((score >> (sh - 1)) & 1)
	}
	lon = -180.0 + (float64(lonBits)+0.5)/float64(uint64(1)<<26)*360.0
	lat = geoLatMin + (float64(latBits)+0.5)/float64(uint64(1)<<26)*(geoLatMax-geoLatMin)
	return
}

func geoDistance(lon1, lat1, lon2, lat2 float64) float64 {
	toRad := math.Pi / 180
	rLat1 := lat1 * toRad
	rLat2 := lat2 * toRad
	dLat := (lat2 - lat1) * toRad
	dLon := (lon2 - lon1) * toRad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) + math.Cos(rLat1)*math.Cos(rLat2)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return 2 * geoEarthMeter * math.Asin(math.Sqrt(a))
}

func geoUnitFactor(unit string) (float64, bool) {
	switch strings.ToLower(unit) {
	case "m":
		return 1, true
	case "km":
		return 1000, true
	case "mi":
		return 1609.34, true
	case "ft":
		return 0.3048, true
	}
	return 0, false
}

func geoHashString(lon, lat float64) string {
	const alphabet = "0123456789bcdefghjkmnpqrstuvwxyz"
	latMin, latMax := -90.0, 90.0
	lonMin, lonMax := -180.0, 180.0
	var out strings.Builder
	bit, ch, even := 0, 0, true
	for out.Len() < 11 {
		if even {
			mid := (lonMin + lonMax) / 2
			if lon >= mid {
				ch = (ch << 1) | 1
				lonMin = mid
			} else {
				ch = ch << 1
				lonMax = mid
			}
		} else {
			mid := (latMin + latMax) / 2
			if lat >= mid {
				ch = (ch << 1) | 1
				latMin = mid
			} else {
				ch = ch << 1
				latMax = mid
			}
		}
		even = !even
		bit++
		if bit == 5 {
			out.WriteByte(alphabet[ch])
			bit, ch = 0, 0
		}
	}
	return out.String()
}

func (sess *session) cmdGeoAdd(args [][]byte) {
	if len(args) < 5 {
		sess.wrongArity(string(args[0]))
		return
	}
	i := 2
	var opts kv.ZAddOptions
	ch := false
	for ; i < len(args); i++ {
		switch parseUpper(args[i]) {
		case "NX":
			opts.NX = true
		case "XX":
			opts.XX = true
		case "CH":
			ch = true
		default:
			goto geoPairs
		}
	}
geoPairs:
	if i >= len(args) || (len(args)-i)%3 != 0 {
		sess.writeError("ERR syntax error")
		return
	}
	var members []string
	var scores []float64
	for ; i < len(args); i += 3 {
		lon, err1 := strconv.ParseFloat(string(args[i]), 64)
		lat, err2 := strconv.ParseFloat(string(args[i+1]), 64)
		if err1 != nil || err2 != nil || math.IsNaN(lon) || math.IsNaN(lat) {
			sess.writeError("ERR value is not a valid float")
			return
		}
		if lon < -180 || lon > 180 || lat < geoLatMin || lat > geoLatMax {
			sess.writeError("ERR invalid longitude,latitude pair " + string(args[i]) + "," + string(args[i+1]))
			return
		}
		scores = append(scores, float64(geoEncodeScore(lon, lat)))
		members = append(members, string(args[i+2]))
	}
	added, changed, err := sess.srv.store.ZAdd(args[1], members, scores, opts)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if ch {
		sess.writeInt(changed)
	} else {
		sess.writeInt(added)
	}
}

func (sess *session) geoMemberScore(key, member []byte) (uint64, bool, error) {
	sc, ok, err := sess.srv.store.ZScore(key, member)
	if err != nil || !ok {
		return 0, ok, err
	}
	return uint64(sc), true, nil
}

func (sess *session) cmdGeoPos(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity(string(args[0]))
		return
	}
	sess.writeArrayHeader(len(args) - 2)
	for _, m := range args[2:] {
		sc, ok, err := sess.geoMemberScore(args[1], m)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		if !ok {
			sess.writeNullArray()
			continue
		}
		lon, lat := geoDecodeScore(sc)
		sess.writeArrayHeader(2)
		sess.writeBulkString(strconv.FormatFloat(lon, 'f', -1, 64))
		sess.writeBulkString(strconv.FormatFloat(lat, 'f', -1, 64))
	}
}

func (sess *session) cmdGeoDist(args [][]byte) {
	if len(args) != 4 && len(args) != 5 {
		sess.wrongArity(string(args[0]))
		return
	}
	factor := 1.0
	if len(args) == 5 {
		var ok bool
		factor, ok = geoUnitFactor(string(args[4]))
		if !ok {
			sess.writeError("ERR unsupported unit provided. please use M, KM, FT, MI")
			return
		}
	}
	s1, ok1, err := sess.geoMemberScore(args[1], args[2])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	s2, ok2, err := sess.geoMemberScore(args[1], args[3])
	if err != nil {
		sess.writeKVError(err)
		return
	}
	if !ok1 || !ok2 {
		sess.writeNullBulk()
		return
	}
	lon1, lat1 := geoDecodeScore(s1)
	lon2, lat2 := geoDecodeScore(s2)
	dist := geoDistance(lon1, lat1, lon2, lat2) / factor
	sess.writeBulkString(strconv.FormatFloat(dist, 'f', 4, 64))
}

func (sess *session) cmdGeoHash(args [][]byte) {
	if len(args) < 2 {
		sess.wrongArity(string(args[0]))
		return
	}
	sess.writeArrayHeader(len(args) - 2)
	for _, m := range args[2:] {
		sc, ok, err := sess.geoMemberScore(args[1], m)
		if err != nil {
			sess.writeKVError(err)
			return
		}
		if !ok {
			sess.writeNullBulk()
			continue
		}
		lon, lat := geoDecodeScore(sc)
		sess.writeBulkString(geoHashString(lon, lat))
	}
}

type geoResult struct {
	member string
	score  uint64
	lon    float64
	lat    float64
	distM  float64
}

func (sess *session) cmdGeoSearch(args [][]byte) {
	if len(args) < 6 {
		sess.wrongArity(string(args[0]))
		return
	}
	key := args[1]
	var centerLon, centerLat float64
	haveCenter := false
	var radiusM float64
	var boxW, boxH float64 // meters
	boxMode := false
	withCoord, withDist, withHash := false, false, false
	count := int64(-1)
	sortDir := 0 // 1 asc, -1 desc
	i := 2
	for i < len(args) {
		opt := parseUpper(args[i])
		switch opt {
		case "FROMMEMBER":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			sc, ok, err := sess.geoMemberScore(key, args[i+1])
			if err != nil {
				sess.writeKVError(err)
				return
			}
			if !ok {
				sess.writeError("ERR could not decode requested zset member")
				return
			}
			centerLon, centerLat = geoDecodeScore(sc)
			haveCenter = true
			i += 2
		case "FROMLONLAT":
			if i+2 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			lon, e1 := strconv.ParseFloat(string(args[i+1]), 64)
			lat, e2 := strconv.ParseFloat(string(args[i+2]), 64)
			if e1 != nil || e2 != nil {
				sess.writeError("ERR value is not a valid float")
				return
			}
			centerLon, centerLat = lon, lat
			haveCenter = true
			i += 3
		case "BYRADIUS":
			if i+2 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			r, e := strconv.ParseFloat(string(args[i+1]), 64)
			factor, ok := geoUnitFactor(string(args[i+2]))
			if e != nil || !ok || r < 0 {
				sess.writeError("ERR invalid radius/unit")
				return
			}
			radiusM = r * factor
			boxMode = false
			i += 3
		case "BYBOX":
			if i+3 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			w, e1 := strconv.ParseFloat(string(args[i+1]), 64)
			h, e2 := strconv.ParseFloat(string(args[i+2]), 64)
			factor, ok := geoUnitFactor(string(args[i+3]))
			if e1 != nil || e2 != nil || !ok {
				sess.writeError("ERR invalid box/unit")
				return
			}
			boxW, boxH, boxMode = w*factor, h*factor, true
			i += 4
		case "ASC":
			sortDir = 1
			i++
		case "DESC":
			sortDir = -1
			i++
		case "COUNT":
			if i+1 >= len(args) {
				sess.writeError("ERR syntax error")
				return
			}
			n, ok := parseI64(args[i+1])
			if !ok || n < 0 {
				sess.writeError("ERR COUNT must be > 0")
				return
			}
			count = n
			i += 2
			if i < len(args) && parseUpper(args[i]) == "ANY" {
				i++
			}
		case "WITHCOORD":
			withCoord = true
			i++
		case "WITHDIST":
			withDist = true
			i++
		case "WITHHASH":
			withHash = true
			i++
		default:
			sess.writeError("ERR syntax error")
			return
		}
	}
	if !haveCenter || (!boxMode && radiusM <= 0) {
		sess.writeError("ERR syntax error")
		return
	}
	items, err := sess.srv.store.ZRange(key, 0, -1, false)
	if err != nil {
		sess.writeKVError(err)
		return
	}
	var results []geoResult
	for _, it := range items {
		sc := uint64(it.Score)
		lon, lat := geoDecodeScore(sc)
		dist := geoDistance(centerLon, centerLat, lon, lat)
		if boxMode {
			vert := geoDistance(centerLon, centerLat, centerLon, lat)
			horiz := geoDistance(centerLon, centerLat, lon, centerLat)
			if horiz > boxW/2 || vert > boxH/2 {
				continue
			}
		} else if dist > radiusM {
			continue
		}
		results = append(results, geoResult{member: it.Member, score: sc, lon: lon, lat: lat, distM: dist})
	}
	if sortDir != 0 || count > 0 {
		dir := sortDir
		if dir == 0 {
			dir = 1
		}
		sort.Slice(results, func(i, j int) bool {
			if dir < 0 {
				return results[i].distM > results[j].distM
			}
			return results[i].distM < results[j].distM
		})
	}
	if count >= 0 && int64(len(results)) > count {
		results = results[:count]
	}
	sess.writeArrayHeader(len(results))
	for _, r := range results {
		extras := 0
		if withDist {
			extras++
		}
		if withHash {
			extras++
		}
		if withCoord {
			extras++
		}
		if extras == 0 {
			sess.writeBulkString(r.member)
			continue
		}
		sess.writeArrayHeader(1 + extras)
		sess.writeBulkString(r.member)
		if withDist {
			sess.writeBulkString(strconv.FormatFloat(r.distM, 'f', 4, 64))
		}
		if withHash {
			sess.writeInt(int64(r.score))
		}
		if withCoord {
			sess.writeArrayHeader(2)
			sess.writeBulkString(strconv.FormatFloat(r.lon, 'f', -1, 64))
			sess.writeBulkString(strconv.FormatFloat(r.lat, 'f', -1, 64))
		}
	}
}

func (sess *session) cmdGeoRadius(args [][]byte) {
	if len(args) < 6 {
		sess.wrongArity(string(args[0]))
		return
	}
	// Convert GEORADIUS key lon lat radius unit [opts...] into GEOSEARCH args.
	unit := string(args[5])
	rest := args[6:]
	conv := [][]byte{[]byte("GEOSEARCH"), args[1], []byte("FROMLONLAT"), args[2], args[3], []byte("BYRADIUS"), args[4], []byte(unit)}
	for i := 0; i < len(rest); i++ {
		up := parseUpper(rest[i])
		if up == "STORE" || up == "STOREDIST" {
			sess.writeError("ERR STORE option is not supported")
			return
		}
		conv = append(conv, rest[i])
	}
	sess.cmdGeoSearch(conv)
}

// keep binary helper referenced (avoids import churn if extended).
var _ = binary.BigEndian
