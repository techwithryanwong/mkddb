package mkddb

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// gtidInterval is an inclusive interval of transaction sequence numbers for
// one server UUID (UUID:GNO ranges).
type gtidInterval struct {
	start uint64
	end   uint64
}

// gtidSet is a canonical MySQL GTID set: per-UUID sorted, merged intervals.
type gtidSet struct {
	intervals map[string][]gtidInterval
}

func newGTIDSet() *gtidSet {
	return &gtidSet{intervals: map[string][]gtidInterval{}}
}

func (g *gtidSet) clone() *gtidSet {
	out := newGTIDSet()
	if g == nil {
		return out
	}
	for u, ivs := range g.intervals {
		out.intervals[u] = append([]gtidInterval(nil), ivs...)
	}
	return out
}

func (g *gtidSet) addInterval(uuid string, start, end uint64) {
	if g == nil || uuid == "" || start == 0 || end < start {
		return
	}
	uuid = strings.ToLower(uuid)
	if g.intervals == nil {
		g.intervals = map[string][]gtidInterval{}
	}
	ivs := append(g.intervals[uuid], gtidInterval{start: start, end: end})
	sort.Slice(ivs, func(i, j int) bool {
		if ivs[i].start != ivs[j].start {
			return ivs[i].start < ivs[j].start
		}
		return ivs[i].end < ivs[j].end
	})
	merged := ivs[:0]
	for _, iv := range ivs {
		if len(merged) == 0 || iv.start > merged[len(merged)-1].end+1 {
			merged = append(merged, iv)
			continue
		}
		if iv.end > merged[len(merged)-1].end {
			merged[len(merged)-1].end = iv.end
		}
	}
	g.intervals[uuid] = merged
}

func (g *gtidSet) addGTID(gtid string) error {
	uuid, gno, err := parseSingleGTID(gtid)
	if err != nil {
		return err
	}
	g.addInterval(uuid, gno, gno)
	return nil
}

func parseSingleGTID(gtid string) (string, uint64, error) {
	gtid = strings.TrimSpace(gtid)
	i := strings.LastIndexByte(gtid, ':')
	if i <= 0 || i == len(gtid)-1 {
		return "", 0, fmt.Errorf("malformed GTID %q", gtid)
	}
	uuid := strings.ToLower(strings.TrimSpace(gtid[:i]))
	gno, err := strconv.ParseUint(strings.TrimSpace(gtid[i+1:]), 10, 64)
	if err != nil || gno == 0 {
		return "", 0, fmt.Errorf("malformed GTID %q", gtid)
	}
	return uuid, gno, nil
}

// parseGTIDSet parses MySQL's textual GTID set representation:
// uuid:1-10:12,uuid2:1-5.
func parseGTIDSet(s string) (*gtidSet, error) {
	out := newGTIDSet()
	s = strings.TrimSpace(s)
	if s == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		// Find the UUID prefix: it is the text before the first ':'.
		ci := strings.IndexByte(part, ':')
		if ci <= 0 {
			return nil, fmt.Errorf("malformed GTID set %q", s)
		}
		uuid := strings.ToLower(strings.TrimSpace(part[:ci]))
		rest := part[ci+1:]
		if rest == "" {
			return nil, fmt.Errorf("malformed GTID set %q", s)
		}
		for _, rng := range strings.Split(rest, ":") {
			rng = strings.TrimSpace(rng)
			if rng == "" {
				continue
			}
			startStr := rng
			endStr := rng
			if j := strings.IndexByte(rng, '-'); j >= 0 {
				startStr = rng[:j]
				endStr = rng[j+1:]
			}
			start, err := strconv.ParseUint(startStr, 10, 64)
			if err != nil || start == 0 {
				return nil, fmt.Errorf("malformed GTID interval %q", rng)
			}
			end := start
			if endStr != startStr {
				end, err = strconv.ParseUint(endStr, 10, 64)
				if err != nil || end < start {
					return nil, fmt.Errorf("malformed GTID interval %q", rng)
				}
			}
			out.addInterval(uuid, start, end)
		}
	}
	return out, nil
}

func (g *gtidSet) isEmpty() bool {
	if g == nil {
		return true
	}
	for _, ivs := range g.intervals {
		if len(ivs) > 0 {
			return false
		}
	}
	return true
}

func (g *gtidSet) contains(uuid string, gno uint64) bool {
	if g == nil {
		return false
	}
	for _, iv := range g.intervals[strings.ToLower(uuid)] {
		if gno >= iv.start && gno <= iv.end {
			return true
		}
	}
	return false
}

func (g *gtidSet) containsGTID(gtid string) bool {
	uuid, gno, err := parseSingleGTID(gtid)
	if err != nil {
		return false
	}
	return g.contains(uuid, gno)
}

// union merges other into g.
func (g *gtidSet) union(other *gtidSet) {
	if g == nil || other == nil {
		return
	}
	for u, ivs := range other.intervals {
		for _, iv := range ivs {
			g.addInterval(u, iv.start, iv.end)
		}
	}
}

// subtract removes other from g (used for GTIDs remaining after PURGE).
func (g *gtidSet) subtract(other *gtidSet) *gtidSet {
	out := newGTIDSet()
	if g == nil {
		return out
	}
	if other == nil {
		return g.clone()
	}
	for u, ivs := range g.intervals {
		subs := other.intervals[u]
		for _, iv := range ivs {
			cur := []gtidInterval{iv}
			for _, sub := range subs {
				var next []gtidInterval
				for _, c := range cur {
					if sub.end < c.start || sub.start > c.end {
						next = append(next, c)
						continue
					}
					if sub.start > c.start {
						next = append(next, gtidInterval{start: c.start, end: sub.start - 1})
					}
					if sub.end < c.end {
						next = append(next, gtidInterval{start: sub.end + 1, end: c.end})
					}
				}
				cur = next
			}
			for _, c := range cur {
				out.addInterval(u, c.start, c.end)
			}
		}
	}
	return out
}

func (g *gtidSet) String() string {
	if g == nil || len(g.intervals) == 0 {
		return ""
	}
	uuids := make([]string, 0, len(g.intervals))
	for u := range g.intervals {
		if len(g.intervals[u]) > 0 {
			uuids = append(uuids, u)
		}
	}
	sort.Strings(uuids)
	var sb strings.Builder
	for i, u := range uuids {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(u)
		for j, iv := range g.intervals[u] {
			if j == 0 {
				sb.WriteByte(':')
			} else {
				sb.WriteByte(':')
			}
			if iv.start == iv.end {
				sb.WriteString(strconv.FormatUint(iv.start, 10))
			} else {
				sb.WriteString(strconv.FormatUint(iv.start, 10))
				sb.WriteByte('-')
				sb.WriteString(strconv.FormatUint(iv.end, 10))
			}
		}
	}
	return sb.String()
}

// gtidPayloadSIDs encodes a GTID set in MySQL's SID_LIST binary format used
// by COM_BINLOG_DUMP_GTID: n_sids(8 LE) then per SID: uuid(16), n_intervals(8
// LE), then start/end pairs (8 LE each; end is exclusive).
func (g *gtidSet) gtidPayloadSIDs() []byte {
	var out []byte
	if g == nil || g.isEmpty() {
		var zero [8]byte
		return append(out, zero[:]...)
	}
	uuids := make([]string, 0, len(g.intervals))
	for u, ivs := range g.intervals {
		if len(ivs) > 0 {
			uuids = append(uuids, u)
		}
	}
	sort.Strings(uuids)
	var n [8]byte
	putLE64 := func(dst []byte, v uint64) []byte {
		var b [8]byte
		for i := 0; i < 8; i++ {
			b[i] = byte(v >> (8 * i))
		}
		return append(dst, b[:]...)
	}
	out = putLE64(out, uint64(len(uuids)))
	_ = n
	for _, u := range uuids {
		uuidBytes := uuidToBytes(u)
		out = append(out, uuidBytes[:]...)
		ivs := g.intervals[u]
		out = putLE64(out, uint64(len(ivs)))
		for _, iv := range ivs {
			out = putLE64(out, iv.start)
			out = putLE64(out, iv.end+1) // SID list uses exclusive end
		}
	}
	return out
}

// parseGTIDPayloadSIDs decodes MySQL's SID_LIST binary encoding (from
// COM_BINLOG_DUMP_GTID). Interval ends in the wire format are exclusive.
func parseGTIDPayloadSIDs(data []byte) (*gtidSet, error) {
	out := newGTIDSet()
	if len(data) < 8 {
		return out, fmt.Errorf("short GTID payload")
	}
	off := 0
	nSIDs := readLE64(data[off : off+8])
	off += 8
	if nSIDs > 1<<20 {
		return nil, fmt.Errorf("invalid SID count %d", nSIDs)
	}
	for i := uint64(0); i < nSIDs; i++ {
		if off+24 > len(data) {
			return nil, fmt.Errorf("truncated SID entry")
		}
		uuid := bytesToUUID(data[off : off+16])
		off += 16
		nIv := readLE64(data[off : off+8])
		off += 8
		if nIv > 1<<20 {
			return nil, fmt.Errorf("invalid interval count %d", nIv)
		}
		for j := uint64(0); j < nIv; j++ {
			if off+16 > len(data) {
				return nil, fmt.Errorf("truncated GTID interval")
			}
			start := readLE64(data[off : off+8])
			endExcl := readLE64(data[off+8 : off+16])
			off += 16
			if start > 0 && endExcl > start {
				out.addInterval(uuid, start, endExcl-1)
			}
		}
	}
	return out, nil
}

// GTIDSet is the exported alias for wire-package consumers.
type GTIDSet = gtidSet

// ParseGTIDPayloadSIDs decodes MySQL's SID_LIST binary encoding (as used in
// COM_BINLOG_DUMP_GTID).
func ParseGTIDPayloadSIDs(data []byte) (*GTIDSet, error) {
	return parseGTIDPayloadSIDs(data)
}

func readLE64(b []byte) uint64 {
	var v uint64
	for i := 0; i < 8 && i < len(b); i++ {
		v |= uint64(b[i]) << (8 * uint(i))
	}
	return v
}

func bytesToUUID(b []byte) string {
	if len(b) < 16 {
		return ""
	}
	return fmt.Sprintf("%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
		b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
		b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15])
}

func isValidServerUUID(uuid string) bool {
	uuid = strings.TrimSpace(uuid)
	parts := strings.Split(uuid, "-")
	if len(parts) != 5 {
		return false
	}
	if len(parts[0]) != 8 || len(parts[1]) != 4 || len(parts[2]) != 4 || len(parts[3]) != 4 || len(parts[4]) != 12 {
		return false
	}
	for _, p := range parts {
		for i := 0; i < len(p); i++ {
			c := p[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
				return false
			}
		}
	}
	return true
}
