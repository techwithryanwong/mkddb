package mkddb

import (
	"encoding/json"
	"math"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type persistedSpatialBox struct {
	Slot uint64  `json:"slot"`
	MinX float64 `json:"min_x"`
	MinY float64 `json:"min_y"`
	MaxX float64 `json:"max_x"`
	MaxY float64 `json:"max_y"`
}

type persistedSpatial struct {
	Version   uint64                `json:"version"`
	SlotCount uint64                `json:"slot_count"`
	Boxes     []persistedSpatialBox `json:"boxes"`
}

func spatialSidecarPath(dir, table, col string) string {
	return filepath.Join(dir, "sp-"+fileBase(strings.ToLower(table))+"-"+fileBase(strings.ToLower(col))+".json")
}

type spatialBox struct {
	slot                   uint64
	minX, minY, maxX, maxY float64
}

type spatialIndexCache struct {
	gen   uint64
	col   *Column
	boxes []spatialBox
}

func spatialIndexForLocked(db *DB, table string, col *Column) (*spatialIndexCache, error) {
	t := db.tableOrNil(table)
	if t == nil || col == nil {
		return nil, nil
	}
	s := t.Schema
	ci := s.ColumnIndex(col.Name)
	if ci < 0 {
		return nil, nil
	}
	gen := db.tableGenValue(table)
	key := strings.ToLower(col.Name)
	db.spIdxMu.Lock()
	defer db.spIdxMu.Unlock()
	if db.spIdx == nil {
		db.spIdx = map[string]map[string]*spatialIndexCache{}
	}
	if m := db.spIdx[table]; m != nil {
		if c := m[key]; c != nil && c.gen == gen {
			return c, nil
		}
	}
	cache := &spatialIndexCache{gen: gen, col: col}
	sidecar := spatialSidecarPath(db.dir, table, col.Name)
	if db.activeTxCount() == 0 {
		if data, rerr := readColdSidecar(sidecar); rerr == nil {
			var ps persistedSpatial
			if json.Unmarshal(data, &ps) == nil && ps.Version == db.versionSnapshot() && ps.SlotCount == t.SlotCount() {
				for _, b := range ps.Boxes {
					cache.boxes = append(cache.boxes, spatialBox{slot: b.Slot, minX: b.MinX, minY: b.MinY, maxX: b.MaxX, maxY: b.MaxY})
				}
				if db.spIdx[table] == nil {
					db.spIdx[table] = map[string]*spatialIndexCache{}
				}
				db.spIdx[table][key] = cache
				return cache, nil
			}
		}
	}
	err := t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		v, err := DecodeColumn(s, ci, raw)
		if err != nil {
			return err
		}
		wkt := ""
		switch x := v.(type) {
		case string:
			wkt = x
		case []byte:
			wkt = string(x)
		}
		if wkt == "" {
			return nil
		}
		minX, minY, maxX, maxY, ok := stBoundsWKT(wkt)
		if !ok {
			return nil
		}
		cache.boxes = append(cache.boxes, spatialBox{slot: slot, minX: minX, minY: minY, maxX: maxX, maxY: maxY})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(cache.boxes, func(i, j int) bool {
		if cache.boxes[i].minX != cache.boxes[j].minX {
			return cache.boxes[i].minX < cache.boxes[j].minX
		}
		return cache.boxes[i].slot < cache.boxes[j].slot
	})
	if db.spIdx[table] == nil {
		db.spIdx[table] = map[string]*spatialIndexCache{}
	}
	db.spIdx[table][key] = cache
	if db.activeTxCount() == 0 {
		ps := persistedSpatial{Version: db.versionSnapshot(), SlotCount: t.SlotCount()}
		for _, b := range cache.boxes {
			ps.Boxes = append(ps.Boxes, persistedSpatialBox{Slot: b.slot, MinX: b.minX, MinY: b.minY, MaxX: b.maxX, MaxY: b.maxY})
		}
		if data, jerr := json.Marshal(ps); jerr == nil {
			_ = writeColdSidecar(sidecar, data)
		}
	}
	return cache, nil
}

// spatialCandidateSlots returns slots whose bounding box intersects the query
// box, in ascending slot order. It is a superset filter; the exact spatial
// predicate is still evaluated on each candidate row.
func (db *DB) spatialCandidateSlots(table string, col *Column, qMinX, qMinY, qMaxX, qMaxY float64) ([]uint64, error) {
	cache, err := spatialIndexForLocked(db, table, col)
	if err != nil || cache == nil {
		return nil, err
	}
	// Boxes are sorted by minX; only those with minX <= qMaxX can intersect.
	limit := sort.Search(len(cache.boxes), func(i int) bool { return cache.boxes[i].minX > qMaxX })
	var slots []uint64
	for i := 0; i < limit; i++ {
		b := cache.boxes[i]
		if b.maxX < qMinX || b.minY > qMaxY || b.maxY < qMinY {
			continue
		}
		slots = append(slots, b.slot)
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
	return slots, nil
}

// ---- WKT geometry parsing and predicate evaluation ----

type wktGeom struct {
	kind   string
	points [][2]float64
	rings  [][][2]float64 // polygon rings (closed loops)
}

func parseWKTPoints(s string) [][2]float64 {
	var nums []float64
	cur := strings.Builder{}
	flush := func() {
		if cur.Len() == 0 {
			return
		}
		if f, err := strconv.ParseFloat(cur.String(), 64); err == nil {
			nums = append(nums, f)
		}
		cur.Reset()
	}
	for _, r := range s {
		if (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '+' || r == 'e' || r == 'E' {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	pts := make([][2]float64, 0, len(nums)/2)
	for i := 0; i+1 < len(nums); i += 2 {
		pts = append(pts, [2]float64{nums[i], nums[i+1]})
	}
	return pts
}

func parseWKT(wkt string) wktGeom {
	if _, stripped, ok := splitGeometrySRIDPrefix(wkt); ok {
		wkt = stripped
	}
	u := strings.ToUpper(strings.TrimSpace(wkt))
	g := wktGeom{}
	open := strings.IndexByte(wkt, '(')
	if open < 0 {
		g.kind = strings.ToUpper(strings.TrimSpace(wkt))
		return g
	}
	g.kind = strings.TrimSpace(u[:open])
	inner := wkt[open:]
	// Split top-level parenthesized groups for polygons/multipolygons.
	var groups []string
	depth := 0
	start := -1
	for i := 0; i < len(inner); i++ {
		switch inner[i] {
		case '(':
			if depth == 1 {
				start = i + 1
			}
			depth++
		case ')':
			if depth == 2 && start >= 0 {
				groups = append(groups, inner[start:i])
				start = -1
			}
			depth--
		}
	}
	switch {
	case strings.HasPrefix(g.kind, "POLYGON"):
		for _, gs := range groups {
			pts := parseWKTPoints(gs)
			if len(pts) > 0 {
				g.rings = append(g.rings, pts)
			}
		}
		if len(g.rings) == 0 {
			pts := parseWKTPoints(inner)
			if len(pts) > 0 {
				g.rings = append(g.rings, pts)
			}
		}
		g.points = g.rings[0]
	case strings.HasPrefix(g.kind, "MULTIPOLYGON"):
		// Each group is a polygon with inner ring groups; gather all rings.
		all := parseWKTPoints(inner)
		if len(all) >= 3 {
			g.rings = append(g.rings, all)
			g.points = all
		}
	case strings.HasPrefix(g.kind, "MULTIPOINT"):
		g.points = parseWKTPoints(inner)
	case strings.HasPrefix(g.kind, "LINESTRING"), strings.HasPrefix(g.kind, "MULTILINESTRING"):
		g.points = parseWKTPoints(inner)
		if len(g.points) > 0 {
			g.rings = append(g.rings, g.points)
		}
	default:
		g.points = parseWKTPoints(inner)
	}
	return g
}

func geomBounds(g wktGeom) (minX, minY, maxX, maxY float64, ok bool) {
	first := true
	for _, ring := range g.rings {
		for _, p := range ring {
			if first {
				minX, maxX, minY, maxY = p[0], p[0], p[1], p[1]
				first = false
				continue
			}
			if p[0] < minX {
				minX = p[0]
			}
			if p[0] > maxX {
				maxX = p[0]
			}
			if p[1] < minY {
				minY = p[1]
			}
			if p[1] > maxY {
				maxY = p[1]
			}
		}
	}
	for _, p := range g.points {
		if first {
			minX, maxX, minY, maxY = p[0], p[0], p[1], p[1]
			first = false
			continue
		}
		if p[0] < minX {
			minX = p[0]
		}
		if p[0] > maxX {
			maxX = p[0]
		}
		if p[1] < minY {
			minY = p[1]
		}
		if p[1] > maxY {
			maxY = p[1]
		}
	}
	return minX, minY, maxX, maxY, !first
}

func stBoundsWKT(wkt string) (minX, minY, maxX, maxY float64, ok bool) {
	g := parseWKT(wkt)
	return geomBounds(g)
}

func pointInRing(p [2]float64, ring [][2]float64) bool {
	inside := false
	n := len(ring)
	if n < 3 {
		return false
	}
	for i, j := 0, n-1; i < n; j, i = i, i+1 {
		xi, yi := ring[i][0], ring[i][1]
		xj, yj := ring[j][0], ring[j][1]
		if (yi > p[1]) != (yj > p[1]) {
			xint := (xj-xi)*(p[1]-yi)/(yj-yi) + xi
			if p[0] < xint {
				inside = !inside
			}
		}
	}
	return inside
}

func pointInGeom(p [2]float64, g wktGeom) bool {
	if len(g.rings) > 0 && (strings.HasPrefix(g.kind, "POLYGON") || strings.HasPrefix(g.kind, "MULTIPOLYGON")) {
		if len(g.rings) == 0 || !pointInRing(p, g.rings[0]) {
			return false
		}
		for _, hole := range g.rings[1:] {
			if pointInRing(p, hole) {
				return false
			}
		}
		return true
	}
	for _, q := range g.points {
		if p[0] == q[0] && p[1] == q[1] {
			return true
		}
	}
	return false
}

func pointSegDist2(p, a, b [2]float64) float64 {
	dx, dy := b[0]-a[0], b[1]-a[1]
	l2 := dx*dx + dy*dy
	if l2 == 0 {
		ex, ey := p[0]-a[0], p[1]-a[1]
		return ex*ex + ey*ey
	}
	t := ((p[0]-a[0])*dx + (p[1]-a[1])*dy) / l2
	if t < 0 {
		t = 0
	} else if t > 1 {
		t = 1
	}
	px := a[0] + t*dx
	py := a[1] + t*dy
	ex, ey := p[0]-px, p[1]-py
	return ex*ex + ey*ey
}

func segIntersect(a, b, c, d [2]float64) bool {
	orient := func(p, q, r [2]float64) float64 {
		return (q[0]-p[0])*(r[1]-p[1]) - (q[1]-p[1])*(r[0]-p[0])
	}
	o1 := orient(a, b, c)
	o2 := orient(a, b, d)
	o3 := orient(c, d, a)
	o4 := orient(c, d, b)
	if (o1 > 0 && o2 < 0 || o1 < 0 && o2 > 0) && (o3 > 0 && o4 < 0 || o3 < 0 && o4 > 0) {
		return true
	}
	return o1 == 0 || o2 == 0 || o3 == 0 || o4 == 0
}

func geomPoints(g wktGeom) [][2]float64 {
	if len(g.points) > 0 {
		return g.points
	}
	var out [][2]float64
	for _, r := range g.rings {
		out = append(out, r...)
	}
	return out
}

// stDistanceWKT computes Euclidean distance between geometries. Points use
// point-to-segment distance; a point inside a polygon has distance 0.
func stDistanceWKT(aWKT, bWKT string) float64 {
	a, b := parseWKT(aWKT), parseWKT(bWKT)
	aPts, bPts := geomPoints(a), geomPoints(b)
	if len(aPts) == 0 || len(bPts) == 0 {
		return 0
	}
	for _, p := range aPts {
		if pointInGeom(p, b) {
			return 0
		}
	}
	for _, p := range bPts {
		if pointInGeom(p, a) {
			return 0
		}
	}
	best := math.Inf(1)
	distToGeom := func(p [2]float64, g wktGeom) float64 {
		if pointInGeom(p, g) {
			return 0
		}
		best := math.Inf(1)
		for _, ring := range g.rings {
			if len(ring) == 1 {
				dx, dy := p[0]-ring[0][0], p[1]-ring[0][1]
				d := math.Sqrt(dx*dx + dy*dy)
				if d < best {
					best = d
				}
			}
			for i := 0; i+1 < len(ring); i++ {
				d := math.Sqrt(pointSegDist2(p, ring[i], ring[i+1]))
				if d < best {
					best = d
				}
			}
			if len(ring) >= 2 {
				d := math.Sqrt(pointSegDist2(p, ring[len(ring)-1], ring[0]))
				if d < best {
					best = d
				}
			}
		}
		for _, q := range g.points {
			dx, dy := p[0]-q[0], p[1]-q[1]
			if d := math.Sqrt(dx*dx + dy*dy); d < best {
				best = d
			}
		}
		return best
	}
	for _, p := range aPts {
		if d := distToGeom(p, b); d < best {
			best = d
		}
	}
	for _, p := range bPts {
		if d := distToGeom(p, a); d < best {
			best = d
		}
	}
	if math.IsInf(best, 1) {
		return 0
	}
	return best
}

func stWithinWKT(aWKT, bWKT string) bool {
	a, b := parseWKT(aWKT), parseWKT(bWKT)
	aPts := geomPoints(a)
	if len(aPts) == 0 {
		return false
	}
	for _, p := range aPts {
		if !pointInGeom(p, b) {
			return false
		}
	}
	return true
}

func stIntersectsWKT(aWKT, bWKT string) bool {
	aminX, aminY, amaxX, amaxY, aok := stBoundsWKT(aWKT)
	bminX, bminY, bmaxX, bmaxY, bok := stBoundsWKT(bWKT)
	if !aok || !bok || amaxX < bminX || bmaxX < aminX || amaxY < bminY || bmaxY < aminY {
		return false
	}
	if stWithinWKT(aWKT, bWKT) || stWithinWKT(bWKT, aWKT) {
		return true
	}
	a, b := parseWKT(aWKT), parseWKT(bWKT)
	for _, ra := range a.rings {
		for _, rb := range b.rings {
			for i := 0; i+1 < len(ra); i++ {
				for j := 0; j+1 < len(rb); j++ {
					if segIntersect(ra[i], ra[i+1], rb[j], rb[j+1]) {
						return true
					}
				}
			}
		}
	}
	return true
}

func stRelateWKT(name, aWKT, bWKT string) int64 {
	var b bool
	switch strings.ToUpper(name) {
	case "ST_WITHIN":
		b = stWithinWKT(aWKT, bWKT)
	case "ST_CONTAINS":
		b = stWithinWKT(bWKT, aWKT)
	case "ST_INTERSECTS":
		b = stIntersectsWKT(aWKT, bWKT)
	case "ST_EQUALS":
		b = stWithinWKT(aWKT, bWKT) && stWithinWKT(bWKT, aWKT) && stDistanceWKT(aWKT, bWKT) == 0
	case "ST_TOUCHES":
		b = stIntersectsWKT(aWKT, bWKT) && !stWithinWKT(aWKT, bWKT) && !stWithinWKT(bWKT, aWKT)
	case "ST_OVERLAPS", "ST_CROSSES":
		b = stIntersectsWKT(aWKT, bWKT) && !stWithinWKT(aWKT, bWKT) && !stWithinWKT(bWKT, aWKT)
	default:
		b = stIntersectsWKT(aWKT, bWKT)
	}
	if b {
		return 1
	}
	return 0
}
