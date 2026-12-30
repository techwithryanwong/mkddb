package mkddb

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Internal geometry value representation: SRID 0 values remain plain WKT
// strings, while non-zero SRIDs are stored as "SRID=<id>;<WKT>" so existing
// WKT/WKB pipeline paths keep working without a separate binary envelope.
func splitGeometrySRIDPrefix(s string) (int64, string, bool) {
	t := strings.TrimSpace(s)
	if len(t) >= 5 && strings.EqualFold(t[:5], "SRID=") {
		rest := t[5:]
		semi := strings.IndexByte(rest, ';')
		if semi < 0 {
			return 0, "", false
		}
		n, err := strconv.ParseInt(strings.TrimSpace(rest[:semi]), 10, 64)
		if err != nil || n < 0 {
			return 0, "", false
		}
		return n, strings.TrimSpace(rest[semi+1:]), true
	}
	return 0, t, true
}

func makeGeometryValue(srid int64, wkt string) string {
	wkt = strings.TrimSpace(wkt)
	if srid == 0 {
		return wkt
	}
	return fmt.Sprintf("SRID=%d;%s", srid, wkt)
}

func geometrySRIDOf(v any) int64 {
	srid, _ := geometrySplitAny(v)
	return srid
}

func geometrySplitAny(v any) (int64, string) {
	switch x := v.(type) {
	case nil:
		return 0, ""
	case string:
		if isASCIIWKTBytes([]byte(x)) {
			if srid, wkt, ok := splitGeometrySRIDPrefix(x); ok {
				return srid, wkt
			}
			return 0, x
		}
		raw := []byte(x)
		if g, ok := decodeWKBGeom(raw); ok {
			return 0, g.WKT()
		}
		if len(raw) > 4 {
			if g, ok := decodeWKBGeom(raw[4:]); ok {
				return int64(binary.LittleEndian.Uint32(raw[:4])), g.WKT()
			}
		}
		return 0, strings.TrimSpace(x)
	case []byte:
		return geometrySplitAny(string(x))
	default:
		return geometrySplitAny(stringSQL(v))
	}
}

func geometryWKT(v any) string {
	_, w := geometrySplitAny(v)
	return w
}

func spatialReferenceName(id int64) string {
	switch id {
	case 4326:
		return "WGS 84"
	case 3857:
		return "WGS 84 / Pseudo-Mercator"
	case 4269:
		return "NAD83"
	case 4258:
		return "ETRS89"
	case 4267:
		return "NAD27"
	}
	return fmt.Sprintf("SRID %d", id)
}

func isGeographicSRID(id int64) bool {
	switch id {
	case 4326, 4269, 4258, 4267, 4277, 4979, 4322, 4283:
		return true
	}
	return false
}

// ---- WKT geometry model / WKB codec ----

type geomObj struct {
	Kind  string // POINT, LINESTRING, POLYGON, MULTIPOINT, MULTILINESTRING, MULTIPOLYGON, GEOMETRYCOLLECTION
	Pts   [][2]float64
	Lines [][][2]float64
	Polys [][][][2]float64
	Geoms []geomObj
	Empty bool
}

func splitTopLevelWKTGroups(s string) []string {
	var out []string
	depth := 0
	start := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				if p := strings.TrimSpace(s[start:i]); p != "" {
					out = append(out, p)
				}
				start = i + 1
			}
		}
	}
	if p := strings.TrimSpace(s[start:]); p != "" {
		out = append(out, p)
	}
	return out
}

func wktStripParens(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "(") && strings.HasSuffix(s, ")") {
		if inner, closeIdx, ok := extractBalancedGroup(s, 0); ok && closeIdx == len(s)-1 {
			return inner
		}
	}
	return s
}

func parseWKTObj(s string) (geomObj, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return geomObj{}, false
	}
	up := strings.ToUpper(s)
	open := strings.IndexByte(s, '(')
	head := up
	rest := ""
	if open >= 0 {
		head = strings.TrimSpace(strings.ToUpper(s[:open]))
		rest = s[open:]
	}
	// Collapse multi-word type names such as GEOMETRY COLLECTION.
	head = strings.Join(strings.Fields(head), " ")
	if strings.Contains(head, "EMPTY") || strings.HasPrefix(up, strings.TrimSpace(head)+" EMPTY") {
		kind := strings.TrimSuffix(head, " EMPTY")
		kind = strings.TrimSuffix(kind, "EMPTY")
		kind = strings.TrimSpace(strings.ReplaceAll(kind, "GEOMETRYCOLLECTION", "GEOMETRYCOLLECTION"))
		return geomObj{Kind: kind, Empty: true}, true
	}
	inner, _, ok := extractBalancedGroup(rest, 0)
	if !ok {
		return geomObj{}, false
	}
	switch head {
	case "POINT":
		pts := parseWKTPoints(inner)
		if len(pts) == 0 {
			return geomObj{Kind: "POINT", Empty: true}, true
		}
		return geomObj{Kind: "POINT", Pts: pts[:1]}, true
	case "LINESTRING":
		return geomObj{Kind: "LINESTRING", Pts: parseWKTPoints(inner)}, true
	case "POLYGON":
		var lines [][][2]float64
		for _, g := range splitTopLevelWKTGroups(inner) {
			pts := parseWKTPoints(wktStripParens(g))
			if len(pts) > 0 {
				lines = append(lines, pts)
			}
		}
		return geomObj{Kind: "POLYGON", Lines: lines}, true
	case "MULTIPOINT":
		var pts [][2]float64
		for _, g := range splitTopLevelWKTGroups(inner) {
			gg := strings.TrimSpace(g)
			if strings.HasPrefix(gg, "(") {
				pts = append(pts, parseWKTPoints(wktStripParens(gg))...)
			} else if len(strings.Fields(gg)) > 0 {
				pts = append(pts, parseWKTPoints(gg)...)
			}
		}
		return geomObj{Kind: "MULTIPOINT", Pts: pts}, true
	case "MULTILINESTRING":
		var lines [][][2]float64
		for _, g := range splitTopLevelWKTGroups(inner) {
			pts := parseWKTPoints(wktStripParens(g))
			if len(pts) > 0 {
				lines = append(lines, pts)
			}
		}
		return geomObj{Kind: "MULTILINESTRING", Lines: lines}, true
	case "MULTIPOLYGON":
		var polys [][][][2]float64
		for _, pg := range splitTopLevelWKTGroups(inner) {
			pinner := strings.TrimSpace(pg)
			if strings.HasPrefix(pinner, "(") && strings.HasSuffix(pinner, ")") {
				pinner = wktStripParens(pinner)
			}
			var rings [][][2]float64
			for _, rg := range splitTopLevelWKTGroups(pinner) {
				pts := parseWKTPoints(wktStripParens(rg))
				if len(pts) > 0 {
					rings = append(rings, pts)
				}
			}
			polys = append(polys, rings)
		}
		return geomObj{Kind: "MULTIPOLYGON", Polys: polys}, true
	case "GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		var gs []geomObj
		for _, g := range splitTopLevelWKTGroups(inner) {
			if sub, ok := parseWKTObj(g); ok {
				gs = append(gs, sub)
			}
		}
		return geomObj{Kind: "GEOMETRYCOLLECTION", Geoms: gs}, true
	}
	return geomObj{}, false
}

func fmtWKTNum(f float64) string {
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func wktPointsString(pts [][2]float64) string {
	parts := make([]string, len(pts))
	for i, p := range pts {
		parts[i] = fmtWKTNum(p[0]) + " " + fmtWKTNum(p[1])
	}
	return strings.Join(parts, ",")
}

func (g geomObj) WKT() string {
	if g.Empty {
		return g.Kind + " EMPTY"
	}
	switch g.Kind {
	case "POINT":
		if len(g.Pts) == 0 {
			return "POINT EMPTY"
		}
		return "POINT(" + fmtWKTNum(g.Pts[0][0]) + " " + fmtWKTNum(g.Pts[0][1]) + ")"
	case "LINESTRING":
		if len(g.Pts) == 0 {
			return "LINESTRING EMPTY"
		}
		return "LINESTRING(" + wktPointsString(g.Pts) + ")"
	case "POLYGON":
		if len(g.Lines) == 0 {
			return "POLYGON EMPTY"
		}
		parts := make([]string, len(g.Lines))
		for i, ring := range g.Lines {
			parts[i] = "(" + wktPointsString(ring) + ")"
		}
		return "POLYGON(" + strings.Join(parts, ",") + ")"
	case "MULTIPOINT":
		if len(g.Pts) == 0 {
			return "MULTIPOINT EMPTY"
		}
		parts := make([]string, len(g.Pts))
		for i, p := range g.Pts {
			parts[i] = "(" + fmtWKTNum(p[0]) + " " + fmtWKTNum(p[1]) + ")"
		}
		return "MULTIPOINT(" + strings.Join(parts, ",") + ")"
	case "MULTILINESTRING":
		if len(g.Lines) == 0 {
			return "MULTILINESTRING EMPTY"
		}
		parts := make([]string, len(g.Lines))
		for i, line := range g.Lines {
			parts[i] = "(" + wktPointsString(line) + ")"
		}
		return "MULTILINESTRING(" + strings.Join(parts, ",") + ")"
	case "MULTIPOLYGON":
		if len(g.Polys) == 0 {
			return "MULTIPOLYGON EMPTY"
		}
		parts := make([]string, len(g.Polys))
		for i, poly := range g.Polys {
			rings := make([]string, len(poly))
			for j, ring := range poly {
				rings[j] = "(" + wktPointsString(ring) + ")"
			}
			parts[i] = "(" + strings.Join(rings, ",") + ")"
		}
		return "MULTIPOLYGON(" + strings.Join(parts, ",") + ")"
	case "GEOMETRYCOLLECTION":
		if len(g.Geoms) == 0 {
			return "GEOMETRYCOLLECTION EMPTY"
		}
		parts := make([]string, len(g.Geoms))
		for i, sub := range g.Geoms {
			parts[i] = sub.WKT()
		}
		return "GEOMETRYCOLLECTION(" + strings.Join(parts, ",") + ")"
	}
	return strings.TrimSpace(g.Kind)
}

func (g geomObj) swapAxes() geomObj {
	swapPts := func(pts [][2]float64) [][2]float64 {
		out := make([][2]float64, len(pts))
		for i, p := range pts {
			out[i] = [2]float64{p[1], p[0]}
		}
		return out
	}
	ng := geomObj{Kind: g.Kind, Empty: g.Empty}
	ng.Pts = swapPts(g.Pts)
	for _, line := range g.Lines {
		ng.Lines = append(ng.Lines, swapPts(line))
	}
	for _, poly := range g.Polys {
		var np [][][2]float64
		for _, ring := range poly {
			np = append(np, swapPts(ring))
		}
		ng.Polys = append(ng.Polys, np)
	}
	for _, sub := range g.Geoms {
		ng.Geoms = append(ng.Geoms, sub.swapAxes())
	}
	return ng
}

func (g geomObj) allCoords() [][2]float64 {
	var out [][2]float64
	out = append(out, g.Pts...)
	for _, line := range g.Lines {
		out = append(out, line...)
	}
	for _, poly := range g.Polys {
		for _, ring := range poly {
			out = append(out, ring...)
		}
	}
	for _, sub := range g.Geoms {
		out = append(out, sub.allCoords()...)
	}
	return out
}

func wkbGeomType(kind string) uint32 {
	switch kind {
	case "POINT":
		return 1
	case "LINESTRING":
		return 2
	case "POLYGON":
		return 3
	case "MULTIPOINT":
		return 4
	case "MULTILINESTRING":
		return 5
	case "MULTIPOLYGON":
		return 6
	case "GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		return 7
	}
	return 0
}

func appendWKBPoints(buf []byte, pts [][2]float64, order binary.ByteOrder) []byte {
	var tmp [8]byte
	for _, p := range pts {
		order.PutUint64(tmp[:], math.Float64bits(p[0]))
		buf = append(buf, tmp[:]...)
		order.PutUint64(tmp[:], math.Float64bits(p[1]))
		buf = append(buf, tmp[:]...)
	}
	return buf
}

func (g geomObj) WKB() []byte {
	var buf []byte
	buf = append(buf, 1) // little endian
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], wkbGeomType(g.Kind))
	buf = append(buf, tmp[:]...)
	writeCount := func(n int) {
		var c [4]byte
		binary.LittleEndian.PutUint32(c[:], uint32(n))
		buf = append(buf, c[:]...)
	}
	switch g.Kind {
	case "POINT":
		if g.Empty || len(g.Pts) == 0 {
			buf = appendWKBPoints(buf, [][2]float64{{math.NaN(), math.NaN()}}, binary.LittleEndian)
		} else {
			buf = appendWKBPoints(buf, g.Pts[:1], binary.LittleEndian)
		}
	case "LINESTRING":
		writeCount(len(g.Pts))
		buf = appendWKBPoints(buf, g.Pts, binary.LittleEndian)
	case "POLYGON":
		writeCount(len(g.Lines))
		for _, ring := range g.Lines {
			writeCount(len(ring))
			buf = appendWKBPoints(buf, ring, binary.LittleEndian)
		}
	case "MULTIPOINT":
		writeCount(len(g.Pts))
		for _, p := range g.Pts {
			buf = append(buf, (geomObj{Kind: "POINT", Pts: [][2]float64{p}}).WKB()...)
		}
	case "MULTILINESTRING":
		writeCount(len(g.Lines))
		for _, line := range g.Lines {
			buf = append(buf, (geomObj{Kind: "LINESTRING", Pts: line}).WKB()...)
		}
	case "MULTIPOLYGON":
		writeCount(len(g.Polys))
		for _, poly := range g.Polys {
			buf = append(buf, (geomObj{Kind: "POLYGON", Lines: poly}).WKB()...)
		}
	case "GEOMETRYCOLLECTION", "GEOMCOLLECTION":
		writeCount(len(g.Geoms))
		for _, sub := range g.Geoms {
			buf = append(buf, sub.WKB()...)
		}
	}
	return buf
}

type wkbReader struct {
	b     []byte
	pos   int
	order binary.ByteOrder
}

func (r *wkbReader) u32() (uint32, bool) {
	if r.pos+4 > len(r.b) {
		return 0, false
	}
	v := r.order.Uint32(r.b[r.pos : r.pos+4])
	r.pos += 4
	return v, true
}

func (r *wkbReader) f64() (float64, bool) {
	if r.pos+8 > len(r.b) {
		return 0, false
	}
	v := math.Float64frombits(r.order.Uint64(r.b[r.pos : r.pos+8]))
	r.pos += 8
	return v, true
}

func (r *wkbReader) readPoints(n int) ([][2]float64, bool) {
	if n < 0 || n > 1<<24 {
		return nil, false
	}
	pts := make([][2]float64, 0, n)
	for i := 0; i < n; i++ {
		x, ok := r.f64()
		if !ok {
			return nil, false
		}
		y, ok := r.f64()
		if !ok {
			return nil, false
		}
		pts = append(pts, [2]float64{x, y})
	}
	return pts, true
}

func decodeWKBGeomAt(b []byte, pos int) (geomObj, int, bool) {
	if pos >= len(b) {
		return geomObj{}, pos, false
	}
	orderByte := b[pos]
	pos++
	var order binary.ByteOrder
	switch orderByte {
	case 1:
		order = binary.LittleEndian
	case 0:
		order = binary.BigEndian
	default:
		return geomObj{}, pos, false
	}
	r := &wkbReader{b: b, pos: pos, order: order}
	rawType, ok := r.u32()
	if !ok {
		return geomObj{}, r.pos, false
	}
	geomType := rawType & 0xFF
	subPos := r.pos
	kind := ""
	switch geomType {
	case 1:
		kind = "POINT"
	case 2:
		kind = "LINESTRING"
	case 3:
		kind = "POLYGON"
	case 4:
		kind = "MULTIPOINT"
	case 5:
		kind = "MULTILINESTRING"
	case 6:
		kind = "MULTIPOLYGON"
	case 7:
		kind = "GEOMETRYCOLLECTION"
	default:
		return geomObj{}, r.pos, false
	}
	g := geomObj{Kind: kind}
	switch kind {
	case "POINT":
		pts, okp := r.readPoints(1)
		if !okp {
			return geomObj{}, r.pos, false
		}
		g.Pts = pts
	case "LINESTRING":
		n, okn := r.u32()
		if !okn {
			return geomObj{}, r.pos, false
		}
		pts, okp := r.readPoints(int(n))
		if !okp {
			return geomObj{}, r.pos, false
		}
		g.Pts = pts
	case "POLYGON":
		rings, okr := r.u32()
		if !okr {
			return geomObj{}, r.pos, false
		}
		for i := uint32(0); i < rings; i++ {
			n, okn := r.u32()
			if !okn {
				return geomObj{}, r.pos, false
			}
			pts, okp := r.readPoints(int(n))
			if !okp {
				return geomObj{}, r.pos, false
			}
			g.Lines = append(g.Lines, pts)
		}
	case "MULTIPOINT":
		n, okn := r.u32()
		if !okn {
			return geomObj{}, r.pos, false
		}
		pos := subPos
		for i := uint32(0); i < n; i++ {
			sub, next, oks := decodeWKBGeomAt(b, pos)
			if !oks {
				return geomObj{}, pos, false
			}
			g.Pts = append(g.Pts, sub.Pts...)
			pos = next
		}
		return g, pos, true
	case "MULTILINESTRING":
		n, okn := r.u32()
		if !okn {
			return geomObj{}, r.pos, false
		}
		pos := r.pos
		for i := uint32(0); i < n; i++ {
			sub, next, oks := decodeWKBGeomAt(b, pos)
			if !oks {
				return geomObj{}, pos, false
			}
			g.Lines = append(g.Lines, sub.Pts)
			pos = next
		}
		return g, pos, true
	case "MULTIPOLYGON":
		n, okn := r.u32()
		if !okn {
			return geomObj{}, r.pos, false
		}
		pos := r.pos
		for i := uint32(0); i < n; i++ {
			sub, next, oks := decodeWKBGeomAt(b, pos)
			if !oks {
				return geomObj{}, pos, false
			}
			g.Polys = append(g.Polys, sub.Lines)
			pos = next
		}
		return g, pos, true
	case "GEOMETRYCOLLECTION":
		n, okn := r.u32()
		if !okn {
			return geomObj{}, r.pos, false
		}
		pos := r.pos
		for i := uint32(0); i < n; i++ {
			sub, next, oks := decodeWKBGeomAt(b, pos)
			if !oks {
				return geomObj{}, pos, false
			}
			g.Geoms = append(g.Geoms, sub)
			pos = next
		}
		return g, pos, true
	}
	return g, r.pos, true
}

func decodeWKBGeom(b []byte) (geomObj, bool) {
	if len(b) < 5 {
		return geomObj{}, false
	}
	g, end, ok := decodeWKBGeomAt(b, 0)
	if !ok || end != len(b) {
		// Trailing bytes are tolerated when they contain a valid geometry followed
		// by nothing meaningful; MySQL rejects them, but accept exact lengths here.
		if !ok {
			return geomObj{}, false
		}
	}
	return g, true
}

func geomSRIDAndObj(v any) (int64, geomObj, bool) {
	srid, wkt := geometrySplitAny(v)
	g, ok := parseWKTObj(wkt)
	if !ok {
		return 0, geomObj{}, false
	}
	return srid, g, true
}

// geometryWithNewSRID returns the geometry value with a replaced SRID. When
// switching between geographic and non-geographic SRS the axes are swapped to
// match MySQL's internal axis convention.
func geometryWithNewSRID(v any, newSRID int64) (string, bool) {
	oldSRID, g, ok := geomSRIDAndObj(v)
	if !ok {
		return "", false
	}
	if isGeographicSRID(oldSRID) != isGeographicSRID(newSRID) {
		g = g.swapAxes()
	}
	return makeGeometryValue(newSRID, g.WKT()), true
}

// ---- GeoJSON ----

func formatGeoJSONFloat(f float64) string {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return "null"
	}
	s := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return s
}

func geoJSONCoord(p [2]float64, swap bool) string {
	x, y := p[0], p[1]
	if swap {
		x, y = y, x
	}
	return "[" + formatGeoJSONFloat(x) + ", " + formatGeoJSONFloat(y) + "]"
}

func geoJSONCoords(pts [][2]float64, swap bool) string {
	parts := make([]string, len(pts))
	for i, p := range pts {
		parts[i] = geoJSONCoord(p, swap)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

func (g geomObj) geoJSON(swap bool) string {
	switch g.Kind {
	case "POINT":
		if len(g.Pts) == 0 {
			return `{"type": "Point", "coordinates": null}`
		}
		return `{"type": "Point", "coordinates": ` + geoJSONCoord(g.Pts[0], swap) + `}`
	case "LINESTRING":
		return `{"type": "LineString", "coordinates": ` + geoJSONCoords(g.Pts, swap) + `}`
	case "POLYGON":
		rings := make([]string, len(g.Lines))
		for i, ring := range g.Lines {
			rings[i] = geoJSONCoords(ring, swap)
		}
		return `{"type": "Polygon", "coordinates": [` + strings.Join(rings, ", ") + `]}`
	case "MULTIPOINT":
		return `{"type": "MultiPoint", "coordinates": ` + geoJSONCoords(g.Pts, swap) + `}`
	case "MULTILINESTRING":
		lines := make([]string, len(g.Lines))
		for i, line := range g.Lines {
			lines[i] = geoJSONCoords(line, swap)
		}
		return `{"type": "MultiLineString", "coordinates": [` + strings.Join(lines, ", ") + `]}`
	case "MULTIPOLYGON":
		polys := make([]string, len(g.Polys))
		for i, poly := range g.Polys {
			rings := make([]string, len(poly))
			for j, ring := range poly {
				rings[j] = geoJSONCoords(ring, swap)
			}
			polys[i] = "[" + strings.Join(rings, ", ") + "]"
		}
		return `{"type": "MultiPolygon", "coordinates": [` + strings.Join(polys, ", ") + `]}`
	case "GEOMETRYCOLLECTION":
		parts := make([]string, len(g.Geoms))
		for i, sub := range g.Geoms {
			parts[i] = sub.geoJSON(swap)
		}
		return `{"type": "GeometryCollection", "geometries": [` + strings.Join(parts, ", ") + `]}`
	}
	return "{}"
}

// ---- Geodesic distance (MySQL ST_Distance uses Andoyer-Lambert) ----

func andoyerDistance(lat1Deg, lon1Deg, lat2Deg, lon2Deg float64) float64 {
	const a = 6378137.0
	const f = 1 / 298.257223563
	lat1 := lat1Deg * math.Pi / 180
	lon1 := lon1Deg * math.Pi / 180
	lat2 := lat2Deg * math.Pi / 180
	lon2 := lon2Deg * math.Pi / 180
	F := (lat1 + lat2) / 2
	G := (lat1 - lat2) / 2
	lam := (lon1 - lon2) / 2
	sG, cG := math.Sin(G), math.Cos(G)
	sF, cF := math.Sin(F), math.Cos(F)
	sl, cl := math.Sin(lam), math.Cos(lam)
	S := sG*sG*cl*cl + cF*cF*sl*sl
	C := cG*cG*cl*cl + sF*sF*sl*sl
	if S == 0 && C == 0 {
		return 0
	}
	w := math.Atan(math.Sqrt(S / C))
	R := math.Sqrt(S*C) / w
	D := 2 * w * a
	H1 := (3*R - 1) / (2 * C)
	H2 := (3*R + 1) / (2 * S)
	return D * (1 + f*H1*sF*sF*cG*cG - f*H2*cF*cF*sG*sG)
}

func geographicDistanceObjs(g1, g2 geomObj) float64 {
	c1, c2 := g1.allCoords(), g2.allCoords()
	if len(c1) == 0 || len(c2) == 0 {
		return 0
	}
	best := math.Inf(1)
	for _, p := range c1 {
		for _, q := range c2 {
			// Geographic SRS axis order is (lat, lon).
			d := andoyerDistance(p[0], p[1], q[0], q[1])
			if d < best {
				best = d
			}
		}
	}
	if math.IsInf(best, 1) {
		return 0
	}
	return best
}

// spatialSRIDMismatchErr builds MySQL's 3033 binary geometry SRID error.
func spatialSRIDMismatchErr(fn string, a, b int64) error {
	return &mysqlDiagnosticError{
		code:    3033,
		state:   "HY000",
		message: fmt.Sprintf("Binary geometry function %s given two geometries of different srids: %d and %d, which should have been identical.", strings.ToLower(fn), a, b),
	}
}

func stAsGeoJSONValue(v any) (string, error) {
	srid, g, ok := geomSRIDAndObj(v)
	if !ok {
		return stAsGeoJSON(geometryWKT(v)), nil
	}
	swap := isGeographicSRID(srid)
	return g.geoJSON(swap), nil
}

func stGeoJSONNew(v any) string {
	out, _ := stAsGeoJSONValue(v)
	return out
}

func wkbFromGeometryValue(v any) ([]byte, bool) {
	_, g, ok := geomSRIDAndObj(v)
	if !ok {
		return nil, false
	}
	return g.WKB(), true
}

func wktFromWKB(wkb []byte, fn string) (string, int64, string, error) {
	if len(wkb) >= 4 {
		if g, end, ok := decodeWKBGeomAt(wkb, 0); ok && end == len(wkb) {
			return g.WKT(), 0, g.Kind, nil
		}
	}
	// MySQL internal binary geometry often prefixes a 4-byte little-endian SRID.
	if len(wkb) > 4 {
		if g, end, ok := decodeWKBGeomAt(wkb, 4); ok && end == len(wkb) {
			return g.WKT(), int64(binary.LittleEndian.Uint32(wkb[:4])), g.Kind, nil
		}
	}
	msg := "Invalid GIS data provided to function " + fn + "."
	return "", 0, "", &mysqlDiagnosticError{code: 3037, state: "22023", message: msg}
}
