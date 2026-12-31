package index

import (
	"math"
	"sort"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// GeoIndex implements 2dsphere (spherical GeoJSON) and 2d (legacy coordinate
// pairs) indexes with distance queries and geometry predicates.
//
// Design:
//   - GeoJSON parse/validate for Point, LineString, Polygon, MultiPoint,
//     MultiLineString, MultiPolygon and GeometryCollection.
//   - Hierarchical quadtree cells (Morton-interleaved GeoCellID, 28 levels) over
//     the equirectangular lon/lat domain. Indexed geometries are covered at a
//     fixed cell level; queries enumerate the cells overlapping the query bbox
//     and verify candidates exactly. Very large geometries fall back to a
//     scanned "global" bucket so covering is always complete.
//   - Spherical distance uses the haversine formula with WGS84 radius 6378137 m.
//   - Polygon containment is evaluated in a local tangent-plane projection
//     around the query point so antimeridian crossings and either polygon
//     winding order behave consistently.
//   - $geoNear, $geoWithin (box/circle/polygon), $geoIntersects with exact
//     candidate verification.

const earthRadiusMeters = 6378137.0

// GeoCellLevel is the fixed cell level used by the index cell covering.
const IndexGeoCellLevel = 8

const (
	maxCellsPerGeom  = 256
	maxCellsPerQuery = 1024
)

// GeoKind identifies a GeoJSON geometry type.
type GeoKind uint8

const (
	GeoPointKind GeoKind = iota
	GeoLineStringKind
	GeoPolygonKind
	GeoMultiPointKind
	GeoMultiLineStringKind
	GeoMultiPolygonKind
	GeoGeometryCollectionKind
)

// GeoPoint is a longitude/latitude coordinate pair in degrees.
type GeoPoint struct {
	Lon float64
	Lat float64
}

// GeoPolygon is a set of rings: the first is the outer ring, the rest are holes.
type GeoPolygon struct {
	Rings [][]GeoPoint
}

// Geometry is a validated GeoJSON geometry.
type Geometry struct {
	Kind       GeoKind
	Points     []GeoPoint   // Point (len 1) / MultiPoint
	Lines      [][]GeoPoint // LineString (len 1) / MultiLineString
	Polygons   []GeoPolygon // Polygon (len 1) / MultiPolygon
	Collection []Geometry   // GeometryCollection
}

// PointGeometry builds a Point geometry.
func PointGeometry(lon, lat float64) Geometry {
	return Geometry{Kind: GeoPointKind, Points: []GeoPoint{{Lon: lon, Lat: lat}}}
}

// LineStringGeometry builds a LineString geometry.
func LineStringGeometry(pts ...GeoPoint) Geometry {
	return Geometry{Kind: GeoLineStringKind, Lines: [][]GeoPoint{pts}}
}

// PolygonGeometry builds a Polygon geometry from rings.
func PolygonGeometry(rings ...[]GeoPoint) Geometry {
	return Geometry{Kind: GeoPolygonKind, Polygons: []GeoPolygon{{Rings: rings}}}
}

// GeometryCollectionGeometry builds a GeometryCollection.
func GeometryCollectionGeometry(geoms ...Geometry) Geometry {
	return Geometry{Kind: GeoGeometryCollectionKind, Collection: geoms}
}

func validLonLat(lon, lat float64) bool {
	if math.IsNaN(lon) || math.IsInf(lon, 0) || math.IsNaN(lat) || math.IsInf(lat, 0) {
		return false
	}
	return lon >= -180 && lon <= 180 && lat >= -90 && lat <= 90
}

// Validate checks that the geometry is structurally valid.
func (g Geometry) Validate() error {
	return g.validate(0)
}

func (g Geometry) validate(depth int) error {
	if depth > 8 {
		return core.Newf(core.KindValidation, "geometry collection nesting too deep")
	}
	switch g.Kind {
	case GeoPointKind:
		if len(g.Points) != 1 {
			return core.Newf(core.KindValidation, "Point requires exactly one position")
		}
		for _, p := range g.Points {
			if !validLonLat(p.Lon, p.Lat) {
				return core.Newf(core.KindValidation, "invalid Point coordinates (%v,%v)", p.Lon, p.Lat)
			}
		}
	case GeoLineStringKind:
		if len(g.Lines) != 1 || len(g.Lines[0]) < 2 {
			return core.Newf(core.KindValidation, "LineString requires at least two positions")
		}
		for _, ring := range g.Lines {
			if err := validatePositions(ring, 2, false); err != nil {
				return err
			}
		}
	case GeoPolygonKind:
		if len(g.Polygons) != 1 {
			return core.Newf(core.KindValidation, "Polygon requires exactly one polygon")
		}
		if err := validatePolygon(g.Polygons[0]); err != nil {
			return err
		}
	case GeoMultiPointKind:
		if len(g.Points) < 1 {
			return core.Newf(core.KindValidation, "MultiPoint requires at least one position")
		}
		for _, p := range g.Points {
			if !validLonLat(p.Lon, p.Lat) {
				return core.Newf(core.KindValidation, "invalid MultiPoint coordinates (%v,%v)", p.Lon, p.Lat)
			}
		}
	case GeoMultiLineStringKind:
		if len(g.Lines) < 1 {
			return core.Newf(core.KindValidation, "MultiLineString requires at least one line")
		}
		for _, line := range g.Lines {
			if err := validatePositions(line, 2, false); err != nil {
				return err
			}
		}
	case GeoMultiPolygonKind:
		if len(g.Polygons) < 1 {
			return core.Newf(core.KindValidation, "MultiPolygon requires at least one polygon")
		}
		for _, poly := range g.Polygons {
			if err := validatePolygon(poly); err != nil {
				return err
			}
		}
	case GeoGeometryCollectionKind:
		if len(g.Collection) < 1 {
			return core.Newf(core.KindValidation, "GeometryCollection requires at least one geometry")
		}
		for _, child := range g.Collection {
			if err := child.validate(depth + 1); err != nil {
				return err
			}
		}
	default:
		return core.Newf(core.KindValidation, "unknown geometry kind %d", g.Kind)
	}
	return nil
}

func validatePositions(pts []GeoPoint, minLen int, closed bool) error {
	if len(pts) < minLen {
		return core.Newf(core.KindValidation, "geometry requires at least %d positions", minLen)
	}
	for _, p := range pts {
		if !validLonLat(p.Lon, p.Lat) {
			return core.Newf(core.KindValidation, "invalid coordinates (%v,%v)", p.Lon, p.Lat)
		}
	}
	if closed && (pts[0].Lon != pts[len(pts)-1].Lon || pts[0].Lat != pts[len(pts)-1].Lat) {
		return core.Newf(core.KindValidation, "linear ring is not closed")
	}
	return nil
}

func validatePolygon(poly GeoPolygon) error {
	if len(poly.Rings) == 0 {
		return core.Newf(core.KindValidation, "Polygon requires at least one linear ring")
	}
	for _, ring := range poly.Rings {
		if len(ring) < 4 {
			return core.Newf(core.KindValidation, "linear ring requires at least four positions")
		}
		if err := validatePositions(ring, 4, true); err != nil {
			return err
		}
	}
	return nil
}

func numericValueFloat(v core.Value) (float64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return float64(v.Int32), true
	case core.KindInt64:
		return float64(v.Int64), true
	case core.KindDouble:
		return v.Double, true
	case core.KindDecimal128:
		if r, ok := core.NumericRat(v); ok {
			f, _ := r.Float64()
			return f, true
		}
	}
	return 0, false
}

func parsePosition(v core.Value) (GeoPoint, error) {
	if v.Kind != core.KindArray || len(v.Array) < 2 || len(v.Array) > 3 {
		return GeoPoint{}, core.Newf(core.KindValidation, "position must be an array of 2 numbers")
	}
	lon, ok1 := numericValueFloat(v.Array[0])
	lat, ok2 := numericValueFloat(v.Array[1])
	if !ok1 || !ok2 {
		return GeoPoint{}, core.Newf(core.KindValidation, "position coordinates must be numbers")
	}
	if !validLonLat(lon, lat) {
		return GeoPoint{}, core.Newf(core.KindValidation, "coordinates out of range (%v,%v)", lon, lat)
	}
	return GeoPoint{Lon: lon, Lat: lat}, nil
}

func parsePositions(v core.Value, minLen int) ([]GeoPoint, error) {
	if v.Kind != core.KindArray {
		return nil, core.Newf(core.KindValidation, "coordinates must be an array")
	}
	if len(v.Array) < minLen {
		return nil, core.Newf(core.KindValidation, "coordinates require at least %d positions", minLen)
	}
	out := make([]GeoPoint, 0, len(v.Array))
	for _, e := range v.Array {
		p, err := parsePosition(e)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

func docField(doc core.Document, key string) (core.Value, bool) {
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

// ParseGeometryDocument parses a GeoJSON document value into a Geometry.
func ParseGeometryDocument(doc core.Document) (Geometry, error) {
	return ParseGeometryValue(core.Value{Kind: core.KindDocument, Doc: doc})
}

// ParseGeometryJSON parses a GeoJSON string into a Geometry.
func ParseGeometryJSON(raw string) (Geometry, error) {
	doc, err := codec.FromJSON(raw)
	if err != nil {
		return Geometry{}, err
	}
	return ParseGeometryDocument(doc)
}

// ParseGeometryValue parses a GeoJSON document or legacy coordinate value into
// a Geometry.
func ParseGeometryValue(v core.Value) (Geometry, error) {
	if v.Kind != core.KindDocument {
		return Geometry{}, core.Newf(core.KindValidation, "GeoJSON geometry must be a document")
	}
	if inner, ok := docField(v.Doc, "$geometry"); ok {
		return ParseGeometryValue(inner)
	}
	typV, ok := docField(v.Doc, "type")
	if !ok || typV.Kind != core.KindString {
		return Geometry{}, core.Newf(core.KindValidation, "GeoJSON geometry requires string type")
	}
	typ := typV.Str
	if typ == "GeometryCollection" {
		gsV, ok := docField(v.Doc, "geometries")
		if !ok || gsV.Kind != core.KindArray || len(gsV.Array) == 0 {
			return Geometry{}, core.Newf(core.KindValidation, "GeometryCollection requires non-empty geometries array")
		}
		g := Geometry{Kind: GeoGeometryCollectionKind}
		for _, gv := range gsV.Array {
			child, err := ParseGeometryValue(gv)
			if err != nil {
				return Geometry{}, err
			}
			g.Collection = append(g.Collection, child)
		}
		if err := g.Validate(); err != nil {
			return Geometry{}, err
		}
		return g, nil
	}
	coords, ok := docField(v.Doc, "coordinates")
	if !ok {
		return Geometry{}, core.Newf(core.KindValidation, "GeoJSON %s requires coordinates", typ)
	}
	var g Geometry
	switch typ {
	case "Point":
		p, err := parsePosition(coords)
		if err != nil {
			return Geometry{}, err
		}
		g = Geometry{Kind: GeoPointKind, Points: []GeoPoint{p}}
	case "LineString":
		line, err := parsePositions(coords, 2)
		if err != nil {
			return Geometry{}, err
		}
		g = Geometry{Kind: GeoLineStringKind, Lines: [][]GeoPoint{line}}
	case "Polygon":
		rings, err := parseRings(coords)
		if err != nil {
			return Geometry{}, err
		}
		g = Geometry{Kind: GeoPolygonKind, Polygons: []GeoPolygon{{Rings: rings}}}
	case "MultiPoint":
		pts, err := parsePositions(coords, 1)
		if err != nil {
			return Geometry{}, err
		}
		g = Geometry{Kind: GeoMultiPointKind, Points: pts}
	case "MultiLineString":
		if coords.Kind != core.KindArray || len(coords.Array) == 0 {
			return Geometry{}, core.Newf(core.KindValidation, "MultiLineString requires non-empty coordinates")
		}
		g = Geometry{Kind: GeoMultiLineStringKind}
		for _, lv := range coords.Array {
			line, err := parsePositions(lv, 2)
			if err != nil {
				return Geometry{}, err
			}
			g.Lines = append(g.Lines, line)
		}
	case "MultiPolygon":
		if coords.Kind != core.KindArray || len(coords.Array) == 0 {
			return Geometry{}, core.Newf(core.KindValidation, "MultiPolygon requires non-empty coordinates")
		}
		g = Geometry{Kind: GeoMultiPolygonKind}
		for _, pv := range coords.Array {
			rings, err := parseRings(pv)
			if err != nil {
				return Geometry{}, err
			}
			g.Polygons = append(g.Polygons, GeoPolygon{Rings: rings})
		}
	default:
		return Geometry{}, core.Newf(core.KindUnsupported, "unsupported GeoJSON type %q", typ)
	}
	if err := g.Validate(); err != nil {
		return Geometry{}, err
	}
	return g, nil
}

func parseRings(v core.Value) ([][]GeoPoint, error) {
	if v.Kind != core.KindArray || len(v.Array) == 0 {
		return nil, core.Newf(core.KindValidation, "polygon coordinates require at least one ring")
	}
	rings := make([][]GeoPoint, 0, len(v.Array))
	for _, rv := range v.Array {
		ring, err := parsePositions(rv, 4)
		if err != nil {
			return nil, err
		}
		if ring[0].Lon != ring[len(ring)-1].Lon || ring[0].Lat != ring[len(ring)-1].Lat {
			return nil, core.Newf(core.KindValidation, "polygon linear ring is not closed")
		}
		rings = append(rings, ring)
	}
	return rings, nil
}

// ExtractGeometries extracts one or more geometries from a field value: a
// GeoJSON document, a legacy [lon, lat] pair, an array of coordinate pairs, an
// array of GeoJSON documents, or a {"$geometry": ...} wrapper.
func ExtractGeometries(v core.Value) ([]Geometry, error) {
	switch v.Kind {
	case core.KindDocument:
		if inner, ok := docField(v.Doc, "$geometry"); ok {
			return ExtractGeometries(inner)
		}
		g, err := ParseGeometryValue(v)
		if err != nil {
			return nil, err
		}
		return []Geometry{g}, nil
	case core.KindArray:
		if len(v.Array) == 0 {
			return nil, core.Newf(core.KindValidation, "empty geo coordinates")
		}
		if len(v.Array) == 2 || len(v.Array) == 3 {
			if _, ok := numericValueFloat(v.Array[0]); ok {
				p, err := parsePosition(v)
				if err != nil {
					return nil, err
				}
				return []Geometry{PointGeometry(p.Lon, p.Lat)}, nil
			}
		}
		var out []Geometry
		allDocs := true
		for _, e := range v.Array {
			if e.Kind != core.KindDocument {
				allDocs = false
				break
			}
			g, err := ParseGeometryValue(e)
			if err != nil {
				return nil, err
			}
			out = append(out, g)
		}
		if allDocs {
			return out, nil
		}
		pts, err := parsePositions(v, 1)
		if err != nil {
			return nil, err
		}
		if len(pts) == 1 {
			return []Geometry{PointGeometry(pts[0].Lon, pts[0].Lat)}, nil
		}
		return []Geometry{{Kind: GeoMultiPointKind, Points: pts}}, nil
	default:
		return nil, core.Newf(core.KindValidation, "geo value must be a GeoJSON document or coordinate array")
	}
}

func polygonValue(rings [][]GeoPoint) core.Value {
	rv := make([]core.Value, len(rings))
	for i, ring := range rings {
		rv[i] = positionsValue(ring)
	}
	return core.Value{Kind: core.KindArray, Array: rv}
}

func positionsValue(pts []GeoPoint) core.Value {
	out := make([]core.Value, len(pts))
	for i, p := range pts {
		out[i] = core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindDouble, Double: p.Lon},
			{Kind: core.KindDouble, Double: p.Lat},
		}}
	}
	return core.Value{Kind: core.KindArray, Array: out}
}

// GeometryToDocument converts a Geometry back into a GeoJSON core.Document.
func GeometryToDocument(g Geometry) core.Document {
	typField := func(t string) core.Field {
		return core.Field{Key: "type", Value: core.Value{Kind: core.KindString, Str: t}}
	}
	switch g.Kind {
	case GeoPointKind:
		p := g.Points[0]
		return core.Document{typField("Point"), {Key: "coordinates", Value: positionsValue([]GeoPoint{p}).Array[0]}}
	case GeoLineStringKind:
		return core.Document{typField("LineString"), {Key: "coordinates", Value: positionsValue(g.Lines[0])}}
	case GeoPolygonKind:
		return core.Document{typField("Polygon"), {Key: "coordinates", Value: polygonValue(g.Polygons[0].Rings)}}
	case GeoMultiPointKind:
		return core.Document{typField("MultiPoint"), {Key: "coordinates", Value: positionsValue(g.Points)}}
	case GeoMultiLineStringKind:
		arr := make([]core.Value, len(g.Lines))
		for i, l := range g.Lines {
			arr[i] = positionsValue(l)
		}
		return core.Document{typField("MultiLineString"), {Key: "coordinates", Value: core.Value{Kind: core.KindArray, Array: arr}}}
	case GeoMultiPolygonKind:
		arr := make([]core.Value, len(g.Polygons))
		for i, p := range g.Polygons {
			arr[i] = polygonValue(p.Rings)
		}
		return core.Document{typField("MultiPolygon"), {Key: "coordinates", Value: core.Value{Kind: core.KindArray, Array: arr}}}
	case GeoGeometryCollectionKind:
		arr := make([]core.Value, len(g.Collection))
		for i, child := range g.Collection {
			arr[i] = core.Value{Kind: core.KindDocument, Doc: GeometryToDocument(child)}
		}
		return core.Document{typField("GeometryCollection"), {Key: "geometries", Value: core.Value{Kind: core.KindArray, Array: arr}}}
	default:
		return nil
	}
}

// EncodeGeoKey encodes a geometry into an IndexKey for the Index interface.
func EncodeGeoKey(g Geometry) (IndexKey, error) {
	if err := g.Validate(); err != nil {
		return IndexKey{}, err
	}
	return EncodeKey([]core.Value{{Kind: core.KindDocument, Doc: GeometryToDocument(g)}})
}

// ExtractFieldGeometries extracts geometries at a dotted path from a document.
func ExtractFieldGeometries(doc core.Document, path string) ([]Geometry, error) {
	p, err := codec.ParsePath(path)
	if err != nil {
		return nil, err
	}
	v, ok := codec.GetPath(doc, p)
	if !ok {
		return nil, core.Newf(core.KindValidation, "document has no geo field %q", path)
	}
	return ExtractGeometries(v)
}

// --- hierarchical geo cells (quadtree over equirectangular lon/lat) ---

// GeoCellID is a Morton-interleaved hierarchical cell identifier. The high 8
// bits hold the level (0..28); the remaining 56 bits hold the interleaved
// longitude/latitude path.
type GeoCellID uint64

const maxGeoCellLevel = 28

func (c GeoCellID) Level() int { return int(uint64(c) >> 56) }

func geoCellCoords(level int, ix, iy uint64) GeoCellID {
	return GeoCellID(uint64(level)<<56 | mortonBits(ix, iy, level))
}

func mortonBits(x, y uint64, bits int) uint64 {
	var out uint64
	for i := 0; i < bits; i++ {
		out |= ((x >> uint(i)) & 1) << uint(2*i+1)
		out |= ((y >> uint(i)) & 1) << uint(2*i)
	}
	return out
}

func unmortonBits(z uint64, bits int) (uint64, uint64) {
	var x, y uint64
	for i := 0; i < bits; i++ {
		x |= ((z >> uint(2*i+1)) & 1) << uint(i)
		y |= ((z >> uint(2*i)) & 1) << uint(i)
	}
	return x, y
}

// GeoCellAt returns the cell at level containing (lon, lat). Level 0 is the
// whole world; each level splits every cell into four children.
func GeoCellAt(level int, lon, lat float64) GeoCellID {
	if level < 0 {
		level = 0
	}
	if level > maxGeoCellLevel {
		level = maxGeoCellLevel
	}
	n := uint64(1) << uint(level)
	ix := uint64(clampFloat((lon+180)/360*float64(n), 0, float64(n-1)))
	iy := uint64(clampFloat((lat+90)/180*float64(n), 0, float64(n-1)))
	return geoCellCoords(level, ix, iy)
}

func clampFloat(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func (c GeoCellID) gridIndex() (level int, ix, iy uint64) {
	level = c.Level()
	bits := uint64(c) & ((uint64(1) << 56) - 1)
	ix, iy = unmortonBits(bits, level)
	return
}

// Bounds returns the lon/lat bounding box of the cell.
func (c GeoCellID) Bounds() (minLon, minLat, maxLon, maxLat float64) {
	level, ix, iy := c.gridIndex()
	n := float64(uint64(1) << uint(level))
	lonW := 360 / n
	latH := 180 / n
	minLon = -180 + float64(ix)*lonW
	maxLon = minLon + lonW
	minLat = -90 + float64(iy)*latH
	maxLat = minLat + latH
	return
}

// Parent returns the parent cell (or itself at level 0).
func (c GeoCellID) Parent() GeoCellID {
	level, ix, iy := c.gridIndex()
	if level == 0 {
		return c
	}
	return geoCellCoords(level-1, ix>>1, iy>>1)
}

// Children returns the four child cells (empty at max level).
func (c GeoCellID) Children() []GeoCellID {
	level, ix, iy := c.gridIndex()
	if level >= maxGeoCellLevel {
		return nil
	}
	out := make([]GeoCellID, 4)
	for i := 0; i < 4; i++ {
		out[i] = geoCellCoords(level+1, ix*2+uint64(i&1), iy*2+uint64(i>>1))
	}
	return out
}

// GeoCellCoverBox enumerates the cells at level intersecting the bounding box.
// A box with minLon > maxLon is interpreted as crossing the antimeridian.
func GeoCellCoverBox(level int, minLon, minLat, maxLon, maxLat float64) []GeoCellID {
	if level < 0 {
		level = 0
	}
	if level > maxGeoCellLevel {
		level = maxGeoCellLevel
	}
	minLat = clampFloat(minLat, -90, 90)
	maxLat = clampFloat(maxLat, -90, 90)
	if minLat > maxLat {
		return nil
	}
	boxes := [][2]float64{}
	if minLon <= maxLon {
		boxes = append(boxes, [2]float64{clampFloat(minLon, -180, 180), clampFloat(maxLon, -180, 180)})
	} else {
		boxes = append(boxes, [2]float64{clampFloat(minLon, -180, 180), 180}, [2]float64{-180, clampFloat(maxLon, -180, 180)})
	}
	n := uint64(1) << uint(level)
	nf := float64(n)
	lonStep := 360 / nf
	latStep := 180 / nf
	iy0 := uint64(clampFloat(math.Floor((minLat+90)/latStep), 0, float64(n-1)))
	iy1 := uint64(clampFloat(math.Floor((maxLat+90)/latStep), 0, float64(n-1)))
	seen := map[GeoCellID]struct{}{}
	var out []GeoCellID
	for _, b := range boxes {
		if b[0] > b[1] {
			continue
		}
		ix0 := uint64(clampFloat(math.Floor((b[0]+180)/lonStep), 0, float64(n-1)))
		ix1 := uint64(clampFloat(math.Floor((b[1]+180)/lonStep), 0, float64(n-1)))
		if b[1] >= 180 {
			ix1 = n - 1
		}
		for ix := ix0; ix <= ix1; ix++ {
			for iy := iy0; iy <= iy1; iy++ {
				cell := geoCellCoords(level, ix, iy)
				if _, dup := seen[cell]; dup {
					continue
				}
				seen[cell] = struct{}{}
				out = append(out, cell)
			}
		}
	}
	return out
}

// --- spherical geometry helpers ---

// HaversineMeters returns the great-circle distance in meters between two
// lon/lat points using the WGS84 equatorial radius 6378137 m.
func HaversineMeters(a, b GeoPoint) float64 {
	lat1 := a.Lat * math.Pi / 180
	lat2 := b.Lat * math.Pi / 180
	dLat := (b.Lat - a.Lat) * math.Pi / 180
	dLon := angleDeltaLon(b.Lon, a.Lon) * math.Pi / 180
	sinLat := math.Sin(dLat / 2)
	sinLon := math.Sin(dLon / 2)
	h := sinLat*sinLat + math.Cos(lat1)*math.Cos(lat2)*sinLon*sinLon
	if h > 1 {
		h = 1
	}
	return 2 * earthRadiusMeters * math.Asin(math.Sqrt(h))
}

func angleDeltaLon(a, b float64) float64 {
	d := a - b
	for d > 180 {
		d -= 360
	}
	for d < -180 {
		d += 360
	}
	return d
}

type planarPt struct{ x, y float64 }

// projectAround projects p into a local planar frame centered on ref (x is
// longitude scaled by cos(ref.Lat), y is latitude; both in degrees).
func projectAround(ref, p GeoPoint) planarPt {
	cosLat := math.Cos(ref.Lat * math.Pi / 180)
	return planarPt{x: angleDeltaLon(p.Lon, ref.Lon) * cosLat, y: p.Lat - ref.Lat}
}

// localMeters converts a coordinate to a local east/north meter offset around
// ref (equirectangular approximation accurate over short distances).
func localMeters(ref, p GeoPoint) planarPt {
	latRad := ref.Lat * math.Pi / 180
	dx := angleDeltaLon(p.Lon, ref.Lon) * math.Pi / 180 * math.Cos(latRad) * earthRadiusMeters
	dy := (p.Lat - ref.Lat) * math.Pi / 180 * earthRadiusMeters
	return planarPt{x: dx, y: dy}
}

type GeoBBox struct {
	MinLon, MinLat, MaxLon, MaxLat float64
}

// GeometryBBoxes returns the bounding box(es) of a geometry. Antimeridian
// crossing geometries return two boxes split at ±180.
func GeometryBBoxes(g Geometry) []GeoBBox {
	var pts []GeoPoint
	collectGeometryPoints(g, &pts)
	if len(pts) == 0 {
		return nil
	}
	minLat, maxLat := pts[0].Lat, pts[0].Lat
	minLon, maxLon := pts[0].Lon, pts[0].Lon
	for _, p := range pts[1:] {
		if p.Lat < minLat {
			minLat = p.Lat
		}
		if p.Lat > maxLat {
			maxLat = p.Lat
		}
		if p.Lon < minLon {
			minLon = p.Lon
		}
		if p.Lon > maxLon {
			maxLon = p.Lon
		}
	}
	if maxLon-minLon <= 180 {
		return []GeoBBox{{MinLon: minLon, MinLat: minLat, MaxLon: maxLon, MaxLat: maxLat}}
	}
	// Crossing the antimeridian: find the shortest interval in shifted coords.
	minS, maxS := math.Inf(1), math.Inf(-1)
	for _, p := range pts {
		lon := p.Lon
		if lon < 0 {
			lon += 360
		}
		if lon < minS {
			minS = lon
		}
		if lon > maxS {
			maxS = lon
		}
	}
	if maxS-minS > 180 {
		return []GeoBBox{{MinLon: -180, MinLat: minLat, MaxLon: 180, MaxLat: maxLat}}
	}
	var boxes []GeoBBox
	if minS < 180 {
		boxes = append(boxes, GeoBBox{MinLon: minS, MinLat: minLat, MaxLon: 180, MaxLat: maxLat})
	}
	if maxS > 180 {
		boxes = append(boxes, GeoBBox{MinLon: -180, MinLat: minLat, MaxLon: maxS - 360, MaxLat: maxLat})
	}
	return boxes
}

func collectGeometryPoints(g Geometry, out *[]GeoPoint) {
	switch g.Kind {
	case GeoPointKind, GeoMultiPointKind:
		*out = append(*out, g.Points...)
	case GeoLineStringKind, GeoMultiLineStringKind:
		for _, line := range g.Lines {
			*out = append(*out, line...)
		}
	case GeoPolygonKind, GeoMultiPolygonKind:
		for _, poly := range g.Polygons {
			for _, ring := range poly.Rings {
				*out = append(*out, ring...)
			}
		}
	case GeoGeometryCollectionKind:
		for _, child := range g.Collection {
			collectGeometryPoints(child, out)
		}
	}
}

// forEachGeometryPoints invokes fn for every vertex of the geometry.
func forEachGeometryPoints(g Geometry, fn func(GeoPoint) bool) bool {
	switch g.Kind {
	case GeoPointKind, GeoMultiPointKind:
		for _, p := range g.Points {
			if !fn(p) {
				return false
			}
		}
	case GeoLineStringKind, GeoMultiLineStringKind:
		for _, line := range g.Lines {
			for _, p := range line {
				if !fn(p) {
					return false
				}
			}
		}
	case GeoPolygonKind, GeoMultiPolygonKind:
		for _, poly := range g.Polygons {
			for _, ring := range poly.Rings {
				for _, p := range ring {
					if !fn(p) {
						return false
					}
				}
			}
		}
	case GeoGeometryCollectionKind:
		for _, child := range g.Collection {
			if !forEachGeometryPoints(child, fn) {
				return false
			}
		}
	}
	return true
}

func pointInRingPlanar(ring []planarPt, p planarPt) bool {
	n := len(ring)
	if n < 3 {
		return false
	}
	// Boundary check.
	for i := 0; i < n; i++ {
		a := ring[i]
		b := ring[(i+1)%n]
		if pointOnSegmentPlanar(p, a, b, 1e-10) {
			return true
		}
	}
	inside := false
	for i, j := 0, n-1; i < n; j, i = i, i+1 {
		ai, aj := ring[i], ring[j]
		if (ai.y > p.y) != (aj.y > p.y) {
			xint := ai.x + (p.y-ai.y)*(aj.x-ai.x)/(aj.y-ai.y)
			if p.x < xint {
				inside = !inside
			}
		}
	}
	return inside
}

func planarPolygonContains(rings [][]planarPt, p planarPt) bool {
	if len(rings) == 0 || len(rings[0]) == 0 {
		return false
	}
	if !pointInRingPlanar(rings[0], p) {
		return false
	}
	for _, hole := range rings[1:] {
		if pointInRingPlanar(hole, p) {
			return false
		}
	}
	return true
}

func projectRings(ref GeoPoint, rings [][]GeoPoint) [][]planarPt {
	out := make([][]planarPt, len(rings))
	for i, ring := range rings {
		pr := make([]planarPt, len(ring))
		for j, p := range ring {
			pr[j] = projectAround(ref, p)
		}
		out[i] = pr
	}
	return out
}

func polygonContainsPoint(poly GeoPolygon, p GeoPoint) bool {
	return planarPolygonContains(projectRings(p, poly.Rings), planarPt{})
}

// geometryContainsPoint reports whether p lies inside/on the geometry.
func geometryContainsPoint(g Geometry, p GeoPoint) bool {
	switch g.Kind {
	case GeoPointKind, GeoMultiPointKind:
		for _, gp := range g.Points {
			if HaversineMeters(p, gp) < 1e-3 {
				return true
			}
		}
	case GeoLineStringKind, GeoMultiLineStringKind:
		for _, line := range g.Lines {
			if pointOnPolyline(p, line) {
				return true
			}
		}
	case GeoPolygonKind, GeoMultiPolygonKind:
		for _, poly := range g.Polygons {
			if polygonContainsPoint(poly, p) {
				return true
			}
		}
	case GeoGeometryCollectionKind:
		for _, child := range g.Collection {
			if geometryContainsPoint(child, p) {
				return true
			}
		}
	}
	return false
}

func pointOnPolyline(p GeoPoint, line []GeoPoint) bool {
	for i := 0; i+1 < len(line); i++ {
		a := projectAround(p, line[i])
		b := projectAround(p, line[i+1])
		if pointOnSegmentPlanar(planarPt{}, a, b, 1e-10) {
			return true
		}
	}
	return false
}

func cross2(a, b planarPt) float64 { return a.x*b.y - a.y*b.x }

func sub2(a, b planarPt) planarPt { return planarPt{a.x - b.x, a.y - b.y} }

func pointOnSegmentPlanar(p, a, b planarPt, eps float64) bool {
	ab := sub2(b, a)
	ap := sub2(p, a)
	if math.Abs(cross2(ab, ap)) > eps*(1+math.Abs(ab.x)+math.Abs(ab.y)) {
		return false
	}
	dot := ap.x*ab.x + ap.y*ab.y
	lenSq := ab.x*ab.x + ab.y*ab.y
	if lenSq == 0 {
		return ap.x*ap.x+ap.y*ap.y <= eps*eps
	}
	if dot < -eps || dot > lenSq+eps {
		return false
	}
	return true
}

func segmentsIntersectPlanar(a, b, c, d planarPt, eps float64) bool {
	o1 := cross2(sub2(b, a), sub2(c, a))
	o2 := cross2(sub2(b, a), sub2(d, a))
	o3 := cross2(sub2(d, c), sub2(a, c))
	o4 := cross2(sub2(d, c), sub2(b, c))
	sign := func(v float64) int {
		if v > eps {
			return 1
		}
		if v < -eps {
			return -1
		}
		return 0
	}
	s1, s2, s3, s4 := sign(o1), sign(o2), sign(o3), sign(o4)
	if s1 != 0 && s2 != 0 && s1 != s2 && s3 != 0 && s4 != 0 && s3 != s4 {
		return true
	}
	return pointOnSegmentPlanar(a, c, d, eps) || pointOnSegmentPlanar(b, c, d, eps) ||
		pointOnSegmentPlanar(c, a, b, eps) || pointOnSegmentPlanar(d, a, b, eps)
}

type planarGeom struct {
	points   []planarPt
	segments [][2]planarPt
	polys    [][][]planarPt
}

func toPlanarGeom(g Geometry, ref GeoPoint) planarGeom {
	var out planarGeom
	var addLine func(line []GeoPoint)
	addLine = func(line []GeoPoint) {
		pts := make([]planarPt, len(line))
		for i, p := range line {
			pts[i] = projectAround(ref, p)
		}
		out.points = append(out.points, pts...)
		for i := 0; i+1 < len(pts); i++ {
			out.segments = append(out.segments, [2]planarPt{pts[i], pts[i+1]})
		}
		if len(pts) >= 2 {
			out.segments = append(out.segments, [2]planarPt{pts[len(pts)-1], pts[0]})
		}
	}
	var build func(Geometry)
	build = func(cur Geometry) {
		switch cur.Kind {
		case GeoPointKind, GeoMultiPointKind:
			for _, p := range cur.Points {
				out.points = append(out.points, projectAround(ref, p))
			}
		case GeoLineStringKind, GeoMultiLineStringKind:
			for _, line := range cur.Lines {
				addLine(line)
			}
		case GeoPolygonKind, GeoMultiPolygonKind:
			for _, poly := range cur.Polygons {
				pr := projectRings(ref, poly.Rings)
				out.polys = append(out.polys, pr)
				for _, ring := range pr {
					out.points = append(out.points, ring...)
					for i := 0; i+1 < len(ring); i++ {
						out.segments = append(out.segments, [2]planarPt{ring[i], ring[i+1]})
					}
				}
			}
		case GeoGeometryCollectionKind:
			for _, child := range cur.Collection {
				build(child)
			}
		}
	}
	build(g)
	return out
}

func planarGeomContainsPoint(g planarGeom, p planarPt) bool {
	for _, poly := range g.polys {
		if planarPolygonContains(poly, p) {
			return true
		}
	}
	for _, seg := range g.segments {
		if pointOnSegmentPlanar(p, seg[0], seg[1], 1e-9) {
			return true
		}
	}
	for _, q := range g.points {
		if math.Abs(q.x-p.x) < 1e-10 && math.Abs(q.y-p.y) < 1e-10 {
			return true
		}
	}
	return false
}

func geometriesIntersectPlanar(a Geometry, b Geometry, ref GeoPoint) bool {
	pa := toPlanarGeom(a, ref)
	pb := toPlanarGeom(b, ref)
	for _, p := range pa.points {
		if planarGeomContainsPoint(pb, p) {
			return true
		}
	}
	for _, p := range pb.points {
		if planarGeomContainsPoint(pa, p) {
			return true
		}
	}
	for _, sa := range pa.segments {
		for _, sb := range pb.segments {
			if segmentsIntersectPlanar(sa[0], sa[1], sb[0], sb[1], 1e-9) {
				return true
			}
		}
	}
	// Polygon overlap without edge crossing (one fully inside the other) is
	// already covered by vertex containment checks above.
	return false
}

// GeometriesIntersect reports whether two geometries share any point (planar
// local projection around the first vertex, antimeridian-safe).
func GeometriesIntersect(a, b Geometry) bool {
	var pts []GeoPoint
	collectGeometryPoints(a, &pts)
	if len(pts) == 0 {
		collectGeometryPoints(b, &pts)
	}
	if len(pts) == 0 {
		return false
	}
	return geometriesIntersectPlanar(a, b, pts[0])
}

func geometryWithinBox(g Geometry, minLon, minLat, maxLon, maxLat float64) bool {
	ok := true
	forEachGeometryPoints(g, func(p GeoPoint) bool {
		if p.Lat < minLat-1e-12 || p.Lat > maxLat+1e-12 {
			ok = false
			return false
		}
		if minLon <= maxLon {
			if p.Lon < minLon-1e-12 || p.Lon > maxLon+1e-12 {
				ok = false
				return false
			}
		} else {
			// antimeridian-crossing box
			if p.Lon < minLon-1e-12 && p.Lon > maxLon+1e-12 {
				ok = false
				return false
			}
		}
		return true
	})
	return ok
}

func geometryWithinCircle(g Geometry, center GeoPoint, radiusMeters float64) bool {
	ok := true
	forEachGeometryPoints(g, func(p GeoPoint) bool {
		if HaversineMeters(center, p) > radiusMeters+1e-6 {
			ok = false
			return false
		}
		return true
	})
	return ok
}

func geometryWithinPolygon(g Geometry, region Geometry) bool {
	if region.Kind != GeoPolygonKind && region.Kind != GeoMultiPolygonKind {
		return false
	}
	var pts []GeoPoint
	collectGeometryPoints(region, &pts)
	if len(pts) == 0 {
		return false
	}
	ref := pts[0]
	var regionPolys [][][]planarPt
	for _, poly := range region.Polygons {
		regionPolys = append(regionPolys, projectRings(ref, poly.Rings))
	}
	inside := func(p GeoPoint) bool {
		pp := projectAround(ref, p)
		for _, rings := range regionPolys {
			if planarPolygonContains(rings, pp) {
				return true
			}
		}
		return false
	}
	ok := true
	forEachGeometryPoints(g, func(p GeoPoint) bool {
		if !inside(p) {
			ok = false
			return false
		}
		return true
	})
	if !ok {
		return false
	}
	// Also verify edge midpoints stay inside to catch chords leaving concave
	// polygons.
	var checkSegments func(line []GeoPoint) bool
	checkSegments = func(line []GeoPoint) bool {
		for i := 0; i+1 < len(line); i++ {
			mid := GeoPoint{Lon: line[i].Lon + angleDeltaLon(line[i+1].Lon, line[i].Lon)/2, Lat: (line[i].Lat + line[i+1].Lat) / 2}
			if !inside(mid) {
				return false
			}
		}
		return true
	}
	var test func(g Geometry) bool
	test = func(g Geometry) bool {
		switch g.Kind {
		case GeoLineStringKind, GeoMultiLineStringKind:
			for _, l := range g.Lines {
				if !checkSegments(l) {
					return false
				}
			}
		case GeoPolygonKind, GeoMultiPolygonKind:
			for _, poly := range g.Polygons {
				for _, ring := range poly.Rings {
					if !checkSegments(ring) {
						return false
					}
				}
			}
		case GeoGeometryCollectionKind:
			for _, child := range g.Collection {
				if !test(child) {
					return false
				}
			}
		}
		return true
	}
	return test(g)
}

func geometryHasPolygons(g Geometry) ([]GeoPolygon, bool) {
	var out []GeoPolygon
	switch g.Kind {
	case GeoPolygonKind, GeoMultiPolygonKind:
		return g.Polygons, true
	}
	return out, false
}

func pointDistanceToSegmentMeters(center, a, b GeoPoint) float64 {
	pa := localMeters(center, a)
	pb := localMeters(center, b)
	ab := sub2(pb, pa) // p is origin, segment a->b
	lenSq := ab.x*ab.x + ab.y*ab.y
	if lenSq == 0 {
		return math.Hypot(pa.x, pa.y)
	}
	// Closest point to origin on segment a + t*ab.
	t := -(pa.x*ab.x + pa.y*ab.y) / lenSq
	if t < 0 {
		t = 0
	} else if t > 1 {
		t = 1
	}
	cx := pa.x + t*ab.x
	cy := pa.y + t*ab.y
	return math.Hypot(cx, cy)
}

// DistanceMetersToGeometry returns the shortest spherical distance in meters
// from p to the geometry (0 when p lies inside/on it).
func DistanceMetersToGeometry(p GeoPoint, g Geometry) float64 {
	if geometryContainsPoint(g, p) {
		return 0
	}
	best := math.Inf(1)
	minf := func(v float64) {
		if v < best {
			best = v
		}
	}
	var walk func(Geometry)
	walk = func(cur Geometry) {
		switch cur.Kind {
		case GeoPointKind, GeoMultiPointKind:
			for _, q := range cur.Points {
				minf(HaversineMeters(p, q))
			}
		case GeoLineStringKind, GeoMultiLineStringKind:
			for _, line := range cur.Lines {
				for i := 0; i+1 < len(line); i++ {
					minf(pointDistanceToSegmentMeters(p, line[i], line[i+1]))
				}
			}
		case GeoPolygonKind, GeoMultiPolygonKind:
			for _, poly := range cur.Polygons {
				for _, ring := range poly.Rings {
					for i := 0; i+1 < len(ring); i++ {
						minf(pointDistanceToSegmentMeters(p, ring[i], ring[i+1]))
					}
				}
			}
		case GeoGeometryCollectionKind:
			for _, child := range cur.Collection {
				walk(child)
			}
		}
	}
	walk(g)
	return best
}

func pointInBBox(p GeoPoint, b GeoBBox) bool {
	if p.Lat < b.MinLat || p.Lat > b.MaxLat {
		return false
	}
	if b.MinLon <= b.MaxLon {
		return p.Lon >= b.MinLon && p.Lon <= b.MaxLon
	}
	return p.Lon >= b.MinLon || p.Lon <= b.MaxLon
}

func circleBBoxes(center GeoPoint, radiusMeters float64) []GeoBBox {
	if radiusMeters <= 0 {
		return []GeoBBox{{MinLon: -180, MinLat: -90, MaxLon: 180, MaxLat: 90}}
	}
	ang := radiusMeters / earthRadiusMeters * 180 / math.Pi
	if ang >= 180 {
		return []GeoBBox{{MinLon: -180, MinLat: -90, MaxLon: 180, MaxLat: 90}}
	}
	minLat := clampFloat(center.Lat-ang, -90, 90)
	maxLat := clampFloat(center.Lat+ang, -90, 90)
	if maxLat >= 89.999 || minLat <= -89.999 {
		return []GeoBBox{{MinLon: -180, MinLat: minLat, MaxLon: 180, MaxLat: maxLat}}
	}
	cosLat := math.Cos(center.Lat * math.Pi / 180)
	dLon := ang / cosLat
	if dLon >= 180 {
		return []GeoBBox{{MinLon: -180, MinLat: minLat, MaxLon: 180, MaxLat: maxLat}}
	}
	minLon := center.Lon - dLon
	maxLon := center.Lon + dLon
	switch {
	case minLon < -180:
		return []GeoBBox{
			{MinLon: minLon + 360, MinLat: minLat, MaxLon: 180, MaxLat: maxLat},
			{MinLon: -180, MinLat: minLat, MaxLon: maxLon, MaxLat: maxLat},
		}
	case maxLon > 180:
		return []GeoBBox{
			{MinLon: minLon, MinLat: minLat, MaxLon: 180, MaxLat: maxLat},
			{MinLon: -180, MinLat: minLat, MaxLon: maxLon - 360, MaxLat: maxLat},
		}
	default:
		return []GeoBBox{{MinLon: minLon, MinLat: minLat, MaxLon: maxLon, MaxLat: maxLat}}
	}
}

// --- GeoIndex ---

// GeoQueryKind selects the geo query shape.
type GeoQueryKind uint8

const (
	GeoNear GeoQueryKind = iota
	GeoWithinBox
	GeoIntersects
	GeoWithinCircle
	GeoWithinPolygon
)

// GeoQuery is a typed geo query.
type GeoQuery struct {
	Kind      GeoQueryKind
	Lon, Lat  float64 // center for near/circle
	MaxMeters float64
	MinMeters float64
	MinLon    float64
	MinLat    float64
	MaxLon    float64
	MaxLat    float64
	Geometry  string // GeoJSON for intersects/within polygon
	Limit     int    // optional max results for near
}

// GeoHit is one geo query result, with distance for $geoNear.
type GeoHit struct {
	Doc            DocRef
	DistanceMeters float64
}

type geoDocEntry struct {
	doc    DocRef
	geoms  []Geometry
	cells  []GeoCellID
	global bool
}

// GeoIndex stores documents' geometries by hierarchical cell.
type GeoIndex struct {
	mu     sync.RWMutex
	spec   IndexSpec
	kind   string // "2d" or "2dsphere"
	docs   map[uint64]*geoDocEntry
	cells  map[GeoCellID]map[uint64]struct{}
	global map[uint64]struct{}
}

// NewGeoIndex creates a geo index. spec.Geo.Kind or spec.Kind selects 2d vs
// 2dsphere (default 2dsphere).
func NewGeoIndex(spec IndexSpec) *GeoIndex {
	kind := "2dsphere"
	if spec.Geo != nil && spec.Geo.Kind != "" {
		kind = spec.Geo.Kind
	} else if spec.Kind == KindGeo2d {
		kind = "2d"
	} else if spec.Kind == KindGeo2dsphere {
		kind = "2dsphere"
	}
	if kind != "2d" && kind != "2dsphere" {
		kind = "2dsphere"
	}
	return &GeoIndex{
		spec:   spec,
		kind:   kind,
		docs:   make(map[uint64]*geoDocEntry),
		cells:  make(map[GeoCellID]map[uint64]struct{}),
		global: make(map[uint64]struct{}),
	}
}

// Spec returns the index spec.
func (g *GeoIndex) Spec() *IndexSpec { return &g.spec }

// Kind returns "2d" or "2dsphere".
func (g *GeoIndex) Kind() string { return g.kind }

// Add inserts a document with one or more geometries.
func (g *GeoIndex) Add(doc DocRef, geoms ...Geometry) error {
	if len(geoms) == 0 {
		return core.Newf(core.KindValidation, "geo index requires at least one geometry")
	}
	if doc.DocID == 0 {
		return core.Newf(core.KindValidation, "geo index requires non-zero DocID")
	}
	for _, geom := range geoms {
		if err := geom.Validate(); err != nil {
			return err
		}
	}
	cells, global := computeGeoEntryCells(geoms)
	g.mu.Lock()
	defer g.mu.Unlock()
	if old, ok := g.docs[doc.DocID]; ok {
		g.removeEntryLocked(old)
	}
	entry := &geoDocEntry{doc: doc, geoms: geoms, cells: cells, global: global}
	g.docs[doc.DocID] = entry
	if global {
		g.global[doc.DocID] = struct{}{}
	}
	for _, c := range cells {
		m := g.cells[c]
		if m == nil {
			m = make(map[uint64]struct{})
			g.cells[c] = m
		}
		m[doc.DocID] = struct{}{}
	}
	return nil
}

func computeGeoEntryCells(geoms []Geometry) ([]GeoCellID, bool) {
	seen := map[GeoCellID]struct{}{}
	var out []GeoCellID
	for _, geom := range geoms {
		boxes := GeometryBBoxes(geom)
		if len(boxes) == 0 {
			continue
		}
		for _, b := range boxes {
			cs := GeoCellCoverBox(IndexGeoCellLevel, b.MinLon, b.MinLat, b.MaxLon, b.MaxLat)
			if len(out)+len(cs) > maxCellsPerGeom {
				return nil, true
			}
			for _, c := range cs {
				if _, ok := seen[c]; ok {
					continue
				}
				seen[c] = struct{}{}
				out = append(out, c)
			}
		}
	}
	if len(out) == 0 {
		return nil, true
	}
	return out, false
}

func (g *GeoIndex) removeEntryLocked(e *geoDocEntry) {
	delete(g.docs, e.doc.DocID)
	delete(g.global, e.doc.DocID)
	for _, c := range e.cells {
		if m := g.cells[c]; m != nil {
			delete(m, e.doc.DocID)
			if len(m) == 0 {
				delete(g.cells, c)
			}
		}
	}
}

// Insert implements the Index interface; the key must be an encoded geometry
// (see EncodeGeoKey).
func (g *GeoIndex) Insert(k IndexKey, d DocRef) error {
	vals, err := k.Decode(nil)
	if err != nil || len(vals) == 0 {
		return core.Newf(core.KindValidation, "invalid geo index key")
	}
	geoms, err := ExtractGeometries(vals[0])
	if err != nil {
		return err
	}
	return g.Add(d, geoms...)
}

// Remove deletes doc's geometries from the index.
func (g *GeoIndex) Remove(k IndexKey, d DocRef) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if e, ok := g.docs[d.DocID]; ok {
		g.removeEntryLocked(e)
	}
	return nil
}

// LookupEq returns docs whose geometry intersects the geometry encoded in k.
func (g *GeoIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	vals, err := k.Decode(nil)
	if err != nil || len(vals) == 0 {
		return nil, core.Newf(core.KindValidation, "invalid geo index key")
	}
	geoms, err := ExtractGeometries(vals[0])
	if err != nil {
		return nil, err
	}
	if len(geoms) == 0 {
		return nil, nil
	}
	hits, err := g.searchIntersectsGeometry(geoms[0])
	if err != nil {
		return nil, err
	}
	out := make([]DocRef, len(hits))
	for i, h := range hits {
		out[i] = h.Doc
	}
	return out, nil
}

// LookupRange returns docs intersecting the geometry in lo (hi is ignored for
// geo indexes), or KindUnsupported when lo is nil.
func (g *GeoIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	if lo == nil {
		return nil, core.Newf(core.KindUnsupported, "geo range lookup requires a lower geometry bound")
	}
	return g.LookupEq(*lo)
}

// Stats reports index entry and cell counters.
func (g *GeoIndex) Stats() IndexStats {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var cells uint64
	for _, m := range g.cells {
		cells += uint64(len(m))
	}
	return IndexStats{Entries: uint64(len(g.docs)), Bytes: cells * 24}
}

func (g *GeoIndex) candidatesLocked(boxes []GeoBBox) []*geoDocEntry {
	seen := map[uint64]struct{}{}
	var out []*geoDocEntry
	add := func(id uint64) {
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		if e := g.docs[id]; e != nil {
			out = append(out, e)
		}
	}
	for id := range g.global {
		add(id)
	}
	totalCells := 0
	for _, b := range boxes {
		totalCells += len(GeoCellCoverBox(IndexGeoCellLevel, b.MinLon, b.MinLat, b.MaxLon, b.MaxLat))
	}
	if totalCells > maxCellsPerQuery {
		for id := range g.docs {
			add(id)
		}
	} else {
		for _, b := range boxes {
			for _, c := range GeoCellCoverBox(IndexGeoCellLevel, b.MinLon, b.MinLat, b.MaxLon, b.MaxLat) {
				for id := range g.cells[c] {
					add(id)
				}
			}
		}
	}
	return out
}

// SearchHits runs a geo query returning matching docs and, for GeoNear, the
// distance in meters. Docs are returned in DocID order except GeoNear, which
// sorts by ascending distance (with Limit applied when > 0).
func (g *GeoIndex) SearchHits(query GeoQuery) ([]GeoHit, error) {
	switch query.Kind {
	case GeoNear:
		if !validLonLat(query.Lon, query.Lat) {
			return nil, core.Newf(core.KindValidation, "invalid geo near coordinates")
		}
		if query.MinMeters < 0 || query.MaxMeters < 0 {
			return nil, core.Newf(core.KindValidation, "geo distance bounds must be non-negative")
		}
		center := GeoPoint{Lon: query.Lon, Lat: query.Lat}
		boxes := circleBBoxes(center, query.MaxMeters)
		g.mu.RLock()
		cands := g.candidatesLocked(boxes)
		var hits []GeoHit
		for _, e := range cands {
			best := math.Inf(1)
			for _, geom := range e.geoms {
				if d := DistanceMetersToGeometry(center, geom); d < best {
					best = d
				}
			}
			if best == math.Inf(1) {
				continue
			}
			if query.MaxMeters > 0 && best > query.MaxMeters {
				continue
			}
			if query.MinMeters > 0 && best < query.MinMeters {
				continue
			}
			hits = append(hits, GeoHit{Doc: e.doc, DistanceMeters: best})
		}
		g.mu.RUnlock()
		sort.Slice(hits, func(i, j int) bool {
			if hits[i].DistanceMeters != hits[j].DistanceMeters {
				return hits[i].DistanceMeters < hits[j].DistanceMeters
			}
			return hits[i].Doc.DocID < hits[j].Doc.DocID
		})
		if query.Limit > 0 && len(hits) > query.Limit {
			hits = hits[:query.Limit]
		}
		return hits, nil

	case GeoWithinBox:
		if !validLonLat(query.MinLon, query.MinLat) || !validLonLat(query.MaxLon, query.MaxLat) {
			return nil, core.Newf(core.KindValidation, "invalid geo box bounds")
		}
		if query.MinLat > query.MaxLat {
			return nil, core.Newf(core.KindValidation, "geo box minLat > maxLat")
		}
		boxes := []GeoBBox{{MinLon: query.MinLon, MinLat: query.MinLat, MaxLon: query.MaxLon, MaxLat: query.MaxLat}}
		if query.MinLon > query.MaxLon {
			boxes = []GeoBBox{
				{MinLon: query.MinLon, MinLat: query.MinLat, MaxLon: 180, MaxLat: query.MaxLat},
				{MinLon: -180, MinLat: query.MinLat, MaxLon: query.MaxLon, MaxLat: query.MaxLat},
			}
		}
		g.mu.RLock()
		cands := g.candidatesLocked(boxes)
		var hits []GeoHit
		for _, e := range cands {
			ok := true
			for _, geom := range e.geoms {
				if !geometryWithinBox(geom, query.MinLon, query.MinLat, query.MaxLon, query.MaxLat) {
					ok = false
					break
				}
			}
			if ok {
				hits = append(hits, GeoHit{Doc: e.doc})
			}
		}
		g.mu.RUnlock()
		sortGeoHitsByDocID(hits)
		return hits, nil

	case GeoWithinCircle:
		if !validLonLat(query.Lon, query.Lat) {
			return nil, core.Newf(core.KindValidation, "invalid geo circle center")
		}
		if query.MaxMeters <= 0 {
			return nil, core.Newf(core.KindValidation, "geo circle requires positive radius")
		}
		center := GeoPoint{Lon: query.Lon, Lat: query.Lat}
		boxes := circleBBoxes(center, query.MaxMeters)
		g.mu.RLock()
		cands := g.candidatesLocked(boxes)
		var hits []GeoHit
		for _, e := range cands {
			ok := true
			for _, geom := range e.geoms {
				if !geometryWithinCircle(geom, center, query.MaxMeters) {
					ok = false
					break
				}
			}
			if ok {
				hits = append(hits, GeoHit{Doc: e.doc})
			}
		}
		g.mu.RUnlock()
		sortGeoHitsByDocID(hits)
		return hits, nil

	case GeoWithinPolygon:
		region, err := ParseGeometryJSON(query.Geometry)
		if err != nil {
			return nil, err
		}
		if region.Kind != GeoPolygonKind && region.Kind != GeoMultiPolygonKind {
			return nil, core.Newf(core.KindValidation, "$geoWithin polygon requires a Polygon or MultiPolygon geometry")
		}
		return g.searchWithinPolygon(region)

	case GeoIntersects:
		region, err := ParseGeometryJSON(query.Geometry)
		if err != nil {
			return nil, err
		}
		return g.searchIntersectsGeometry(region)

	default:
		return nil, core.Newf(core.KindValidation, "unknown geo query kind %d", query.Kind)
	}
}

func sortGeoHitsByDocID(hits []GeoHit) {
	sort.Slice(hits, func(i, j int) bool { return hits[i].Doc.DocID < hits[j].Doc.DocID })
}

func (g *GeoIndex) searchWithinPolygon(region Geometry) ([]GeoHit, error) {
	boxes := GeometryBBoxes(region)
	g.mu.RLock()
	cands := g.candidatesLocked(boxes)
	var hits []GeoHit
	for _, e := range cands {
		ok := true
		for _, geom := range e.geoms {
			if !geometryWithinPolygon(geom, region) {
				ok = false
				break
			}
		}
		if ok {
			hits = append(hits, GeoHit{Doc: e.doc})
		}
	}
	g.mu.RUnlock()
	sortGeoHitsByDocID(hits)
	return hits, nil
}

func (g *GeoIndex) searchIntersectsGeometry(region Geometry) ([]GeoHit, error) {
	boxes := GeometryBBoxes(region)
	g.mu.RLock()
	cands := g.candidatesLocked(boxes)
	var hits []GeoHit
	for _, e := range cands {
		for _, geom := range e.geoms {
			if GeometriesIntersect(geom, region) {
				hits = append(hits, GeoHit{Doc: e.doc})
				break
			}
		}
	}
	g.mu.RUnlock()
	sortGeoHitsByDocID(hits)
	return hits, nil
}

// Search runs a geo query returning matching docs.
func (g *GeoIndex) Search(query GeoQuery) ([]DocRef, error) {
	hits, err := g.SearchHits(query)
	if err != nil {
		return nil, err
	}
	out := make([]DocRef, len(hits))
	for i, h := range hits {
		out[i] = h.Doc
	}
	return out, nil
}

var _ Index = (*GeoIndex)(nil)
