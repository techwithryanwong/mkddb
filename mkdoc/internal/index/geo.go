package index

import "github.com/techwithryanwong/mkddb/mkdoc/internal/core"

// GeoIndex implements 2dsphere (S2 cells) and 2d (geohash/quadtree) with
// distance queries and geometry predicates.
//
// TODO(M6):
//   - indexing: parse GeoJSON (Point, LineString, Polygon, Multi*, GeometryCollection),
//     cover with S2 cells (2dsphere) or geohash cells (2d)
//   - queries: near + maxDistance (spherical distance), $geoWithin
//     (polygon/circle/box), $geoIntersects; bbox scan over cells -> candidates ->
//     exact geometry verification
//   - accuracy: haversine earth radius 6378137 m (WGS84); antimeridian handling;
//     polygon winding; geometry validation errors
type GeoIndex struct {
	spec IndexSpec
}

// GeoQueryKind selects the geo query shape.
type GeoQueryKind uint8

const (
	GeoNear GeoQueryKind = iota
	GeoWithinBox
	GeoIntersects
)

// GeoQuery is a typed geo query.
type GeoQuery struct {
	Kind      GeoQueryKind
	Lon, Lat  float64
	MaxMeters float64
	MinLon    float64
	MinLat    float64
	MaxLon    float64
	MaxLat    float64
	Geometry  string // GeoJSON for intersects/within
}

// Search runs a geo query. TODO(M6): implement.
func (g *GeoIndex) Search(query GeoQuery) ([]SlotRef, error) {
	panic("TODO(M6): geo search")
}

func (g *GeoIndex) Spec() *IndexSpec                       { return &g.spec }
func (g *GeoIndex) Insert(k IndexKey, d SlotRef) error     { panic("TODO(M6): geo insert") }
func (g *GeoIndex) Remove(k IndexKey, d SlotRef) error     { panic("TODO(M6): geo remove") }
func (g *GeoIndex) LookupEq(k IndexKey) ([]SlotRef, error) { panic("TODO(M6): geo exact-cell lookup") }
func (g *GeoIndex) LookupRange(lo, hi *IndexKey) ([]SlotRef, error) {
	panic("TODO(M6): geo cell-range lookup")
}
func (g *GeoIndex) Stats() IndexStats { return IndexStats{} }

var _ Index = (*GeoIndex)(nil)

// silence unused import in skeleton (core is used by future implementations)
var _ = core.KindUnsupported
