package index

import (
	"math"
	"math/rand"
	"sort"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestGeoGeometryValidationAndRoundTrip(t *testing.T) {
	valid := []string{
		`{"type":"Point","coordinates":[-122.4,37.8]}`,
		`{"type":"Point","coordinates":[-122.4,37.8,10]}`,
		`{"type":"LineString","coordinates":[[0,0],[1,1],[2,0]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[4,0],[4,4],[0,4],[0,0]],[[1,1],[2,1],[2,2],[1,2],[1,1]]]}`,
		`{"type":"MultiPoint","coordinates":[[0,0],[1,1]]}`,
		`{"type":"MultiLineString","coordinates":[[[0,0],[1,1]],[[2,2],[3,3]]]}`,
		`{"type":"MultiPolygon","coordinates":[[[[0,0],[1,0],[0,1],[0,0]]]]}`,
		`{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[0,0]},{"type":"LineString","coordinates":[[0,0],[1,0]]}]}`,
	}
	for _, raw := range valid {
		g, err := ParseGeometryJSON(raw)
		if err != nil {
			t.Fatalf("valid geo rejected %s: %v", raw, err)
		}
		doc := GeometryToDocument(g)
		g2, err := ParseGeometryDocument(doc)
		if err != nil {
			t.Fatalf("roundtrip parse %s: %v", raw, err)
		}
		if g2.Kind != g.Kind {
			t.Fatalf("roundtrip kind mismatch %d vs %d", g2.Kind, g.Kind)
		}
	}

	invalid := []string{
		`{"coordinates":[0,0]}`,
		`{"type":"Point","coordinates":[0]}`,
		`{"type":"Point","coordinates":[0,91]}`,
		`{"type":"Point","coordinates":[181,0]}`,
		`{"type":"Point","coordinates":["a",0]}`,
		`{"type":"LineString","coordinates":[[0,0]]}`,
		`{"type":"Polygon","coordinates":[]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[0,1],[0,0]],[[1,1],[2,1],[2,2],[1,2]]]}`,
		`{"type":"MultiPoint","coordinates":[]}`,
		`{"type":"MultiLineString","coordinates":[]}`,
		`{"type":"MultiPolygon","coordinates":[]}`,
		`{"type":"GeometryCollection","geometries":[]}`,
		`{"type":"Circle","coordinates":[[0,0],1]}`,
	}
	for _, raw := range invalid {
		if _, err := ParseGeometryJSON(raw); err == nil {
			t.Fatalf("invalid geo accepted: %s", raw)
		} else if !core.IsKind(err, core.KindValidation) && !core.IsKind(err, core.KindUnsupported) {
			t.Fatalf("invalid geo %s -> wrong kind %v", raw, err)
		}
	}

	// Legacy coordinate pair extraction and $geometry wrapper.
	legacy := core.Value{Kind: core.KindArray, Array: []core.Value{
		{Kind: core.KindDouble, Double: -122.4}, {Kind: core.KindDouble, Double: 37.8},
	}}
	geoms, err := ExtractGeometries(legacy)
	if err != nil || len(geoms) != 1 || geoms[0].Kind != GeoPointKind || geoms[0].Points[0].Lon != -122.4 {
		t.Fatalf("legacy extract: %+v err=%v", geoms, err)
	}
	wrapped := core.Document{
		{Key: "$geometry", Value: core.Value{Kind: core.KindDocument, Doc: GeometryToDocument(PointGeometry(1, 2))}},
	}
	geoms, err = ExtractGeometries(core.Value{Kind: core.KindDocument, Doc: wrapped})
	if err != nil || len(geoms) != 1 || geoms[0].Points[0].Lat != 2 {
		t.Fatalf("wrapper extract: %+v err=%v", geoms, err)
	}
	// Multi-pair array.
	pairs := core.Value{Kind: core.KindArray, Array: []core.Value{legacy, legacy}}
	geoms, err = ExtractGeometries(pairs)
	if err != nil || len(geoms) != 1 || geoms[0].Kind != GeoMultiPointKind || len(geoms[0].Points) != 2 {
		t.Fatalf("multipoint legacy extract: %+v err=%v", geoms, err)
	}
}

func TestGeoDistanceAccuracy(t *testing.T) {
	// One degree of longitude at the equator: R * pi/180.
	wantDeg := earthRadiusMeters * math.Pi / 180
	if d := HaversineMeters(GeoPoint{0, 0}, GeoPoint{1, 0}); math.Abs(d-wantDeg) > 0.05 {
		t.Fatalf("equator degree distance = %v want %v", d, wantDeg)
	}
	if d := HaversineMeters(GeoPoint{0, 0}, GeoPoint{0, 1}); math.Abs(d-wantDeg) > 0.05 {
		t.Fatalf("meridian degree distance = %v want %v", d, wantDeg)
	}
	// Quarter great circle.
	wantQuarter := math.Pi / 2 * earthRadiusMeters
	if d := HaversineMeters(GeoPoint{0, 0}, GeoPoint{0, 90}); math.Abs(d-wantQuarter) > 0.5 {
		t.Fatalf("quarter great circle = %v want %v", d, wantQuarter)
	}
	// Antimeridian: 0.2 degrees at equator.
	d := HaversineMeters(GeoPoint{179.9, 0}, GeoPoint{-179.9, 0})
	if math.Abs(d-wantDeg*0.2) > 1 {
		t.Fatalf("antimeridian 0.2deg = %v want %v", d, wantDeg*0.2)
	}
	// Known pair: Paris (2.3522,48.8566) -> London (-0.1276,51.5072) ~343.5km.
	d = HaversineMeters(GeoPoint{Lon: 2.3522, Lat: 48.8566}, GeoPoint{Lon: -0.1276, Lat: 51.5072})
	if math.Abs(d-343556) > 600 {
		t.Fatalf("Paris-London distance = %v want ~343.5km", d)
	}
	// Antisymmetry.
	if a, b := HaversineMeters(GeoPoint{10, 20}, GeoPoint{-70, -30}), HaversineMeters(GeoPoint{-70, -30}, GeoPoint{10, 20}); math.Abs(a-b) > 1e-6 {
		t.Fatalf("haversine not symmetric: %v vs %v", a, b)
	}
}

func TestGeoCellHierarchyAndCover(t *testing.T) {
	if lvl := GeoCellAt(0, 10, 20).Level(); lvl != 0 {
		t.Fatalf("root level=%d", lvl)
	}
	for level := 0; level <= 12; level++ {
		p := GeoPoint{Lon: -122.4194, Lat: 37.7749}
		c := GeoCellAt(level, p.Lon, p.Lat)
		if c.Level() != level {
			t.Fatalf("level %d got %d", level, c.Level())
		}
		minLon, minLat, maxLon, maxLat := c.Bounds()
		if p.Lon < minLon || p.Lon > maxLon || p.Lat < minLat || p.Lat > maxLat {
			t.Fatalf("cell %d bounds (%v,%v,%v,%v) don't contain %+v", level, minLon, minLat, maxLon, maxLat, p)
		}
		children := c.Children()
		if len(children) != 4 {
			t.Fatalf("children=%d", len(children))
		}
		for _, ch := range children {
			if ch.Parent() != c {
				t.Fatalf("child parent mismatch level %d", level)
			}
			if ch.Level() != level+1 {
				t.Fatalf("child level %d want %d", ch.Level(), level+1)
			}
			// The point falls in exactly one child.
			cl, cb, cr, ct := ch.Bounds()
			if p.Lon >= cl && p.Lon <= cr && p.Lat >= cb && p.Lat <= ct {
				if GeoCellAt(level+1, p.Lon, p.Lat) != ch {
					t.Fatal("GeoCellAt does not match child containing point")
				}
			}
		}
	}
	// Cover at level 0 is the whole world.
	root := GeoCellCoverBox(0, -180, -90, 180, 90)
	if len(root) != 1 || root[0].Level() != 0 {
		t.Fatalf("root cover=%v", root)
	}
	// Cover box regions: cells collectively contain the whole bbox.
	cells := GeoCellCoverBox(4, -10, -5, 10, 5)
	if len(cells) == 0 {
		t.Fatal("empty cover")
	}
	for _, p := range []GeoPoint{{-10, -5}, {10, 5}, {0, 0}, {-9.99, 4.99}} {
		found := false
		for _, c := range cells {
			cl, cb, cr, ct := c.Bounds()
			if p.Lon >= cl && p.Lon <= cr && p.Lat >= cb && p.Lat <= ct {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("point %+v not in cover cells", p)
		}
	}
	// Antimeridian cover has cells on both sides.
	cross := GeoCellCoverBox(4, 175, -5, -175, 5)
	hasWest, hasEast := false, false
	for _, c := range cross {
		cl, _, cr, _ := c.Bounds()
		if cr >= 180 {
			hasEast = true
		}
		if cl <= -180 {
			hasWest = true
		}
	}
	if len(cross) < 2 || !hasWest || !hasEast {
		t.Fatalf("antimeridian cover failed: %d west=%v east=%v", len(cross), hasWest, hasEast)
	}

	// BBox split for antimeridian-crossing points.
	boxes := GeometryBBoxes(Geometry{Kind: GeoMultiPointKind, Points: []GeoPoint{{179.5, 10}, {-179.5, 12}}})
	if len(boxes) != 2 {
		t.Fatalf("antimeridian boxes=%+v", boxes)
	}
	total := 0.0
	for _, b := range boxes {
		total += b.MaxLon - b.MinLon
	}
	if math.Abs(total-1.0) > 1e-9 {
		t.Fatalf("antimeridian bbox lon span=%v want 1", total)
	}
}

func pointDocID(id uint64) DocRef { return DocRef{DocID: id, Version: 1} }

func TestGeoNearWithinIntersectsAntimeridian(t *testing.T) {
	idx := NewGeoIndex(IndexSpec{Name: "loc_2dsphere", Kind: KindGeo2dsphere})
	points := map[uint64]GeoPoint{
		1: {Lon: -122.4194, Lat: 37.7749}, // San Francisco
		2: {Lon: -74.0060, Lat: 40.7128},  // New York
		3: {Lon: 139.6917, Lat: 35.6895},  // Tokyo
		4: {Lon: 151.2093, Lat: -33.8688}, // Sydney
		5: {Lon: 179.9, Lat: 10},          // just west of antimeridian
		6: {Lon: -179.9, Lat: 10},         // just east of antimeridian
		7: {Lon: 10, Lat: 0},              // reference origin
	}
	for id, p := range points {
		if err := idx.Add(pointDocID(id), PointGeometry(p.Lon, p.Lat)); err != nil {
			t.Fatal(err)
		}
	}
	// Near SF within 100km -> only SF.
	hits, err := idx.SearchHits(GeoQuery{Kind: GeoNear, Lon: -122.4194, Lat: 37.7749, MaxMeters: 100000})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 1 || hits[0].DistanceMeters > 1e-3 {
		t.Fatalf("near SF hits=%+v", hits)
	}
	// Near midpoint between SF and NY with maxDistance 4500km -> both, SF closer? midpoint is equalish.
	// Use a point 100km north of SF: SF then NY order and distance matches haversine.
	nearPt := GeoPoint{Lon: -122.4194, Lat: 38.6749}
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoNear, Lon: nearPt.Lon, Lat: nearPt.Lat, MaxMeters: 10000000, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].Doc.DocID != 1 || hits[1].Doc.DocID != 2 {
		t.Fatalf("near order hits=%+v", hits)
	}
	wantSF := HaversineMeters(nearPt, points[1])
	if math.Abs(hits[0].DistanceMeters-wantSF) > 1 {
		t.Fatalf("near distance=%v want %v", hits[0].DistanceMeters, wantSF)
	}
	if hits[0].DistanceMeters > hits[1].DistanceMeters {
		t.Fatal("near results not sorted")
	}
	// MinMeters excludes SF.
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoNear, Lon: nearPt.Lon, Lat: nearPt.Lat, MinMeters: wantSF + 1, MaxMeters: 10000000})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hits {
		if h.Doc.DocID == 1 {
			t.Fatal("MinMeters failed to exclude SF")
		}
	}
	// Antimeridian near: center 179.95, 10 within 20km -> both 5 and 6.
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoNear, Lon: 179.95, Lat: 10, MaxMeters: 20000})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 || hits[0].Doc.DocID != 5 || hits[1].Doc.DocID != 6 {
		t.Fatalf("antimeridian near hits=%+v", hits)
	}
	if hits[0].DistanceMeters <= 0 || hits[0].DistanceMeters > 20000 {
		t.Fatalf("antimeridian distance=%v", hits[0].DistanceMeters)
	}

	// GeoWithinBox normal: box around Australia -> Sydney.
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoWithinBox, MinLon: 140, MinLat: -40, MaxLon: 160, MaxLat: -20})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 4 {
		t.Fatalf("within box hits=%+v", hits)
	}
	// GeoWithinBox crossing antimeridian includes 5 and 6, excludes 3 (Tokyo at 139.7).
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoWithinBox, MinLon: 170, MinLat: 0, MaxLon: -170, MaxLat: 20})
	if err != nil {
		t.Fatal(err)
	}
	gotIDs := map[uint64]bool{}
	for _, h := range hits {
		gotIDs[h.Doc.DocID] = true
	}
	if !gotIDs[5] || !gotIDs[6] || gotIDs[3] {
		t.Fatalf("antimeridian box got=%v", gotIDs)
	}
	// GeoWithinCircle around SF (50km) -> only SF.
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoWithinCircle, Lon: -122.4194, Lat: 37.7749, MaxMeters: 50000})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 1 {
		t.Fatalf("within circle hits=%+v", hits)
	}
	// GeoWithinPolygon triangle around SF, both winding orders accepted.
	ccw := `{"type":"Polygon","coordinates":[[[-123,37],[-122,37],[-122,39],[-123,37]]]}`
	// Reverse winding -> clockwise.
	cw := `{"type":"Polygon","coordinates":[[[-123,37],[-122,39],[-122,37],[-123,37]]]}`
	for _, poly := range []string{ccw, cw} {
		hits, err = idx.SearchHits(GeoQuery{Kind: GeoWithinPolygon, Geometry: poly})
		if err != nil {
			t.Fatal(err)
		}
		if len(hits) != 1 || hits[0].Doc.DocID != 1 {
			t.Fatalf("within polygon winding %s hits=%+v", poly, hits)
		}
	}
	// Polygon with a hole excludes SF.
	holed := `{"type":"Polygon","coordinates":[[[-123,37],[-122,37],[-122,39],[-123,39],[-123,37]],[[-122.9,37.5],[-122.2,37.5],[-122.2,38.5],[-122.9,38.5],[-122.9,37.5]]]}`
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoWithinPolygon, Geometry: holed})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("holed polygon should exclude SF: %+v", hits)
	}
	// GeoIntersects: polygon around SF -> SF doc intersects; line through SF.
	line := `{"type":"LineString","coordinates":[[-125,37.7749],[-120,37.7749]]}`
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoIntersects, Geometry: line})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 1 {
		t.Fatalf("intersects line hits=%+v", hits)
	}
	// Intersects antimeridian small polygon includes 5 and 6.
	polyCross := `{"type":"Polygon","coordinates":[[[179.8,-1],[-179.8,-1],[-179.8,20],[179.8,20],[179.8,-1]]]}`
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoIntersects, Geometry: polyCross})
	if err != nil {
		t.Fatal(err)
	}
	gotIDs = map[uint64]bool{}
	for _, h := range hits {
		gotIDs[h.Doc.DocID] = true
	}
	if !gotIDs[5] || !gotIDs[6] {
		t.Fatalf("antimeridian intersects got=%v", gotIDs)
	}

	// Remove a doc: no longer returned.
	if err := idx.Remove(IndexKey{}, pointDocID(1)); err != nil {
		t.Fatal(err)
	}
	hits, _ = idx.SearchHits(GeoQuery{Kind: GeoNear, Lon: -122.4194, Lat: 37.7749, MaxMeters: 100000})
	if len(hits) != 0 {
		t.Fatalf("removed doc still returned: %+v", hits)
	}

	// Index interface encoding round-trip.
	idx2 := NewGeoIndex(IndexSpec{Name: "legacy", Kind: KindGeo2d})
	key, err := EncodeGeoKey(PointGeometry(1, 2))
	if err != nil {
		t.Fatal(err)
	}
	if err := idx2.Insert(key, DocRef{DocID: 9, Version: 1}); err != nil {
		t.Fatal(err)
	}
	eq, err := idx2.LookupEq(key)
	if err != nil || len(eq) != 1 || eq[0].DocID != 9 {
		t.Fatalf("geo LookupEq=%+v err=%v", eq, err)
	}
	if idx2.Kind() != "2d" {
		t.Fatalf("kind=%q", idx2.Kind())
	}
	// Invalid geo query errors.
	if _, err := idx.SearchHits(GeoQuery{Kind: GeoNear, Lon: 200, Lat: 0}); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatal("expected validation error for bad lon")
	}
	if _, err := idx.SearchHits(GeoQuery{Kind: GeoWithinCircle, Lon: 0, Lat: 0}); err == nil {
		t.Fatal("expected error for zero radius")
	}
	if _, err := idx.SearchHits(GeoQuery{Kind: GeoWithinBox, MinLon: 0, MinLat: 10, MaxLon: 10, MaxLat: 0}); err == nil {
		t.Fatal("expected error for inverted lat box")
	}
}

func TestGeoBruteForceDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	idx := NewGeoIndex(IndexSpec{Kind: KindGeo2dsphere})
	const n = 1200
	pts := make(map[uint64]GeoPoint, n)
	for id := uint64(1); id <= n; id++ {
		// Concentrate some points near the antimeridian.
		lon := rng.Float64()*360 - 180
		if id%5 == 0 {
			lon = 178 + rng.Float64()*4
			if lon > 180 {
				lon -= 360
			}
		}
		lat := rng.Float64()*180 - 90
		p := GeoPoint{Lon: lon, Lat: lat}
		pts[id] = p
		if err := idx.Add(pointDocID(id), PointGeometry(p.Lon, p.Lat)); err != nil {
			t.Fatal(err)
		}
	}
	idsOf := func(hits []GeoHit) []uint64 {
		out := make([]uint64, len(hits))
		for i, h := range hits {
			out[i] = h.Doc.DocID
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}
	equal := func(a, b []uint64) bool {
		if len(a) != len(b) {
			return false
		}
		for i := range a {
			if a[i] != b[i] {
				return false
			}
		}
		return true
	}

	// Near / within-circle: independent brute force using haversine.
	for qi := 0; qi < 40; qi++ {
		center := GeoPoint{Lon: rng.Float64()*360 - 180, Lat: rng.Float64()*180 - 90}
		radius := 500000 + rng.Float64()*4000000 // 500-4500 km
		var want []uint64
		for id, p := range pts {
			if HaversineMeters(center, p) <= radius {
				want = append(want, id)
			}
		}
		sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
		hits, err := idx.SearchHits(GeoQuery{Kind: GeoNear, Lon: center.Lon, Lat: center.Lat, MaxMeters: radius})
		if err != nil {
			t.Fatal(err)
		}
		if got := idsOf(hits); !equal(got, want) {
			t.Fatalf("near diff q%d: got %d want %d", qi, len(got), len(want))
		}
		// Verify non-decreasing distances.
		for i := 1; i < len(hits); i++ {
			if hits[i-1].DistanceMeters > hits[i].DistanceMeters {
				t.Fatal("near hits not sorted by distance")
			}
		}
		hits, err = idx.SearchHits(GeoQuery{Kind: GeoWithinCircle, Lon: center.Lon, Lat: center.Lat, MaxMeters: radius})
		if err != nil {
			t.Fatal(err)
		}
		if got := idsOf(hits); !equal(got, want) {
			t.Fatalf("within circle diff q%d: got %d want %d", qi, len(got), len(want))
		}
	}

	// Box differential including antimeridian-crossing boxes.
	for qi := 0; qi < 30; qi++ {
		var minLon, maxLon, minLat, maxLat float64
		if qi%3 == 0 {
			// Crossing box.
			minLon = 160 + rng.Float64()*19.9
			maxLon = -180 + rng.Float64()*19.9
			minLat = rng.Float64()*180 - 90
			maxLat = minLat + rng.Float64()*40
			if maxLat > 90 {
				maxLat = 90
			}
		} else {
			a := rng.Float64()*360 - 180
			b := rng.Float64()*360 - 180
			minLon, maxLon = math.Min(a, b), math.Max(a, b)
			c := rng.Float64()*180 - 90
			d := rng.Float64()*180 - 90
			minLat, maxLat = math.Min(c, d), math.Max(c, d)
		}
		// Independent reference.
		var want []uint64
		for id, p := range pts {
			if p.Lat < minLat || p.Lat > maxLat {
				continue
			}
			var inLon bool
			if minLon <= maxLon {
				inLon = p.Lon >= minLon && p.Lon <= maxLon
			} else {
				inLon = p.Lon >= minLon || p.Lon <= maxLon
			}
			if inLon {
				want = append(want, id)
			}
		}
		sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
		hits, err := idx.SearchHits(GeoQuery{Kind: GeoWithinBox, MinLon: minLon, MinLat: minLat, MaxLon: maxLon, MaxLat: maxLat})
		if err != nil {
			t.Fatal(err)
		}
		if got := idsOf(hits); !equal(got, want) {
			t.Fatalf("within box diff q%d: got %d want %d", qi, len(got), len(want))
		}
	}

	// Polygon differential using an independent planar ray-casting reference on
	// a non-antimeridian rectangle-ish triangle.
	tri := [][2]float64{{-40, -20}, {40, -10}, {0, 50}, {-40, -20}}
	polyJSON := `{"type":"Polygon","coordinates":[[[-40,-20],[40,-10],[0,50],[-40,-20]]]}`
	pointInTri := func(lon, lat float64) bool {
		px, py := lon, lat
		inside := false
		for i, j := 0, len(tri)-1; i < len(tri); j, i = i, i+1 {
			xi, yi := tri[i][0], tri[i][1]
			xj, yj := tri[j][0], tri[j][1]
			if (yi > py) != (yj > py) && px < (xj-xi)*(py-yi)/(yj-yi)+xi {
				inside = !inside
			}
		}
		return inside
	}
	var wantPoly []uint64
	for id, p := range pts {
		if pointInTri(p.Lon, p.Lat) {
			wantPoly = append(wantPoly, id)
		}
	}
	sort.Slice(wantPoly, func(i, j int) bool { return wantPoly[i] < wantPoly[j] })
	hits, err := idx.SearchHits(GeoQuery{Kind: GeoWithinPolygon, Geometry: polyJSON})
	if err != nil {
		t.Fatal(err)
	}
	if got := idsOf(hits); !equal(got, wantPoly) {
		t.Fatalf("within polygon diff: got %d want %d", len(got), len(wantPoly))
	}
}

func TestGeoNonPointGeometries(t *testing.T) {
	idx := NewGeoIndex(IndexSpec{Kind: KindGeo2dsphere})
	// A small square polygon as a document geometry.
	square := PolygonGeometry(
		[]GeoPoint{{0, 0}, {2, 0}, {2, 2}, {0, 2}, {0, 0}},
	)
	if err := idx.Add(pointDocID(1), square); err != nil {
		t.Fatal(err)
	}
	line := LineStringGeometry(GeoPoint{3, 0}, GeoPoint{5, 0})
	if err := idx.Add(pointDocID(2), line); err != nil {
		t.Fatal(err)
	}
	// Geometry inside another doc's polygon intersects.
	q := `{"type":"Point","coordinates":[1,1]}`
	hits, err := idx.SearchHits(GeoQuery{Kind: GeoIntersects, Geometry: q})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 1 {
		t.Fatalf("point-in-polygon intersects=%+v", hits)
	}
	// Line intersects square? no. Crossing line intersects both? line at y=0 boundary.
	q = `{"type":"LineString","coordinates":[[1,1],[4,1]]}`
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoIntersects, Geometry: q})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 1 {
		t.Fatalf("line-polygon intersects=%+v", hits)
	}
	// Line doc near point: distance 0 inside? Point at (4,1) distance to line y=0 is ~111km.
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoNear, Lon: 4, Lat: 1, MaxMeters: 200000})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 2 {
		t.Fatalf("line near hits=%+v", hits)
	}
	if hits[0].DistanceMeters < 100000 || hits[0].DistanceMeters > 120000 {
		t.Fatalf("line near distance=%v", hits[0].DistanceMeters)
	}
	// Polygon fully inside a larger polygon.
	big := `{"type":"Polygon","coordinates":[[[-1,-1],[3,-1],[3,3],[-1,3],[-1,-1]]]}`
	hits, err = idx.SearchHits(GeoQuery{Kind: GeoWithinPolygon, Geometry: big})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 1 {
		t.Fatalf("polygon within polygon expected doc1, got=%+v", hits)
	}
	_ = square
}
