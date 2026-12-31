package doc

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func searchTestDoc(t *testing.T, jsonDoc string) core.Document {
	t.Helper()
	v, err := codec.FromJSON(jsonDoc)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestFilterTextParsingEvaluationAndMetadata(t *testing.T) {
	docs := []core.Document{
		searchTestDoc(t, `{"_id":1,"title":"The Quick Brown Fox","body":"jumps over the lazy dog"}`),
		searchTestDoc(t, `{"_id":2,"title":"Café au lait","body":"fresh roasted beans"}`),
		searchTestDoc(t, `{"_id":3,"title":"quick fox","tags":["brown","lazy"]}`),
		searchTestDoc(t, `{"_id":4,"title":"unrelated","body":"slow brown bear"}`),
	}
	cases := []struct {
		filter string
		want   []int // doc ids in order
	}{
		{`{"$text":{"$search":"quick fox"}}`, []int{1, 3}},
		{`{"$text":{"$search":"\"brown fox\""}}`, []int{1}},
		{`{"$text":{"$search":"brown -bear"}}`, []int{1, 3}},
		{`{"$text":{"$search":"CAFE"}}`, []int{2}},
		{`{"$text":{"$search":"\"cafe au\""}}`, []int{2}},
	}
	for _, tc := range cases {
		f, err := ParseFilter(tc.filter)
		if err != nil {
			t.Fatalf("%s: %v", tc.filter, err)
		}
		for _, d := range docs {
			got, err := f.Match(d)
			if err != nil {
				t.Fatalf("%s match: %v", tc.filter, err)
			}
			want := false
			for _, id := range tc.want {
				if id == int(fieldInt(t, d, "_id")) {
					want = true
				}
			}
			if got != want {
				t.Errorf("%s doc %v: got %v want %v", tc.filter, fieldInt(t, d, "_id"), got, want)
			}
		}
	}
	caseSensitive, err := ParseFilter(`{"$text":{"$search":"Café","$caseSensitive":true,"$diacriticSensitive":true}}`)
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := caseSensitive.Match(docs[1]); !ok {
		t.Fatal("case/diacritic sensitive exact match failed")
	}
	diacritic, err := ParseFilter(`{"$text":{"$search":"Cafe","$caseSensitive":true,"$diacriticSensitive":true}}`)
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := diacritic.Match(docs[1]); ok {
		t.Fatal("diacritic-sensitive query must not fold é")
	}
	if !caseSensitive.RequiresTextIndex() || caseSensitive.RequiresGeoIndex() {
		t.Fatalf("metadata flags wrong")
	}
	meta := caseSensitive.Metadata()
	if meta.Text == nil || meta.Text.Search != "Café" || !meta.Text.CaseSensitive || !meta.Text.DiacriticSensitive {
		t.Fatalf("text metadata = %+v", meta.Text)
	}
}

func TestFilterTextValidationErrors(t *testing.T) {
	bad := []string{
		`{"$text":"hello"}`,
		`{"$text":{}}`,
		`{"$text":{"$search":1}}`,
		`{"$text":{"$search":"  "}}`,
		`{"$text":{"$search":"hello","$bogus":1}}`,
		`{"$text":{"$search":"hello","$language":1}}`,
		`{"$text":{"$search":"hello","$caseSensitive":"yes"}}`,
		`{"$text":{"$search":"hello","$diacriticSensitive":1}}`,
		`{"$text":{"$search":"\"unterminated"}}`,
		`{"$text":{"$search":"-"}}`,
		`{"$text":{"$search":"..."}}`,
		`{"a":{"$text":{"$search":"x"}}}`,
	}
	for _, raw := range bad {
		if _, err := ParseFilter(raw); err == nil {
			t.Errorf("%s: expected error", raw)
		} else if !core.IsKind(err, core.KindValidation) {
			t.Errorf("%s: want validation, got %v", raw, err)
		}
	}
	for _, raw := range []string{`{"$near":[0,0]}`, `{"$geoWithin":{}}`, `{"$geoIntersects":{}}`} {
		if _, err := ParseFilter(raw); err == nil || !core.IsKind(err, core.KindValidation) {
			t.Errorf("%s: top-level geo operator should be validation error, got %v", raw, err)
		}
	}
}

func fieldInt(t *testing.T, d core.Document, key string) int64 {
	t.Helper()
	for _, f := range d {
		if f.Key == key {
			switch f.Value.Kind {
			case core.KindInt32:
				return int64(f.Value.Int32)
			case core.KindInt64:
				return f.Value.Int64
			case core.KindDouble:
				return int64(f.Value.Double)
			}
		}
	}
	t.Fatalf("missing numeric field %s", key)
	return 0
}

func TestFilterGeoNearValidationAndEvaluation(t *testing.T) {
	docs := []core.Document{
		searchTestDoc(t, `{"_id":1,"loc":{"type":"Point","coordinates":[-73.9857,40.7484]}}`),  // NYC Empire State
		searchTestDoc(t, `{"_id":2,"loc":{"type":"Point","coordinates":[-118.2437,34.0522]}}`), // LA
		searchTestDoc(t, `{"_id":3,"loc":[-73.9857,40.7484]}`),                                 // legacy point
		searchTestDoc(t, `{"_id":4,"loc":{"type":"Point","coordinates":[139.6917,35.6895]}}`),  // Tokyo
		searchTestDoc(t, `{"_id":5,"other":"no geo"}`),
	}
	query := searchTestDoc(t, `{"loc":{"$near":{"$geometry":{"type":"Point","coordinates":[-73.9857,40.7484]},"$maxDistance":5000}}}`)
	_ = query
	f, err := ParseFilter(`{"loc":{"$near":{"$geometry":{"type":"Point","coordinates":[-73.9857,40.7484]},"$maxDistance":5000}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if !f.RequiresGeoIndex() {
		t.Fatal("$near should require geo index metadata")
	}
	if got := f.GeoFields(); len(got) != 1 || got[0] != "loc" {
		t.Fatalf("geo fields = %v", got)
	}
	for _, d := range docs {
		ok, err := f.Match(d)
		if err != nil {
			t.Fatal(err)
		}
		want := fieldInt(t, d, "_id") == 1 || fieldInt(t, d, "_id") == 3
		if ok != want {
			t.Errorf("near doc %d: got %v want %v", fieldInt(t, d, "_id"), ok, want)
		}
	}
	// Sibling $maxDistance form and minDistance.
	legacy, err := ParseFilter(`{"loc":{"$nearSphere":[-73.9857,40.7484],"$minDistance":100,"$maxDistance":4500000}}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range docs {
		ok, err := legacy.Match(d)
		if err != nil {
			t.Fatal(err)
		}
		id := fieldInt(t, d, "_id")
		want := id == 2
		if ok != want {
			t.Errorf("nearSphere doc %d: got %v want %v", id, ok, want)
		}
	}
	bad := []string{
		`{"loc":{"$near":[0,0,0]}}`, // third number tolerated? Mongo extra ignored; see below
		`{"loc":{"$near":[200,0]}}`,
		`{"loc":{"$near":[0,91]}}`,
		`{"loc":{"$near":[0]}}`,
		`{"loc":{"$near":"x"}}`,
		`{"loc":{"$near":{"$geometry":{"type":"LineString","coordinates":[[0,0],[1,1]]}}}}`,
		`{"loc":{"$near":{"$geometry":{"type":"Point","coordinates":[0,0]},"$maxDistance":-1}}}`,
		`{"loc":{"$near":{"$geometry":{"type":"Point","coordinates":[0,0]},"$minDistance":50,"$maxDistance":10}}}`,
		`{"loc":{"$near":[0,0],"$bogus":1}}`,
		`{"loc":{"$near":[0,0],"$maxDistance":10,"$maxDistance":20}}`,
		`{"loc":{"$maxDistance":10}}`,
		`{"loc":{"$near":[0,0],"$maxDistance":"x"}}`,
	}
	for _, raw := range bad[:1] {
		// Mongo allows extra coordinates with altitude; our parser only reads first two.
		if _, err := ParseFilter(raw); err != nil {
			t.Errorf("altitude coordinate should parse: %v", err)
		}
	}
	for _, raw := range bad[1:] {
		if _, err := ParseFilter(raw); err == nil || !core.IsKind(err, core.KindValidation) {
			t.Errorf("%s: want validation error, got %v", raw, err)
		}
	}
}

func TestFilterGeoWithinAndIntersectsGeometry(t *testing.T) {
	docs := []core.Document{
		searchTestDoc(t, `{"_id":1,"loc":{"type":"Point","coordinates":[0.5,0.5]}}`),
		searchTestDoc(t, `{"_id":2,"loc":{"type":"Point","coordinates":[2,2]}}`),
		searchTestDoc(t, `{"_id":3,"loc":{"type":"Point","coordinates":[0,0]}}`),
		searchTestDoc(t, `{"_id":4,"loc":{"type":"Point","coordinates":[1,1]}}`),
		searchTestDoc(t, `{"_id":5,"loc":{"type":"LineString","coordinates":[[0,0],[2,2]]}}`),
		searchTestDoc(t, `{"_id":6,"loc":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}}`),
	}
	square := `{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`
	within, err := ParseFilter(`{"loc":{"$geoWithin":{"$geometry":` + square + `}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if within.RequiresGeoIndex() {
		t.Fatal("$geoWithin does not strictly require a geo index for fallback semantics")
	}
	for _, d := range docs {
		ok, err := within.Match(d)
		if err != nil {
			t.Fatal(err)
		}
		id := fieldInt(t, d, "_id")
		// Doc 5 extends outside [0,1]^2; docs 1,3,4,6 are inside/on boundary.
		want := id == 1 || id == 3 || id == 4 || id == 6
		if ok != want {
			t.Errorf("within doc %d: got %v want %v", id, ok, want)
		}
	}
	box, err := ParseFilter(`{"loc":{"$geoWithin":{"$box":[[0,0],[1,1]]}}}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range docs {
		ok, err := box.Match(d)
		if err != nil {
			t.Fatal(err)
		}
		id := fieldInt(t, d, "_id")
		want := id == 1 || id == 3 || id == 4 || id == 5 || id == 6
		// doc 5 line extends to [2,2] -> not entirely in box
		if id == 5 {
			want = false
		}
		if ok != want {
			t.Errorf("box doc %d: got %v want %v", id, ok, want)
		}
	}
	circle, err := ParseFilter(`{"loc":{"$geoWithin":{"$centerSphere":[[0,0],0.02]}}}`) // ~127 km
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range docs {
		ok, err := circle.Match(d)
		if err != nil {
			t.Fatal(err)
		}
		id := fieldInt(t, d, "_id")
		want := id == 1 || id == 3
		if ok != want {
			t.Errorf("circle doc %d: got %v want %v", id, ok, want)
		}
	}
	intersect, err := ParseFilter(`{"loc":{"$geoIntersects":{"$geometry":{"type":"Point","coordinates":[1,1]}}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if !intersect.RequiresGeoIndex() {
		t.Fatal("$geoIntersects should require geo index metadata")
	}
	for _, d := range docs {
		ok, err := intersect.Match(d)
		if err != nil {
			t.Fatal(err)
		}
		id := fieldInt(t, d, "_id")
		want := id == 4 || id == 5 || id == 6
		if ok != want {
			t.Errorf("intersects doc %d: got %v want %v", id, ok, want)
		}
	}
	bad := []string{
		`{"loc":{"$geoWithin":{}}}`,
		`{"loc":{"$geoWithin":{"$box":[[0,0]]}}}`,
		`{"loc":{"$geoWithin":{"$box":[[1,1],[0,0]]}}}`,
		`{"loc":{"$geoWithin":{"$polygon":[[0,0],[1,0]]}}}`,
		`{"loc":{"$geoWithin":{"$center":[[0,0],-1]}}}`,
		`{"loc":{"$geoWithin":{"$bogus":1}}}`,
		`{"loc":{"$geoWithin":{"$geometry":{"type":"Point","coordinates":[0,0]}}}}`,
		`{"loc":{"$geoIntersects":{"$geometry":{"type":"Point"}}}}`,
		`{"loc":{"$geoIntersects":{"$box":[[0,0],[1,1]]}}}`,
		`{"loc":{"$geoWithin":{"$geometry":{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,0]]]}},"$box":[[0,0],[1,1]]}}`,
	}
	for _, raw := range bad {
		if _, err := ParseFilter(raw); err == nil || !core.IsKind(err, core.KindValidation) {
			t.Errorf("%s: want validation error, got %v", raw, err)
		}
	}
}

func TestFilterGeoAntimeridianAndGeometryCollection(t *testing.T) {
	// Points near the antimeridian: 179.5 and -179.5 are ~111 km apart.
	d1 := searchTestDoc(t, `{"_id":1,"loc":{"type":"Point","coordinates":[179.5,-16.5]}}`)
	d2 := searchTestDoc(t, `{"_id":2,"loc":{"type":"Point","coordinates":[-179.5,-16.5]}}`)
	f, err := ParseFilter(`{"loc":{"$nearSphere":{"$geometry":{"type":"Point","coordinates":[179.9,-16.5]},"$maxDistance":150000}}}`)
	if err != nil {
		t.Fatal(err)
	}
	for i, d := range []core.Document{d1, d2} {
		if ok, err := f.Match(d); err != nil || !ok {
			t.Fatalf("antimeridian doc %d match=%v err=%v", i+1, ok, err)
		}
	}
	gc := searchTestDoc(t, `{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[5,5]},{"type":"Point","coordinates":[6,6]}]}`)
	// Ensure GeometryCollection is accepted as stored geometry for intersects.
	f2, err := ParseFilter(`{"loc":{"$geoIntersects":{"$geometry":{"type":"Point","coordinates":[5,5]}}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := f2.Match(core.Document{{Key: "loc", Value: core.Value{Kind: core.KindDocument, Doc: gc}}}); err != nil || !ok {
		t.Fatalf("geometry collection match=%v err=%v", ok, err)
	}
}
