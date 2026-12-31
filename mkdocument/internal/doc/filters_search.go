package doc

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"unicode"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"golang.org/x/text/unicode/norm"
)

// This file implements the M6 search/geo filter operators:
//
//   - $text (top-level): exact, non-indexed fallback text match using Unicode
//     word tokens, quoted phrases and -negation with optional case/diacritic
//     folding.
//   - $near / $nearSphere, $geoWithin and $geoIntersects (field-level): exact
//     GeoJSON/legacy-coordinate fallback evaluation. Distances use the haversine
//     formula with the WGS84 equatorial radius (6378137 m).
//
// Parsed metadata is exposed to the query planner through Filter.Metadata,
// Filter.RequiresTextIndex and Filter.RequiresGeoIndex.

// TextSearchQuery is the parsed form of a $text filter.
type TextSearchQuery struct {
	Search             string
	Language           string
	CaseSensitive      bool
	DiacriticSensitive bool

	clauses []textClause
}

type textClause struct {
	negate bool
	tokens []string
}

// GeoPredicateInfo describes one parsed geospatial field predicate for planner
// index selection and explain output.
type GeoPredicateInfo struct {
	Field         string
	Operator      string // $near, $nearSphere, $geoWithin, $geoIntersects
	RequiresIndex bool   // $near/$nearSphere/$geoIntersects require a geo index for indexed execution
	MinDistance   float64
	MaxDistance   float64
	HasMin        bool
	HasMax        bool
	geometry      *geoShape
	region        *geoRegion
	center        geoPoint
	hasCenter     bool
}

// FilterMetadata is planner-facing filter metadata. Text is non-nil when the
// filter has a $text predicate; Geo lists all geo predicates in document order.
type FilterMetadata struct {
	Text *TextSearchQuery
	Geo  []GeoPredicateInfo
}

type searchFilterMeta struct {
	text *TextSearchQuery
	geo  []GeoPredicateInfo
}

// Metadata returns a copy of the planner-facing search/geo metadata.
func (f *Filter) Metadata() FilterMetadata {
	st, err := f.ensureState()
	if err != nil || st == nil {
		return FilterMetadata{}
	}
	out := FilterMetadata{}
	if st.meta.text != nil {
		t := *st.meta.text
		t.clauses = append([]textClause(nil), st.meta.text.clauses...)
		out.Text = &t
	}
	if len(st.meta.geo) > 0 {
		out.Geo = append([]GeoPredicateInfo(nil), st.meta.geo...)
	}
	return out
}

// RequiresTextIndex reports whether the filter contains a $text predicate.
func (f *Filter) RequiresTextIndex() bool {
	st, err := f.ensureState()
	return err == nil && st != nil && st.meta.text != nil
}

// RequiresGeoIndex reports whether the filter contains a geo predicate that
// requires a geospatial index when executed through an index path.
func (f *Filter) RequiresGeoIndex() bool {
	st, err := f.ensureState()
	if err != nil || st == nil {
		return false
	}
	for _, g := range st.meta.geo {
		if g.RequiresIndex {
			return true
		}
	}
	return false
}

// GeoFields returns the sorted unique field names referenced by geo
// predicates.
func (f *Filter) GeoFields() []string {
	st, err := f.ensureState()
	if err != nil || st == nil {
		return nil
	}
	seen := make(map[string]struct{})
	for _, g := range st.meta.geo {
		if g.Field != "" {
			seen[g.Field] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// --- $text parsing and evaluation ---

type filterTextNode struct {
	query TextSearchQuery
}

func (n *filterTextNode) match(doc core.Document) (bool, error) {
	chunks := make([][]string, 0, 8)
	collectTextChunks(core.Value{Kind: core.KindDocument, Doc: doc}, &chunks, n.query.CaseSensitive, n.query.DiacriticSensitive)
	for _, clause := range n.query.clauses {
		matched := false
		for _, chunk := range chunks {
			if containsTokenSequence(chunk, clause.tokens) {
				matched = true
				break
			}
		}
		if clause.negate && matched {
			return false, nil
		}
		if !clause.negate && !matched {
			return false, nil
		}
	}
	return true, nil
}

func (n *filterTextNode) collectFields(map[string]struct{}) {}

func (n *filterTextNode) collectSearchMeta(meta *searchFilterMeta) {
	if meta.text == nil {
		t := n.query
		meta.text = &t
	}
}

func (n *filterTextNode) explainInto(b *strings.Builder, indent int) {
	mqWriteIndent(b, indent)
	fmt.Fprintf(b, "$text: %q", n.query.Search)
	if n.query.Language != "" {
		fmt.Fprintf(b, " language=%q", n.query.Language)
	}
	if n.query.CaseSensitive {
		b.WriteString(" caseSensitive")
	}
	if n.query.DiacriticSensitive {
		b.WriteString(" diacriticSensitive")
	}
	b.WriteByte('\n')
}

func mqParseTextFilter(v core.Value) (*filterTextNode, error) {
	if v.Kind != core.KindDocument {
		return nil, mqValidation("$text requires a document, got %s", v.TypeName())
	}
	allowed := map[string]bool{"$search": true, "$language": true, "$caseSensitive": true, "$diacriticSensitive": true}
	seen := make(map[string]bool, len(v.Doc))
	q := TextSearchQuery{}
	haveSearch := false
	for _, f := range v.Doc {
		if !allowed[f.Key] {
			return nil, mqValidation("unsupported $text option %q", f.Key)
		}
		if seen[f.Key] {
			return nil, mqValidation("duplicate $text option %q", f.Key)
		}
		seen[f.Key] = true
		switch f.Key {
		case "$search":
			if f.Value.Kind != core.KindString {
				return nil, mqValidation("$text $search must be a string, got %s", f.Value.TypeName())
			}
			if strings.TrimSpace(f.Value.Str) == "" {
				return nil, mqValidation("$text $search must not be empty")
			}
			q.Search = f.Value.Str
			haveSearch = true
		case "$language":
			if f.Value.Kind != core.KindString {
				return nil, mqValidation("$text $language must be a string, got %s", f.Value.TypeName())
			}
			if strings.TrimSpace(f.Value.Str) == "" {
				return nil, mqValidation("$text $language must not be empty")
			}
			q.Language = f.Value.Str
		case "$caseSensitive":
			if f.Value.Kind != core.KindBool {
				return nil, mqValidation("$text $caseSensitive must be a boolean, got %s", f.Value.TypeName())
			}
			q.CaseSensitive = f.Value.Bool
		case "$diacriticSensitive":
			if f.Value.Kind != core.KindBool {
				return nil, mqValidation("$text $diacriticSensitive must be a boolean, got %s", f.Value.TypeName())
			}
			q.DiacriticSensitive = f.Value.Bool
		}
	}
	if !haveSearch {
		return nil, mqValidation("$text requires $search")
	}
	clauses, err := parseTextSearchQuery(q.Search, q.CaseSensitive, q.DiacriticSensitive)
	if err != nil {
		return nil, err
	}
	q.clauses = clauses
	return &filterTextNode{query: q}, nil
}

func parseTextSearchQuery(s string, caseSensitive, diacriticSensitive bool) ([]textClause, error) {
	var clauses []textClause
	r := []rune(s)
	for i := 0; i < len(r); {
		for i < len(r) && unicode.IsSpace(r[i]) {
			i++
		}
		if i >= len(r) {
			break
		}
		negate := false
		if r[i] == '-' {
			negate = true
			i++
			if i >= len(r) || unicode.IsSpace(r[i]) {
				return nil, mqValidation("$text $search has a dangling '-' negation")
			}
		}
		var raw string
		if r[i] == '"' {
			i++
			var b strings.Builder
			closed := false
			for i < len(r) {
				if r[i] == '\\' && i+1 < len(r) {
					b.WriteRune(r[i+1])
					i += 2
					continue
				}
				if r[i] == '"' {
					i++
					closed = true
					break
				}
				b.WriteRune(r[i])
				i++
			}
			if !closed {
				return nil, mqValidation("$text $search has an unterminated quoted phrase")
			}
			raw = b.String()
		} else {
			var b strings.Builder
			for i < len(r) && !unicode.IsSpace(r[i]) {
				if r[i] == '"' {
					return nil, mqValidation("$text $search has an unexpected quote")
				}
				b.WriteRune(r[i])
				i++
			}
			raw = b.String()
		}
		tokens := tokenizeSearchText(raw, caseSensitive, diacriticSensitive)
		if len(tokens) == 0 {
			return nil, mqValidation("$text $search term %q contains no searchable characters", raw)
		}
		clauses = append(clauses, textClause{negate: negate, tokens: tokens})
	}
	if len(clauses) == 0 {
		return nil, mqValidation("$text $search must contain at least one term")
	}
	return clauses, nil
}

func tokenizeSearchText(s string, caseSensitive, diacriticSensitive bool) []string {
	if !diacriticSensitive {
		// Strip combining marks after canonical decomposition: "café" -> "cafe".
		decomposed := norm.NFD.String(s)
		var b strings.Builder
		b.Grow(len(decomposed))
		for _, r := range decomposed {
			if unicode.Is(unicode.Mn, r) {
				continue
			}
			b.WriteRune(r)
		}
		s = b.String()
	}
	var tokens []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() == 0 {
			return
		}
		tok := cur.String()
		if !caseSensitive {
			tok = strings.ToLower(tok)
		}
		tokens = append(tokens, tok)
		cur.Reset()
	}
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.Is(unicode.Mark, r) {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return tokens
}

func collectTextChunks(v core.Value, chunks *[][]string, caseSensitive, diacriticSensitive bool) {
	switch v.Kind {
	case core.KindString:
		toks := tokenizeSearchText(v.Str, caseSensitive, diacriticSensitive)
		if len(toks) > 0 {
			*chunks = append(*chunks, toks)
		}
	case core.KindDocument:
		for _, f := range v.Doc {
			collectTextChunks(f.Value, chunks, caseSensitive, diacriticSensitive)
		}
	case core.KindArray:
		for _, e := range v.Array {
			collectTextChunks(e, chunks, caseSensitive, diacriticSensitive)
		}
	}
}

func containsTokenSequence(tokens, want []string) bool {
	if len(want) == 0 || len(want) > len(tokens) {
		return false
	}
	for i := 0; i+len(want) <= len(tokens); i++ {
		ok := true
		for j := range want {
			if tokens[i+j] != want[j] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// --- geo parsing ---

const earthRadiusMeters = 6378137.0

type geoPoint struct {
	Lon, Lat float64
}

type geoShape struct {
	kind       string
	point      *geoPoint
	points     []geoPoint   // MultiPoint
	lines      [][]geoPoint // LineString (1) / MultiLineString (n)
	polygons   [][][]geoPoint
	geometries []geoShape
}

type geoRegion struct {
	kind     string // "geometry", "box", "polygon", "center", "centerSphere"
	geometry *geoShape
	boxMin   geoPoint
	boxMax   geoPoint
	polygon  []geoPoint
	center   geoPoint
	radius   float64 // degrees for center, meters for centerSphere
}

func geoValidation(format string, args ...any) error { return mqValidation(format, args...) }

func geoNumber(v core.Value, what string) (float64, error) {
	f, ok := mqFloat64(v)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, geoValidation("%s must be a finite number, got %s", what, v.TypeName())
	}
	return f, nil
}

func geoCoord(v core.Value, what string) (geoPoint, error) {
	if v.Kind != core.KindArray || len(v.Array) < 2 {
		return geoPoint{}, geoValidation("%s must be a coordinate array [lon, lat]", what)
	}
	lon, err := geoNumber(v.Array[0], what+" longitude")
	if err != nil {
		return geoPoint{}, err
	}
	lat, err := geoNumber(v.Array[1], what+" latitude")
	if err != nil {
		return geoPoint{}, err
	}
	if lon < -180 || lon > 180 {
		return geoPoint{}, geoValidation("%s longitude %v is out of range [-180, 180]", what, lon)
	}
	if lat < -90 || lat > 90 {
		return geoPoint{}, geoValidation("%s latitude %v is out of range [-90, 90]", what, lat)
	}
	return geoPoint{Lon: lon, Lat: lat}, nil
}

func geoCoordList(v core.Value, minLen int, what string, closed bool) ([]geoPoint, error) {
	if v.Kind != core.KindArray {
		return nil, geoValidation("%s must be an array of coordinates", what)
	}
	if len(v.Array) < minLen {
		return nil, geoValidation("%s requires at least %d coordinates", what, minLen)
	}
	out := make([]geoPoint, len(v.Array))
	for i, e := range v.Array {
		p, err := geoCoord(e, fmt.Sprintf("%s[%d]", what, i))
		if err != nil {
			return nil, err
		}
		out[i] = p
	}
	if closed && len(out) > 0 && (out[0].Lon != out[len(out)-1].Lon || out[0].Lat != out[len(out)-1].Lat) {
		return nil, geoValidation("%s linear ring must be closed (first and last positions equal)", what)
	}
	return out, nil
}

func parseGeoJSON(v core.Value, depth int) (geoShape, error) {
	if depth > 16 {
		return geoShape{}, geoValidation("GeoJSON geometry nesting exceeds limit")
	}
	if v.Kind != core.KindDocument {
		return geoShape{}, geoValidation("GeoJSON geometry must be a document, got %s", v.TypeName())
	}
	tv, ok := codec.Get(v.Doc, "type")
	if !ok || tv.Kind != core.KindString || tv.Str == "" {
		return geoShape{}, geoValidation("GeoJSON geometry requires a string type")
	}
	typ := tv.Str
	switch typ {
	case "GeometryCollection":
		gv, ok := codec.Get(v.Doc, "geometries")
		if !ok || gv.Kind != core.KindArray {
			return geoShape{}, geoValidation("GeometryCollection requires a geometries array")
		}
		if _, hasCoords := codec.Get(v.Doc, "coordinates"); hasCoords {
			return geoShape{}, geoValidation("GeometryCollection must not have coordinates")
		}
		shape := geoShape{kind: typ}
		for i, e := range gv.Array {
			sub, err := parseGeoJSON(e, depth+1)
			if err != nil {
				return geoShape{}, err
			}
			_ = i
			shape.geometries = append(shape.geometries, sub)
		}
		return shape, nil
	}
	cv, ok := codec.Get(v.Doc, "coordinates")
	if !ok {
		return geoShape{}, geoValidation("GeoJSON %s requires coordinates", typ)
	}
	if _, hasGeoms := codec.Get(v.Doc, "geometries"); hasGeoms {
		return geoShape{}, geoValidation("GeoJSON %s must not have geometries", typ)
	}
	switch typ {
	case "Point":
		p, err := geoCoord(cv, "Point coordinates")
		if err != nil {
			return geoShape{}, err
		}
		return geoShape{kind: typ, point: &p}, nil
	case "MultiPoint":
		pts, err := geoCoordList(cv, 1, "MultiPoint coordinates", false)
		if err != nil {
			return geoShape{}, err
		}
		return geoShape{kind: typ, points: pts}, nil
	case "LineString":
		line, err := geoCoordList(cv, 2, "LineString coordinates", false)
		if err != nil {
			return geoShape{}, err
		}
		return geoShape{kind: typ, lines: [][]geoPoint{line}}, nil
	case "MultiLineString":
		if cv.Kind != core.KindArray || len(cv.Array) == 0 {
			return geoShape{}, geoValidation("MultiLineString coordinates must be a non-empty array of line strings")
		}
		shape := geoShape{kind: typ}
		for i, e := range cv.Array {
			line, err := geoCoordList(e, 2, fmt.Sprintf("MultiLineString[%d]", i), false)
			if err != nil {
				return geoShape{}, err
			}
			shape.lines = append(shape.lines, line)
		}
		return shape, nil
	case "Polygon":
		rings, err := parseGeoPolygonCoords(cv, "Polygon")
		if err != nil {
			return geoShape{}, err
		}
		return geoShape{kind: typ, polygons: [][][]geoPoint{rings}}, nil
	case "MultiPolygon":
		if cv.Kind != core.KindArray || len(cv.Array) == 0 {
			return geoShape{}, geoValidation("MultiPolygon coordinates must be a non-empty array of polygons")
		}
		shape := geoShape{kind: typ}
		for i, e := range cv.Array {
			rings, err := parseGeoPolygonCoords(e, fmt.Sprintf("MultiPolygon[%d]", i))
			if err != nil {
				return geoShape{}, err
			}
			shape.polygons = append(shape.polygons, rings)
		}
		return shape, nil
	default:
		return geoShape{}, geoValidation("unsupported GeoJSON geometry type %q", typ)
	}
}

func parseGeoPolygonCoords(v core.Value, what string) ([][]geoPoint, error) {
	if v.Kind != core.KindArray || len(v.Array) == 0 {
		return nil, geoValidation("%s coordinates must be a non-empty array of linear rings", what)
	}
	var rings [][]geoPoint
	for i, e := range v.Array {
		ring, err := geoCoordList(e, 4, fmt.Sprintf("%s ring[%d]", what, i), true)
		if err != nil {
			return nil, err
		}
		rings = append(rings, ring)
	}
	return rings, nil
}

func parseGeoOperatorValue(op string, v core.Value, pathStr string) (fieldPredicate, *GeoPredicateInfo, error) {
	switch op {
	case "$near", "$nearSphere":
		return parseGeoNear(op, v, pathStr, 0, 0, false, false)
	case "$geoWithin":
		return parseGeoWithin(v, pathStr)
	case "$geoIntersects":
		return parseGeoIntersects(v, pathStr)
	default:
		return fieldPredicate{}, nil, geoValidation("unknown geospatial operator %s", op)
	}
}

func parseGeoNear(op string, v core.Value, pathStr string, sibMin, sibMax float64, hasSibMin, hasSibMax bool) (fieldPredicate, *GeoPredicateInfo, error) {
	var center geoPoint
	var maxDist, minDist float64
	hasMax, hasMin := hasSibMax, hasSibMin
	maxDist, minDist = sibMax, sibMin
	if v.Kind == core.KindArray {
		p, err := geoCoord(v, op)
		if err != nil {
			return fieldPredicate{}, nil, err
		}
		center = p
	} else if v.Kind == core.KindDocument {
		allowed := map[string]bool{"$geometry": true, "$maxDistance": true, "$minDistance": true}
		seen := map[string]bool{}
		for _, f := range v.Doc {
			if !allowed[f.Key] {
				return fieldPredicate{}, nil, geoValidation("unsupported geospatial option %q for %s", f.Key, op)
			}
			if seen[f.Key] {
				return fieldPredicate{}, nil, geoValidation("duplicate geospatial option %q for %s", f.Key, op)
			}
			seen[f.Key] = true
		}
		gv, ok := codec.Get(v.Doc, "$geometry")
		if !ok {
			return fieldPredicate{}, nil, geoValidation("%s requires $geometry or a coordinate array", op)
		}
		shape, err := parseGeoJSON(gv, 0)
		if err != nil {
			return fieldPredicate{}, nil, err
		}
		if shape.kind != "Point" || shape.point == nil {
			return fieldPredicate{}, nil, geoValidation("%s $geometry must be a Point", op)
		}
		center = *shape.point
		if mv, ok := codec.Get(v.Doc, "$maxDistance"); ok {
			if hasSibMax {
				return fieldPredicate{}, nil, geoValidation("%s has $maxDistance both inside and beside the operand", op)
			}
			val, err := geoNumber(mv, "$maxDistance")
			if err != nil {
				return fieldPredicate{}, nil, err
			}
			if val < 0 {
				return fieldPredicate{}, nil, geoValidation("$maxDistance must be non-negative")
			}
			maxDist, hasMax = val, true
		}
		if mv, ok := codec.Get(v.Doc, "$minDistance"); ok {
			if hasSibMin {
				return fieldPredicate{}, nil, geoValidation("%s has $minDistance both inside and beside the operand", op)
			}
			val, err := geoNumber(mv, "$minDistance")
			if err != nil {
				return fieldPredicate{}, nil, err
			}
			if val < 0 {
				return fieldPredicate{}, nil, geoValidation("$minDistance must be non-negative")
			}
			minDist, hasMin = val, true
		}
	} else {
		return fieldPredicate{}, nil, geoValidation("%s requires a coordinate array or geometry document, got %s", op, v.TypeName())
	}
	if hasMin && hasMax && minDist > maxDist {
		return fieldPredicate{}, nil, geoValidation("$minDistance %v exceeds $maxDistance %v", minDist, maxDist)
	}
	info := &GeoPredicateInfo{
		Field: pathStr, Operator: op, RequiresIndex: true,
		MinDistance: minDist, MaxDistance: maxDist, HasMin: hasMin, HasMax: hasMax,
		center: center, hasCenter: true,
	}
	pred := fieldPredicate{
		name:    op,
		geo:     info,
		explain: fmt.Sprintf("%s [%v,%v]", op, center.Lon, center.Lat),
	}
	pred.fn = func(vals []core.Value) (bool, error) {
		best, found := math.Inf(1), false
		for _, val := range vals {
			for _, shape := range extractGeoShapes(val) {
				d := shapeDistanceMeters(shape, center)
				if d < best {
					best = d
				}
				found = true
			}
		}
		if !found {
			return false, nil
		}
		if hasMax && best > maxDist {
			return false, nil
		}
		if hasMin && best < minDist {
			return false, nil
		}
		return true, nil
	}
	if hasMax {
		pred.explain += fmt.Sprintf(" $maxDistance=%v", maxDist)
	}
	if hasMin {
		pred.explain += fmt.Sprintf(" $minDistance=%v", minDist)
	}
	return pred, info, nil
}

func parseGeoWithin(v core.Value, pathStr string) (fieldPredicate, *GeoPredicateInfo, error) {
	if v.Kind != core.KindDocument {
		return fieldPredicate{}, nil, geoValidation("$geoWithin requires a document, got %s", v.TypeName())
	}
	if len(v.Doc) != 1 {
		return fieldPredicate{}, nil, geoValidation("$geoWithin requires exactly one of $geometry, $box, $polygon, $center, $centerSphere")
	}
	key, val := v.Doc[0].Key, v.Doc[0].Value
	region := &geoRegion{}
	switch key {
	case "$geometry":
		shape, err := parseGeoJSON(val, 0)
		if err != nil {
			return fieldPredicate{}, nil, err
		}
		if shape.kind != "Polygon" && shape.kind != "MultiPolygon" {
			return fieldPredicate{}, nil, geoValidation("$geoWithin $geometry must be a Polygon or MultiPolygon")
		}
		region.kind, region.geometry = "geometry", &shape
	case "$box":
		if val.Kind != core.KindArray || len(val.Array) != 2 {
			return fieldPredicate{}, nil, geoValidation("$box requires [[minLon,minLat],[maxLon,maxLat]]")
		}
		minP, err := geoCoord(val.Array[0], "$box lower-left")
		if err != nil {
			return fieldPredicate{}, nil, err
		}
		maxP, err := geoCoord(val.Array[1], "$box upper-right")
		if err != nil {
			return fieldPredicate{}, nil, err
		}
		if minP.Lon > maxP.Lon || minP.Lat > maxP.Lat {
			return fieldPredicate{}, nil, geoValidation("$box lower-left must be <= upper-right")
		}
		region.kind, region.boxMin, region.boxMax = "box", minP, maxP
	case "$polygon":
		ring, err := geoCoordList(val, 3, "$polygon", false)
		if err != nil {
			return fieldPredicate{}, nil, err
		}
		// Mongo $polygon does not require explicit closure; close it internally.
		if len(ring) > 0 && (ring[0].Lon != ring[len(ring)-1].Lon || ring[0].Lat != ring[len(ring)-1].Lat) {
			ring = append(ring, ring[0])
		}
		region.kind, region.polygon = "polygon", ring
	case "$center", "$centerSphere":
		if val.Kind != core.KindArray || len(val.Array) != 2 {
			return fieldPredicate{}, nil, geoValidation("%s requires [[lon,lat], radius]", key)
		}
		center, err := geoCoord(val.Array[0], key+" center")
		if err != nil {
			return fieldPredicate{}, nil, err
		}
		rad, err := geoNumber(val.Array[1], key+" radius")
		if err != nil {
			return fieldPredicate{}, nil, err
		}
		if rad < 0 {
			return fieldPredicate{}, nil, geoValidation("%s radius must be non-negative", key)
		}
		region.kind, region.center, region.radius = "center", center, rad
		if key == "$centerSphere" {
			region.kind = "centerSphere"
			region.radius = rad * earthRadiusMeters
		}
	default:
		return fieldPredicate{}, nil, geoValidation("unsupported $geoWithin option %q", key)
	}
	info := &GeoPredicateInfo{Field: pathStr, Operator: "$geoWithin", RequiresIndex: false, region: region}
	pred := fieldPredicate{name: "$geoWithin", geo: info, explain: "$geoWithin " + key}
	pred.fn = func(vals []core.Value) (bool, error) {
		found := false
		for _, val := range vals {
			for _, shape := range extractGeoShapes(val) {
				found = true
				if region.containsShape(shape) {
					return true, nil
				}
			}
		}
		_ = found
		return false, nil
	}
	return pred, info, nil
}

func parseGeoIntersects(v core.Value, pathStr string) (fieldPredicate, *GeoPredicateInfo, error) {
	if v.Kind != core.KindDocument || len(v.Doc) != 1 || v.Doc[0].Key != "$geometry" {
		return fieldPredicate{}, nil, geoValidation("$geoIntersects requires a document with only $geometry")
	}
	shape, err := parseGeoJSON(v.Doc[0].Value, 0)
	if err != nil {
		return fieldPredicate{}, nil, err
	}
	region := &geoRegion{kind: "geometry", geometry: &shape}
	info := &GeoPredicateInfo{Field: pathStr, Operator: "$geoIntersects", RequiresIndex: true, region: region}
	pred := fieldPredicate{name: "$geoIntersects", geo: info, explain: "$geoIntersects " + shape.kind}
	pred.fn = func(vals []core.Value) (bool, error) {
		for _, val := range vals {
			for _, g := range extractGeoShapes(val) {
				if region.intersectsShape(g) {
					return true, nil
				}
			}
		}
		return false, nil
	}
	return pred, info, nil
}

// extractGeoShapes converts a stored field value into one or more geometries.
// Supported forms: GeoJSON geometry documents and legacy [lon, lat] coordinate
// arrays (including arrays of either). Invalid values yield no shapes so they
// simply do not match geo predicates (non-indexed fallback semantics).
func extractGeoShapes(v core.Value) []geoShape {
	switch v.Kind {
	case core.KindDocument:
		shape, err := parseGeoJSON(v, 0)
		if err != nil {
			return nil
		}
		return []geoShape{shape}
	case core.KindArray:
		if p, err := geoCoord(v, "coordinate"); err == nil {
			return []geoShape{{kind: "Point", point: &p}}
		}
		var out []geoShape
		for _, e := range v.Array {
			out = append(out, extractGeoShapes(e)...)
		}
		return out
	default:
		return nil
	}
}

func (s geoShape) allPoints() []geoPoint {
	switch s.kind {
	case "Point":
		if s.point != nil {
			return []geoPoint{*s.point}
		}
	case "MultiPoint":
		return append([]geoPoint(nil), s.points...)
	case "LineString", "MultiLineString":
		var out []geoPoint
		for _, l := range s.lines {
			out = append(out, l...)
		}
		return out
	case "Polygon", "MultiPolygon":
		var out []geoPoint
		for _, poly := range s.polygons {
			for _, ring := range poly {
				out = append(out, ring...)
			}
		}
		return out
	case "GeometryCollection":
		var out []geoPoint
		for _, g := range s.geometries {
			out = append(out, g.allPoints()...)
		}
		return out
	}
	return nil
}

func (s geoShape) allSegments() [][2]geoPoint {
	var out [][2]geoPoint
	addLine := func(l []geoPoint) {
		for i := 0; i+1 < len(l); i++ {
			out = append(out, [2]geoPoint{l[i], l[i+1]})
		}
	}
	switch s.kind {
	case "LineString", "MultiLineString":
		for _, l := range s.lines {
			addLine(l)
		}
	case "Polygon", "MultiPolygon":
		for _, poly := range s.polygons {
			for _, ring := range poly {
				addLine(ring)
			}
		}
	case "GeometryCollection":
		for _, g := range s.geometries {
			out = append(out, g.allSegments()...)
		}
	}
	return out
}

func (s geoShape) containsPoint(p geoPoint) bool {
	switch s.kind {
	case "Point":
		return s.point != nil && s.point.Lon == p.Lon && s.point.Lat == p.Lat
	case "MultiPoint":
		for _, q := range s.points {
			if q.Lon == p.Lon && q.Lat == p.Lat {
				return true
			}
		}
	case "LineString", "MultiLineString":
		for _, seg := range s.allSegments() {
			if pointOnSegment(p, seg[0], seg[1]) {
				return true
			}
		}
	case "Polygon", "MultiPolygon":
		for _, poly := range s.polygons {
			if polygonContains(p, poly) {
				return true
			}
		}
	case "GeometryCollection":
		for _, g := range s.geometries {
			if g.containsPoint(p) {
				return true
			}
		}
	}
	return false
}

func (r *geoRegion) containsPoint(p geoPoint) bool {
	if r == nil {
		return false
	}
	switch r.kind {
	case "geometry":
		return r.geometry != nil && r.geometry.containsPoint(p)
	case "box":
		return p.Lon >= r.boxMin.Lon && p.Lon <= r.boxMax.Lon && p.Lat >= r.boxMin.Lat && p.Lat <= r.boxMax.Lat
	case "polygon":
		return polygonContains(p, [][]geoPoint{r.polygon})
	case "center":
		dx := wrapLon(p.Lon - r.center.Lon)
		dy := p.Lat - r.center.Lat
		return math.Hypot(dx, dy) <= r.radius
	case "centerSphere":
		return geoDistanceMeters(r.center, p) <= r.radius
	}
	return false
}

func (r *geoRegion) containsShape(s geoShape) bool {
	if r == nil {
		return false
	}
	pts := s.allPoints()
	if len(pts) == 0 {
		return false
	}
	for _, p := range pts {
		if !r.containsPoint(p) {
			return false
		}
	}
	// Also check segment midpoints so non-convex regions do not accept an edge
	// leaving and re-entering the region.
	for _, seg := range s.allSegments() {
		mid := geoPoint{Lon: (seg[0].Lon + seg[1].Lon) / 2, Lat: (seg[0].Lat + seg[1].Lat) / 2}
		if !r.containsPoint(mid) {
			return false
		}
	}
	return true
}

func (r *geoRegion) intersectsShape(s geoShape) bool {
	if r == nil {
		return false
	}
	for _, p := range s.allPoints() {
		if r.containsPoint(p) {
			return true
		}
	}
	// If the query region is a geometry, also test the reverse direction
	// (stored polygon containing the query geometry).
	if r.kind == "geometry" && r.geometry != nil {
		for _, p := range r.geometry.allPoints() {
			if s.containsPoint(p) {
				return true
			}
		}
		if shapesIntersectEdges(s, *r.geometry) {
			return true
		}
	}
	if r.kind == "box" || r.kind == "polygon" {
		var ring [][]geoPoint
		if r.kind == "box" {
			ring = [][]geoPoint{{
				r.boxMin,
				{Lon: r.boxMax.Lon, Lat: r.boxMin.Lat},
				r.boxMax,
				{Lon: r.boxMin.Lon, Lat: r.boxMax.Lat},
				r.boxMin,
			}}
		} else {
			ring = [][]geoPoint{r.polygon}
		}
		regionShape := geoShape{kind: "Polygon", polygons: [][][]geoPoint{ring}}
		if shapesIntersectEdges(s, regionShape) {
			return true
		}
		// Query region vertex inside stored polygon.
		for _, p := range regionShape.allPoints() {
			if s.containsPoint(p) {
				return true
			}
		}
	}
	return false
}

func shapesIntersectEdges(a, b geoShape) bool {
	for _, sa := range a.allSegments() {
		for _, sb := range b.allSegments() {
			if segmentsIntersect(sa[0], sa[1], sb[0], sb[1]) {
				return true
			}
		}
	}
	return false
}

func shapeDistanceMeters(s geoShape, q geoPoint) float64 {
	if len(s.allPoints()) == 0 {
		return math.Inf(1)
	}
	if s.containsPoint(q) {
		return 0
	}
	best := math.Inf(1)
	for _, p := range s.allPoints() {
		if d := geoDistanceMeters(p, q); d < best {
			best = d
		}
	}
	// Account for edges between vertices using a local equirectangular
	// projection around the query point.
	for _, seg := range s.allSegments() {
		if d := pointSegmentMeters(q, seg[0], seg[1]); d < best {
			best = d
		}
	}
	return best
}

func wrapLon(d float64) float64 {
	for d > 180 {
		d -= 360
	}
	for d < -180 {
		d += 360
	}
	return d
}

func geoDistanceMeters(a, b geoPoint) float64 {
	const rad = math.Pi / 180
	lat1 := a.Lat * rad
	lat2 := b.Lat * rad
	dLat := (b.Lat - a.Lat) * rad
	dLon := wrapLon(b.Lon-a.Lon) * rad
	h := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1)*math.Cos(lat2)*math.Sin(dLon/2)*math.Sin(dLon/2)
	if h > 1 {
		h = 1
	}
	return 2 * earthRadiusMeters * math.Asin(math.Sqrt(h))
}

func pointSegmentMeters(p, a, b geoPoint) float64 {
	// Project into a local plane centered at p; accurate for short segments and
	// a safe approximation otherwise.
	cosLat := math.Cos(p.Lat * math.Pi / 180)
	scaleX := (math.Pi / 180) * earthRadiusMeters * math.Max(cosLat, 1e-9)
	scaleY := (math.Pi / 180) * earthRadiusMeters
	ax, ay := wrapLon(a.Lon-p.Lon)*scaleX, (a.Lat-p.Lat)*scaleY
	bx, by := wrapLon(b.Lon-p.Lon)*scaleX, (b.Lat-p.Lat)*scaleY
	dx, dy := bx-ax, by-ay
	den := dx*dx + dy*dy
	t := 0.0
	if den > 0 {
		t = -(ax*dx + ay*dy) / den
		if t < 0 {
			t = 0
		} else if t > 1 {
			t = 1
		}
	}
	cx, cy := ax+t*dx, ay+t*dy
	return math.Hypot(cx, cy)
}

func pointOnSegment(p, a, b geoPoint) bool {
	cross := (p.Lat-a.Lat)*(b.Lon-a.Lon) - (p.Lon-a.Lon)*(b.Lat-a.Lat)
	if math.Abs(cross) > 1e-9 {
		return false
	}
	return p.Lon >= math.Min(a.Lon, b.Lon)-1e-9 && p.Lon <= math.Max(a.Lon, b.Lon)+1e-9 &&
		p.Lat >= math.Min(a.Lat, b.Lat)-1e-9 && p.Lat <= math.Max(a.Lat, b.Lat)+1e-9
}

func segmentsIntersect(a, b, c, d geoPoint) bool {
	o1 := orient(a, b, c)
	o2 := orient(a, b, d)
	o3 := orient(c, d, a)
	o4 := orient(c, d, b)
	if ((o1 > 0 && o2 < 0) || (o1 < 0 && o2 > 0)) && ((o3 > 0 && o4 < 0) || (o3 < 0 && o4 > 0)) {
		return true
	}
	if o1 == 0 && pointOnSegment(c, a, b) {
		return true
	}
	if o2 == 0 && pointOnSegment(d, a, b) {
		return true
	}
	if o3 == 0 && pointOnSegment(a, c, d) {
		return true
	}
	if o4 == 0 && pointOnSegment(b, c, d) {
		return true
	}
	return false
}

func orient(a, b, c geoPoint) float64 {
	return (b.Lon-a.Lon)*(c.Lat-a.Lat) - (b.Lat-a.Lat)*(c.Lon-a.Lon)
}

// polygonContains tests a point against a polygon (outer ring + optional holes)
// with ray casting and antimeridian normalization.
func polygonContains(p geoPoint, rings [][]geoPoint) bool {
	if len(rings) == 0 || len(rings[0]) < 3 {
		return false
	}
	adj := func(q geoPoint, refLon float64) geoPoint {
		return geoPoint{Lon: refLon + wrapLon(q.Lon-refLon), Lat: q.Lat}
	}
	ref := rings[0][0].Lon
	p = adj(p, ref)
	inRing := func(ring []geoPoint) bool {
		inside := false
		for i := 0; i+1 < len(ring); i++ {
			a, b := adj(ring[i], ref), adj(ring[i+1], ref)
			if pointOnSegment(p, a, b) {
				return true
			}
			if (a.Lat > p.Lat) != (b.Lat > p.Lat) {
				x := a.Lon + (p.Lat-a.Lat)*(b.Lon-a.Lon)/(b.Lat-a.Lat)
				if p.Lon < x {
					inside = !inside
				}
			}
		}
		return inside
	}
	if !inRing(rings[0]) {
		return false
	}
	for _, hole := range rings[1:] {
		if inRing(hole) {
			return false
		}
	}
	return true
}
