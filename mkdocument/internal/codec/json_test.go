package codec

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func jsonFixture() core.Document {
	oid, _ := core.ParseObjectID("0123456789abcdef01234567")
	dec, _ := core.ParseDecimal128("12345.6789")
	return core.Document{
		{Key: "null", Value: core.Value{Kind: core.KindNull}},
		{Key: "bool", Value: core.Value{Kind: core.KindBool, Bool: true}},
		{Key: "i32", Value: core.Value{Kind: core.KindInt32, Int32: -42}},
		{Key: "i64", Value: core.Value{Kind: core.KindInt64, Int64: 9223372036854775807}},
		{Key: "dbl", Value: core.Value{Kind: core.KindDouble, Double: 1.5}},
		{Key: "nan", Value: core.Value{Kind: core.KindDouble, Double: math.NaN()}},
		{Key: "inf", Value: core.Value{Kind: core.KindDouble, Double: math.Inf(-1)}},
		{Key: "negzero", Value: core.Value{Kind: core.KindDouble, Double: math.Copysign(0, -1)}},
		{Key: "dec", Value: core.Value{Kind: core.KindDecimal128, Decimal: dec}},
		{Key: "str", Value: core.Value{Kind: core.KindString, Str: "hello \"world\"\n"}},
		{Key: "oid", Value: core.Value{Kind: core.KindObjectIDValue, OID: oid}},
		{Key: "date", Value: core.Value{Kind: core.KindDateTime, TimeMs: 1700000000123}},
		{Key: "bin", Value: core.Value{Kind: core.KindBinary, Bytes: []byte{1, 2, 3, 0xff}, Subtype: 4}},
		{Key: "regex", Value: core.Value{Kind: core.KindRegex, Regex: "^a.*b$", RegexOptions: "im"}},
		{Key: "ts", Value: core.Value{Kind: core.KindTimestamp, Timestamp: uint64(123)<<32 | 456}},
		{Key: "min", Value: core.Value{Kind: core.KindMinKey}},
		{Key: "max", Value: core.Value{Kind: core.KindMaxKey}},
		{Key: "arr", Value: core.Value{Kind: core.KindArray, Array: []core.Value{
			{Kind: core.KindInt32, Int32: 1},
			{Kind: core.KindString, Str: "two"},
			{Kind: core.KindDocument, Doc: core.Document{{Key: "nested", Value: core.Value{Kind: core.KindNull}}}},
		}}},
		{Key: "obj", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "z", Value: core.Value{Kind: core.KindInt32, Int32: 2}},
			{Key: "a", Value: core.Value{Kind: core.KindString, Str: "first-order"}},
		}}},
	}
}

func valueEqualExact(a, b core.Value) bool {
	if a.Kind != b.Kind {
		return false
	}
	switch a.Kind {
	case core.KindNull, core.KindMinKey, core.KindMaxKey:
		return true
	case core.KindBool:
		return a.Bool == b.Bool
	case core.KindInt32:
		return a.Int32 == b.Int32
	case core.KindInt64:
		return a.Int64 == b.Int64
	case core.KindDouble:
		if math.IsNaN(a.Double) && math.IsNaN(b.Double) {
			return true
		}
		return math.Float64bits(a.Double) == math.Float64bits(b.Double)
	case core.KindDecimal128:
		return a.Decimal == b.Decimal
	case core.KindString:
		return a.Str == b.Str
	case core.KindObjectIDValue:
		return a.OID == b.OID
	case core.KindDateTime:
		return a.TimeMs == b.TimeMs
	case core.KindBinary:
		return a.Subtype == b.Subtype && string(a.Bytes) == string(b.Bytes)
	case core.KindRegex:
		return a.Regex == b.Regex && a.RegexOptions == b.RegexOptions
	case core.KindTimestamp:
		return a.Timestamp == b.Timestamp
	case core.KindArray:
		if len(a.Array) != len(b.Array) {
			return false
		}
		for i := range a.Array {
			if !valueEqualExact(a.Array[i], b.Array[i]) {
				return false
			}
		}
		return true
	case core.KindDocument:
		if len(a.Doc) != len(b.Doc) {
			return false
		}
		for i := range a.Doc {
			if a.Doc[i].Key != b.Doc[i].Key || !valueEqualExact(a.Doc[i].Value, b.Doc[i].Value) {
				return false
			}
		}
		return true
	}
	return false
}

func TestJSONRoundTripAllBSONTypesBothModes(t *testing.T) {
	doc := jsonFixture()
	for _, mode := range []struct {
		name string
		enc  func(core.Document) (string, error)
	}{
		{"relaxed", ToRelaxedJSON},
		{"extended", ToExtendedJSON},
	} {
		text, err := mode.enc(doc)
		if err != nil {
			t.Fatalf("%s encode: %v", mode.name, err)
		}
		got, err := FromJSON(text)
		if err != nil {
			t.Fatalf("%s decode: %v\njson=%s", mode.name, err, text)
		}
		if len(got) != len(doc) {
			t.Fatalf("%s field count %d != %d", mode.name, len(got), len(doc))
		}
		for i := range doc {
			if got[i].Key != doc[i].Key {
				t.Fatalf("%s field order changed at %d: %q != %q", mode.name, i, got[i].Key, doc[i].Key)
			}
			if !valueEqualExact(got[i].Value, doc[i].Value) {
				t.Fatalf("%s value mismatch for %s: got=%+v want=%+v", mode.name, doc[i].Key, got[i].Value, doc[i].Value)
			}
		}
	}
}

func TestJSONFieldOrderAndTypedShapes(t *testing.T) {
	doc := core.Document{
		{Key: "z", Value: core.Value{Kind: core.KindInt32, Int32: 1}},
		{Key: "a", Value: core.Value{Kind: core.KindInt32, Int32: 2}},
		{Key: "m", Value: core.Value{Kind: core.KindInt32, Int32: 3}},
	}
	rel, err := ToRelaxedJSON(doc)
	if err != nil || rel != `{"z":1,"a":2,"m":3}` {
		t.Fatalf("relaxed = %s err=%v", rel, err)
	}
	ext, err := ToExtendedJSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ext, `{"$numberInt":"1"}`) || !strings.Contains(ext, `"z":{"$numberInt":"1"},"a":{"$numberInt":"2"}`) {
		t.Fatalf("extended numeric wrapper shape wrong: %s", ext)
	}
	if strings.Contains(ext, `$numberInt`) == false {
		t.Fatal("missing canonical wrapper")
	}
	// Relaxed date uses ISO string; canonical uses $numberLong.
	d := core.Document{{Key: "d", Value: core.Value{Kind: core.KindDateTime, TimeMs: 1700000000123}}}
	rel, _ = ToRelaxedJSON(d)
	if rel != `{"d":{"$date":"2023-11-14T22:13:20.123Z"}}` {
		t.Fatalf("relaxed date = %s", rel)
	}
	ext, _ = ToExtendedJSON(d)
	if ext != `{"d":{"$date":{"$numberLong":"1700000000123"}}}` {
		t.Fatalf("extended date = %s", ext)
	}
	parsed, err := time.Parse(time.RFC3339Nano, "2023-11-14T22:13:20.123Z")
	if err != nil || parsed.UnixMilli() != 1700000000123 {
		t.Fatal("test date constant wrong")
	}
}

func TestJSONExtendedInputForms(t *testing.T) {
	input := `{
		"oid":{"$oid":"0123456789abcdef01234567"},
		"date1":{"$date":"2023-11-14T22:13:20.123Z"},
		"date2":{"$date":{"$numberLong":"1700000000123"}},
		"long":{"$numberLong":"9223372036854775807"},
		"int":{"$numberInt":"-7"},
		"double":{"$numberDouble":"Infinity"},
		"dec":{"$numberDecimal":"12.50"},
		"bin":{"$binary":{"base64":"AQID","subType":"04"}},
		"regex":{"$regularExpression":{"pattern":"a+","options":"i"}},
		"legacyRegex":{"$regex":"b+","$options":"m"},
		"ts":{"$timestamp":{"t":123,"i":456}},
		"min":{"$minKey":1},
		"max":{"$maxKey":1},
		"null":null,
		"plain":1.25
	}`
	doc, err := FromJSON(input)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	get := func(k string) core.Value {
		v, ok := Get(doc, k)
		if !ok {
			t.Fatalf("missing field %s", k)
		}
		return v
	}
	if get("oid").Kind != core.KindObjectIDValue || get("oid").OID.Hex() != "0123456789abcdef01234567" {
		t.Fatalf("oid = %+v", get("oid"))
	}
	if get("date1").TimeMs != 1700000000123 || get("date2").TimeMs != 1700000000123 {
		t.Fatalf("dates = %+v %+v", get("date1"), get("date2"))
	}
	if get("long").Kind != core.KindInt64 || get("long").Int64 != math.MaxInt64 {
		t.Fatalf("long = %+v", get("long"))
	}
	if get("int").Kind != core.KindInt32 || get("int").Int32 != -7 {
		t.Fatalf("int = %+v", get("int"))
	}
	if !math.IsInf(get("double").Double, 1) {
		t.Fatalf("double = %+v", get("double"))
	}
	if get("dec").Kind != core.KindDecimal128 || get("dec").Decimal.String() != "12.50" {
		t.Fatalf("dec = %+v", get("dec"))
	}
	if get("bin").Kind != core.KindBinary || get("bin").Subtype != 4 || string(get("bin").Bytes) != string([]byte{1, 2, 3}) {
		t.Fatalf("bin = %+v", get("bin"))
	}
	if get("regex").Kind != core.KindRegex || get("regex").Regex != "a+" || get("regex").RegexOptions != "i" {
		t.Fatalf("regex = %+v", get("regex"))
	}
	if get("legacyRegex").Kind != core.KindRegex || get("legacyRegex").Regex != "b+" || get("legacyRegex").RegexOptions != "m" {
		t.Fatalf("legacyRegex = %+v", get("legacyRegex"))
	}
	if get("ts").Timestamp != uint64(123)<<32|456 {
		t.Fatalf("ts = %+v", get("ts"))
	}
	if get("min").Kind != core.KindMinKey || get("max").Kind != core.KindMaxKey || get("null").Kind != core.KindNull {
		t.Fatalf("special values wrong")
	}
	if get("plain").Kind != core.KindDouble || get("plain").Double != 1.25 {
		t.Fatalf("plain = %+v", get("plain"))
	}
	// Nested array with objects.
	doc2, err := FromJSON(`{"a":[1,{"b":2},[3]]}`)
	if err != nil || len(doc2) != 1 {
		t.Fatalf("nested parse: %+v %v", doc2, err)
	}
	// Empty object and empty array.
	if _, err := FromJSON(`{}`); err != nil {
		t.Fatal(err)
	}
	if doc3, err := FromJSON(`{"a":[]}`); err != nil {
		t.Fatal(err)
	} else if _, ok := Get(doc3, "a"); !ok {
		t.Fatal("array missing")
	}
}

func TestJSONInvalidInputErrors(t *testing.T) {
	bad := []string{
		``,
		`[]`,
		`"str"`,
		`{"a":}`,
		`{"a":1}{"b":2}`,
		`{"a":1} trailing`,
		`{"$oid":"not-an-oid"}`,
		`{"$oid":123}`,
		`{"$numberInt":"999999999999"}`,
		`{"$numberLong":"abc"}`,
		`{"$numberDouble":"nope"}`,
		`{"$numberDecimal":"1.2.3"}`,
		`{"$date":"not-a-date"}`,
		`{"$date":{"$numberLong":"x"}}`,
		`{"$binary":{"base64":"!!!","subType":"00"}}`,
		`{"$binary":{"base64":"AQ==","subType":"zz"}}`,
		`{"$regularExpression":{"pattern":12,"options":""}}`,
		`{"$timestamp":{"t":-1,"i":0}}`,
		`{"$minKey":2}`,
		`{"$maxKey":0}`,
		`{"$undefined":true}`,
		`{"a":1e99999}`,
		"{\"a\":\"\xff\"}",
	}
	for _, s := range bad {
		if _, err := FromJSON(s); !core.IsKind(err, core.KindValidation) {
			t.Errorf("FromJSON(%q) err=%v, want KindValidation", s, err)
		}
	}
	// Invalid UTF-8 byte in Go string.
	if _, err := FromJSON("{\"a\":\"\xff\"}"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid UTF-8 err=%v", err)
	}
}

func TestJSONDepthLimit(t *testing.T) {
	build := func(depth int) string {
		return strings.Repeat(`{"a":`, depth) + `1` + strings.Repeat(`}`, depth)
	}
	if _, err := FromJSON(build(core.MaxBSONNestingDepth)); err != nil {
		t.Fatalf("depth %d should be accepted: %v", core.MaxBSONNestingDepth, err)
	}
	if _, err := FromJSON(build(core.MaxBSONNestingDepth + 1)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("depth over limit err=%v want validation", err)
	}
	// Arrays also count toward nesting.
	nestedArr := strings.Repeat(`[`, core.MaxBSONNestingDepth+1) + strings.Repeat(`]`, core.MaxBSONNestingDepth+1)
	if _, err := FromJSON(`{"a":` + nestedArr + `}`); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("deep array err=%v want validation", err)
	}
}

func TestJSONFieldNameLimit(t *testing.T) {
	long := strings.Repeat("f", core.MaxFieldNameBytes+1)
	if _, err := FromJSON(`{"` + long + `":1}`); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("long field name err=%v", err)
	}
	if _, err := ToRelaxedJSON(core.Document{{Key: long, Value: core.Value{Kind: core.KindNull}}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("encode long field name err=%v", err)
	}
}
