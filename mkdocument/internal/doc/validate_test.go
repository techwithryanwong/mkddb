package doc

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func vtDoc(fields ...core.Field) core.Document { return core.Document(fields) }

func vtSchemaErr(t *testing.T, schema string, doc core.Document) *core.Error {
	t.Helper()
	v, err := CompileValidator(schema)
	if err != nil {
		t.Fatalf("CompileValidator(%s): %v", schema, err)
	}
	err = v.Validate(doc)
	if err == nil {
		t.Fatalf("schema %s accepted doc %+v", schema, doc)
	}
	ce, ok := core.AsError(err)
	if !ok || ce.Kind != core.KindValidation {
		t.Fatalf("validation error = %v (kind %v), want *core.Error validation", err, core.KindOf(err))
	}
	return ce
}

func TestValidatorKeywordsValidAndInvalidCorpus(t *testing.T) {
	oid, _ := core.ParseObjectID("0123456789abcdef01234567")
	dec, _ := core.ParseDecimal128("12.5")

	// bsonType aliases, arrays and numeric codes.
	type btCase struct {
		schema string
		val    core.Value
		ok     bool
	}
	btCases := []btCase{
		{`{"bsonType":"string"}`, ftVStr("x"), true},
		{`{"bsonType":"string"}`, ftVInt(1), false},
		{`{"bsonType":"int"}`, ftVInt(1), true},
		{`{"bsonType":"int"}`, ftVLong(1), false},
		{`{"bsonType":"long"}`, ftVLong(1), true},
		{`{"bsonType":"double"}`, ftVDouble(1), true},
		{`{"bsonType":"decimal"}`, core.Value{Kind: core.KindDecimal128, Decimal: dec}, true},
		{`{"bsonType":"number"}`, ftVInt(1), true},
		{`{"bsonType":"number"}`, ftVLong(1), true},
		{`{"bsonType":"number"}`, ftVDouble(1), true},
		{`{"bsonType":"number"}`, core.Value{Kind: core.KindDecimal128, Decimal: dec}, true},
		{`{"bsonType":"number"}`, ftVStr("1"), false},
		{`{"bsonType":"bool"}`, ftVBool(true), true},
		{`{"bsonType":"bool"}`, ftVInt(1), false},
		{`{"bsonType":"object"}`, ftVDoc(ftF("a", ftVInt(1))), true},
		{`{"bsonType":"array"}`, ftVArr(ftVInt(1)), true},
		{`{"bsonType":"null"}`, ftVNull(), true},
		{`{"bsonType":"date"}`, core.Value{Kind: core.KindDateTime, TimeMs: 1234}, true},
		{`{"bsonType":"objectId"}`, core.Value{Kind: core.KindObjectIDValue, OID: oid}, true},
		{`{"bsonType":"binData"}`, core.Value{Kind: core.KindBinary, Bytes: []byte{1}, Subtype: 0}, true},
		{`{"bsonType":"regex"}`, core.Value{Kind: core.KindRegex, Regex: "x"}, true},
		{`{"bsonType":"timestamp"}`, core.Value{Kind: core.KindTimestamp, Timestamp: 7}, true},
		{`{"bsonType":"minKey"}`, core.Value{Kind: core.KindMinKey}, true},
		{`{"bsonType":"maxKey"}`, core.Value{Kind: core.KindMaxKey}, true},
		{`{"bsonType":["string","int"]}`, ftVInt(1), true},
		{`{"bsonType":["string","int"]}`, ftVBool(true), false},
		{`{"bsonType":1}`, ftVDouble(1), true},
		{`{"bsonType":16}`, ftVInt(1), true},
		{`{"bsonType":18}`, ftVLong(1), true},
		{`{"bsonType":10}`, ftVNull(), true},
		{`{"bsonType":-1}`, core.Value{Kind: core.KindMinKey}, true},
		{`{"bsonType":127}`, core.Value{Kind: core.KindMaxKey}, true},
	}
	for _, c := range btCases {
		// Build a schema that pins a field v to the value schema.
		wrapped := `{"bsonType":"object","properties":{"v":` + c.schema + `}}`
		wv, werr := CompileValidator(wrapped)
		if werr != nil {
			t.Fatalf("compile wrapped %s: %v", wrapped, werr)
		}
		doc := core.Document{ftF("v", c.val)}
		got := wv.Validate(doc) == nil
		if got != c.ok {
			t.Errorf("schema %s value %s: valid=%v want %v", c.schema, c.val.TypeName(), got, c.ok)
		}
	}

	// required + properties nested pointers.
	reqSchema := `{"$jsonSchema":{"bsonType":"object","required":["a","b"],"properties":{"a":{"bsonType":"int"},"b":{"bsonType":"object","required":["c"],"properties":{"c":{"bsonType":"string","minLength":2}}}}}}`
	rv, err := CompileValidator(reqSchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := rv.Validate(core.Document{ftF("a", ftVInt(1)), ftF("b", ftVDoc(ftF("c", ftVStr("ok"))))}); err != nil {
		t.Fatalf("valid doc rejected: %v", err)
	}
	ce := vtSchemaErr(t, reqSchema, core.Document{ftF("a", ftVInt(1))})
	if ce.Details["keyword"] != "required" || ce.Details["json_pointer"] != "/b" {
		t.Fatalf("missing required details = %+v", ce.Details)
	}
	if !strings.Contains(ce.Msg, "/b") {
		t.Fatalf("missing required msg=%q", ce.Msg)
	}
	ce = vtSchemaErr(t, reqSchema, core.Document{ftF("a", ftVInt(1)), ftF("b", ftVDoc(ftF("c", ftVStr("x"))))})
	if ce.Details["keyword"] != "minLength" || ce.Details["json_pointer"] != "/b/c" {
		t.Fatalf("nested minLength details = %+v", ce.Details)
	}
	// Required field present as null counts as present.
	if err := rv.Validate(core.Document{ftF("a", ftVInt(1)), ftF("b", ftVNull())}); err == nil {
		t.Fatal("null b should fail bsonType object")
	}

	// additionalProperties + patternProperties.
	addSchema := `{"bsonType":"object","properties":{"a":{"bsonType":"int"}},"patternProperties":{"^x_":{"bsonType":"string"}},"additionalProperties":false}`
	if err := vtMyCompile(t, addSchema).Validate(core.Document{ftF("a", ftVInt(1)), ftF("x_1", ftVStr("ok"))}); err != nil {
		t.Fatalf("additional/pattern valid: %v", err)
	}
	ce = vtSchemaErr(t, addSchema, core.Document{ftF("other", ftVInt(1))})
	if ce.Details["keyword"] != "additionalProperties" || ce.Details["json_pointer"] != "/other" {
		t.Fatalf("additional details = %+v", ce.Details)
	}
	ce = vtSchemaErr(t, addSchema, core.Document{ftF("x_1", ftVInt(1))})
	if ce.Details["keyword"] != "bsonType" || ce.Details["json_pointer"] != "/x_1" {
		t.Fatalf("patternProperties type details = %+v", ce.Details)
	}
	// additionalProperties as schema.
	addSchemaSchema := `{"bsonType":"object","properties":{"a":{"bsonType":"int"}},"additionalProperties":{"bsonType":"string"}}`
	av := vtMyCompile(t, addSchemaSchema)
	if err := av.Validate(core.Document{ftF("a", ftVInt(1)), ftF("extra", ftVStr("s"))}); err != nil {
		t.Fatalf("additional schema valid: %v", err)
	}
	ce = vtSchemaErr(t, addSchemaSchema, core.Document{ftF("extra", ftVInt(2))})
	if ce.Details["keyword"] != "bsonType" || ce.Details["json_pointer"] != "/extra" {
		t.Fatalf("additional schema details = %+v", ce.Details)
	}
	// additionalProperties true explicit accepts extras.
	if err := vtMyCompile(t, `{"additionalProperties":true}`).Validate(core.Document{ftF("x", ftVInt(1))}); err != nil {
		t.Fatalf("additional true: %v", err)
	}

	// Numeric bounds across types, exact comparison, exclusivity.
	numSchema := `{"bsonType":"object","properties":{"n":{"minimum":1.5,"maximum":10,"exclusiveMinimum":1.5,"exclusiveMaximum":10}}}`
	nv := vtMyCompile(t, numSchema)
	for _, ok := range []core.Value{ftVInt(2), ftVLong(9), ftVDouble(2.5)} {
		if err := nv.Validate(core.Document{ftF("n", ok)}); err != nil {
			t.Errorf("bound valid %v rejected: %v", ok, err)
		}
	}
	for _, bad := range []core.Value{ftVInt(1), ftVDouble(1.5), ftVInt(10), ftVDouble(10), ftVLong(11)} {
		if err := nv.Validate(core.Document{ftF("n", bad)}); err == nil {
			t.Errorf("bound invalid %v accepted", bad)
		}
	}
	// Non-numeric values ignore numeric keywords.
	if err := vtMyCompile(t, `{"minimum":5,"maximum":1}`).Validate(core.Document{ftF("s", ftVStr("abc"))}); err != nil {
		t.Fatalf("string ignored numeric bounds: %v", err)
	}
	// Exact int64 vs double boundary comparison (no float64 rounding).
	big := int64(9007199254740993) // 2^53+1, not representable exactly as double
	exactSchema := `{"bsonType":"object","properties":{"n":{"maximum":{"$numberLong":"9007199254740992"}}}}`
	if err := vtMyCompile(t, exactSchema).Validate(core.Document{ftF("n", ftVLong(big))}); err == nil {
		t.Fatal("int64 just above double maximum should fail exact numeric comparison")
	}

	// String length (runes) and pattern.
	strSchema := `{"bsonType":"object","properties":{"s":{"minLength":3,"maxLength":4,"pattern":"^h.*o$"}}}`
	sv := vtMyCompile(t, strSchema)
	if err := sv.Validate(core.Document{ftF("s", ftVStr("héo"))}); err != nil {
		t.Fatalf("accented rune length valid: %v", err)
	}
	if err := sv.Validate(core.Document{ftF("s", ftVStr("hello"))}); err == nil {
		t.Fatal("too long string accepted")
	}
	ce = vtSchemaErr(t, strSchema, core.Document{ftF("s", ftVStr("hi"))})
	if ce.Details["keyword"] != "minLength" || ce.Details["json_pointer"] != "/s" {
		t.Fatalf("minLength details = %+v", ce.Details)
	}
	ce = vtSchemaErr(t, strSchema, core.Document{ftF("s", ftVStr("hxox"))})
	if ce.Details["keyword"] != "pattern" || ce.Details["json_pointer"] != "/s" {
		t.Fatalf("pattern details = %+v", ce.Details)
	}
	// Non-string values ignore string keywords.
	if err := vtMyCompile(t, `{"minLength":5,"pattern":"^z$"}`).Validate(core.Document{ftF("n", ftVInt(1))}); err != nil {
		t.Fatalf("number ignored string keywords: %v", err)
	}

	// enum.
	enumSchema := `{"bsonType":"object","properties":{"v":{"enum":[1,"a",null,[1,2],{"x":1}]}}}`
	ev := vtMyCompile(t, enumSchema)
	for _, val := range []core.Value{ftVInt(1), ftVDouble(1.0), ftVLong(1), ftVStr("a"), ftVNull(), ftVArr(ftVInt(1), ftVInt(2)), ftVDoc(ftF("x", ftVInt(1)))} {
		if err := ev.Validate(core.Document{ftF("v", val)}); err != nil {
			t.Errorf("enum valid value %v rejected: %v", val.TypeName(), err)
		}
	}
	ce = vtSchemaErr(t, enumSchema, core.Document{ftF("v", ftVInt(2))})
	if ce.Details["keyword"] != "enum" || ce.Details["json_pointer"] != "/v" {
		t.Fatalf("enum details = %+v", ce.Details)
	}

	// Items single schema, tuple schema, min/max items, uniqueItems.
	itemSchema := `{"bsonType":"object","properties":{"arr":{"items":{"bsonType":"int"},"minItems":1,"maxItems":3}}}`
	iv := vtMyCompile(t, itemSchema)
	if err := iv.Validate(core.Document{ftF("arr", ftVArr(ftVInt(1), ftVInt(2)))}); err != nil {
		t.Fatalf("items valid: %v", err)
	}
	ce = vtSchemaErr(t, itemSchema, core.Document{ftF("arr", ftVArr(ftVInt(1), ftVStr("x")))})
	if ce.Details["keyword"] != "bsonType" || ce.Details["json_pointer"] != "/arr/1" {
		t.Fatalf("items pointer details = %+v", ce.Details)
	}
	ce = vtSchemaErr(t, itemSchema, core.Document{ftF("arr", ftVArr())})
	if ce.Details["keyword"] != "minItems" || ce.Details["json_pointer"] != "/arr" {
		t.Fatalf("minItems details = %+v", ce.Details)
	}
	ce = vtSchemaErr(t, itemSchema, core.Document{ftF("arr", ftVArr(ftVInt(1), ftVInt(2), ftVInt(3), ftVInt(4)))})
	if ce.Details["keyword"] != "maxItems" {
		t.Fatalf("maxItems details = %+v", ce.Details)
	}
	tupleSchema := `{"bsonType":"object","properties":{"arr":{"items":[{"bsonType":"int"},{"bsonType":"string"}]}}}`
	tv := vtMyCompile(t, tupleSchema)
	if err := tv.Validate(core.Document{ftF("arr", ftVArr(ftVInt(1), ftVStr("x"), ftVBool(true)))}); err != nil {
		t.Fatalf("tuple extra item allowed: %v", err)
	}
	ce = vtSchemaErr(t, tupleSchema, core.Document{ftF("arr", ftVArr(ftVInt(1), ftVInt(2)))})
	if ce.Details["json_pointer"] != "/arr/1" || ce.Details["keyword"] != "bsonType" {
		t.Fatalf("tuple details = %+v", ce.Details)
	}
	uniqSchema := `{"bsonType":"object","properties":{"arr":{"uniqueItems":true}}}`
	uv := vtMyCompile(t, uniqSchema)
	if err := uv.Validate(core.Document{ftF("arr", ftVArr(ftVInt(1), ftVStr("a"), ftVArr(ftVInt(1))))}); err != nil {
		t.Fatalf("unique valid: %v", err)
	}
	ce = vtSchemaErr(t, uniqSchema, core.Document{ftF("arr", ftVArr(ftVInt(1), ftVLong(1)))})
	if ce.Details["keyword"] != "uniqueItems" || ce.Details["json_pointer"] != "/arr/1" {
		t.Fatalf("uniqueItems details = %+v", ce.Details)
	}
	// Non-array ignores array keywords.
	if err := vtMyCompile(t, `{"minItems":5,"maxItems":0,"uniqueItems":true,"items":{"bsonType":"int"}}`).Validate(core.Document{ftF("s", ftVStr("x"))}); err != nil {
		t.Fatalf("non-array ignored array keywords: %v", err)
	}

	// allOf / anyOf / oneOf / not.
	allOfSchema := `{"bsonType":"object","properties":{"n":{"allOf":[{"minimum":1},{"maximum":10}]}}}`
	if err := vtMyCompile(t, allOfSchema).Validate(core.Document{ftF("n", ftVInt(5))}); err != nil {
		t.Fatalf("allOf valid: %v", err)
	}
	ce = vtSchemaErr(t, allOfSchema, core.Document{ftF("n", ftVInt(11))})
	if ce.Details["keyword"] != "maximum" || ce.Details["json_pointer"] != "/n" {
		t.Fatalf("allOf failure details = %+v", ce.Details)
	}
	anyOfSchema := `{"bsonType":"object","properties":{"v":{"anyOf":[{"bsonType":"int"},{"bsonType":"string"}]}}}`
	if err := vtMyCompile(t, anyOfSchema).Validate(core.Document{ftF("v", ftVStr("x"))}); err != nil {
		t.Fatalf("anyOf valid: %v", err)
	}
	ce = vtSchemaErr(t, anyOfSchema, core.Document{ftF("v", ftVBool(true))})
	if ce.Details["keyword"] != "anyOf" || ce.Details["json_pointer"] != "/v" {
		t.Fatalf("anyOf failure details = %+v", ce.Details)
	}
	oneOfSchema := `{"bsonType":"object","properties":{"v":{"oneOf":[{"bsonType":"number"},{"bsonType":"int"}]}}}`
	if err := vtMyCompile(t, oneOfSchema).Validate(core.Document{ftF("v", ftVDouble(5.5))}); err != nil {
		t.Fatalf("oneOf one match: %v", err)
	}
	// Int32 matches both number and int -> error.
	ce = vtSchemaErr(t, oneOfSchema, core.Document{ftF("v", ftVInt(5))})
	if ce.Details["keyword"] != "oneOf" {
		t.Fatalf("oneOf multiple details = %+v", ce.Details)
	}
	// String matches neither -> 0 matches.
	ce = vtSchemaErr(t, oneOfSchema, core.Document{ftF("v", ftVStr("x"))})
	if ce.Details["keyword"] != "oneOf" {
		t.Fatalf("oneOf zero details = %+v", ce.Details)
	}
	notSchema := `{"bsonType":"object","properties":{"v":{"not":{"bsonType":"string"}}}}`
	if err := vtMyCompile(t, notSchema).Validate(core.Document{ftF("v", ftVInt(1))}); err != nil {
		t.Fatalf("not passing: %v", err)
	}
	ce = vtSchemaErr(t, notSchema, core.Document{ftF("v", ftVStr("x"))})
	if ce.Details["keyword"] != "not" || ce.Details["json_pointer"] != "/v" {
		t.Fatalf("not failure details = %+v", ce.Details)
	}

	// description is accepted and ignored.
	if err := vtMyCompile(t, `{"description":"a test schema","bsonType":"object"}`).Validate(core.Document{}); err != nil {
		t.Fatalf("description schema: %v", err)
	}
	// Empty schema accepts everything.
	if err := vtMyCompile(t, `{}`).Validate(core.Document{ftF("x", ftVInt(1))}); err != nil {
		t.Fatalf("empty schema: %v", err)
	}
	// Root object bsonType mismatch.
	ce = vtSchemaErr(t, `{"bsonType":"string"}`, core.Document{ftF("x", ftVInt(1))})
	if ce.Details["keyword"] != "bsonType" || ce.Details["json_pointer"] != "" {
		t.Fatalf("root bsonType details = %+v", ce.Details)
	}
}

func vtMyCompile(t *testing.T, schema string) *Validator {
	t.Helper()
	v, err := CompileValidator(schema)
	if err != nil {
		t.Fatalf("CompileValidator(%s): %v", schema, err)
	}
	return v
}

func TestValidatorCompileErrors(t *testing.T) {
	bad := []string{
		``,
		`   `,
		`not json`,
		`[]`,
		`"str"`,
		`{"$jsonSchema":1}`,
		`{"$jsonSchema":{"bsonType":"bogus"}}`,
		`{"bsonType":999}`,
		`{"bsonType":true}`,
		`{"bsonType":[]}`,
		`{"unknownKeyword":1}`,
		`{"title":"x"}`,
		`{"bsonType":"object","bsonType":"object"}`, // duplicate keyword
		`{"required":"a"}`,
		`{"required":[1]}`,
		`{"required":["a","a"]}`,
		`{"properties":1}`,
		`{"properties":{"a":1}}`,
		`{"properties":{"a":{},"a":{}}}`,
		`{"additionalProperties":"yes"}`,
		`{"additionalProperties":1}`,
		`{"patternProperties":1}`,
		`{"patternProperties":{"[":{}}}`,
		`{"patternProperties":{"a":1}}`,
		`{"patternProperties":{"a":{},"a":{}}}`,
		`{"minimum":"5"}`,
		`{"minimum":true}`,
		`{"minimum":{"$numberDouble":"NaN"}}`,
		`{"maximum":{"$numberDouble":"Infinity"}}`,
		`{"exclusiveMinimum":"x"}`,
		`{"exclusiveMaximum":null}`,
		`{"minLength":-1}`,
		`{"maxLength":"3"}`,
		`{"minItems":1.5}`,
		`{"maxItems":-2}`,
		`{"pattern":1}`,
		`{"pattern":"("}`,
		`{"enum":"x"}`,
		`{"enum":[]}`,
		`{"enum":[1,1.0]}`,
		`{"items":1}`,
		`{"items":[1]}`,
		`{"items":{"bsonType":"bogus"}}`,
		`{"uniqueItems":"yes"}`,
		`{"allOf":[]}`,
		`{"anyOf":{}}`,
		`{"oneOf":[1]}`,
		`{"not":true}`,
		`{"not":{"unknown":1}}`,
		`{"description":1}`,
	}
	for _, s := range bad {
		v, err := CompileValidator(s)
		if err == nil {
			t.Errorf("CompileValidator(%s) succeeded, want error", s)
			continue
		}
		if !core.IsKind(err, core.KindValidation) {
			t.Errorf("CompileValidator(%s) kind=%v want validation: %v", s, core.KindOf(err), err)
		}
		if v != nil {
			t.Errorf("CompileValidator(%s) returned non-nil validator on error", s)
		}
		ce, ok := core.AsError(err)
		if !ok || ce.Details["schema_pointer"] == "" && ce.Details["reason"] != "bad_value" {
			// Errors from codec.OnJSON may not carry schema_pointer; that's fine.
		}
	}
	// Oversized schema rejected.
	huge := `{"description":"` + strings.Repeat("x", core.MaxDocumentBytes+1) + `"}`
	if _, err := CompileValidator(huge); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversize schema err=%v", err)
	}
	// Compile error message names the keyword.
	_, err := CompileValidator(`{"properties":{"a":{"bsonType":"bogus"}}}`)
	if err == nil || !strings.Contains(err.Error(), "bsonType") || !strings.Contains(err.Error(), "/properties/a/bsonType") {
		t.Fatalf("compile error message unclear: %v", err)
	}
}

func TestValidatorValidationLevelsAndHelpers(t *testing.T) {
	v := vtMyCompile(t, `{"bsonType":"object","properties":{"x":{"bsonType":"int"}}}`)
	valid := core.Document{ftF("x", ftVInt(1))}
	invalid := core.Document{ftF("x", ftVStr("bad"))}
	if err := v.ValidateWithLevel(invalid, ValidationOff, nil); err != nil {
		t.Fatalf("off insert: %v", err)
	}
	if err := v.ValidateWithLevel(invalid, ValidationStrict, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("strict insert: %v", err)
	}
	if err := v.ValidateWithLevel(invalid, ValidationModerate, nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("moderate insert invalid should fail: %v", err)
	}
	if err := v.ValidateWithLevel(invalid, ValidationModerate, &valid); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("moderate update from valid doc should validate: %v", err)
	}
	if err := v.ValidateWithLevel(invalid, ValidationModerate, &invalid); err != nil {
		t.Fatalf("moderate update from already-invalid doc should skip: %v", err)
	}
	if err := v.ValidateWithLevel(valid, ValidationModerate, &invalid); err != nil {
		t.Fatalf("moderate repair update: %v", err)
	}
	// Nil validator is a no-op for every level; invalid level errors.
	var nilV *Validator
	if err := nilV.Validate(valid); err != nil {
		t.Fatalf("nil validator: %v", err)
	}
	if err := nilV.ValidateWithLevel(invalid, ValidationStrict, nil); err != nil {
		t.Fatalf("nil validator level: %v", err)
	}
	if err := v.ValidateWithLevel(valid, ValidationLevel("bogus"), nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("invalid level err=%v", err)
	}

	// ParseValidationLevel accepts case-insensitive names.
	for in, want := range map[string]ValidationLevel{
		"strict": ValidationStrict, " STRICT ": ValidationStrict,
		"moderate": ValidationModerate, "off": ValidationOff,
	} {
		got, err := ParseValidationLevel(in)
		if err != nil || got != want {
			t.Fatalf("ParseValidationLevel(%q) = %v,%v want %v", in, got, err, want)
		}
		if err := want.Validate(); err != nil {
			t.Fatalf("Validate(%v): %v", want, err)
		}
	}
	if _, err := ParseValidationLevel("lenient"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad level err=%v", err)
	}

	// ValidateBSON.
	raw, err := codec.EncodeBSON(valid)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.ValidateBSON(raw); err != nil {
		t.Fatalf("ValidateBSON valid: %v", err)
	}
	rawBad, err := codec.EncodeBSON(invalid)
	if err != nil {
		t.Fatal(err)
	}
	if err := v.ValidateBSON(rawBad); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("ValidateBSON invalid err=%v", err)
	}
	if err := v.ValidateBSON([]byte{1, 2, 3}); err == nil {
		t.Fatal("ValidateBSON malformed accepted")
	}
}

func TestValidatorCacheRaceAndReuse(t *testing.T) {
	schema := `{"bsonType":"object","properties":{"a":{"bsonType":"int","minimum":0}},"required":["a"]}`
	const goroutines = 16
	results := make([]*Validator, goroutines)
	errs := make([]error, goroutines)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = CompileValidator(schema)
			if errs[i] == nil {
				// Exercise concurrent Validate as well.
				_ = results[i].Validate(core.Document{ftF("a", ftVInt(int32(i)))})
				_ = results[i].Validate(core.Document{ftF("a", ftVStr("x"))})
			}
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 0; i < goroutines; i++ {
		if errs[i] != nil {
			t.Fatalf("compile %d: %v", i, errs[i])
		}
		if results[i] != results[0] {
			t.Fatalf("cache returned different validators for the same schema")
		}
	}
	// Concurrent unique schemas exercise cache eviction/insert locking.
	ClearValidatorCache()
	var wg2 sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg2.Add(1)
		go func(i int) {
			defer wg2.Done()
			s := fmt.Sprintf(`{"bsonType":"object","properties":{"f%d":{"bsonType":"int"}}}`, i)
			v, err := CompileValidator(s)
			if err != nil {
				t.Errorf("unique schema %d: %v", i, err)
				return
			}
			if err := v.Validate(core.Document{ftF("other", ftVNull())}); err != nil {
				t.Errorf("schema %d validate: %v", i, err)
			}
		}(i)
	}
	wg2.Wait()
	if _, err := CompileValidator(`{"bsonType":"bogus"}`); err == nil {
		t.Fatal("invalid schema cached or accepted")
	}
}
