package doc

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Validator implements the MongoDB `$jsonSchema` document-validation subset
// (task M2-07).
//
// Supported keywords:
//   - bsonType (string alias, numeric BSON type code, or array of those;
//     including "number", "bool", "object", "array", "null", "int", "long",
//     "double", "decimal", "date", "objectId", "binData", "regex", "timestamp",
//     "minKey", "maxKey")
//   - required, properties, additionalProperties (bool or schema),
//     patternProperties
//   - minimum, maximum, exclusiveMinimum, exclusiveMaximum (exact numeric
//     comparison across Int32/Int64/Double/Decimal128)
//   - minLength, maxLength (Unicode code points), pattern (RE2)
//   - enum
//   - items (single schema or tuple array), minItems, maxItems, uniqueItems
//   - allOf, anyOf, oneOf, not
//   - description
//
// Errors are wrapped in core.KindValidation with Details["json_pointer"] and
// Details["keyword"] so protocol mapping can produce Mongo's code 121 with a
// useful field path. Compiled validators are immutable and cached by schema
// string (bounded, race-safe).
//
// Validation levels (strict / moderate / off) are provided by
// ValidateWithLevel: strict validates inserts and all updates; moderate skips
// updates whose existing document already fails validation (so existing
// invalid documents can be repaired or updated) while always validating
// inserts; off disables validation.

// ValidationLevel controls when a collection's validator is applied.
type ValidationLevel string

const (
	// ValidationLevelStrict validates inserts, updates and replaces.
	ValidationLevelStrict ValidationLevel = "strict"
	// ValidationLevelModerate validates inserts and only updates to documents
	// that currently satisfy the validator (existing invalid documents may be
	// updated without validation).
	ValidationLevelModerate ValidationLevel = "moderate"
	// ValidationLevelOff disables validation.
	ValidationLevelOff ValidationLevel = "off"
)

// Short aliases for the validation level constants.
const (
	ValidationStrict   = ValidationLevelStrict
	ValidationModerate = ValidationLevelModerate
	ValidationOff      = ValidationLevelOff
)

// ParseValidationLevel parses a validation level (case-insensitive, trimmed).
func ParseValidationLevel(s string) (ValidationLevel, error) {
	l := ValidationLevel(strings.ToLower(strings.TrimSpace(s)))
	if !l.Valid() {
		return "", mqValidation("invalid validation level %q (want strict, moderate, or off)", s)
	}
	return l, nil
}

// Valid reports whether l is a defined validation level.
func (l ValidationLevel) Valid() bool {
	switch l {
	case ValidationLevelStrict, ValidationLevelModerate, ValidationLevelOff:
		return true
	default:
		return false
	}
}

// Validate returns a KindValidation error if l is not a valid level.
func (l ValidationLevel) Validate() error {
	if l.Valid() {
		return nil
	}
	return mqValidation("invalid validation level %q (want strict, moderate, or off)", string(l))
}

// String implements fmt.Stringer.
func (l ValidationLevel) String() string { return string(l) }

// Validator implements JSON-Schema document validation ($jsonSchema).
type Validator struct {
	SchemaJSON string
	root       *schemaNode
}

// schemaNode is the compiled immutable form of a JSON Schema object.
type schemaNode struct {
	description string

	hasBSONType bool
	bsonTypes   mqBSONTypeSet

	required []string
	props    map[string]*schemaNode
	patterns []schemaPatternProp
	addMode  uint8 // 0 default allow, 1 explicit allow, 2 forbid, 3 schema
	add      *schemaNode

	minimum          *core.Value
	maximum          *core.Value
	exclusiveMinimum *core.Value
	exclusiveMaximum *core.Value

	minLength *int
	maxLength *int
	pattern   *regexp.Regexp
	patternS  string

	hasEnum bool
	enum    []core.Value

	hasItems   bool
	items      *schemaNode
	tupleItems []*schemaNode
	minItems   *int
	maxItems   *int
	unique     bool

	allOf []*schemaNode
	anyOf []*schemaNode
	oneOf []*schemaNode
	not   *schemaNode
}

type schemaPatternProp struct {
	pattern string
	re      *regexp.Regexp
	schema  *schemaNode
}

const validatorCacheMaxEntries = 1024

var validatorCache = struct {
	mu      sync.RWMutex
	entries map[string]*Validator
	order   []string
}{entries: make(map[string]*Validator)}

// ClearValidatorCache drops every cached compiled validator.
func ClearValidatorCache() {
	validatorCache.mu.Lock()
	validatorCache.entries = make(map[string]*Validator)
	validatorCache.order = nil
	validatorCache.mu.Unlock()
}

// CompileValidator compiles a schema (cached parsed structure per schema text).
// The schema may be either a bare JSON Schema object or a Mongo validator
// wrapper `{"$jsonSchema": {...}}`. Compiled validators are immutable and safe
// for concurrent use.
func CompileValidator(schemaJSON string) (*Validator, error) {
	if strings.TrimSpace(schemaJSON) == "" {
		return nil, mqValidation("validator schema must not be empty")
	}
	if len(schemaJSON) > core.MaxDocumentBytes {
		return nil, mqValidation("validator schema size %d exceeds limit %d", len(schemaJSON), core.MaxDocumentBytes)
	}
	validatorCache.mu.RLock()
	if v, ok := validatorCache.entries[schemaJSON]; ok {
		validatorCache.mu.RUnlock()
		return v, nil
	}
	validatorCache.mu.RUnlock()

	v, err := compileValidatorUncached(schemaJSON)
	if err != nil {
		return nil, err
	}

	validatorCache.mu.Lock()
	if existing, ok := validatorCache.entries[schemaJSON]; ok {
		validatorCache.mu.Unlock()
		return existing, nil
	}
	if len(validatorCache.order) >= validatorCacheMaxEntries {
		oldest := validatorCache.order[0]
		validatorCache.order = validatorCache.order[1:]
		delete(validatorCache.entries, oldest)
	}
	validatorCache.entries[schemaJSON] = v
	validatorCache.order = append(validatorCache.order, schemaJSON)
	validatorCache.mu.Unlock()
	return v, nil
}

func compileValidatorUncached(schemaJSON string) (*Validator, error) {
	doc, err := codec.FromJSON(schemaJSON)
	if err != nil {
		if core.IsKind(err, core.KindValidation) {
			return nil, err
		}
		return nil, core.Wrap(core.KindValidation, err, "invalid validator schema JSON")
	}
	schemaDoc := doc
	if len(doc) == 1 && doc[0].Key == "$jsonSchema" {
		if doc[0].Value.Kind != core.KindDocument {
			return nil, schemaCompileErr("", "$jsonSchema", "$jsonSchema value must be an object, got %s", doc[0].Value.TypeName())
		}
		schemaDoc = doc[0].Value.Doc
	}
	root, err := compileSchemaNode(schemaDoc, "")
	if err != nil {
		return nil, err
	}
	return &Validator{SchemaJSON: schemaJSON, root: root}, nil
}

func schemaPtrJoin(base, seg string) string {
	return base + "/" + strings.NewReplacer("~", "~0", "/", "~1").Replace(seg)
}

func schemaPtrDisplay(ptr string) string {
	if ptr == "" {
		return "/"
	}
	return ptr
}

func schemaCompileErr(ptr, keyword, format string, args ...any) error {
	return &core.Error{
		Kind: core.KindValidation,
		Msg:  fmt.Sprintf("invalid $jsonSchema at %s (%s): %s", schemaPtrDisplay(ptr), keyword, fmt.Sprintf(format, args...)),
		Details: map[string]string{
			"reason":         "bad_value",
			"schema_pointer": ptr,
			"keyword":        keyword,
		},
	}
}

func compileSchemaNode(doc core.Document, ptr string) (*schemaNode, error) {
	node := &schemaNode{}
	seen := make(map[string]bool, len(doc))
	for _, f := range doc {
		kw := f.Key
		if seen[kw] {
			return nil, schemaCompileErr(ptr, kw, "duplicate keyword %q", kw)
		}
		seen[kw] = true
		v := f.Value
		kwPtr := schemaPtrJoin(ptr, kw)
		switch kw {
		case "bsonType":
			set, err := compileBSONTypeSet(v)
			if err != nil {
				return nil, schemaCompileErr(kwPtr, kw, "%v", err)
			}
			node.hasBSONType = true
			node.bsonTypes = set
		case "required":
			if v.Kind != core.KindArray {
				return nil, schemaCompileErr(kwPtr, kw, "must be an array of field names")
			}
			arr := make([]string, 0, len(v.Array))
			seenNames := map[string]bool{}
			for i, item := range v.Array {
				if item.Kind != core.KindString {
					return nil, schemaCompileErr(kwPtr, kw, "element %d must be a string", i)
				}
				if err := core.ValidateFieldName(item.Str); err != nil {
					return nil, schemaCompileErr(kwPtr, kw, "invalid field name %q", item.Str)
				}
				if seenNames[item.Str] {
					return nil, schemaCompileErr(kwPtr, kw, "duplicate required field %q", item.Str)
				}
				seenNames[item.Str] = true
				arr = append(arr, item.Str)
			}
			node.required = arr
		case "properties":
			if v.Kind != core.KindDocument {
				return nil, schemaCompileErr(kwPtr, kw, "must be an object mapping field names to schemas")
			}
			node.props = make(map[string]*schemaNode, len(v.Doc))
			seenProps := map[string]bool{}
			for _, pf := range v.Doc {
				if seenProps[pf.Key] {
					return nil, schemaCompileErr(schemaPtrJoin(kwPtr, pf.Key), kw, "duplicate property %q", pf.Key)
				}
				seenProps[pf.Key] = true
				if pf.Value.Kind != core.KindDocument {
					return nil, schemaCompileErr(schemaPtrJoin(kwPtr, pf.Key), kw, "property schema must be an object")
				}
				sub, err := compileSchemaNode(pf.Value.Doc, schemaPtrJoin(kwPtr, pf.Key))
				if err != nil {
					return nil, err
				}
				node.props[pf.Key] = sub
			}
		case "additionalProperties":
			switch v.Kind {
			case core.KindBool:
				if v.Bool {
					node.addMode = 1
				} else {
					node.addMode = 2
				}
			case core.KindDocument:
				sub, err := compileSchemaNode(v.Doc, kwPtr)
				if err != nil {
					return nil, err
				}
				node.addMode = 3
				node.add = sub
			default:
				return nil, schemaCompileErr(kwPtr, kw, "must be a boolean or a schema object")
			}
		case "patternProperties":
			if v.Kind != core.KindDocument {
				return nil, schemaCompileErr(kwPtr, kw, "must be an object mapping patterns to schemas")
			}
			seenPat := map[string]bool{}
			for _, pf := range v.Doc {
				if seenPat[pf.Key] {
					return nil, schemaCompileErr(schemaPtrJoin(kwPtr, pf.Key), kw, "duplicate pattern %q", pf.Key)
				}
				seenPat[pf.Key] = true
				re, err := regexp.Compile(pf.Key)
				if err != nil {
					return nil, schemaCompileErr(schemaPtrJoin(kwPtr, pf.Key), kw, "invalid pattern %q: %v", pf.Key, err)
				}
				if pf.Value.Kind != core.KindDocument {
					return nil, schemaCompileErr(schemaPtrJoin(kwPtr, pf.Key), kw, "pattern schema must be an object")
				}
				sub, err := compileSchemaNode(pf.Value.Doc, schemaPtrJoin(kwPtr, pf.Key))
				if err != nil {
					return nil, err
				}
				node.patterns = append(node.patterns, schemaPatternProp{pattern: pf.Key, re: re, schema: sub})
			}
		case "minimum":
			b, err := compileSchemaBound(v, kwPtr, kw)
			if err != nil {
				return nil, err
			}
			node.minimum = b
		case "maximum":
			b, err := compileSchemaBound(v, kwPtr, kw)
			if err != nil {
				return nil, err
			}
			node.maximum = b
		case "exclusiveMinimum":
			b, err := compileSchemaBound(v, kwPtr, kw)
			if err != nil {
				return nil, err
			}
			node.exclusiveMinimum = b
		case "exclusiveMaximum":
			b, err := compileSchemaBound(v, kwPtr, kw)
			if err != nil {
				return nil, err
			}
			node.exclusiveMaximum = b
		case "minLength":
			n, err := compileSchemaNonNegInt(v, kwPtr, kw)
			if err != nil {
				return nil, err
			}
			node.minLength = &n
		case "maxLength":
			n, err := compileSchemaNonNegInt(v, kwPtr, kw)
			if err != nil {
				return nil, err
			}
			node.maxLength = &n
		case "minItems":
			n, err := compileSchemaNonNegInt(v, kwPtr, kw)
			if err != nil {
				return nil, err
			}
			node.minItems = &n
		case "maxItems":
			n, err := compileSchemaNonNegInt(v, kwPtr, kw)
			if err != nil {
				return nil, err
			}
			node.maxItems = &n
		case "pattern":
			if v.Kind != core.KindString {
				return nil, schemaCompileErr(kwPtr, kw, "must be a string")
			}
			re, err := regexp.Compile(v.Str)
			if err != nil {
				return nil, schemaCompileErr(kwPtr, kw, "invalid pattern %q: %v", v.Str, err)
			}
			node.pattern = re
			node.patternS = v.Str
		case "enum":
			if v.Kind != core.KindArray {
				return nil, schemaCompileErr(kwPtr, kw, "must be an array")
			}
			if len(v.Array) == 0 {
				return nil, schemaCompileErr(kwPtr, kw, "must not be an empty array")
			}
			node.hasEnum = true
			node.enum = make([]core.Value, len(v.Array))
			for i, item := range v.Array {
				for j := 0; j < i; j++ {
					if core.CompareBSON(item, v.Array[j]) == 0 {
						return nil, schemaCompileErr(kwPtr, kw, "duplicate enum value at indices %d and %d", j, i)
					}
				}
				node.enum[i] = item.Clone()
			}
		case "items":
			switch v.Kind {
			case core.KindDocument:
				sub, err := compileSchemaNode(v.Doc, kwPtr)
				if err != nil {
					return nil, err
				}
				node.hasItems = true
				node.items = sub
			case core.KindArray:
				node.hasItems = true
				node.tupleItems = make([]*schemaNode, len(v.Array))
				for i, item := range v.Array {
					if item.Kind != core.KindDocument {
						return nil, schemaCompileErr(schemaPtrJoin(kwPtr, strconv.Itoa(i)), kw, "tuple item schema must be an object")
					}
					sub, err := compileSchemaNode(item.Doc, schemaPtrJoin(kwPtr, strconv.Itoa(i)))
					if err != nil {
						return nil, err
					}
					node.tupleItems[i] = sub
				}
			default:
				return nil, schemaCompileErr(kwPtr, kw, "must be a schema object or an array of schema objects")
			}
		case "uniqueItems":
			if v.Kind != core.KindBool {
				return nil, schemaCompileErr(kwPtr, kw, "must be a boolean")
			}
			node.unique = v.Bool
		case "allOf", "anyOf", "oneOf":
			if v.Kind != core.KindArray {
				return nil, schemaCompileErr(kwPtr, kw, "must be a non-empty array of schema objects")
			}
			if len(v.Array) == 0 {
				return nil, schemaCompileErr(kwPtr, kw, "must be a non-empty array of schema objects")
			}
			subs := make([]*schemaNode, len(v.Array))
			for i, item := range v.Array {
				if item.Kind != core.KindDocument {
					return nil, schemaCompileErr(schemaPtrJoin(kwPtr, strconv.Itoa(i)), kw, "element must be a schema object")
				}
				sub, err := compileSchemaNode(item.Doc, schemaPtrJoin(kwPtr, strconv.Itoa(i)))
				if err != nil {
					return nil, err
				}
				subs[i] = sub
			}
			switch kw {
			case "allOf":
				node.allOf = subs
			case "anyOf":
				node.anyOf = subs
			default:
				node.oneOf = subs
			}
		case "not":
			if v.Kind != core.KindDocument {
				return nil, schemaCompileErr(kwPtr, kw, "must be a schema object")
			}
			sub, err := compileSchemaNode(v.Doc, kwPtr)
			if err != nil {
				return nil, err
			}
			node.not = sub
		case "description":
			if v.Kind != core.KindString {
				return nil, schemaCompileErr(kwPtr, kw, "must be a string")
			}
			node.description = v.Str
		default:
			return nil, schemaCompileErr(kwPtr, kw, "unsupported $jsonSchema keyword %q", kw)
		}
	}
	return node, nil
}

func compileSchemaBound(v core.Value, ptr, kw string) (*core.Value, error) {
	if !v.IsNumber() {
		return nil, schemaCompileErr(ptr, kw, "must be a numeric value, got %s", v.TypeName())
	}
	if _, ok := core.NumericRat(v); !ok {
		return nil, schemaCompileErr(ptr, kw, "must be a finite numeric value")
	}
	cp := v.Clone()
	return &cp, nil
}

func compileSchemaNonNegInt(v core.Value, ptr, kw string) (int, error) {
	n, ok := mqExactInt64(v)
	if !ok {
		return 0, schemaCompileErr(ptr, kw, "must be a non-negative integer")
	}
	if n < 0 {
		return 0, schemaCompileErr(ptr, kw, "must be a non-negative integer, got %d", n)
	}
	if n > math.MaxInt32 {
		return 0, schemaCompileErr(ptr, kw, "value %d is too large", n)
	}
	return int(n), nil
}

// Validate checks doc against the compiled schema. It returns nil when the
// validator is nil or the schema accepts the document. Errors are
// core.KindValidation with a JSON pointer in Details["json_pointer"].
func (v *Validator) Validate(doc core.Document) error {
	if v == nil || v.root == nil {
		return nil
	}
	return validateSchemaValue(core.Value{Kind: core.KindDocument, Doc: doc}, "", v.root)
}

// ValidateBSON decodes raw BSON and validates it.
func (v *Validator) ValidateBSON(raw []byte) error {
	if v == nil || v.root == nil {
		return nil
	}
	doc, err := codec.DecodeBSON(raw)
	if err != nil {
		return err
	}
	return v.Validate(doc)
}

// ValidateWithLevel applies the validator using Mongo validation-level
// semantics. existing is the current stored document for an update/replace
// (nil for an insert). In moderate mode an update is skipped only when the
// existing document already fails validation.
func (v *Validator) ValidateWithLevel(doc core.Document, level ValidationLevel, existing *core.Document) error {
	if v == nil || v.root == nil {
		return nil
	}
	if level == "" {
		level = ValidationLevelStrict
	}
	if err := level.Validate(); err != nil {
		return err
	}
	switch level {
	case ValidationLevelOff:
		return nil
	case ValidationLevelStrict:
		return v.Validate(doc)
	case ValidationLevelModerate:
		if existing == nil {
			return v.Validate(doc)
		}
		if err := v.Validate(*existing); err != nil {
			// Existing document is already invalid: moderate skips validation
			// for updates to it so the document can be fixed or left as-is.
			return nil
		}
		return v.Validate(doc)
	default:
		return level.Validate()
	}
}

func schemaValidationErr(ptr, keyword, format string, args ...any) error {
	return &core.Error{
		Kind: core.KindValidation,
		Msg:  fmt.Sprintf("document validation failed at %q (%s): %s", schemaPtrDisplay(ptr), keyword, fmt.Sprintf(format, args...)),
		Details: map[string]string{
			"reason":       "json_schema",
			"json_pointer": ptr,
			"path":         ptr,
			"keyword":      keyword,
		},
	}
}

func validateSchemaValue(val core.Value, ptr string, node *schemaNode) error {
	if node == nil {
		return nil
	}
	if node.hasBSONType && !node.bsonTypes.matchDirect(val) {
		return schemaValidationErr(ptr, "bsonType",
			"value of type %s does not match bsonType %s", mqTypeNameForKind(val.Kind), node.bsonTypes.explain())
	}
	if node.hasEnum {
		found := false
		for _, e := range node.enum {
			if core.CompareBSON(val, e) == 0 {
				found = true
				break
			}
		}
		if !found {
			return schemaValidationErr(ptr, "enum", "value %s is not in enum", mqValueString(val))
		}
	}

	if val.Kind == core.KindDocument {
		if err := validateSchemaObject(val.Doc, ptr, node); err != nil {
			return err
		}
	}
	if val.IsNumber() {
		if node.minimum != nil && core.CompareBSON(val, *node.minimum) < 0 {
			return schemaValidationErr(ptr, "minimum", "value %s is less than minimum %s", mqValueString(val), mqValueString(*node.minimum))
		}
		if node.maximum != nil && core.CompareBSON(val, *node.maximum) > 0 {
			return schemaValidationErr(ptr, "maximum", "value %s is greater than maximum %s", mqValueString(val), mqValueString(*node.maximum))
		}
		if node.exclusiveMinimum != nil && core.CompareBSON(val, *node.exclusiveMinimum) <= 0 {
			return schemaValidationErr(ptr, "exclusiveMinimum", "value %s is not greater than exclusiveMinimum %s", mqValueString(val), mqValueString(*node.exclusiveMinimum))
		}
		if node.exclusiveMaximum != nil && core.CompareBSON(val, *node.exclusiveMaximum) >= 0 {
			return schemaValidationErr(ptr, "exclusiveMaximum", "value %s is not less than exclusiveMaximum %s", mqValueString(val), mqValueString(*node.exclusiveMaximum))
		}
	}
	if val.Kind == core.KindString {
		n := utf8.RuneCountInString(val.Str)
		if node.minLength != nil && n < *node.minLength {
			return schemaValidationErr(ptr, "minLength", "string length %d is less than minLength %d", n, *node.minLength)
		}
		if node.maxLength != nil && n > *node.maxLength {
			return schemaValidationErr(ptr, "maxLength", "string length %d is greater than maxLength %d", n, *node.maxLength)
		}
		if node.pattern != nil && !node.pattern.MatchString(val.Str) {
			return schemaValidationErr(ptr, "pattern", "string does not match pattern %q", node.patternS)
		}
	}
	if val.Kind == core.KindArray {
		if err := validateSchemaArray(val.Array, ptr, node); err != nil {
			return err
		}
	}

	if len(node.allOf) > 0 {
		for _, sub := range node.allOf {
			if err := validateSchemaValue(val, ptr, sub); err != nil {
				return err
			}
		}
	}
	if len(node.anyOf) > 0 {
		matched := 0
		for _, sub := range node.anyOf {
			if validateSchemaValue(val, ptr, sub) == nil {
				matched++
				break
			}
		}
		if matched == 0 {
			return schemaValidationErr(ptr, "anyOf", "value does not match any schema in anyOf")
		}
	}
	if len(node.oneOf) > 0 {
		matched := 0
		for _, sub := range node.oneOf {
			if validateSchemaValue(val, ptr, sub) == nil {
				matched++
			}
		}
		if matched == 0 {
			return schemaValidationErr(ptr, "oneOf", "value does not match any schema in oneOf")
		}
		if matched > 1 {
			return schemaValidationErr(ptr, "oneOf", "value matches %d schemas in oneOf, expected exactly 1", matched)
		}
	}
	if node.not != nil {
		if validateSchemaValue(val, ptr, node.not) == nil {
			return schemaValidationErr(ptr, "not", "value must not match the 'not' schema")
		}
	}
	return nil
}

func validateSchemaObject(doc core.Document, ptr string, node *schemaNode) error {
	// required
	for _, req := range node.required {
		found := false
		for _, f := range doc {
			if f.Key == req {
				found = true
				break
			}
		}
		if !found {
			return schemaValidationErr(schemaPtrJoin(ptr, req), "required", "missing required field %q", req)
		}
	}
	for _, f := range doc {
		childPtr := schemaPtrJoin(ptr, f.Key)
		matchedPattern := false
		if sub := node.props[f.Key]; sub != nil {
			if err := validateSchemaValue(f.Value, childPtr, sub); err != nil {
				return err
			}
		}
		for _, pp := range node.patterns {
			if pp.re.MatchString(f.Key) {
				matchedPattern = true
				if err := validateSchemaValue(f.Value, childPtr, pp.schema); err != nil {
					return err
				}
			}
		}
		_, inProps := node.props[f.Key]
		if !inProps && !matchedPattern {
			switch node.addMode {
			case 2: // false
				return schemaValidationErr(childPtr, "additionalProperties", "additional property %q is not allowed", f.Key)
			case 3:
				if err := validateSchemaValue(f.Value, childPtr, node.add); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validateSchemaArray(arr []core.Value, ptr string, node *schemaNode) error {
	if node.minItems != nil && len(arr) < *node.minItems {
		return schemaValidationErr(ptr, "minItems", "array length %d is less than minItems %d", len(arr), *node.minItems)
	}
	if node.maxItems != nil && len(arr) > *node.maxItems {
		return schemaValidationErr(ptr, "maxItems", "array length %d is greater than maxItems %d", len(arr), *node.maxItems)
	}
	if node.hasItems {
		if node.items != nil {
			for i, e := range arr {
				if err := validateSchemaValue(e, schemaPtrJoin(ptr, strconv.Itoa(i)), node.items); err != nil {
					return err
				}
			}
		} else {
			for i := 0; i < len(arr) && i < len(node.tupleItems); i++ {
				if err := validateSchemaValue(arr[i], schemaPtrJoin(ptr, strconv.Itoa(i)), node.tupleItems[i]); err != nil {
					return err
				}
			}
		}
	}
	if node.unique {
		seen := make(map[uint64][]int, len(arr))
		for i, e := range arr {
			h := core.HashValue(e)
			for _, j := range seen[h] {
				if core.CompareBSON(arr[j], e) == 0 {
					return schemaValidationErr(schemaPtrJoin(ptr, strconv.Itoa(i)), "uniqueItems",
						"array items %d and %d are not unique", j, i)
				}
			}
			seen[h] = append(seen[h], i)
		}
	}
	return nil
}
