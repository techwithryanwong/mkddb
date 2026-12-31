package codec

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// JSON <-> Document mapping supporting relaxed and canonical MongoDB Extended
// JSON v2. Objects are emitted and consumed in field order (token-stream
// decoder, never a map) so BSON/document field order survives round trips.

// ToRelaxedJSON renders a document as relaxed extended JSON.
func ToRelaxedJSON(doc core.Document) (string, error) {
	b, err := encodeJSONValue(core.Value{Kind: core.KindDocument, Doc: doc}, false, 1)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// ToExtendedJSON renders a document as canonical extended JSON.
func ToExtendedJSON(doc core.Document) (string, error) {
	b, err := encodeJSONValue(core.Value{Kind: core.KindDocument, Doc: doc}, true, 1)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func writeQuoted(buf *bytes.Buffer, s string) error {
	if !utf8.ValidString(s) {
		return core.Newf(core.KindValidation, "string is not valid UTF-8")
	}
	b, err := json.Marshal(s)
	if err != nil {
		return core.Wrap(core.KindValidation, err, "encode JSON string")
	}
	buf.Write(b)
	return nil
}

func formatExtDouble(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	default:
		return strconv.FormatFloat(f, 'g', -1, 64)
	}
}

func encodeJSONValue(v core.Value, canonical bool, depth int) ([]byte, error) {
	if depth > core.MaxBSONNestingDepth {
		return nil, core.Newf(core.KindValidation, "JSON nesting depth exceeds %d", core.MaxBSONNestingDepth)
	}
	var buf bytes.Buffer
	switch v.Kind {
	case core.KindNull:
		buf.WriteString("null")
	case core.KindBool:
		if v.Bool {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case core.KindInt32:
		if canonical {
			buf.WriteString(`{"$numberInt":`)
			if err := writeQuoted(&buf, strconv.FormatInt(int64(v.Int32), 10)); err != nil {
				return nil, err
			}
			buf.WriteByte('}')
		} else {
			buf.WriteString(strconv.FormatInt(int64(v.Int32), 10))
		}
	case core.KindInt64:
		if canonical {
			buf.WriteString(`{"$numberLong":`)
			if err := writeQuoted(&buf, strconv.FormatInt(v.Int64, 10)); err != nil {
				return nil, err
			}
			buf.WriteByte('}')
		} else {
			buf.WriteString(strconv.FormatInt(v.Int64, 10))
		}
	case core.KindDouble:
		if canonical || math.IsNaN(v.Double) || math.IsInf(v.Double, 0) {
			buf.WriteString(`{"$numberDouble":`)
			if err := writeQuoted(&buf, formatExtDouble(v.Double)); err != nil {
				return nil, err
			}
			buf.WriteByte('}')
		} else {
			buf.WriteString(strconv.FormatFloat(v.Double, 'g', -1, 64))
		}
	case core.KindDecimal128:
		buf.WriteString(`{"$numberDecimal":`)
		if err := writeQuoted(&buf, v.Decimal.String()); err != nil {
			return nil, err
		}
		buf.WriteByte('}')
	case core.KindString:
		if err := writeQuoted(&buf, v.Str); err != nil {
			return nil, err
		}
	case core.KindObjectIDValue:
		buf.WriteString(`{"$oid":`)
		if err := writeQuoted(&buf, v.OID.Hex()); err != nil {
			return nil, err
		}
		buf.WriteByte('}')
	case core.KindDateTime:
		if canonical {
			buf.WriteString(`{"$date":{"$numberLong":`)
			if err := writeQuoted(&buf, strconv.FormatInt(v.TimeMs, 10)); err != nil {
				return nil, err
			}
			buf.WriteString(`}}`)
		} else {
			buf.WriteString(`{"$date":`)
			ts := time.UnixMilli(v.TimeMs).UTC().Format("2006-01-02T15:04:05.000Z")
			if err := writeQuoted(&buf, ts); err != nil {
				return nil, err
			}
			buf.WriteByte('}')
		}
	case core.KindBinary:
		buf.WriteString(`{"$binary":{"base64":`)
		if err := writeQuoted(&buf, base64.StdEncoding.EncodeToString(v.Bytes)); err != nil {
			return nil, err
		}
		buf.WriteString(`,"subType":`)
		sub := fmt.Sprintf("%02x", v.Subtype)
		if err := writeQuoted(&buf, sub); err != nil {
			return nil, err
		}
		buf.WriteString(`}}`)
	case core.KindArray:
		if len(v.Array) > core.MaxArrayElements {
			return nil, core.Newf(core.KindValidation, "array elements %d exceeds limit %d", len(v.Array), core.MaxArrayElements)
		}
		buf.WriteByte('[')
		for i, e := range v.Array {
			if i > 0 {
				buf.WriteByte(',')
			}
			eb, err := encodeJSONValue(e, canonical, depth+1)
			if err != nil {
				return nil, err
			}
			buf.Write(eb)
		}
		buf.WriteByte(']')
	case core.KindDocument:
		if len(v.Doc) > 0 {
			// In canonical mode document fields remain user fields in order.
			_ = v.Doc
		}
		buf.WriteByte('{')
		for i, f := range v.Doc {
			if err := core.ValidateFieldName(f.Key); err != nil {
				return nil, err
			}
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeQuoted(&buf, f.Key); err != nil {
				return nil, err
			}
			buf.WriteByte(':')
			eb, err := encodeJSONValue(f.Value, canonical, depth+1)
			if err != nil {
				return nil, err
			}
			buf.Write(eb)
		}
		buf.WriteByte('}')
	case core.KindRegex:
		buf.WriteString(`{"$regularExpression":{"pattern":`)
		if err := writeQuoted(&buf, v.Regex); err != nil {
			return nil, err
		}
		buf.WriteString(`,"options":`)
		if err := writeQuoted(&buf, v.RegexOptions); err != nil {
			return nil, err
		}
		buf.WriteString(`}}`)
	case core.KindTimestamp:
		t := uint32(v.Timestamp >> 32)
		i := uint32(v.Timestamp)
		buf.WriteString(`{"$timestamp":{"t":`)
		buf.WriteString(strconv.FormatUint(uint64(t), 10))
		buf.WriteString(`,"i":`)
		buf.WriteString(strconv.FormatUint(uint64(i), 10))
		buf.WriteString(`}}`)
	case core.KindMinKey:
		buf.WriteString(`{"$minKey":1}`)
	case core.KindMaxKey:
		buf.WriteString(`{"$maxKey":1}`)
	default:
		return nil, core.Newf(core.KindValidation, "cannot encode value kind %d as JSON", v.Kind)
	}
	out := buf.Bytes()
	if len(out) > core.MaxDocumentBytes {
		return nil, core.Newf(core.KindValidation, "JSON document size %d exceeds limit %d", len(out), core.MaxDocumentBytes)
	}
	return out, nil
}

// FromJSON parses relaxed or extended JSON into a document. Top-level input
// must be a JSON object; field order, numeric types and extended values are
// preserved.
func FromJSON(text string) (core.Document, error) {
	if len(text) > core.MaxDocumentBytes {
		return core.Document{}, core.Newf(core.KindValidation, "JSON input size %d exceeds limit %d", len(text), core.MaxDocumentBytes)
	}
	if !utf8.ValidString(text) {
		return core.Document{}, core.Newf(core.KindValidation, "JSON input is not valid UTF-8")
	}
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	depth := 1
	tok, err := dec.Token()
	if err != nil {
		return core.Document{}, jsonErr(err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return core.Document{}, core.Newf(core.KindValidation, "JSON document must be an object")
	}
	doc, err := parseObjectBody(dec, &depth)
	if err != nil {
		return core.Document{}, err
	}
	resolved, err := resolveExtendedObject(doc)
	if err != nil {
		return core.Document{}, err
	}
	if resolved.Kind != core.KindDocument {
		return core.Document{}, core.Newf(core.KindValidation, "top-level JSON value must be a plain document")
	}
	doc = resolved.Doc
	if _, err := dec.Token(); err != io.EOF {
		if err == nil {
			return core.Document{}, core.Newf(core.KindValidation, "trailing data after JSON document")
		}
		return core.Document{}, jsonErr(err)
	}
	return doc, nil
}

func jsonErr(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return core.Newf(core.KindValidation, "unexpected end of JSON input")
	}
	return core.Wrap(core.KindValidation, err, "invalid JSON: %v", err)
}

func parseValue(dec *json.Decoder, depth *int) (core.Value, error) {
	tok, err := dec.Token()
	if err != nil {
		return core.Value{}, jsonErr(err)
	}
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			*depth = *depth + 1
			if *depth > core.MaxBSONNestingDepth {
				return core.Value{}, core.Newf(core.KindValidation, "JSON nesting depth exceeds %d", core.MaxBSONNestingDepth)
			}
			doc, err := parseObjectBody(dec, depth)
			*depth = *depth - 1
			if err != nil {
				return core.Value{}, err
			}
			return resolveExtendedObject(doc)
		case '[':
			*depth = *depth + 1
			if *depth > core.MaxBSONNestingDepth {
				return core.Value{}, core.Newf(core.KindValidation, "JSON nesting depth exceeds %d", core.MaxBSONNestingDepth)
			}
			vals := make([]core.Value, 0)
			for dec.More() {
				if len(vals) >= core.MaxArrayElements {
					return core.Value{}, core.Newf(core.KindValidation, "array elements exceed limit %d", core.MaxArrayElements)
				}
				v, err := parseValue(dec, depth)
				if err != nil {
					return core.Value{}, err
				}
				vals = append(vals, v)
			}
			end, err := dec.Token()
			if err != nil {
				return core.Value{}, jsonErr(err)
			}
			if d, ok := end.(json.Delim); !ok || d != ']' {
				return core.Value{}, core.Newf(core.KindValidation, "expected closing ']'")
			}
			*depth--
			return core.Value{Kind: core.KindArray, Array: vals}, nil
		default:
			return core.Value{}, core.Newf(core.KindValidation, "unexpected JSON delimiter %q", t)
		}
	case string:
		return core.Value{Kind: core.KindString, Str: t}, nil
	case bool:
		return core.Value{Kind: core.KindBool, Bool: t}, nil
	case nil:
		return core.Value{Kind: core.KindNull}, nil
	case json.Number:
		return parseJSONNumber(string(t))
	default:
		return core.Value{}, core.Newf(core.KindValidation, "unexpected JSON token %v", tok)
	}
}

func parseObjectBody(dec *json.Decoder, depth *int) (core.Document, error) {
	var doc core.Document
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, jsonErr(err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, core.Newf(core.KindValidation, "JSON object key must be a string")
		}
		if err := core.ValidateFieldName(key); err != nil {
			return nil, err
		}
		val, err := parseValue(dec, depth)
		if err != nil {
			return nil, err
		}
		doc = append(doc, core.Field{Key: key, Value: val})
	}
	end, err := dec.Token()
	if err != nil {
		return nil, jsonErr(err)
	}
	if d, ok := end.(json.Delim); !ok || d != '}' {
		return nil, core.Newf(core.KindValidation, "expected closing '}'")
	}
	return doc, nil
}

func parseJSONNumber(s string) (core.Value, error) {
	if s == "-0" {
		return core.Value{Kind: core.KindDouble, Double: math.Copysign(0, -1)}, nil
	}
	if !strings.ContainsAny(s, ".eE") {
		if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
			if iv >= math.MinInt32 && iv <= math.MaxInt32 {
				return core.Value{Kind: core.KindInt32, Int32: int32(iv)}, nil
			}
			return core.Value{Kind: core.KindInt64, Int64: iv}, nil
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return core.Value{}, core.Wrap(core.KindValidation, err, "invalid JSON number %q", s)
	}
	return core.Value{Kind: core.KindDouble, Double: f}, nil
}

func fieldString(doc core.Document, key string) (string, bool, error) {
	v, ok := Get(doc, key)
	if !ok {
		return "", false, nil
	}
	if v.Kind != core.KindString {
		return "", true, core.Newf(core.KindValidation, "extended JSON %s value must be a string", key)
	}
	return v.Str, true, nil
}

func isOnlyKeys(doc core.Document, keys ...string) bool {
	if len(doc) != len(keys) {
		return false
	}
	for _, f := range doc {
		found := false
		for _, k := range keys {
			if f.Key == k {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func resolveExtendedObject(doc core.Document) (core.Value, error) {
	if len(doc) == 0 {
		return core.Value{Kind: core.KindDocument, Doc: doc}, nil
	}
	// Single-key canonical wrappers.
	if len(doc) == 1 {
		key := doc[0].Key
		val := doc[0].Value
		switch key {
		case "$oid":
			if val.Kind != core.KindString {
				return core.Value{}, core.Newf(core.KindValidation, "$oid value must be a string")
			}
			oid, err := core.ParseObjectID(val.Str)
			if err != nil {
				return core.Value{}, err
			}
			return core.Value{Kind: core.KindObjectIDValue, OID: oid}, nil
		case "$numberInt":
			s, err := wrapperString(val, "$numberInt")
			if err != nil {
				return core.Value{}, err
			}
			iv, err := strconv.ParseInt(s, 10, 32)
			if err != nil {
				return core.Value{}, core.Newf(core.KindValidation, "invalid $numberInt %q", s)
			}
			return core.Value{Kind: core.KindInt32, Int32: int32(iv)}, nil
		case "$numberLong":
			s, err := wrapperString(val, "$numberLong")
			if err != nil {
				return core.Value{}, err
			}
			iv, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				return core.Value{}, core.Newf(core.KindValidation, "invalid $numberLong %q", s)
			}
			return core.Value{Kind: core.KindInt64, Int64: iv}, nil
		case "$numberDouble":
			s, err := wrapperString(val, "$numberDouble")
			if err != nil {
				return core.Value{}, err
			}
			var f float64
			switch s {
			case "NaN":
				f = math.NaN()
			case "Infinity", "Inf":
				f = math.Inf(1)
			case "-Infinity", "-Inf":
				f = math.Inf(-1)
			default:
				f, err = strconv.ParseFloat(s, 64)
				if err != nil {
					return core.Value{}, core.Newf(core.KindValidation, "invalid $numberDouble %q", s)
				}
			}
			return core.Value{Kind: core.KindDouble, Double: f}, nil
		case "$numberDecimal":
			s, err := wrapperString(val, "$numberDecimal")
			if err != nil {
				return core.Value{}, err
			}
			d, err := core.ParseDecimal128(s)
			if err != nil {
				return core.Value{}, err
			}
			return core.Value{Kind: core.KindDecimal128, Decimal: d}, nil
		case "$date":
			return parseDateValue(val)
		case "$binary":
			return parseBinaryValue(val, nil)
		case "$regularExpression":
			return parseRegexValue(val)
		case "$timestamp":
			return parseTimestampValue(val)
		case "$minKey":
			if err := expectOne(val, "$minKey"); err != nil {
				return core.Value{}, err
			}
			return core.Value{Kind: core.KindMinKey}, nil
		case "$maxKey":
			if err := expectOne(val, "$maxKey"); err != nil {
				return core.Value{}, err
			}
			return core.Value{Kind: core.KindMaxKey}, nil
		case "$undefined":
			return core.Value{}, core.Newf(core.KindValidation, "deprecated $undefined is not supported")
		}
	}
	// Legacy $regex/$options wrapper.
	if regexVal, ok := Get(doc, "$regex"); ok && isOnlyKeys(doc, "$regex", "$options") {
		if regexVal.Kind != core.KindString {
			return core.Value{}, core.Newf(core.KindValidation, "$regex value must be a string")
		}
		opts := ""
		if optVal, ok := Get(doc, "$options"); ok {
			if optVal.Kind != core.KindString {
				return core.Value{}, core.Newf(core.KindValidation, "$options value must be a string")
			}
			opts = optVal.Str
		}
		return core.Value{Kind: core.KindRegex, Regex: regexVal.Str, RegexOptions: opts}, nil
	}
	// Legacy $binary/$type wrapper.
	if binVal, ok := Get(doc, "$binary"); ok && isOnlyKeys(doc, "$binary", "$type") {
		typeVal, _ := Get(doc, "$type")
		return parseBinaryValue(binVal, &typeVal)
	}
	return core.Value{Kind: core.KindDocument, Doc: doc}, nil
}

func wrapperString(v core.Value, name string) (string, error) {
	if v.Kind == core.KindString {
		return v.Str, nil
	}
	return "", core.Newf(core.KindValidation, "extended JSON %s value must be a string", name)
}

func expectOne(v core.Value, name string) error {
	switch v.Kind {
	case core.KindInt32:
		if v.Int32 == 1 {
			return nil
		}
	case core.KindInt64:
		if v.Int64 == 1 {
			return nil
		}
	case core.KindDouble:
		if v.Double == 1 {
			return nil
		}
	}
	return core.Newf(core.KindValidation, "extended JSON %s value must be 1", name)
}

func parseDateValue(v core.Value) (core.Value, error) {
	switch v.Kind {
	case core.KindString:
		t, err := time.Parse(time.RFC3339Nano, v.Str)
		if err != nil {
			return core.Value{}, core.Wrap(core.KindValidation, err, "invalid $date string %q", v.Str)
		}
		return core.Value{Kind: core.KindDateTime, TimeMs: t.UnixMilli()}, nil
	case core.KindDocument:
		if len(v.Doc) == 1 && v.Doc[0].Key == "$numberLong" {
			ms, err := wrapperString(v.Doc[0].Value, "$numberLong")
			if err != nil {
				return core.Value{}, err
			}
			n, err := strconv.ParseInt(ms, 10, 64)
			if err != nil {
				return core.Value{}, core.Newf(core.KindValidation, "invalid $date $numberLong %q", ms)
			}
			return core.Value{Kind: core.KindDateTime, TimeMs: n}, nil
		}
	case core.KindInt64:
		return core.Value{Kind: core.KindDateTime, TimeMs: v.Int64}, nil
	case core.KindInt32:
		return core.Value{Kind: core.KindDateTime, TimeMs: int64(v.Int32)}, nil
	case core.KindDouble:
		if v.Double == math.Trunc(v.Double) {
			return core.Value{Kind: core.KindDateTime, TimeMs: int64(v.Double)}, nil
		}
	}
	return core.Value{}, core.Newf(core.KindValidation, "invalid $date value")
}

func parseBinaryValue(v core.Value, legacyType *core.Value) (core.Value, error) {
	if v.Kind == core.KindString && legacyType != nil {
		raw, err := base64.StdEncoding.DecodeString(v.Str)
		if err != nil {
			return core.Value{}, core.Wrap(core.KindValidation, err, "invalid $binary base64")
		}
		sub := byte(0)
		if legacyType.Kind == core.KindString {
			sub, err = parseSubType(legacyType.Str)
			if err != nil {
				return core.Value{}, err
			}
		}
		return core.Value{Kind: core.KindBinary, Bytes: raw, Subtype: sub}, nil
	}
	if v.Kind != core.KindDocument {
		return core.Value{}, core.Newf(core.KindValidation, "$binary value must be an object")
	}
	b64v, ok := Get(v.Doc, "base64")
	if !ok || b64v.Kind != core.KindString {
		return core.Value{}, core.Newf(core.KindValidation, "$binary.base64 must be a string")
	}
	subv, ok := Get(v.Doc, "subType")
	if !ok || subv.Kind != core.KindString {
		return core.Value{}, core.Newf(core.KindValidation, "$binary.subType must be a string")
	}
	raw, err := base64.StdEncoding.DecodeString(b64v.Str)
	if err != nil {
		return core.Value{}, core.Wrap(core.KindValidation, err, "invalid $binary base64")
	}
	sub, err := parseSubType(subv.Str)
	if err != nil {
		return core.Value{}, err
	}
	return core.Value{Kind: core.KindBinary, Bytes: raw, Subtype: sub}, nil
}

func parseSubType(s string) (byte, error) {
	if len(s) == 2 {
		if b, err := hex.DecodeString(s); err == nil {
			return b[0], nil
		}
	}
	// Accept decimal subtype strings as well (legacy extended JSON).
	if n, err := strconv.ParseUint(s, 10, 8); err == nil {
		return byte(n), nil
	}
	return 0, core.Newf(core.KindValidation, "invalid binary subType %q", s)
}

func parseRegexValue(v core.Value) (core.Value, error) {
	if v.Kind != core.KindDocument {
		return core.Value{}, core.Newf(core.KindValidation, "$regularExpression must be an object")
	}
	pat, ok := Get(v.Doc, "pattern")
	if !ok || pat.Kind != core.KindString {
		return core.Value{}, core.Newf(core.KindValidation, "$regularExpression.pattern must be a string")
	}
	opts := core.Value{Kind: core.KindString}
	if ov, ok := Get(v.Doc, "options"); ok {
		if ov.Kind != core.KindString {
			return core.Value{}, core.Newf(core.KindValidation, "$regularExpression.options must be a string")
		}
		opts = ov
	}
	return core.Value{Kind: core.KindRegex, Regex: pat.Str, RegexOptions: opts.Str}, nil
}

func parseU32Field(v core.Value, name string) (uint32, error) {
	var n uint64
	switch v.Kind {
	case core.KindInt32:
		if v.Int32 < 0 {
			return 0, core.Newf(core.KindValidation, "%s must be non-negative", name)
		}
		n = uint64(v.Int32)
	case core.KindInt64:
		if v.Int64 < 0 {
			return 0, core.Newf(core.KindValidation, "%s must be non-negative", name)
		}
		n = uint64(v.Int64)
	case core.KindDouble:
		if v.Double < 0 || v.Double != math.Trunc(v.Double) {
			return 0, core.Newf(core.KindValidation, "%s must be an unsigned integer", name)
		}
		n = uint64(v.Double)
	default:
		return 0, core.Newf(core.KindValidation, "%s must be an unsigned integer", name)
	}
	if n > math.MaxUint32 {
		return 0, core.Newf(core.KindValidation, "%s exceeds uint32", name)
	}
	return uint32(n), nil
}

func parseTimestampValue(v core.Value) (core.Value, error) {
	if v.Kind != core.KindDocument {
		return core.Value{}, core.Newf(core.KindValidation, "$timestamp must be an object")
	}
	tv, ok := Get(v.Doc, "t")
	if !ok {
		return core.Value{}, core.Newf(core.KindValidation, "$timestamp.t missing")
	}
	iv, ok := Get(v.Doc, "i")
	if !ok {
		return core.Value{}, core.Newf(core.KindValidation, "$timestamp.i missing")
	}
	t, err := parseU32Field(tv, "$timestamp.t")
	if err != nil {
		return core.Value{}, err
	}
	i, err := parseU32Field(iv, "$timestamp.i")
	if err != nil {
		return core.Value{}, err
	}
	return core.Value{Kind: core.KindTimestamp, Timestamp: uint64(t)<<32 | uint64(i)}, nil
}
