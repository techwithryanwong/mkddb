package doc

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

func ftVInt(n int32) core.Value      { return core.Value{Kind: core.KindInt32, Int32: n} }
func ftVLong(n int64) core.Value     { return core.Value{Kind: core.KindInt64, Int64: n} }
func ftVDouble(n float64) core.Value { return core.Value{Kind: core.KindDouble, Double: n} }
func ftVStr(s string) core.Value     { return core.Value{Kind: core.KindString, Str: s} }
func ftVBool(b bool) core.Value      { return core.Value{Kind: core.KindBool, Bool: b} }
func ftVNull() core.Value            { return core.Value{Kind: core.KindNull} }
func ftVArr(vs ...core.Value) core.Value {
	return core.Value{Kind: core.KindArray, Array: vs}
}
func ftVDoc(fields ...core.Field) core.Value {
	return core.Value{Kind: core.KindDocument, Doc: core.Document(fields)}
}
func ftF(key string, v core.Value) core.Field { return core.Field{Key: key, Value: v} }

func ftMustFilter(t *testing.T, mql string) *Filter {
	t.Helper()
	f, err := ParseFilter(mql)
	if err != nil {
		t.Fatalf("ParseFilter(%s): %v", mql, err)
	}
	return f
}

func ftMatch(t *testing.T, f *Filter, doc core.Document) bool {
	t.Helper()
	ok, err := f.Match(doc)
	if err != nil {
		t.Fatalf("Match error: %v", err)
	}
	return ok
}

func TestFilterBasicOperatorsAndMongoSemantics(t *testing.T) {
	docs := map[string]core.Document{
		"missing":  {},
		"null":     {ftF("a", ftVNull())},
		"one":      {ftF("a", ftVInt(1))},
		"oneLong":  {ftF("a", ftVLong(1))},
		"oneDbl":   {ftF("a", ftVDouble(1.0))},
		"two":      {ftF("a", ftVInt(2))},
		"five":     {ftF("a", ftVInt(5))},
		"str":      {ftF("a", ftVStr("hello"))},
		"strA":     {ftF("a", ftVStr("A"))},
		"arr123":   {ftF("a", ftVArr(ftVInt(1), ftVInt(2), ftVInt(3)))},
		"arrNull":  {ftF("a", ftVArr(ftVNull(), ftVInt(1)))},
		"arrEmpty": {ftF("a", ftVArr())},
		"arrStr":   {ftF("a", ftVArr(ftVStr("x"), ftVStr("yz")))},
		"arrDocs": {ftF("a", ftVArr(
			ftVDoc(ftF("b", ftVInt(1))),
			ftVDoc(ftF("b", ftVInt(2))),
		))},
		"nested": {ftF("a", ftVDoc(
			ftF("b", ftVInt(1)),
			ftF("c", ftVArr(ftVInt(4), ftVInt(8))),
		))},
		"fanout": {ftF("items", ftVArr(
			ftVDoc(ftF("sku", ftVStr("x")), ftF("qty", ftVInt(2))),
			ftVDoc(ftF("sku", ftVStr("y")), ftF("qty", ftVInt(7))),
		))},
		"arrNumIdx": {ftF("arr", ftVArr(ftVInt(10), ftVStr("twenty"), ftVNull()))},
		"aNumIdx":   {ftF("a", ftVArr(ftVInt(10), ftVStr("twenty"), ftVNull()))},
		"arrNoNull": {ftF("arr", ftVArr(ftVInt(10), ftVInt(20), ftVInt(30)))},
		"nestedArr": {ftF("a", ftVArr(ftVArr(ftVInt(4)), ftVInt(5)))},
		"objKey0":   {ftF("a", ftVDoc(ftF("0", ftVStr("zero"))))},
		"mixedArr":  {ftF("a", ftVArr(ftVStr("s"), ftVInt(3), ftVBool(true)))},
	}

	type tc struct {
		filter string
		yes    []string
		no     []string
	}
	cases := []tc{
		{"{}", []string{"missing", "null", "one", "arr123"}, nil},
		{`{"a":1}`, []string{"one", "oneLong", "oneDbl", "arr123", "arrNull"}, []string{"missing", "null", "two", "str", "arrEmpty", "arrStr", "nestedArr"}},
		{`{"a":null}`, []string{"missing", "null", "arrNull"}, []string{"one", "two", "arrEmpty", "nested"}},
		{`{"a":{"$eq":null}}`, []string{"missing", "null", "arrNull"}, []string{"one"}},
		{`{"a":{"$ne":null}}`, []string{"one", "two", "str", "arr123"}, []string{"missing", "null", "arrNull"}},
		{`{"a":{"$ne":1}}`, []string{"missing", "null", "two", "str", "aNumIdx", "nestedArr"}, []string{"one", "oneLong", "arr123", "arrNull"}},
		{`{"a":{"$gt":2}}`, []string{"five", "arr123", "aNumIdx", "nestedArr"}, []string{"missing", "null", "one", "two", "str", "arrEmpty"}},
		{`{"a":{"$gte":2}}`, []string{"two", "five", "arr123", "aNumIdx", "nestedArr"}, []string{"missing", "one", "oneDbl"}},
		{`{"a":{"$lt":2}}`, []string{"one", "oneLong", "oneDbl", "arr123", "arrNull"}, []string{"missing", "null", "two", "str", "arrEmpty"}},
		{`{"a":{"$lte":2}}`, []string{"one", "oneDbl", "two", "arr123"}, []string{"five", "missing", "str"}},
		{`{"a":{"$gt":1,"$lt":4}}`, []string{"two", "arr123", "mixedArr"}, []string{"one", "five", "arrStr"}},
		{`{"a":{"$gt":"a"}}`, []string{"str", "arrStr", "mixedArr"}, []string{"one", "five", "strA"}},
		{`{"a":{"$in":[1,5]}}`, []string{"one", "oneLong", "oneDbl", "five", "arr123", "arrNull"}, []string{"missing", "null", "two", "str", "arrEmpty"}},
		{`{"a":{"$in":[null,"x"]}}`, []string{"missing", "null", "arrNull", "arrStr"}, []string{"one", "arr123", "arrEmpty"}},
		{`{"a":{"$in":[]}}`, nil, []string{"missing", "null", "one", "arr123", "arrEmpty"}},
		{`{"a":{"$nin":[1,5]}}`, []string{"missing", "null", "two", "str", "arrStr", "aNumIdx", "arrEmpty"}, []string{"one", "five", "arr123", "arrNull"}},
		{`{"a":{"$nin":[null]}}`, []string{"one", "two", "str", "arr123", "arrEmpty"}, []string{"missing", "null", "arrNull"}},
		{`{"a":{"$nin":[]}}`, []string{"missing", "null", "one", "arrEmpty"}, nil},
		{`{"a":{"$exists":true}}`, []string{"null", "one", "arrEmpty", "nested"}, []string{"missing"}},
		{`{"a":{"$exists":false}}`, []string{"missing"}, []string{"null", "one", "arrEmpty"}},
		{`{"a.b":1}`, []string{"nested"}, []string{"missing", "one", "null"}},
		{`{"a.b":null}`, []string{"missing", "one", "null", "arrEmpty"}, []string{"nested"}},
		{`{"a.c":8}`, []string{"nested"}, []string{"missing"}},
		{`{"a.c":{"$gt":5,"$lt":10}}`, []string{"nested"}, []string{"missing"}},
		{`{"items.sku":"x"}`, []string{"fanout"}, []string{"missing", "one"}},
		{`{"items.qty":{"$gt":5}}`, []string{"fanout"}, []string{"missing"}},
		{`{"items.0.sku":"x"}`, []string{"fanout"}, []string{"missing"}},
		{`{"items.1.sku":"y"}`, []string{"fanout"}, []string{"missing"}},
		{`{"items.1.sku":"x"}`, nil, []string{"fanout"}},
		{`{"arr.0":10}`, []string{"arrNumIdx"}, []string{"missing", "arr123"}},
		{`{"arr.1":"twenty"}`, []string{"arrNumIdx"}, []string{"missing"}},
		{`{"arr.2":null}`, []string{"arrNumIdx", "missing"}, []string{"arrNoNull"}},
		{`{"a.0":"zero"}`, []string{"objKey0"}, []string{"arrNumIdx"}},
		{`{"a":{"$type":"int"}}`, []string{"one", "five", "arr123", "nestedArr", "mixedArr", "arrNull", "aNumIdx"}, []string{"oneLong", "oneDbl", "str", "missing", "null", "arrStr"}},
		{`{"a":{"$type":"number"}}`, []string{"one", "oneLong", "oneDbl", "arr123", "nestedArr", "mixedArr", "arrNull"}, []string{"str", "missing", "null"}},
		{`{"a":{"$type":"long"}}`, []string{"oneLong"}, []string{"one", "oneDbl"}},
		{`{"a":{"$type":"double"}}`, []string{"oneDbl"}, []string{"one"}},
		{`{"a":{"$type":"string"}}`, []string{"str", "strA", "arrStr", "mixedArr"}, []string{"one", "missing", "arrEmpty"}},
		{`{"a":{"$type":"array"}}`, []string{"arr123", "arrEmpty", "arrStr", "aNumIdx", "mixedArr", "nestedArr"}, []string{"one", "nested", "missing"}},
		{`{"a":{"$type":"object"}}`, []string{"nested", "objKey0"}, []string{"one", "arr123"}},
		{`{"a":{"$type":"null"}}`, []string{"null", "arrNull"}, []string{"missing", "one", "arrEmpty"}},
		{`{"a":{"$type":16}}`, []string{"one", "five", "arr123", "arrNull"}, []string{"oneLong", "oneDbl"}},
		{`{"a":{"$type":18}}`, []string{"oneLong"}, []string{"one"}},
		{`{"a":{"$type":4}}`, []string{"arr123", "arrEmpty"}, []string{"one"}},
		{`{"a":{"$type":["string","bool"]}}`, []string{"str", "arrStr", "mixedArr"}, []string{"one", "missing"}},
		{`{"a":{"$type":"bool"}}`, []string{"mixedArr"}, []string{"one", "missing"}},
		{`{"a":{"$regex":"^h"}}`, []string{"str"}, []string{"strA", "one", "missing", "arrStr"}},
		{`{"a":{"$regex":"^a","$options":"i"}}`, []string{"strA"}, []string{"str", "arrStr", "one"}},
		{`{"a":{"$regex":"^x$","$options":"i"}}`, []string{"arrStr"}, []string{"str"}},
		{`{"a":{"$regex":"line1$","$options":"m"}}`, nil, []string{"str"}},
		{`{"a":{"$regex":"a b c","$options":"x"}}`, nil, []string{"str"}},
		{`{"a":{"$regex":"hello","$options":"s"}}`, []string{"str"}, []string{"one"}},
		{`{"a":{"$regex":"^H"}}`, nil, []string{"str", "strA"}},
		{`{"a":{"$regularExpression":{"pattern":"^A","options":""}}}`, []string{"strA"}, []string{"str"}},
		{`{"a":{"$regex":"^a","$options":"i"}}`, []string{"strA"}, []string{"str"}},
		{`{"a":{"$in":[{"$regularExpression":{"pattern":"^H","options":""}}, {"$regularExpression":{"pattern":"^A","options":""}}]}}`, []string{"strA"}, []string{"str", "one"}},
		{`{"a":{"$not":{"$regex":"^h"}}}`, []string{"missing", "null", "one", "strA", "arrStr"}, []string{"str"}},
		{`{"a":{"$regex":"^zzz"}}`, nil, []string{"missing", "null", "one", "str"}},
		{`{"a":{"$mod":[2,0]}}`, []string{"two", "arr123"}, []string{"one", "five", "missing", "str", "null"}},
		{`{"a":{"$mod":[3,2]}}`, []string{"five", "arr123", "two"}, []string{"one", "missing"}},
		{`{"a":{"$size":3}}`, []string{"arr123", "mixedArr"}, []string{"arrEmpty", "arrStr", "one", "missing"}},
		{`{"a":{"$size":0}}`, []string{"arrEmpty"}, []string{"arr123", "one"}},
		{`{"a":{"$all":[1,2]}}`, []string{"arr123"}, []string{"arrNull", "arrEmpty", "one", "oneLong", "arrStr"}},
		{`{"a":{"$all":[1]}}`, []string{"one", "oneLong", "oneDbl", "arr123", "arrNull"}, []string{"missing", "two", "arrEmpty", "nestedArr"}},
		{`{"a":{"$all":[]}}`, nil, []string{"missing", "null", "arr123", "one", "arrEmpty"}},
		{`{"a":{"$all":[{"$regularExpression":{"pattern":"^h","options":""}}]}}`, []string{"str"}, []string{"strA", "arrStr", "one"}},
		{`{"a":{"$elemMatch":{"$gt":2,"$lt":6}}}`, []string{"arr123", "nestedArr"}, []string{"one", "five", "str", "missing", "arrStr"}},
		{`{"a":{"$elemMatch":{"$eq":3}}}`, []string{"arr123", "mixedArr"}, []string{"one", "arrEmpty", "missing"}},
		{`{"a":{"$elemMatch":{"b":1}}}`, []string{"arrDocs"}, []string{"nested", "one", "arr123", "missing"}},
		{`{"items":{"$elemMatch":{"sku":"y","qty":{"$gt":5}}}}`, []string{"fanout"}, []string{"missing", "one"}},
		{`{"a":{"$not":{"$gt":2}}}`, []string{"missing", "null", "one", "two", "str", "arrNull", "arrEmpty"}, []string{"five", "arr123", "aNumIdx", "nestedArr"}},
		{`{"a":{"$not":{"$in":[1,5]}}}`, []string{"missing", "null", "two", "str", "arrEmpty"}, []string{"one", "five", "arr123", "arrNull"}},
		{`{"$and":[{"a":{"$gt":1}},{"a":{"$lt":4}}]}`, []string{"two", "arr123", "mixedArr"}, []string{"one", "five", "missing"}},
		{`{"$or":[{"a":1},{"a":2}]}`, []string{"one", "oneLong", "oneDbl", "two", "arr123", "arrNull"}, []string{"five", "missing", "str"}},
		{`{"$nor":[{"a":1},{"a":2}]}`, []string{"missing", "null", "five", "str", "arrEmpty", "arrStr", "aNumIdx", "mixedArr"}, []string{"one", "two", "arr123"}},
		{`{"$or":[{"a":1},{}]}`, []string{"missing", "one", "str", "arrEmpty"}, nil},
		{`{"$and":[{},{}]}`, []string{"missing", "one"}, nil},
	}
	for _, c := range cases {
		f := ftMustFilter(t, c.filter)
		for _, name := range c.yes {
			doc, ok := docs[name]
			if !ok {
				t.Fatalf("unknown doc %s", name)
			}
			if !ftMatch(t, f, doc) {
				t.Errorf("filter %s: doc %s: got false, want true\n%s", c.filter, name, f.Explain())
			}
		}
		for _, name := range c.no {
			doc, ok := docs[name]
			if !ok {
				t.Fatalf("unknown doc %s", name)
			}
			if ftMatch(t, f, doc) {
				t.Errorf("filter %s: doc %s: got true, want false\n%s", c.filter, name, f.Explain())
			}
		}
	}
}

func TestFilterExprSubset(t *testing.T) {
	doc := core.Document{
		ftF("a", ftVInt(5)),
		ftF("b", ftVInt(3)),
		ftF("s", ftVStr("hi")),
		ftF("arr", ftVArr(ftVInt(1), ftVInt(2))),
		ftF("nested", ftVDoc(ftF("x", ftVInt(10)))),
		ftF("n", ftVNull()),
	}
	type tc struct {
		filter string
		want   bool
	}
	cases := []tc{
		{`{"$expr":{"$eq":["$a",5]}}`, true},
		{`{"$expr":{"$eq":["$a",5.0]}}`, true},
		{`{"$expr":{"$eq":["$a","5"]}}`, false},
		{`{"$expr":{"$ne":["$a",6]}}`, true},
		{`{"$expr":{"$gt":["$a","$b"]}}`, true},
		{`{"$expr":{"$gte":["$a",5]}}`, true},
		{`{"$expr":{"$lt":["$b",5]}}`, true},
		{`{"$expr":{"$lte":["$a",4]}}`, false},
		{`{"$expr":{"$eq":[{"$cmp":["$a",4]},1]}}`, true},
		{`{"$expr":{"$and":[{"$gt":["$a",1]},{"$lt":["$b",5]}]}}`, true},
		{`{"$expr":{"$and":[{"$gt":["$a",1]},{"$lt":["$b",2]}]}}`, false},
		{`{"$expr":{"$or":[{"$eq":["$a",0]},{"$eq":["$b",3]}]}}`, true},
		{`{"$expr":{"$not":[{"$eq":["$a",0]}]}}`, true},
		{`{"$expr":{"$add":["$a","$b"]}}`, true},
		{`{"$expr":{"$eq":[{"$add":["$a","$b"]},8]}}`, true},
		{`{"$expr":{"$eq":[{"$subtract":["$a","$b"]},2]}}`, true},
		{`{"$expr":{"$eq":[{"$multiply":["$a","$b"]},15]}}`, true},
		{`{"$expr":{"$eq":[{"$divide":["$a",2]},2.5]}}`, true},
		{`{"$expr":{"$eq":[{"$mod":["$a",3]},2]}}`, true},
		{`{"$expr":{"$eq":[{"$abs":-5},5]}}`, true},
		{`{"$expr":{"$eq":[{"$ceil":1.2},2.0]}}`, true},
		{`{"$expr":{"$eq":[{"$floor":1.8},1.0]}}`, true},
		{`{"$expr":{"$eq":[{"$sqrt":9},3.0]}}`, true},
		{`{"$expr":{"$eq":[{"$pow":[2,3]},8.0]}}`, true},
		{`{"$expr":{"$eq":[{"$round":[2.4]},2.0]}}`, true},
		{`{"$expr":{"$eq":[{"$round":[2.567,2]},2.57]}}`, true},
		{`{"$expr":{"$eq":["$nested.x",10]}}`, true},
		{`{"$expr":{"$eq":["$missing",null]}}`, true},
		{`{"$expr":{"$eq":["$n",null]}}`, true},
		{`{"$expr":{"$cond":[{"$gt":["$a","$b"]},"yes","no"]}}`, true},
		{`{"$expr":{"$cond":{"if":{"$gt":["$a","$b"]},"then":false,"else":true}}}`, false},
		{`{"$expr":{"$ifNull":["$missing","$a"]}}`, true},
		{`{"$expr":{"$ifNull":[null,null,5]}}`, true},
		{`{"$expr":{"$literal":{"$gt":1}}}`, true},
		{`{"$expr":{"$eq":[{"$literal":1},1]}}`, true},
		{`{"$expr":{"$eq":["$arr",[1,2]]}}`, true},
		{`{"$expr":{"$literal":[]}}`, true},
		{`{"$expr":{"$literal":0}}`, false},
		{`{"$expr":{"$literal":null}}`, false},
		{`{"$expr":{"$literal":false}}`, false},
	}
	for _, c := range cases {
		f, err := ParseFilter(c.filter)
		if err != nil {
			t.Fatalf("parse %s: %v", c.filter, err)
		}
		ok, err := f.Match(doc)
		if err != nil {
			t.Fatalf("match %s: %v", c.filter, err)
		}
		if ok != c.want {
			t.Errorf("filter %s = %v want %v (%s)", c.filter, ok, c.want, f.Explain())
		}
	}
	f := ftMustFilter(t, `{"$expr":{"$eq":[{"$divide":["$a",0]},1]}}`)
	if _, err := f.Match(doc); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("divide by zero err=%v want validation", err)
	}
	f = ftMustFilter(t, `{"$expr":{"$eq":[{"x":"$a"},{"x":5}]}}`)
	if ok, err := f.Match(doc); err != nil || !ok {
		t.Fatalf("object expression eq: ok=%v err=%v", ok, err)
	}
}

func TestFilterParserValidationErrors(t *testing.T) {
	bad := []struct {
		filter string
		kind   core.Kind
	}{
		{`not json`, core.KindValidation},
		{`[]`, core.KindValidation},
		{`"str"`, core.KindValidation},
		{`{} trailing`, core.KindValidation},
		{`{"$foo":1}`, core.KindValidation},
		{`{"a":{"$foo":1}}`, core.KindValidation},
		{`{"a":{"$gt":1,"b":2}}`, core.KindValidation},
		{`{"a":{"$options":"i"}}`, core.KindValidation},
		{`{"a":{"$regex":1}}`, core.KindValidation},
		{`{"a":{"$regex":"("}}`, core.KindValidation},
		{`{"a":{"$regex":"x","$options":"q"}}`, core.KindValidation},
		{`{"a":{"$regex":"(?=x)"}}`, core.KindValidation},
		{`{"a":{"$regex":"(?!x)"}}`, core.KindValidation},
		{`{"a":{"$regex":"(?<=x)"}}`, core.KindValidation},
		{`{"a":{"$regex":"(?<!x)"}}`, core.KindValidation},
		{`{"a":{"$regex":"(?>x)"}}`, core.KindValidation},
		{`{"a":{"$regex":"(x)\\1"}}`, core.KindValidation},
		{`{"a":{"$regex":"x*+"}}`, core.KindValidation},
		{`{"a":{"$regex":"(?P<n>x)(?P=n)"}}`, core.KindValidation},
		{`{"a":{"$exists":"yes"}}`, core.KindValidation},
		{`{"a":{"$exists":1}}`, core.KindValidation},
		{`{"a":{"$in":1}}`, core.KindValidation},
		{`{"a":{"$nin":"x"}}`, core.KindValidation},
		{`{"a":{"$type":"bogus"}}`, core.KindValidation},
		{`{"a":{"$type":999}}`, core.KindValidation},
		{`{"a":{"$type":[]}}`, core.KindValidation},
		{`{"a":{"$type":true}}`, core.KindValidation},
		{`{"a":{"$size":-1}}`, core.KindValidation},
		{`{"a":{"$size":"2"}}`, core.KindValidation},
		{`{"a":{"$size":1.5}}`, core.KindValidation},
		{`{"a":{"$mod":[2]}}`, core.KindValidation},
		{`{"a":{"$mod":[0,1]}}`, core.KindValidation},
		{`{"a":{"$mod":[2,"x"]}}`, core.KindValidation},
		{`{"a":{"$mod":[2,1,0]}}`, core.KindValidation},
		{`{"a":{"$elemMatch":5}}`, core.KindValidation},
		{`{"a":{"$elemMatch":{}}}`, core.KindValidation},
		{`{"a":{"$all":1}}`, core.KindValidation},
		{`{"a":{"$all":[{"$elemMatch":1}]}}`, core.KindValidation},
		{`{"a":{"$not":5}}`, core.KindValidation},
		{`{"a":{"$not":{}}}`, core.KindValidation},
		{`{"a":{"$not":{"b":1}}}`, core.KindValidation},
		{`{"a":{"$gt":1,"$gt":2}}`, core.KindValidation},
		{`{"$not":{"a":1}}`, core.KindValidation},
		{`{"$and":{}}`, core.KindValidation},
		{`{"$and":[]}`, core.KindValidation},
		{`{"$and":[1]}`, core.KindValidation},
		{`{"$or":[]}`, core.KindValidation},
		{`{"$nor":"x"}`, core.KindValidation},
		{`{"$expr":{"$foo":1}}`, core.KindValidation},
		{`{"$expr":{"$eq":[1]}}`, core.KindValidation},
		{`{"$expr":{"$eq":1}}`, core.KindValidation},
		{`{"$expr":{"$and":[]}}`, core.KindValidation},
		{`{"$expr":{"$not":[1,2]}}`, core.KindValidation},
		{`{"$expr":{"$add":[]}}`, core.KindValidation},
		{`{"$expr":{"$cond":[1,2]}}`, core.KindValidation},
		{`{"$expr":{"$cond":{"if":true,"then":1}}}`, core.KindValidation},
		{`{"$expr":{"$ifNull":[1]}}`, core.KindValidation},
		{`{"$expr":{"$$UNKNOWN":1}}`, core.KindValidation},
		{`{"$expr":{"$divide":[1]}}`, core.KindValidation},
		{`{"$where":"1==1"}`, core.KindUnsupported},
		{`{"$text":{"$search":"x"}}`, core.KindUnsupported},
		{`{"$near":{"$geometry":{}}}`, core.KindUnsupported},
		{`{"a":{"$near":{"$geometry":{}}}}`, core.KindUnsupported},
		{`{"a":{"$bitsAllSet":1}}`, core.KindUnsupported},
	}
	pathBads := []string{
		`{"":1}`,
		`{"a..b":1}`,
		`{"a.":1}`,
		`{".a":1}`,
		`{"a.$**":1}`,
		`{"a.$":1}`,
		`{"$**":1}`,
	}
	for _, p := range pathBads {
		bad = append(bad, struct {
			filter string
			kind   core.Kind
		}{p, core.KindValidation})
	}
	for _, tc := range bad {
		f, err := ParseFilter(tc.filter)
		if err == nil {
			t.Errorf("ParseFilter(%s) succeeded, want error", tc.filter)
			continue
		}
		if got := core.KindOf(err); got != tc.kind {
			t.Errorf("ParseFilter(%s) kind=%v want %v (err=%v)", tc.filter, got, tc.kind, err)
		}
		if f != nil {
			t.Errorf("ParseFilter(%s) returned filter with error", tc.filter)
		}
	}
	if f, err := ParseFilter(""); err != nil || !f.IsEmpty() {
		t.Fatalf("ParseFilter(empty) = %v,%v", f, err)
	}
}

func TestFilterDepthAndSizeLimits(t *testing.T) {
	mk := func(depth int) string {
		s := `{"a":1}`
		for i := 1; i < depth; i++ {
			s = `{"$and":[` + s + `]}`
		}
		return s
	}
	if _, err := ParseFilter(mk(core.MaxFilterDepth - 1)); err != nil {
		t.Fatalf("filter at depth limit failed: %v", err)
	}
	if _, err := ParseFilter(mk(core.MaxFilterDepth + 2)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("filter past depth limit err=%v want validation", err)
	}
	huge := `{"a":"` + strings.Repeat("x", core.MaxDocumentBytes+1) + `"}`
	if _, err := ParseFilter(huge); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversized filter err=%v want validation", err)
	}
}

func TestFilterMetadataCompileAndMatchesBSON(t *testing.T) {
	f := ftMustFilter(t, `{"a":{"$gt":1},"b.c":2,"$expr":{"$eq":["$d",1]},"items":{"$elemMatch":{"x":1}}}`)
	if f.IsEmpty() {
		t.Fatal("non-empty filter reported empty")
	}
	fields := f.Fields()
	wantFields := []string{"a", "b.c", "d", "items"}
	if strings.Join(fields, ",") != strings.Join(wantFields, ",") {
		t.Fatalf("Fields() = %v want %v", fields, wantFields)
	}
	ex := f.Explain()
	for _, want := range []string{"AND", "a", "$gt", "b.c", "$expr", "items", "$elemMatch"} {
		if !strings.Contains(ex, want) {
			t.Errorf("Explain() missing %q:\n%s", want, ex)
		}
	}
	empty := ftMustFilter(t, `{}`)
	if !empty.IsEmpty() || empty.Explain() == "" {
		t.Fatalf("empty filter metadata: empty=%v explain=%q", empty.IsEmpty(), empty.Explain())
	}
	cf, err := CompileFilter(`{"a":1}`)
	if err != nil {
		t.Fatal(err)
	}
	doc := core.Document{ftF("a", ftVInt(1))}
	if ok, err := cf.Match(doc); err != nil || !ok {
		t.Fatalf("CompileFilter match = %v,%v", ok, err)
	}
	cd, err := CompileFilterDocument(core.Document{ftF("a", ftVInt(1))})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := cd.Match(doc); err != nil || !ok {
		t.Fatalf("CompileFilterDocument match = %v,%v", ok, err)
	}
	if _, err := CompileFilterValue(ftVInt(1)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("CompileFilterValue(non-doc) err=%v", err)
	}
	cv, err := CompileFilterValue(ftVDoc(ftF("a", ftVInt(1))))
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := cv.Match(doc); err != nil || !ok {
		t.Fatalf("CompileFilterValue match = %v,%v", ok, err)
	}

	raw, err := codec.EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := f.MatchesBSON(raw); err != nil || ok {
		t.Fatalf("MatchesBSON on a=1 with a>1 = %v,%v", ok, err)
	}
	f2 := ftMustFilter(t, `{"a":1}`)
	if ok, err := f2.MatchesBSON(raw); err != nil || !ok {
		t.Fatalf("MatchesBSON = %v,%v", ok, err)
	}
	if _, err := f2.MatchesBSON([]byte{1, 2, 3}); err == nil {
		t.Fatal("malformed BSON accepted")
	}
	lit := &Filter{Raw: `{"a":1}`}
	if ok, err := lit.Match(doc); err != nil || !ok {
		t.Fatalf("lazy Filter literal match = %v,%v", ok, err)
	}
	var nilF *Filter
	if _, err := nilF.Match(doc); err == nil {
		t.Fatal("nil filter Match did not return error")
	}
}

func TestFilterRegexExtendedOptionAndInlineFlags(t *testing.T) {
	doc := core.Document{ftF("s", ftVStr("ab cd\nzz"))}
	cases := []struct {
		filter string
		want   bool
	}{
		{`{"s":{"$regex":"ab cd","$options":"x"}}`, false},
		{`{"s":{"$regex":"a b\\ c d","$options":"x"}}`, true},
		{`{"s":{"$regex":"^ab cd$","$options":"m"}}`, true},
		{`{"s":{"$regex":"^zz$","$options":"m"}}`, true},
		{`{"s":{"$regex":"","$options":""}}`, true},
		{`{"s":{"$regex":"(?i)AB"}}`, true},
		{`{"s":{"$regex":"a#comment\nb cd","$options":"x"}}`, false},
		{`{"s":{"$regex":"a#comment\n","$options":"x"}}`, true},
	}
	for _, c := range cases {
		f := ftMustFilter(t, c.filter)
		ok, err := f.Match(doc)
		if err != nil {
			t.Fatalf("match %s: %v", c.filter, err)
		}
		if ok != c.want {
			t.Errorf("filter %s = %v want %v", c.filter, ok, c.want)
		}
	}
}

// ftRefMatch is a deliberately simple independent reference evaluator for the
// scalar field predicate subset exercised by the differential test.
func ftRefMatch(doc core.Document, path string, op string, target core.Value) bool {
	val, present := core.Value{}, false
	for _, f := range doc {
		if f.Key == path {
			val = f.Value
			present = true
			break
		}
	}
	eqAny := func(t core.Value) bool {
		if !present {
			return t.Kind == core.KindNull
		}
		var rec func(core.Value) bool
		rec = func(v core.Value) bool {
			if core.CompareBSON(v, t) == 0 {
				return true
			}
			if v.Kind == core.KindArray {
				for _, e := range v.Array {
					if rec(e) {
						return true
					}
				}
			}
			return false
		}
		return rec(val)
	}
	orderAny := func(cmp func(int) bool) bool {
		if !present {
			return false
		}
		var rec func(core.Value) bool
		rec = func(v core.Value) bool {
			if (v.IsNumber() && target.IsNumber()) || v.Kind == target.Kind {
				if cmp(core.CompareBSON(v, target)) {
					return true
				}
			}
			if v.Kind == core.KindArray {
				for _, e := range v.Array {
					if rec(e) {
						return true
					}
				}
			}
			return false
		}
		return rec(val)
	}
	switch op {
	case "$eq":
		return eqAny(target)
	case "$ne":
		return !eqAny(target)
	case "$gt":
		return orderAny(func(c int) bool { return c > 0 })
	case "$gte":
		return orderAny(func(c int) bool { return c >= 0 })
	case "$lt":
		return orderAny(func(c int) bool { return c < 0 })
	case "$lte":
		return orderAny(func(c int) bool { return c <= 0 })
	case "$exists":
		return present == target.Bool
	case "$in":
		for _, t := range target.Array {
			if eqAny(t) {
				return true
			}
		}
		return false
	case "$nin":
		for _, t := range target.Array {
			if eqAny(t) {
				return false
			}
		}
		return true
	}
	return false
}

func TestFilterDifferentialReference(t *testing.T) {
	rng := rand.New(rand.NewSource(20261231))
	genVal := func() core.Value {
		switch rng.Intn(8) {
		case 0:
			return ftVNull()
		case 1:
			return ftVBool(rng.Intn(2) == 0)
		case 2:
			return ftVInt(int32(rng.Intn(5) - 1))
		case 3:
			return ftVLong(int64(rng.Intn(5) - 1))
		case 4:
			return ftVDouble(float64(rng.Intn(5)-1) + 0.5)
		case 5:
			return ftVStr(fmt.Sprintf("s%d", rng.Intn(4)))
		case 6:
			arr := make([]core.Value, rng.Intn(4))
			for i := range arr {
				switch rng.Intn(4) {
				case 0:
					arr[i] = ftVInt(int32(rng.Intn(4)))
				case 1:
					arr[i] = ftVStr(fmt.Sprintf("s%d", rng.Intn(3)))
				case 2:
					arr[i] = ftVNull()
				default:
					arr[i] = ftVDouble(float64(rng.Intn(3)) + 0.5)
				}
			}
			return ftVArr(arr...)
		default:
			return ftVInt(int32(rng.Intn(3)))
		}
	}
	targets := []core.Value{
		ftVNull(), ftVInt(0), ftVInt(1), ftVLong(1), ftVDouble(1.5), ftVDouble(2.0),
		ftVStr("s0"), ftVStr("s1"), ftVBool(true),
	}
	paths := []string{"a", "b"}
	ops := []string{"$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$exists", "$in", "$nin"}
	for i := 0; i < 500; i++ {
		doc := core.Document{}
		for _, p := range paths {
			if rng.Intn(5) != 0 {
				doc = append(doc, ftF(p, genVal()))
			}
		}
		path := paths[rng.Intn(len(paths))]
		op := ops[rng.Intn(len(ops))]
		var target core.Value
		var mql string
		switch op {
		case "$exists":
			want := rng.Intn(2) == 0
			target = ftVBool(want)
			mql = fmt.Sprintf(`{%q:{%q:%v}}`, path, op, want)
		case "$in", "$nin":
			n := rng.Intn(3) + 1
			arr := make([]core.Value, n)
			parts := make([]string, n)
			for j := range arr {
				arr[j] = targets[rng.Intn(len(targets))]
				v := arr[j]
				switch v.Kind {
				case core.KindString:
					parts[j] = fmt.Sprintf(`%q`, v.Str)
				case core.KindNull:
					parts[j] = "null"
				case core.KindBool:
					parts[j] = fmt.Sprintf("%v", v.Bool)
				case core.KindDouble:
					parts[j] = fmt.Sprintf("%v", v.Double)
				case core.KindInt32:
					parts[j] = fmt.Sprintf("%d", v.Int32)
				case core.KindInt64:
					parts[j] = fmt.Sprintf("%d", v.Int64)
				}
			}
			target = ftVArr(arr...)
			mql = fmt.Sprintf(`{%q:{%q:[%s]}}`, path, op, strings.Join(parts, ","))
		default:
			target = targets[rng.Intn(len(targets))]
			switch target.Kind {
			case core.KindNull:
				mql = fmt.Sprintf(`{%q:{%q:null}}`, path, op)
			case core.KindString:
				mql = fmt.Sprintf(`{%q:{%q:"%s"}}`, path, op, target.Str)
			case core.KindBool:
				mql = fmt.Sprintf(`{%q:{%q:%v}}`, path, op, target.Bool)
			case core.KindInt32:
				mql = fmt.Sprintf(`{%q:{%q:%d}}`, path, op, target.Int32)
			case core.KindInt64:
				mql = fmt.Sprintf(`{%q:{%q:%d}}`, path, op, target.Int64)
			case core.KindDouble:
				mql = fmt.Sprintf(`{%q:{%q:%v}}`, path, op, target.Double)
			default:
				continue
			}
		}
		f, err := ParseFilter(mql)
		if err != nil {
			t.Fatalf("ParseFilter(%s): %v", mql, err)
		}
		got, err := f.Match(doc)
		if err != nil {
			t.Fatalf("Match(%s): %v", mql, err)
		}
		want := ftRefMatch(doc, path, op, target)
		if got != want {
			t.Fatalf("differential mismatch filter=%s doc=%+v got=%v want=%v", mql, doc, got, want)
		}
	}
}

func FuzzParseFilter(f *testing.F) {
	seeds := []string{
		`{}`,
		`{"a":1}`,
		`{"a":{"$gt":1,"$lt":5}}`,
		`{"a":{"$in":[1,"x",null]}}`,
		`{"a":{"$regex":"^x.*$","$options":"i"}}`,
		`{"a":{"$elemMatch":{"b":{"$gt":1}}}}`,
		`{"$and":[{"a":1},{"$or":[{"b":2},{"c":null}]}]}`,
		`{"$nor":[{"a":1}]}`,
		`{"$expr":{"$eq":[{"$add":["$a",1]},5]}}`,
		`{"a":{"$not":{"$exists":true}}}`,
		`not json`,
		`{"a":{"$where":"x"}}`,
	}
	for _, s := range seeds {
		f.Add(s)
	}
	sample := core.Document{
		ftF("a", ftVArr(ftVInt(1), ftVInt(2))),
		ftF("b", ftVStr("hello")),
		ftF("c", ftVDoc(ftF("d", ftVInt(4)))),
	}
	f.Fuzz(func(t *testing.T, mql string) {
		filter, err := ParseFilter(mql)
		if err != nil {
			return
		}
		_, _ = filter.Match(sample)
		_ = filter.IsEmpty()
		_ = filter.Fields()
		_ = filter.Explain()
	})
}
