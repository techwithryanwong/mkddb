package query

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func docOf(fields ...core.Field) core.Document { return core.Document(fields) }
func fInt(k string, v int64) core.Field        { return core.Field{Key: k, Value: intValue(v)} }
func fDouble(k string, v float64) core.Field   { return core.Field{Key: k, Value: doubleValue(v)} }
func fStr(k, v string) core.Field              { return core.Field{Key: k, Value: strValue(v)} }
func fArr(k string, vals ...core.Value) core.Field {
	return core.Field{Key: k, Value: arrayValue(vals)}
}
func fDate(k string, ms int64) core.Field { return core.Field{Key: k, Value: dateValue(ms)} }

func numEquals(v core.Value, want float64) bool {
	f, ok := numericFloat(v)
	return ok && math.Abs(f-want) < 1e-9
}

func getFieldValue(t *testing.T, doc core.Document, key string) (core.Value, bool) {
	t.Helper()
	for _, f := range doc {
		if f.Key == key {
			return f.Value, true
		}
	}
	return core.Value{}, false
}

func evalExprJSON(t *testing.T, raw string, doc core.Document, hook FunctionHook, nowMS int64) (core.Value, error) {
	t.Helper()
	expr, err := ParseExpressionJSON(raw)
	if err != nil {
		return core.Value{}, err
	}
	ev := &ExprEvaluator{NowMS: nowMS, FunctionHook: hook}
	return ev.Eval(context.Background(), expr, doc)
}

func TestExprEvaluatorOperators(t *testing.T) {
	type tc struct {
		name string
		expr string
		doc  core.Document
		want core.Value
	}
	num := func(f float64) core.Value { return doubleValue(f) }
	cases := []tc{
		{"add", `{"$add":[1,2,3]}`, nil, intValue(6)},
		{"sub", `{"$subtract":[10,3]}`, nil, intValue(7)},
		{"mul", `{"$multiply":[2,3,4]}`, nil, intValue(24)},
		{"div", `{"$divide":[7,2]}`, nil, num(3.5)},
		{"mod", `{"$mod":[10,3]}`, nil, intValue(1)},
		{"abs", `{"$abs":-5}`, nil, num(5)},
		{"ceil", `{"$ceil":1.2}`, nil, num(2)},
		{"floor", `{"$floor":1.8}`, nil, num(1)},
		{"round", `{"$round":[1.234,2]}`, nil, num(1.23)},
		{"sqrt", `{"$sqrt":9}`, nil, num(3)},
		{"pow", `{"$pow":[2,10]}`, nil, num(1024)},
		{"eq numeric", `{"$eq":[1,1.0]}`, nil, boolValue(true)},
		{"ne", `{"$ne":["a","b"]}`, nil, boolValue(true)},
		{"gt", `{"$gt":[3,2]}`, nil, boolValue(true)},
		{"lte", `{"$lte":[3,2]}`, nil, boolValue(false)},
		{"cmp", `{"$cmp":[1,2]}`, nil, intValue(-1)},
		{"and", `{"$and":[true,1,"x"]}`, nil, boolValue(true)},
		{"and false", `{"$and":[true,0,"x"]}`, nil, boolValue(false)},
		{"or", `{"$or":[false,0]}`, nil, boolValue(false)},
		{"not", `{"$not":0}`, nil, boolValue(true)},
		{"cond array", `{"$cond":[{"$gt":["$age",18]},"adult","minor"]}`, docOf(fInt("age", 20)), strValue("adult")},
		{"cond doc", `{"$cond":{"if":{"$lt":["$age",18]},"then":"minor","else":"adult"}}`, docOf(fInt("age", 10)), strValue("minor")},
		{"switch", `{"$switch":{"branches":[{"case":{"$eq":["$k",1]},"then":"one"},{"case":{"$eq":["$k",2]},"then":"two"}],"default":"other"}}`, docOf(fInt("k", 2)), strValue("two")},
		{"switch default", `{"$switch":{"branches":[{"case":{"$eq":["$k",1]},"then":"one"}],"default":"other"}}`, docOf(fInt("k", 9)), strValue("other")},
		{"ifNull missing", `{"$ifNull":["$missing","fallback"]}`, docOf(fInt("a", 1)), strValue("fallback")},
		{"ifNull null", `{"$ifNull":["$x","fallback"]}`, docOf(core.Field{Key: "x", Value: nullValue()}), strValue("fallback")},
		{"ifNull value", `{"$ifNull":["$x","fallback"]}`, docOf(fInt("x", 5)), intValue(5)},
		{"concat", `{"$concat":["a","-","b"]}`, nil, strValue("a-b")},
		{"concat null", `{"$concat":["a",null]}`, nil, nullValue()},
		{"toLower", `{"$toLower":"AbC"}`, nil, strValue("abc")},
		{"toUpper", `{"$toUpper":"aBc"}`, nil, strValue("ABC")},
		{"strLenCP", `{"$strLenCP":"héllo"}`, nil, intValue(5)},
		{"strLenBytes", `{"$strLenBytes":"héllo"}`, nil, intValue(6)},
		{"substrCP", `{"$substrCP":["héllo",1,3]}`, nil, strValue("éll")},
		{"split", `{"$split":["a,b,c",","]}`, nil, arrayValue([]core.Value{strValue("a"), strValue("b"), strValue("c")})},
		{"trim", `{"$trim":{"input":"  hi  "}}`, nil, strValue("hi")},
		{"ltrim", `{"$ltrim":{"input":"xxhi","chars":"x"}}`, nil, strValue("hi")},
		{"rtrim", `{"$rtrim":{"input":"hixx","chars":"x"}}`, nil, strValue("hi")},
		{"replaceAll", `{"$replaceAll":["a-b-c","-","_"]}`, nil, strValue("a_b_c")},
		{"replaceOne", `{"$replaceOne":["a-b-c","-","_"]}`, nil, strValue("a_b-c")},
		{"strcasecmp", `{"$strcasecmp":["Ab","aB"]}`, nil, intValue(0)},
		{"regexMatch", `{"$regexMatch":{"input":"Hello","regex":"^hel","options":"i"}}`, nil, boolValue(true)},
		{"regexFind", `{"$regexFind":{"input":"abc123","regex":"(\\d+)"}}`, nil, docValue(docOf(fStr("match", "123"), fInt("idx", 3), fArr("captures", strValue("123"))))},
		{"arrayElemAt", `{"$arrayElemAt":[[1,2,3],-1]}`, nil, intValue(3)},
		{"arrayElemAt missing", `{"$arrayElemAt":[[1,2],5]}`, nil, nullValue()},
		{"size", `{"$size":"$arr"}`, docOf(fArr("arr", intValue(1), intValue(2))), intValue(2)},
		{"slice", `{"$slice":[[1,2,3,4],[1,2]]}`, nil, arrayValue([]core.Value{intValue(2), intValue(3)})},
		{"concatArrays", `{"$concatArrays":[[1,2],[3]]}`, nil, arrayValue([]core.Value{intValue(1), intValue(2), intValue(3)})},
		{"reverseArray", `{"$reverseArray":[1,2,3]}`, nil, arrayValue([]core.Value{intValue(3), intValue(2), intValue(1)})},
		{"first", `{"$first":[7,8]}`, nil, intValue(7)},
		{"last", `{"$last":[7,8]}`, nil, intValue(8)},
		{"first empty", `{"$first":[]}`, nil, nullValue()},
		{"in", `{"$in":[2,[1,2,3]]}`, nil, boolValue(true)},
		{"indexOfArray", `{"$indexOfArray":[[10,20,30],20]}`, nil, intValue(1)},
		{"range", `{"$range":[0,6,2]}`, nil, arrayValue([]core.Value{intValue(0), intValue(2), intValue(4)})},
		{"objectToArray", `{"$objectToArray":{"a":1,"b":2}}`, nil, arrayValue([]core.Value{
			docValue(core.Document{{Key: "k", Value: strValue("a")}, {Key: "v", Value: intValue(1)}}),
			docValue(core.Document{{Key: "k", Value: strValue("b")}, {Key: "v", Value: intValue(2)}}),
		})},
		{"arrayToObject", `{"$arrayToObject":[["x",1],["y",2]]}`, nil, docValue(core.Document{{Key: "x", Value: intValue(1)}, {Key: "y", Value: intValue(2)}})},
		{"mergeObjects", `{"$mergeObjects":[{"a":1},{"b":2},{"a":3}]}`, nil, docValue(core.Document{{Key: "a", Value: intValue(3)}, {Key: "b", Value: intValue(2)}})},
		{"setUnion", `{"$setUnion":[[1,2],[2,3]]}`, nil, arrayValue([]core.Value{intValue(1), intValue(2), intValue(3)})},
		{"setIntersection", `{"$setIntersection":[[1,2,3],[2,3,4]]}`, nil, arrayValue([]core.Value{intValue(2), intValue(3)})},
		{"setDifference", `{"$setDifference":[[1,2,3],[2]]}`, nil, arrayValue([]core.Value{intValue(1), intValue(3)})},
		{"setEquals", `{"$setEquals":[[1,2],[2,1]]}`, nil, boolValue(true)},
		{"setIsSubset", `{"$setIsSubset":[[1],[1,2]]}`, nil, boolValue(true)},
		{"anyElementTrue", `{"$anyElementTrue":[[false,0,1]]}`, nil, boolValue(true)},
		{"allElementsTrue", `{"$allElementsTrue":[[1,"x"]]}`, nil, boolValue(true)},
		{"map", `{"$map":{"input":"$arr","as":"v","in":{"$multiply":["$$v",2]}}}`, docOf(fArr("arr", intValue(1), intValue(2))), arrayValue([]core.Value{intValue(2), intValue(4)})},
		{"filter", `{"$filter":{"input":"$arr","as":"v","cond":{"$gt":["$$v",1]}}}`, docOf(fArr("arr", intValue(1), intValue(2), intValue(3))), arrayValue([]core.Value{intValue(2), intValue(3)})},
		{"reduce", `{"$reduce":{"input":"$arr","initialValue":0,"in":{"$add":["$$value","$$this"]}}}`, docOf(fArr("arr", intValue(1), intValue(2), intValue(3))), intValue(6)},
		{"let", `{"$let":{"vars":{"x":{"$add":["$a",1]}},"in":{"$multiply":["$$x",2]}}}`, docOf(fInt("a", 2)), intValue(6)},
		{"type missing", `{"$type":"$missing"}`, docOf(fInt("a", 1)), strValue("missing")},
		{"type null", `{"$type":"$x"}`, docOf(core.Field{Key: "x", Value: nullValue()}), strValue("null")},
		{"type double", `{"$type":1.5}`, nil, strValue("double")},
		{"type string", `{"$type":"s"}`, nil, strValue("string")},
		{"type array", `{"$type":{"$literal":[]}}`, nil, strValue("array")},
		{"isNumber", `{"$isNumber":"$x"}`, docOf(fDouble("x", 1.5)), boolValue(true)},
		{"toInt string", `{"$toInt":"42"}`, nil, intValue(42)},
		{"toLong", `{"$toLong":10000000000}`, nil, longValue(10000000000)},
		{"toDouble", `{"$toDouble":"1.5"}`, nil, num(1.5)},
		{"toString int", `{"$toString":42}`, nil, strValue("42")},
		{"toBool", `{"$toBool":1}`, nil, boolValue(true)},
		{"toDate ms", `{"$toDate":1700000000000}`, nil, dateValue(1700000000000)},
		{"toObjectId", `{"$toObjectId":"507f1f77bcf86cd799439011"}`, nil, func() core.Value {
			var oid core.ObjectID
			for i, b := range []byte{0x50, 0x7f, 0x1f, 0x77, 0xbc, 0xf8, 0x6c, 0xd7, 0x99, 0x43, 0x90, 0x11} {
				oid[i] = b
			}
			return core.Value{Kind: core.KindObjectIDValue, OID: oid}
		}()},
		{"convert onError", `{"$convert":{"input":"abc","to":"int","onError":-1}}`, nil, intValue(-1)},
		{"convert onNull", `{"$convert":{"input":"$missing","to":"int","onNull":0}}`, docOf(fInt("a", 1)), intValue(0)},
		{"dateToString default", `{"$dateToString":{"date":"$ts"}}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), strValue("2024-03-15T14:30:45.123Z")},
		{"year", `{"$year":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), intValue(2024)},
		{"month", `{"$month":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), intValue(3)},
		{"dayOfMonth", `{"$dayOfMonth":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), intValue(15)},
		{"hour", `{"$hour":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), intValue(14)},
		{"minute", `{"$minute":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), intValue(30)},
		{"second", `{"$second":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), intValue(45)},
		{"millisecond", `{"$millisecond":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), intValue(123)},
		{"dayOfWeek", `{"$dayOfWeek":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 0, time.UTC).UnixMilli())), intValue(6)},
		{"dayOfYear", `{"$dayOfYear":"$ts"}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 0, time.UTC).UnixMilli())), intValue(75)},
		{"dateAdd", `{"$dateAdd":{"startDate":"$ts","unit":"day","amount":2}}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 0, time.UTC).UnixMilli())), dateValue(time.Date(2024, 3, 17, 14, 30, 45, 0, time.UTC).UnixMilli())},
		{"dateDiff", `{"$dateDiff":{"startDate":"$ts","endDate":"$ts2","unit":"hour"}}`, docOf(fDate("ts", time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()), fDate("ts2", time.Date(2024, 1, 1, 5, 30, 0, 0, time.UTC).UnixMilli())), longValue(5)},
		{"dateTrunc hour", `{"$dateTrunc":{"date":"$ts","unit":"hour"}}`, docOf(fDate("ts", time.Date(2024, 3, 15, 14, 30, 45, 123e6, time.UTC).UnixMilli())), dateValue(time.Date(2024, 3, 15, 14, 0, 0, 0, time.UTC).UnixMilli())},
		{"dateFromString", `{"$dateFromString":{"dateString":"2024-03-15"}}`, nil, dateValue(time.Date(2024, 3, 15, 0, 0, 0, 0, time.UTC).UnixMilli())},
		{"getField", `{"$getField":{"field":"b","input":{"a":1,"b":2}}}`, nil, intValue(2)},
		{"setField", `{"$setField":{"field":"b","input":{"a":1},"value":2}}`, nil, docValue(core.Document{{Key: "a", Value: intValue(1)}, {Key: "b", Value: intValue(2)}})},
		{"unsetField", `{"$unsetField":{"field":"a","input":{"a":1,"b":2}}}`, nil, docValue(core.Document{{Key: "b", Value: intValue(2)}})},
		{"literal", `{"$literal":{"$eq":1}}`, nil, docValue(core.Document{{Key: "$eq", Value: intValue(1)}})},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := evalExprJSON(t, c.expr, c.doc, nil, 1700000000000)
			if err != nil {
				t.Fatalf("eval %s: %v", c.expr, err)
			}
			if core.CompareBSON(got, c.want) != 0 {
				t.Fatalf("eval %s = %+v want %+v", c.expr, got, c.want)
			}
		})
	}

	// Errors.
	if _, err := evalExprJSON(t, `{"$divide":[1,0]}`, nil, nil, 0); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("divide by zero err=%v", err)
	}
	if _, err := evalExprJSON(t, `{"$sqrt":-1}`, nil, nil, 0); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("sqrt negative err=%v", err)
	}
	if _, err := evalExprJSON(t, `{"$bogusOp":1}`, nil, nil, 0); err == nil {
		t.Fatal("unknown op should error")
	}
	if _, err := evalExprJSON(t, `{"$convert":{"input":"abc","to":"int"}}`, nil, nil, 0); err == nil {
		t.Fatal("convert without onError should error")
	}

	// $function hook.
	var hookedBody string
	var hookedArgs []core.Value
	hook := func(ctx context.Context, body string, args []core.Value) (core.Value, error) {
		hookedBody = body
		hookedArgs = args
		sum := int64(0)
		for _, a := range args {
			f, _ := numericFloat(a)
			sum += int64(f)
		}
		return intValue(sum), nil
	}
	got, err := evalExprJSON(t, `{"$function":{"body":"sum","args":[2,3]}}`, nil, hook, 0)
	if err != nil || got.Int32 != 5 || hookedBody != "sum" || len(hookedArgs) != 2 {
		t.Fatalf("function hook got=%+v err=%v body=%q args=%+v", got, err, hookedBody, hookedArgs)
	}
	if _, err := evalExprJSON(t, `{"$function":{"body":"sum","args":[2,3]}}`, nil, nil, 0); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("missing hook err=%v", err)
	}

	// $$NOW via a direct Variable expression.
	ev := &ExprEvaluator{NowMS: 1700000000000}
	v, err := ev.Eval(context.Background(), Variable{Name: "NOW"}, core.Document{})
	if err != nil || v.Kind != core.KindDateTime || v.TimeMs != 1700000000000 {
		t.Fatalf("$$NOW=%+v err=%v", v, err)
	}
	// Numeric comparison using helpers.
	if math.Abs(func() float64 { f, _ := numericFloat(num(3.5)); return f }()-3.5) > 1e-9 {
		t.Fatal("numeric helper broken")
	}
}

func TestParsePipelineAndLower(t *testing.T) {
	stages, err := ParsePipelineStagesJSON(`[
		{"$match":{"status":"active"}},
		{"$sort":{"age":-1}},
		{"$project":{"name":1,"_id":0}},
		{"$limit":5},
		{"$skip":1},
		{"$unwind":"$tags"},
		{"$lookup":{"from":"orders","localField":"_id","foreignField":"uid","as":"orders"}},
		{"$count":"n"}
	]`)
	if err != nil {
		t.Fatal(err)
	}
	if len(stages) != 8 || stages[0].Name != "$match" || stages[5].Path != "tags" || stages[6].From != "orders" || stages[6].AsField != "orders" {
		t.Fatalf("stages=%+v", stages)
	}
	plan, err := Lower(stages)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != PlanCount || plan.Field != "n" {
		t.Fatalf("root plan=%+v", plan)
	}
	// Walk and verify kinds present.
	kinds := map[PlanKind]bool{}
	WalkPlan(&plan, func(p *LogicalPlan) bool { kinds[p.Kind] = true; return true })
	for _, k := range []PlanKind{PlanScan, PlanFilter, PlanSort, PlanProject, PlanLimit, PlanSkip, PlanUnwind, PlanLookup, PlanCount} {
		if !kinds[k] {
			t.Fatalf("lowered plan missing kind %s: %s", k, plan.ExplainString())
		}
	}
	// Group lowering populates typed GroupExpr/AggregateSpecs.
	gs, err := ParsePipelineStagesJSON(`[{"$group":{"_id":"$cat","total":{"$sum":"$amount"},"n":{"$count":{}}}},{"$sort":{"total":-1}}]`)
	if err != nil {
		t.Fatal(err)
	}
	gplan, err := Lower(gs)
	if err != nil {
		t.Fatal(err)
	}
	var aggPlan *LogicalPlan
	WalkPlan(&gplan, func(p *LogicalPlan) bool {
		if p.Kind == PlanAggregate {
			aggPlan = p
		}
		return true
	})
	if aggPlan == nil || aggPlan.GroupExpr == nil || len(aggPlan.AggregateSpecs) != 2 {
		t.Fatalf("group lower=%+v", aggPlan)
	}
	if aggPlan.AggregateSpecs[0].As != "total" || aggPlan.AggregateSpecs[1].As != "n" {
		t.Fatalf("agg specs=%+v", aggPlan.AggregateSpecs)
	}
	sortPlan, _ := ParsePipelineStagesJSON(`[{"$sort":{"age":-1,"name":1}}]`)
	if _, err := Lower(sortPlan); err != nil {
		t.Fatal(err)
	}
	// Errors: non-array / invalid stage / unknown stage.
	if _, err := ParsePipelineStagesJSON(`{"$match":{}}`); err == nil {
		t.Fatal("non-array pipeline accepted")
	}
	if _, err := ParsePipelineStagesJSON(`[{"$bogus":{}}]`); err == nil {
		t.Fatal("unknown stage accepted")
	}
	if _, err := ParsePipelineStagesJSON(`[{"$match":{},"$sort":{}}]`); err == nil {
		t.Fatal("multi-key stage accepted")
	}
}

func TestAggregationStages(t *testing.T) {
	ctx := context.Background()
	opts := PipelineOptions{NowMS: 1700000000000}
	baseDocs := []core.Document{
		docOf(fInt("_id", 1), fStr("cat", "a"), fDouble("amount", 10), fInt("qty", 2), fArr("tags", strValue("x"), strValue("y")), fStr("region", "east"), core.Field{Key: "active", Value: boolValue(true)}),
		docOf(fInt("_id", 2), fStr("cat", "a"), fDouble("amount", 30), fInt("qty", 1), fArr("tags", strValue("y")), fStr("region", "west"), core.Field{Key: "active", Value: boolValue(true)}),
		docOf(fInt("_id", 3), fStr("cat", "b"), fDouble("amount", 20), fInt("qty", 4), fArr("tags"), fStr("region", "east"), core.Field{Key: "active", Value: boolValue(false)}),
		docOf(fInt("_id", 4), fStr("cat", "b"), fDouble("amount", 40), fInt("qty", 2), fArr("tags", strValue("z")), fStr("region", "west"), core.Field{Key: "active", Value: boolValue(true)}),
		docOf(fInt("_id", 5), fStr("cat", "c"), fDouble("amount", 50), fInt("qty", 1), fStr("tags", "scalar"), fStr("region", "east"), core.Field{Key: "active", Value: boolValue(true)}),
	}
	run := func(pipeline string) []core.Document {
		t.Helper()
		stages, err := ParsePipelineStagesJSON(pipeline)
		if err != nil {
			t.Fatalf("parse %s: %v", pipeline, err)
		}
		out, err := ExecutePipeline(ctx, stages, baseDocs, opts)
		if err != nil {
			t.Fatalf("run %s: %v", pipeline, err)
		}
		return out
	}

	// $match
	out := run(`[{"$match":{"cat":"a"}}]`)
	if len(out) != 2 {
		t.Fatalf("match len=%d", len(out))
	}
	// $match with operator
	out = run(`[{"$match":{"amount":{"$gte":40}}}]`)
	if len(out) != 2 {
		t.Fatalf("match range len=%d", len(out))
	}

	// $project inclusion + computed
	out = run(`[{"$match":{"_id":1}},{"$project":{"cat":1,"doubleAmt":{"$multiply":["$amount",2]},"_id":0}}]`)
	if len(out) != 1 {
		t.Fatalf("project len=%d", len(out))
	}
	if v, ok := getFieldValue(t, out[0], "_id"); ok {
		t.Fatalf("_id not excluded: %+v", v)
	}
	if v, ok := getFieldValue(t, out[0], "doubleAmt"); !ok || v.Kind != core.KindDouble || v.Double != 20 {
		t.Fatalf("computed project=%+v", out[0])
	}
	if _, ok := getFieldValue(t, out[0], "amount"); ok {
		t.Fatal("excluded field present")
	}
	// $project exclusion
	out = run(`[{"$match":{"_id":1}},{"$project":{"tags":0,"_id":0}}]`)
	if _, ok := getFieldValue(t, out[0], "tags"); ok {
		t.Fatal("excluded tags present")
	}
	if _, ok := getFieldValue(t, out[0], "cat"); !ok {
		t.Fatal("non-excluded field missing")
	}

	// $addFields/$set/$unset (including dotted path)
	out = run(`[{"$match":{"_id":1}},{"$addFields":{"bonus":{"$add":["$amount",5]},"meta.score":{"$multiply":["$qty",10]}}},{"$set":{"extra":1}},{"$unset":["extra","_id"]}]`)
	if v, ok := getFieldValue(t, out[0], "bonus"); !ok || v.Double != 15 {
		t.Fatalf("addFields bonus=%+v", out[0])
	}
	if _, ok := getFieldValue(t, out[0], "extra"); ok {
		t.Fatal("unset field remains")
	}
	if _, ok := getFieldValue(t, out[0], "_id"); ok {
		t.Fatal("unset _id remains")
	}
	meta, ok := getFieldValue(t, out[0], "meta")
	if !ok || meta.Kind != core.KindDocument {
		t.Fatalf("dotted addFields meta=%+v", meta)
	}
	if score, ok := getFieldValue(t, meta.Doc, "score"); !ok || !numEquals(score, 20) {
		t.Fatalf("meta.score=%+v", score)
	}

	// $group accumulators
	out = run(`[{"$group":{
		"_id":"$cat",
		"total":{"$sum":"$amount"},
		"avg":{"$avg":"$amount"},
		"min":{"$min":"$amount"},
		"max":{"$max":"$amount"},
		"cnt":{"$sum":1},
		"docs":{"$sum":1},
		"first":{"$first":"$amount"},
		"last":{"$last":"$amount"},
		"vals":{"$push":"$amount"},
		"regions":{"$addToSet":"$region"},
		"cnt2":{"$count":{}},
		"med":{"$median":{"input":"$amount"}},
		"p90":{"$percentile":{"input":"$amount","p":[0.5,1]}}
	}},{"$sort":{"_id":1}}]`)
	if len(out) != 3 {
		t.Fatalf("group rows=%d", len(out))
	}
	// cat a: amounts 10,30; b: 20,40; c: 50.
	byCat := map[string]core.Document{}
	for _, d := range out {
		id, _ := getFieldValue(t, d, "_id")
		byCat[id.Str] = d
	}
	a := byCat["a"]
	checkGroup := func(key string, want core.Value) {
		t.Helper()
		v, ok := getFieldValue(t, a, key)
		if !ok || core.CompareBSON(v, want) != 0 {
			t.Fatalf("cat a %s=%+v want %+v", key, v, want)
		}
	}
	checkGroup("total", doubleValue(40))
	checkGroup("avg", doubleValue(20))
	checkGroup("min", doubleValue(10))
	checkGroup("max", doubleValue(30))
	checkGroup("cnt", intValue(2))
	checkGroup("docs", intValue(2))
	checkGroup("first", doubleValue(10))
	checkGroup("last", doubleValue(30))
	checkGroup("vals", arrayValue([]core.Value{doubleValue(10), doubleValue(30)}))
	checkGroup("regions", arrayValue([]core.Value{strValue("east"), strValue("west")}))
	checkGroup("cnt2", intValue(2))
	checkGroup("med", doubleValue(20))
	checkGroup("p90", arrayValue([]core.Value{doubleValue(20), doubleValue(30)}))
	// stdDevPop/ stdDevSamp via separate group
	out = run(`[{"$match":{"cat":"a"}},{"$group":{"_id":null,"p":{"$stdDevPop":"$amount"},"s":{"$stdDevSamp":"$amount"}}}]`)
	if len(out) != 1 {
		t.Fatalf("stddev rows=%d", len(out))
	}
	p, _ := getFieldValue(t, out[0], "p")
	s, _ := getFieldValue(t, out[0], "s")
	if math.Abs(p.Double-10) > 1e-9 || math.Abs(s.Double-14.1421356237) > 1e-6 {
		t.Fatalf("stddev pop=%v samp=%v", p.Double, s.Double)
	}

	// $unwind with includeArrayIndex and preserveNullAndEmptyArrays.
	out = run(`[{"$unwind":{"path":"$tags","includeArrayIndex":"idx","preserveNullAndEmptyArrays":true}},{"$project":{"_id":1,"tags":1,"idx":1}}]`)
	// docs: 1 -> x(0),y(1); 2 -> y(0); 3 empty -> preserved with idx null (no tags field); 4 -> z(0); 5 scalar -> 0.
	if len(out) != 6 {
		t.Fatalf("unwind rows=%d want 6: %+v", len(out), out)
	}
	// Without preserve empty doc 3 is dropped.
	out = run(`[{"$unwind":"$tags"}]`)
	if len(out) != 5 {
		t.Fatalf("unwind non-preserve rows=%d want 5", len(out))
	}

	// $sort, $skip, $limit, $count, $sortByCount.
	out = run(`[{"$sort":{"amount":-1}},{"$limit":2}]`)
	if len(out) != 2 {
		a0, _ := getFieldValue(t, out[0], "amount")
		a1, _ := getFieldValue(t, out[1], "amount")
		if a0.Double != 50 || a1.Double != 40 {
			t.Fatalf("sort limit=%v,%v", a0.Double, a1.Double)
		}
	}
	out = run(`[{"$sort":{"amount":1}},{"$skip":3}]`)
	if len(out) != 2 {
		t.Fatalf("skip rows=%d", len(out))
	}
	out = run(`[{"$count":"n"}]`)
	n, _ := getFieldValue(t, out[0], "n")
	if len(out) != 1 || n.Int32 != 5 {
		t.Fatalf("count=%+v", out)
	}
	if out := run(`[{"$match":{"cat":"zzz"}},{"$count":"n"}]`); len(out) != 0 {
		t.Fatalf("count empty should be empty: %+v", out)
	}
	out = run(`[{"$sortByCount":"$cat"}]`)
	if len(out) != 3 {
		t.Fatalf("sortByCount=%+v", out)
	}
	id0, _ := getFieldValue(t, out[0], "_id")
	c0, _ := getFieldValue(t, out[0], "count")
	if id0.Str != "a" || c0.Int32 != 2 {
		t.Fatalf("sortByCount first=%+v", out[0])
	}

	// $sample.
	out = run(`[{"$sample":{"size":3}}]`)
	if len(out) != 3 {
		t.Fatalf("sample len=%d", len(out))
	}

	// $facet.
	out = run(`[{"$facet":{"byCat":[{"$group":{"_id":"$cat","n":{"$sum":1}}},{"$sort":{"_id":1}}],"top":[{"$sort":{"amount":-1}},{"$limit":2}]}}]`)
	if len(out) != 1 {
		t.Fatalf("facet len=%d", len(out))
	}
	byCatV, _ := getFieldValue(t, out[0], "byCat")
	if byCatV.Kind != core.KindArray || len(byCatV.Array) != 3 {
		t.Fatalf("facet byCat=%+v", byCatV)
	}
	topV, _ := getFieldValue(t, out[0], "top")
	if len(topV.Array) != 2 {
		t.Fatalf("facet top=%+v", topV)
	}

	// $bucket.
	out = run(`[{"$bucket":{"groupBy":"$amount","boundaries":[0,25,45],"default":"other","output":{"count":{"$sum":1},"total":{"$sum":"$amount"}}}}]`)
	if len(out) != 3 {
		t.Fatalf("bucket len=%d: %+v", len(out), out)
	}
	bmap := map[string]core.Document{}
	for _, d := range out {
		id, _ := getFieldValue(t, d, "_id")
		if id.Kind == core.KindInt32 {
			bmap["n"+itoaTest(int(id.Int32))] = d
		} else {
			bmap[id.Str] = d
		}
	}
	if c, _ := getFieldValue(t, bmap["n0"], "count"); c.Int32 != 2 {
		t.Fatalf("bucket 0 count=%+v", bmap["n0"])
	}
	if c, _ := getFieldValue(t, bmap["n25"], "count"); c.Int32 != 2 {
		t.Fatalf("bucket 25 count=%+v", bmap["n25"])
	}
	if c, _ := getFieldValue(t, bmap["other"], "count"); c.Int32 != 1 {
		t.Fatalf("bucket default count=%+v", bmap["other"])
	}

	// $bucketAuto.
	out = run(`[{"$bucketAuto":{"groupBy":"$amount","buckets":2,"output":{"n":{"$sum":1}}}}]`)
	if len(out) != 2 {
		t.Fatalf("bucketAuto len=%d: %+v", len(out), out)
	}
	total := 0
	for _, d := range out {
		v, _ := getFieldValue(t, d, "n")
		total += int(v.Int32)
		id, _ := getFieldValue(t, d, "_id")
		if id.Kind != core.KindDocument {
			t.Fatalf("bucketAuto _id not document: %+v", id)
		}
	}
	if total != 5 {
		t.Fatalf("bucketAuto total=%d", total)
	}

	// $replaceRoot / $replaceWith.
	subDocs := []core.Document{docOf(fInt("_id", 1), core.Field{Key: "sub", Value: docValue(docOf(fInt("a", 1), fInt("b", 2)))})}
	stages, _ := ParsePipelineStagesJSON(`[{"$replaceRoot":{"newRoot":"$sub"}}]`)
	rout, err := ExecutePipeline(ctx, stages, subDocs, opts)
	if err != nil || len(rout) != 1 {
		t.Fatalf("replaceRoot err=%v out=%+v", err, rout)
	}
	if v, ok := getFieldValue(t, rout[0], "a"); !ok || v.Int32 != 1 {
		t.Fatalf("replaceRoot out=%+v", rout[0])
	}
	stages, _ = ParsePipelineStagesJSON(`[{"$replaceWith":"$sub"}]`)
	rout, err = ExecutePipeline(ctx, stages, subDocs, opts)
	if err != nil || len(rout) != 1 {
		t.Fatalf("replaceWith err=%v out=%+v", err, rout)
	}
	stages, _ = ParsePipelineStagesJSON(`[{"$replaceWith":"$missing"}]`)
	if _, err := ExecutePipeline(ctx, stages, subDocs, opts); err == nil {
		t.Fatal("replaceWith non-doc should error")
	}

	// $lookup (local/foreign) + pipeline + $unionWith.
	foreign := map[string][]core.Document{
		"customers": {
			docOf(fInt("_id", 1), fStr("name", "Ada"), core.Field{Key: "active", Value: boolValue(true)}),
			docOf(fInt("_id", 2), fStr("name", "Bob"), core.Field{Key: "active", Value: boolValue(false)}),
			docOf(fInt("_id", 3), fStr("name", "Cyd"), core.Field{Key: "active", Value: boolValue(true)}),
		},
		"extra": {docOf(fInt("_id", 100), fStr("note", "x"))},
	}
	collOpts := opts
	collOpts.Collections = func(ctx context.Context, coll string) ([]core.Document, error) {
		if d, ok := foreign[coll]; ok {
			return d, nil
		}
		return nil, core.Newf(core.KindNotFound, "collection %s", coll)
	}
	local := []core.Document{
		docOf(fInt("_id", 10), fInt("cust", 1)),
		docOf(fInt("_id", 11), fInt("cust", 2)),
		docOf(fInt("_id", 12), fInt("cust", 3)),
		docOf(fInt("_id", 13), fInt("cust", 99)),
	}
	lstages, err := ParsePipelineStagesJSON(`[{"$lookup":{"from":"customers","localField":"cust","foreignField":"_id","as":"customer"}}]`)
	if err != nil {
		t.Fatal(err)
	}
	lout, err := ExecutePipeline(ctx, lstages, local, collOpts)
	if err != nil {
		t.Fatal(err)
	}
	if len(lout) != 4 {
		t.Fatalf("lookup len=%d", len(lout))
	}
	cust0, _ := getFieldValue(t, lout[0], "customer")
	if cust0.Kind != core.KindArray || len(cust0.Array) != 1 || cust0.Array[0].Kind != core.KindDocument {
		t.Fatalf("lookup match=%+v", cust0)
	}
	name, _ := getFieldValue(t, cust0.Array[0].Doc, "name")
	if name.Str != "Ada" {
		t.Fatalf("lookup joined name=%q", name.Str)
	}
	cust3, _ := getFieldValue(t, lout[3], "customer")
	if cust3.Kind != core.KindArray || len(cust3.Array) != 0 {
		t.Fatalf("lookup unmatched=%+v", cust3)
	}
	// pipeline + let lookup.
	pstages, err := ParsePipelineStagesJSON(`[{"$lookup":{"from":"customers","let":{"prefix":"hi "},"pipeline":[{"$match":{"active":true}},{"$addFields":{"greeting":{"$concat":["$$prefix","$name"]}}},{"$project":{"greeting":1,"_id":0}}],"as":"act"}}]`)
	if err != nil {
		t.Fatal(err)
	}
	pout, err := ExecutePipeline(ctx, pstages, local[:1], collOpts)
	if err != nil {
		t.Fatal(err)
	}
	act, _ := getFieldValue(t, pout[0], "act")
	if act.Kind != core.KindArray || len(act.Array) != 2 {
		t.Fatalf("pipeline lookup=%+v", act)
	}
	g0, _ := getFieldValue(t, act.Array[0].Doc, "greeting")
	if g0.Str != "hi Ada" {
		t.Fatalf("pipeline lookup let greeting=%q", g0.Str)
	}
	// $unionWith.
	ustages, err := ParsePipelineStagesJSON(`[{"$unionWith":{"coll":"extra","pipeline":[{"$match":{"_id":100}}]}}]`)
	if err != nil {
		t.Fatal(err)
	}
	uout, err := ExecutePipeline(ctx, ustages, local[:2], collOpts)
	if err != nil || len(uout) != 3 {
		t.Fatalf("unionWith err=%v len=%d", err, len(uout))
	}

	// Pipeline update hook.
	upStages, err := ParsePipelineStagesJSON(`[{"$set":{"total":{"$multiply":["$amount","$qty"]}}},{"$unset":"tags"}]`)
	if err != nil {
		t.Fatal(err)
	}
	up, err := ApplyPipelineUpdate(ctx, baseDocs[0], upStages, opts)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := getFieldValue(t, up, "total"); !ok || !numEquals(v, 20) {
		t.Fatalf("pipeline update total=%+v", up)
	}
	if _, ok := getFieldValue(t, up, "tags"); ok {
		t.Fatal("pipeline update unset tags present")
	}
	badUp, _ := ParsePipelineStagesJSON(`[{"$match":{"a":1}}]`)
	if _, err := ApplyPipelineUpdate(ctx, baseDocs[0], badUp, opts); err == nil {
		t.Fatal("stage $match allowed in pipeline update")
	}
}

type testWriter struct {
	calls []testWriterCall
	err   error
}
type testWriterCall struct {
	coll string
	docs []core.Document
	mode string
	on   []string
}

func (w *testWriter) Write(ctx context.Context, coll string, docs []core.Document, mode string, on []string) error {
	if w.err != nil {
		return w.err
	}
	cp := make([]core.Document, len(docs))
	for i := range docs {
		cp[i] = docs[i].Clone()
	}
	w.calls = append(w.calls, testWriterCall{coll: coll, docs: cp, mode: mode, on: append([]string(nil), on...)})
	return nil
}

func TestOutMergeWriterHook(t *testing.T) {
	ctx := context.Background()
	docs := []core.Document{docOf(fInt("_id", 1), fInt("v", 2)), docOf(fInt("_id", 2), fInt("v", 3))}
	w := &testWriter{}
	opts := PipelineOptions{Writer: w}
	// $out
	stages, err := ParsePipelineStagesJSON(`[{"$out":"archive"}]`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := ExecutePipeline(ctx, stages, docs, opts)
	if err != nil || len(out) != 0 {
		t.Fatalf("out err=%v len=%d", err, len(out))
	}
	if len(w.calls) != 1 || w.calls[0].coll != "archive" || w.calls[0].mode != "out" || len(w.calls[0].docs) != 2 {
		t.Fatalf("writer calls=%+v", w.calls)
	}
	// $merge with on keys
	stages, err = ParsePipelineStagesJSON(`[{"$merge":{"into":{"coll":"summary"},"on":["_id"]}}]`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ExecutePipeline(ctx, stages, docs, opts); err != nil {
		t.Fatal(err)
	}
	if len(w.calls) != 2 || w.calls[1].coll != "summary" || w.calls[1].mode != "merge" || len(w.calls[1].on) != 1 || w.calls[1].on[0] != "_id" {
		t.Fatalf("merge call=%+v", w.calls)
	}
	// writer error propagates transactionally (no partial success).
	w.err = errors.New("txn failed")
	if _, err := ExecutePipeline(ctx, stages, docs, opts); err == nil || err.Error() != "txn failed" {
		t.Fatalf("writer error=%v", err)
	}
	if len(w.calls) != 2 {
		t.Fatal("failed write should not record a call")
	}
	// Missing writer hook -> unsupported.
	if _, err := ExecutePipeline(ctx, stages, docs, PipelineOptions{}); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("nil writer err=%v", err)
	}
}

func TestGroupSpillOverBudget(t *testing.T) {
	ctx := context.Background()
	mgr, err := NewSpillManager(SpillConfig{Dir: t.TempDir(), MaxBytesPerQuery: 1 << 20, MaxBytesTotal: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	var docs []core.Document
	for i := 1; i <= 160; i++ {
		docs = append(docs, docOf(fInt("k", int64(i%60)), fDouble("v", float64(i))))
	}
	stages, err := ParsePipelineStagesJSON(`[{"$group":{"_id":"$k","sum":{"$sum":"$v"},"n":{"$sum":1},"first":{"$first":"$v"},"last":{"$last":"$v"},"push":{"$push":"$v"}}},{"$sort":{"_id":1}}]`)
	if err != nil {
		t.Fatal(err)
	}
	memOut, err := ExecutePipeline(ctx, stages, docs, PipelineOptions{MemoryBudgetBytes: 1 << 20, AllowDiskUse: true, Spill: mgr, QueryID: "mem"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := ExecutePipeline(ctx, stages, docs, PipelineOptions{MemoryBudgetBytes: 128, AllowDiskUse: true, Spill: mgr, QueryID: "spill"})
	if err != nil {
		t.Fatal(err)
	}
	if normalizeDocsForCompare(out) != normalizeDocsForCompare(memOut) {
		t.Fatalf("spilled group result differs from in-memory")
	}
	if len(out) != 60 {
		t.Fatalf("spilled groups=%d want 60", len(out))
	}
	metrics := mgr.Metrics()
	if metrics.Created == 0 {
		t.Fatalf("expected spill files to be created: %+v", metrics)
	}
	// Budget exceeded with spill disabled -> KindOverloaded.
	if _, err := ExecutePipeline(ctx, stages, docs, PipelineOptions{MemoryBudgetBytes: 128, AllowDiskUse: false, Spill: mgr, QueryID: "no-spill"}); err == nil || !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("spill disabled err=%v want KindOverloaded", err)
	}
	// Also test avg/stddev/distinct spill merging correctness.
	stages2, err := ParsePipelineStagesJSON(`[{"$group":{"_id":null,"avg":{"$avg":"$v"},"sd":{"$stdDevPop":"$v"},"n":{"$sum":1}}}]`)
	if err != nil {
		t.Fatal(err)
	}
	mem2, err := ExecutePipeline(ctx, stages2, docs, PipelineOptions{MemoryBudgetBytes: 1 << 20, AllowDiskUse: true, Spill: mgr, QueryID: "mem2"})
	if err != nil {
		t.Fatal(err)
	}
	spill2, err := ExecutePipeline(ctx, stages2, docs, PipelineOptions{MemoryBudgetBytes: 128, AllowDiskUse: true, Spill: mgr, QueryID: "spill2"})
	if err != nil {
		t.Fatal(err)
	}
	if normalizeDocsForCompare(mem2) != normalizeDocsForCompare(spill2) {
		t.Fatalf("spilled avg/stddev differs: mem=%s spill=%s", normalizeDocsForCompare(mem2), normalizeDocsForCompare(spill2))
	}
	// Verify numeric avg: 1..160 avg 80.5.
	avg, _ := getFieldValue(t, spill2[0], "avg")
	if math.Abs(avg.Double-80.5) > 1e-6 {
		t.Fatalf("spilled avg=%v want 80.5", avg.Double)
	}
}

// --- randomized differential vs an independent reference slice evaluator ---

type refDoc struct {
	ID       int64
	Category string
	Amount   float64
	Qty      int64
	Tags     []string
	Region   string
	Bonus    *float64
}

func refDocToCore(r refDoc) core.Document {
	d := docOf(
		fInt("_id", r.ID),
		fStr("category", r.Category),
		fDouble("amount", r.Amount),
		fInt("qty", r.Qty),
		fStr("region", r.Region),
	)
	tags := make([]core.Value, len(r.Tags))
	for i, t := range r.Tags {
		tags[i] = strValue(t)
	}
	d = append(d, fArr("tags", tags...))
	if r.Bonus != nil {
		d = append(d, fDouble("bonus", *r.Bonus))
	}
	return d
}

func coreToRefDoc(t *testing.T, d core.Document) refDoc {
	t.Helper()
	var r refDoc
	id, _ := getFieldValue(t, d, "_id")
	r.ID = int64(id.Int32)
	cat, _ := getFieldValue(t, d, "category")
	r.Category = cat.Str
	amt, _ := getFieldValue(t, d, "amount")
	f, _ := numericFloat(amt)
	r.Amount = f
	qty, _ := getFieldValue(t, d, "qty")
	r.Qty = int64(qty.Int32)
	reg, _ := getFieldValue(t, d, "region")
	r.Region = reg.Str
	tags, _ := getFieldValue(t, d, "tags")
	if tags.Kind == core.KindArray {
		for _, tv := range tags.Array {
			r.Tags = append(r.Tags, tv.Str)
		}
	}
	if bonus, ok := getFieldValue(t, d, "bonus"); ok {
		bf, _ := numericFloat(bonus)
		r.Bonus = &bf
	}
	return r
}

// TestAggregationReferenceDifferential generates 130 randomized pipelines and
// compares the pipeline engine against an independent reference evaluator.
func TestAggregationReferenceDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(20240601))
	const nDocs = 60
	refDocs := make([]refDoc, 0, nDocs)
	coreDocs := make([]core.Document, 0, nDocs)
	cats := []string{"a", "b", "c", "d"}
	regions := []string{"east", "west"}
	tagsPool := []string{"x", "y", "z", "w"}
	for i := 0; i < nDocs; i++ {
		r := refDoc{
			ID:       int64(i + 1),
			Category: cats[rng.Intn(len(cats))],
			Amount:   math.Round(rng.Float64()*100*100) / 100,
			Qty:      int64(1 + rng.Intn(5)),
			Region:   regions[rng.Intn(len(regions))],
		}
		nt := rng.Intn(4)
		for j := 0; j < nt; j++ {
			r.Tags = append(r.Tags, tagsPool[rng.Intn(len(tagsPool))])
		}
		refDocs = append(refDocs, r)
		coreDocs = append(coreDocs, refDocToCore(r))
	}

	// Generate 130 fixtures.
	type fixture struct {
		matchCat    string // "" = no match
		matchMinAmt float64
		useMinAmt   bool
		addBonus    bool
		unwind      bool
		accSet      int // which accumulator combination
		sortByTotal bool
		skip        int
		limit       int // 0 = no limit
	}
	fixtures := make([]fixture, 130)
	for i := range fixtures {
		f := fixture{accSet: rng.Intn(4), skip: rng.Intn(3), limit: rng.Intn(5)}
		if rng.Intn(2) == 0 {
			f.matchCat = cats[rng.Intn(len(cats))]
		}
		if rng.Intn(3) == 0 {
			f.useMinAmt = true
			f.matchMinAmt = float64(20 + rng.Intn(50))
		}
		f.addBonus = rng.Intn(2) == 0
		f.unwind = rng.Intn(3) == 0
		f.sortByTotal = rng.Intn(2) == 0
		fixtures[i] = f
	}

	ctx := context.Background()
	for fi, fx := range fixtures {
		// Build pipeline JSON.
		var stages []string
		if fx.matchCat != "" || fx.useMinAmt {
			pred := core.Document{}
			if fx.matchCat != "" {
				pred = append(pred, core.Field{Key: "category", Value: strValue(fx.matchCat)})
			}
			if fx.useMinAmt {
				pred = append(pred, core.Field{Key: "amount", Value: docValue(core.Document{{Key: "$gte", Value: doubleValue(fx.matchMinAmt)}})})
			}
			stages = append(stages, `{"$match":`+canonicalDocJSON(pred)+`}`)
		}
		if fx.addBonus {
			stages = append(stages, `{"$addFields":{"bonus":{"$add":["$amount",10]}}}`)
		}
		if fx.unwind {
			stages = append(stages, `{"$unwind":"$tags"}`)
		}
		var groupSpec string
		switch fx.accSet {
		case 0:
			groupSpec = `{"$group":{"_id":"$category","total":{"$sum":"$amount"},"avg":{"$avg":"$amount"},"n":{"$sum":1}}}`
		case 1:
			groupSpec = `{"$group":{"_id":"$category","total":{"$sum":"$amount"},"min":{"$min":"$amount"},"max":{"$max":"$amount"},"first":{"$first":"$amount"},"last":{"$last":"$amount"}}}`
		case 2:
			groupSpec = `{"$group":{"_id":"$category","regions":{"$addToSet":"$region"},"amounts":{"$push":"$amount"},"avg":{"$avg":"$amount"}}}`
		default:
			groupSpec = `{"$group":{"_id":"$region","total":{"$sum":"$amount"},"n":{"$sum":1},"avg":{"$avg":"$amount"}}}`
		}
		stages = append(stages, groupSpec)
		if fx.sortByTotal {
			stages = append(stages, `{"$sort":{"total":-1,"_id":1}}`)
		} else {
			stages = append(stages, `{"$sort":{"_id":1}}`)
		}
		if fx.skip > 0 {
			stages = append(stages, `{"$skip":`+itoaTest(fx.skip)+`}`)
		}
		if fx.limit > 0 {
			stages = append(stages, `{"$limit":`+itoaTest(fx.limit)+`}`)
		}
		pipelineJSON := "[" + joinStrings(stages, ",") + "]"
		parsed, err := ParsePipelineStagesJSON(pipelineJSON)
		if err != nil {
			t.Fatalf("fixture %d parse %s: %v", fi, pipelineJSON, err)
		}
		got, err := ExecutePipeline(ctx, parsed, coreDocs, PipelineOptions{NowMS: 1700000000000})
		if err != nil {
			t.Fatalf("fixture %d run %s: %v", fi, pipelineJSON, err)
		}
		want := referencePipeline(t, refDocs, fx.matchCat, fx.useMinAmt, fx.matchMinAmt, fx.addBonus, fx.unwind, fx.accSet, fx.sortByTotal, fx.skip, fx.limit)
		wantDocs := make([]core.Document, len(want))
		for i := range want {
			wantDocs[i] = want[i]
		}
		if normalizeDocsForCompare(got) != normalizeDocsForCompare(wantDocs) {
			t.Fatalf("fixture %d mismatch (%s)\ngot  %s\nwant %s", fi, pipelineJSON, normalizeDocsForCompare(got), normalizeDocsForCompare(wantDocs))
		}
	}
}

func itoaTest(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

func referencePipeline(t *testing.T, docs []refDoc, matchCat string, useMinAmt bool, minAmt float64, addBonus, unwind bool, accSet int, sortByTotal bool, skip, limit int) []core.Document {
	t.Helper()
	cur := append([]refDoc(nil), docs...)
	if matchCat != "" || useMinAmt {
		var out []refDoc
		for _, d := range cur {
			if matchCat != "" && d.Category != matchCat {
				continue
			}
			if useMinAmt && d.Amount < minAmt {
				continue
			}
			out = append(out, d)
		}
		cur = out
	}
	if addBonus {
		for i := range cur {
			b := cur[i].Amount + 10
			cur[i].Bonus = &b
		}
	}
	if unwind {
		var out []refDoc
		for _, d := range cur {
			for _, tg := range d.Tags {
				cp := d
				cp.Tags = []string{tg}
				out = append(out, cp)
			}
		}
		cur = out
	}
	type group struct {
		key   core.Value
		items []refDoc
	}
	var groups []*group
	index := map[string]*group{}
	keyOf := func(d refDoc) core.Value {
		if accSet == 3 {
			return strValue(d.Region)
		}
		return strValue(d.Category)
	}
	keyStr := func(v core.Value) string { return v.Str }
	for _, d := range cur {
		k := keyOf(d)
		g := index[keyStr(k)]
		if g == nil {
			g = &group{key: k}
			index[keyStr(k)] = g
			groups = append(groups, g)
		}
		g.items = append(g.items, d)
	}
	out := make([]core.Document, 0, len(groups))
	for _, g := range groups {
		doc := docOf(core.Field{Key: "_id", Value: g.key})
		switch accSet {
		case 0:
			sum := 0.0
			for _, d := range g.items {
				sum += d.Amount
			}
			doc = append(doc, fDouble("total", sum), fDouble("avg", sum/float64(len(g.items))), fInt("n", int64(len(g.items))))
		case 1:
			sum := 0.0
			mn, mx := math.Inf(1), math.Inf(-1)
			for _, d := range g.items {
				sum += d.Amount
				if d.Amount < mn {
					mn = d.Amount
				}
				if d.Amount > mx {
					mx = d.Amount
				}
			}
			doc = append(doc, fDouble("total", sum), fDouble("min", mn), fDouble("max", mx), fDouble("first", g.items[0].Amount), fDouble("last", g.items[len(g.items)-1].Amount))
		case 2:
			sum := 0.0
			var pushes []core.Value
			var sets []core.Value
			seen := map[string]bool{}
			for _, d := range g.items {
				sum += d.Amount
				pushes = append(pushes, doubleValue(d.Amount))
				if !seen[d.Region] {
					seen[d.Region] = true
					sets = append(sets, strValue(d.Region))
				}
			}
			_ = sum
			avg := 0.0
			for _, d := range g.items {
				avg += d.Amount
			}
			avg /= float64(len(g.items))
			doc = append(doc, fArr("regions", sets...), fArr("amounts", pushes...), fDouble("avg", avg))
		default:
			sum := 0.0
			for _, d := range g.items {
				sum += d.Amount
			}
			doc = append(doc, fDouble("total", sum), fInt("n", int64(len(g.items))), fDouble("avg", sum/float64(len(g.items))))
		}
		out = append(out, doc)
	}
	// Sort: total desc then _id asc, or _id asc. Since output docs carry typed values,
	// sort with plain accessors matching query semantics.
	sort.SliceStable(out, func(i, j int) bool {
		if sortByTotal && accSet != 2 {
			tv, _ := getFieldValue(t, out[i], "total")
			tw, _ := getFieldValue(t, out[j], "total")
			if tv.Double != tw.Double {
				return tv.Double > tw.Double
			}
		}
		iv, _ := getFieldValue(t, out[i], "_id")
		jv, _ := getFieldValue(t, out[j], "_id")
		return iv.Str < jv.Str
	})
	if skip > 0 {
		if skip >= len(out) {
			out = nil
		} else {
			out = out[skip:]
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}
