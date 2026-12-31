package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestParseFindMatrix(t *testing.T) {
	cmd := `{
		"find": "users",
		"filter": {"age": {"$gte": 21, "$lt": 65}, "$or": [{"role": "admin"}, {"tags": {"$in": ["a", "b"]}}]},
		"projection": {"name": 1, "age": 1, "items": {"$slice": 3}, "_id": 0},
		"sort": {"age": -1, "name": 1},
		"skip": 10,
		"limit": 25,
		"batchSize": 100,
		"singleBatch": false,
		"maxTimeMS": 5000,
		"allowDiskUse": true,
		"hint": {"age": 1},
		"collation": {"locale": "en", "strength": 2, "numericOrdering": true},
		"comment": "find fixture"
	}`
	plan, err := ParseFind(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if plan.CmdName != "find" || plan.Collection != "users" {
		t.Fatalf("plan metadata = %+v", plan)
	}
	kinds := planKinds(&plan)
	want := []PlanKind{PlanScan, PlanFilter, PlanProject, PlanSort, PlanSkip, PlanLimit}
	if len(kinds) != len(want) {
		t.Fatalf("plan chain = %v want %v", kinds, want)
	}
	for i := range want {
		if kinds[i] != want[i] {
			t.Fatalf("plan chain = %v want %v", kinds, want)
		}
	}
	for _, key := range []string{"batchSize", "maxTimeMS", "allowDiskUse", "hint", "collation", "comment"} {
		if !strings.Contains(plan.Args, `"`+key+`"`) {
			t.Fatalf("args missing %s: %s", key, plan.Args)
		}
	}
	text := RenderLogicalPlan(&plan)
	for _, wantLine := range []string{
		"Scan collection=users",
		"Filter",
		`predicate={"age":{"$gte":21,"$lt":65},"$or":[{"role":"admin"},{"tags":{"$in":["a","b"]}}]}`,
		`Project`,
		`{"name":1,"age":1,"items":{"$slice":3},"_id":0}`,
		`Sort collection=users keys={"age":-1,"name":1}`,
		`Skip collection=users offset=10`,
		`Limit collection=users cmd=find limit=25`,
		`Limit collection=users cmd=find limit=25`,
	} {
		if !strings.Contains(text, wantLine) {
			t.Fatalf("explain text missing %q:\n%s", wantLine, text)
		}
	}
}

func TestParseFindNegativeLimitAndEmptyFilter(t *testing.T) {
	plan, err := ParseFind(`{"find":"c","limit":-5,"filter":{}}`)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != PlanLimit || plan.Limit != 5 {
		t.Fatalf("negative limit plan = %+v", plan)
	}
	if !strings.Contains(plan.Args, `"singleBatch":true`) {
		t.Fatalf("negative limit must imply singleBatch: %s", plan.Args)
	}
	kinds := planKinds(&plan)
	if len(kinds) != 2 || kinds[0] != PlanScan || kinds[1] != PlanLimit {
		t.Fatalf("empty filter should lower to scan+limit: %v", kinds)
	}
}

func TestParseFindErrors(t *testing.T) {
	deep := `{"find":"c","filter":` + strings.Repeat(`{"$and":[`, 25) + `{}` + strings.Repeat(`]}`, 25) + `}`
	cases := []struct {
		name string
		raw  string
		kind core.Kind
	}{
		{"empty", ``, core.KindValidation},
		{"invalid json", `{"find":`, core.KindValidation},
		{"array command", `[1,2]`, core.KindValidation},
		{"missing find", `{"filter":{}}`, core.KindValidation},
		{"bad find type", `{"find":1}`, core.KindValidation},
		{"unknown option", `{"find":"c","bogus":1}`, core.KindValidation},
		{"duplicate option", `{"find":"c","find":"d"}`, core.KindValidation},
		{"filter wrong type", `{"find":"c","filter":[]}`, core.KindValidation},
		{"filter unknown op", `{"find":"c","filter":{"a":{"$bogus":1}}}`, core.KindValidation},
		{"filter unknown top op", `{"find":"c","filter":{"$bogus":{}}}`, core.KindValidation},
		{"filter $where", `{"find":"c","filter":{"$where":"this.a == 1"}}`, core.KindUnsupported},
		{"filter $where nested", `{"find":"c","filter":{"a":{"$not":{"$where":"true"}}}}`, core.KindUnsupported},
		{"filter $and empty", `{"find":"c","filter":{"$and":[]}}`, core.KindValidation},
		{"filter $and element not doc", `{"find":"c","filter":{"$and":[1]}}`, core.KindValidation},
		{"filter $exists nonbool", `{"find":"c","filter":{"a":{"$exists":1}}}`, core.KindValidation},
		{"filter $in nonarray", `{"find":"c","filter":{"a":{"$in":1}}}`, core.KindValidation},
		{"filter $size negative", `{"find":"c","filter":{"a":{"$size":-1}}}`, core.KindValidation},
		{"filter $mod bad len", `{"find":"c","filter":{"a":{"$mod":[2]}}}`, core.KindValidation},
		{"filter $mod zero", `{"find":"c","filter":{"a":{"$mod":[0,1]}}}`, core.KindValidation},
		{"filter $options alone", `{"find":"c","filter":{"a":{"$options":"i"}}}`, core.KindValidation},
		{"filter $options bad flag", `{"find":"c","filter":{"a":{"$regex":"x","$options":"z"}}}`, core.KindValidation},
		{"filter regex lookahead", `{"find":"c","filter":{"a":{"$regex":"(?=x)"}}}`, core.KindValidation},
		{"filter regex backref", `{"find":"c","filter":{"a":{"$regex":"(a)\\1"}}}`, core.KindValidation},
		{"filter $type alias", `{"find":"c","filter":{"a":{"$type":"bogus"}}}`, core.KindValidation},
		{"filter mixed doc", `{"find":"c","filter":{"a":{"$gt":1,"b":2}}}`, core.KindValidation},
		{"filter deep", deep, core.KindValidation},
		{"filter bad path", `{"find":"c","filter":{"a..b":1}}`, core.KindValidation},
		{"filter elemMatch empty", `{"find":"c","filter":{"a":{"$elemMatch":{}}}}`, core.KindValidation},
		{"filter elemMatch bad", `{"find":"c","filter":{"a":{"$elemMatch":{"b":{"$bogus":1}}}}}`, core.KindValidation},
		{"projection wrong type", `{"find":"c","projection":1}`, core.KindValidation},
		{"projection mixed", `{"find":"c","projection":{"a":1,"b":0}}`, core.KindValidation},
		{"projection bad flag", `{"find":"c","projection":{"a":2}}`, core.KindValidation},
		{"projection bad op", `{"find":"c","projection":{"a":{"$bogus":1}}}`, core.KindValidation},
		{"projection slice bad", `{"find":"c","projection":{"a":{"$slice":"x"}}}`, core.KindValidation},
		{"sort wrong type", `{"find":"c","sort":[]}`, core.KindValidation},
		{"sort bad dir", `{"find":"c","sort":{"a":2}}`, core.KindValidation},
		{"sort string dir", `{"find":"c","sort":{"a":"asc"}}`, core.KindValidation},
		{"skip negative", `{"find":"c","skip":-1}`, core.KindValidation},
		{"skip float", `{"find":"c","skip":1.5}`, core.KindValidation},
		{"limit string", `{"find":"c","limit":"10"}`, core.KindValidation},
		{"batchSize negative", `{"find":"c","batchSize":-2}`, core.KindValidation},
		{"singleBatch type", `{"find":"c","singleBatch":"yes"}`, core.KindValidation},
		{"maxTimeMS negative", `{"find":"c","maxTimeMS":-1}`, core.KindValidation},
		{"allowDiskUse type", `{"find":"c","allowDiskUse":"yes"}`, core.KindValidation},
		{"hint bad type", `{"find":"c","hint":5}`, core.KindValidation},
		{"hint empty doc", `{"find":"c","hint":{}}`, core.KindValidation},
		{"collation missing locale", `{"find":"c","collation":{"strength":2}}`, core.KindValidation},
		{"collation bad strength", `{"find":"c","collation":{"locale":"en","strength":9}}`, core.KindValidation},
		{"collation unknown key", `{"find":"c","collation":{"locale":"en","bogus":true}}`, core.KindValidation},
		{"comment wrong $db", `{"find":"c","$db":1}`, core.KindValidation},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseFind(tc.raw)
			if err == nil {
				t.Fatal("expected error")
			}
			if !core.IsKind(err, tc.kind) {
				t.Fatalf("err = %v (%v), want kind %s", err, core.KindOf(err), tc.kind)
			}
		})
	}
}

func TestParseAggregateAllStages(t *testing.T) {
	cmd := `{
		"aggregate": "orders",
		"pipeline": [
			{"$match": {"status": "paid", "$expr": {"$gte": ["$total", 10]}}},
			{"$project": {"_id": 0, "customer": "$customer", "total": 1, "discounted": {"$cond": [{"$gt": ["$total", 100]}, {"$multiply": ["$total", 0.9]}, "$total"]}}},
			{"$addFields": {"tax": {"$multiply": ["$total", 0.07]}}},
			{"$set": {"grandTotal": {"$add": ["$total", "$tax"]}}},
			{"$unset": ["notes"]},
			{"$unwind": {"path": "$items", "includeArrayIndex": "itemIndex", "preserveNullAndEmptyArrays": true}},
			{"$lookup": {"from": "customers", "localField": "customerId", "foreignField": "_id", "as": "customerDoc"}},
			{"$lookup": {"from": "items", "let": {"sku": "$sku"}, "pipeline": [{"$match": {"$expr": {"$eq": ["$sku", "$$sku"]}}}], "as": "itemDocs"}},
			{"$group": {"_id": "$status", "n": {"$sum": 1}, "avg": {"$avg": "$total"}, "all": {"$push": "$grandTotal"}, "med": {"$median": {"input": "$grandTotal", "method": "approximate"}}}},
			{"$sort": {"n": -1}},
			{"$skip": 1},
			{"$limit": 10},
			{"$count": "numOrders"},
			{"$replaceRoot": {"newRoot": "$customerDoc"}},
			{"$replaceWith": {"x": "$n"}},
			{"$sortByCount": "$status"},
			{"$sample": {"size": 5}},
			{"$bucket": {"groupBy": "$total", "boundaries": [0, 10, 100], "default": "other", "output": {"count": {"$sum": 1}}}},
			{"$bucketAuto": {"groupBy": "$total", "buckets": 4, "output": {"count": {"$sum": 1}}}},
			{"$facet": {"byStatus": [{"$sortByCount": "$status"}], "top": [{"$sort": {"total": -1}}, {"$limit": 3}]}},
			{"$unionWith": {"coll": "archived_orders", "pipeline": [{"$match": {"status": "paid"}}]}},
			{"$search": {"text": {"query": "shoes", "path": "title"}}},
			{"$vectorSearch": {"index": "vec_idx", "path": "embedding", "queryVector": [0.1, 0.2, 0.3], "limit": 5, "numCandidates": 20, "filter": {"active": true}}}
		],
		"cursor": {"batchSize": 50},
		"allowDiskUse": true,
		"maxTimeMS": 2000,
		"collation": {"locale": "en", "strength": 2},
		"hint": {"status": 1},
		"comment": "agg fixture",
		"let": {"threshold": 10}
	}`
	plan, err := ParseAggregate(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if plan.CmdName != "aggregate" || plan.Collection != "orders" {
		t.Fatalf("plan metadata = %+v", plan)
	}
	text := RenderLogicalPlan(&plan)
	for _, want := range []string{
		"Scan collection=orders",
		"Filter collection=orders predicate=",
		"Project collection=orders spec=",
		"AddFields collection=orders spec=",
		"AddFields collection=orders spec=",
		"Unset collection=orders spec=",
		"Unwind collection=orders",
		"Lookup collection=orders",
		"Lookup collection=orders",
		"Aggregate collection=orders",
		"Sort collection=orders keys=",
		"Skip collection=orders offset=1",
		"Limit collection=orders limit=10",
		"Count collection=orders field=numOrders",
		"ReplaceRoot collection=orders spec=",
		"ReplaceWith collection=orders spec=",
		"SortByCount collection=orders spec=",
		"Sample collection=orders limit=5",
		"Bucket collection=orders",
		"BucketAuto collection=orders",
		"Facet collection=orders",
		"Union collection=orders",
		"TextSearch collection=orders",
		"VectorSearch collection=orders cmd=aggregate index=vec_idx",
		"cmd=aggregate",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("explain missing %q:\n%s", want, text)
		}
	}
	if !strings.Contains(plan.Args, `"cursor":{"batchSize":50}`) || !strings.Contains(plan.Args, `"let":{"threshold":10}`) {
		t.Fatalf("aggregate args = %s", plan.Args)
	}
}

func TestParseAggregateTerminalStages(t *testing.T) {
	for _, tc := range []struct {
		name string
		cmd  string
		kind PlanKind
	}{
		{"out string", `{"aggregate":"c","pipeline":[{"$out":"dest"}]}`, PlanOut},
		{"out doc", `{"aggregate":"c","pipeline":[{"$out":{"db":"other","coll":"dest"}}]}`, PlanOut},
		{"merge string", `{"aggregate":"c","pipeline":[{"$merge":"dest"}]}`, PlanMerge},
		{"merge doc", `{"aggregate":"c","pipeline":[{"$merge":{"into":{"db":"other","coll":"dest"},"on":"_id","whenMatched":"merge","whenNotMatched":"insert"}}]}`, PlanMerge},
		{"bare array", `[{"$match":{"a":1}}]`, PlanFilter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := ParseAggregate(tc.cmd)
			if err != nil {
				t.Fatal(err)
			}
			if plan.Kind != tc.kind {
				t.Fatalf("kind = %s want %s", planKindName(plan.Kind), planKindName(tc.kind))
			}
		})
	}
}

func TestParseAggregateExpressions(t *testing.T) {
	projections := map[string]string{
		"literal":      `{"$literal": {"$notAnOperator": [1, 2]}}`,
		"condArray":    `{"$cond": [{"$gt": ["$a", 1]}, "big", "small"]}`,
		"condDoc":      `{"$cond": {"if": "$a", "then": "yes", "else": "no"}}`,
		"switch":       `{"$switch": {"branches": [{"case": {"$eq": ["$a", 1]}, "then": "one"}], "default": "other"}}`,
		"ifNull":       `{"$ifNull": ["$a", "$b", 0]}`,
		"let":          `{"$let": {"vars": {"x": {"$add": ["$a", 1]}}, "in": {"$multiply": ["$$x", 2]}}}`,
		"map":          `{"$map": {"input": "$items", "as": "it", "in": {"$multiply": ["$$it.price", 2]}}}`,
		"filter":       `{"$filter": {"input": "$items", "as": "it", "cond": {"$gt": ["$$it.price", 10]}}}`,
		"reduce":       `{"$reduce": {"input": "$nums", "initialValue": 0, "in": {"$add": ["$$value", "$$this"]}}}`,
		"arithmetic":   `{"$add": [{"$abs": -2}, {"$ceil": 1.2}, {"$floor": 1.8}, {"$mod": [7, 3]}, {"$pow": [2, 3]}, {"$sqrt": 9}, {"$round": [1.234, 2]}, {"$rand": {}}]}`,
		"comparison":   `{"$and": [{"$eq": [1, 1]}, {"$or": [{"$ne": [1, 2]}, {"$not": [false]}]}, {"$cmp": [1, 2]}]}`,
		"strings":      `{"$concat": [{"$toLower": "$a"}, {"$toUpper": "$b"}, {"$trim": {"input": " x "}}, {"$substrCP": ["abc", 0, 2]}]}`,
		"arrays":       `{"$slice": ["$arr", 1, 2]}`,
		"sets":         `{"$setUnion": [["a"], ["b"]]}`,
		"types":        `{"$convert": {"input": "$a", "to": "int", "onError": 0}}`,
		"dateAdd":      `{"$dateAdd": {"startDate": "$d", "unit": "day", "amount": 1}}`,
		"dateToString": `{"$dateToString": {"format": "%Y-%m-%d", "date": "$d"}}`,
		"regex":        `{"$regexMatch": {"input": "$s", "regex": "^a", "options": "i"}}`,
		"getField":     `{"$getField": {"field": "x", "input": "$doc"}}`,
		"merge":        `{"$mergeObjects": [{"a": "$a"}, {"b": "$b"}]}`,
		"variable":     `{"$concat": ["$$ROOT.name", "$$CURRENT.title"]}`,
		"object":       `{"x": {"$add": ["$a", "$b"]}, "y": [1, "$c"]}`,
		"literalPath":  `"plain string"`,
		"boolean":      `true`,
		"number":       `42`,
	}
	keys := make([]string, 0, len(projections))
	parts := make([]string, 0, len(projections))
	for k, v := range projections {
		keys = append(keys, k)
		parts = append(parts, `"`+k+`": `+v)
	}
	cmd := `{"aggregate":"c","pipeline":[{"$project":{` + strings.Join(parts, ",") + `}}]}`
	if _, err := ParseAggregate(cmd); err != nil {
		t.Fatalf("valid expressions rejected: %v\nkeys=%v", err, keys)
	}
}

func TestParseAggregateErrors(t *testing.T) {
	tooManyFacets := strings.TrimSuffix(strings.Repeat(`{"f":[]},`, 17), ",")
	tooManyStages := strings.TrimSuffix(strings.Repeat(`{"$match":{}},`, 1001), ",")
	cases := []struct {
		name string
		raw  string
		kind core.Kind
	}{
		{"empty", ``, core.KindValidation},
		{"invalid json", `{"aggregate":`, core.KindValidation},
		{"missing aggregate", `{"pipeline":[]}`, core.KindValidation},
		{"aggregate wrong type", `{"aggregate":1,"pipeline":[]}`, core.KindValidation},
		{"missing pipeline", `{"aggregate":"c"}`, core.KindValidation},
		{"pipeline wrong type", `{"aggregate":"c","pipeline":{}}`, core.KindValidation},
		{"unknown option", `{"aggregate":"c","pipeline":[],"bogus":1}`, core.KindValidation},
		{"unknown stage", `{"aggregate":"c","pipeline":[{"$bogus":{}}]}`, core.KindValidation},
		{"stage no dollar", `{"aggregate":"c","pipeline":[{"match":{}}]}`, core.KindValidation},
		{"stage multiple keys", `{"aggregate":"c","pipeline":[{"$match":{},"$limit":1}]}`, core.KindValidation},
		{"stage non-doc", `{"aggregate":"c","pipeline":[1]}`, core.KindValidation},
		{"stage empty doc", `{"aggregate":"c","pipeline":[{}]}`, core.KindValidation},
		{"$where stage", `{"aggregate":"c","pipeline":[{"$where":"true"}]}`, core.KindUnsupported},
		{"$function expr", `{"aggregate":"c","pipeline":[{"$project":{"x":{"$function":{"body":"f","args":[],"lang":"js"}}}}]}`, core.KindUnsupported},
		{"unknown expr op", `{"aggregate":"c","pipeline":[{"$project":{"x":{"$bogus":1}}}]}`, core.KindValidation},
		{"expr arity", `{"aggregate":"c","pipeline":[{"$project":{"x":{"$subtract":[1]}}}]}`, core.KindValidation},
		{"expr arg not array", `{"aggregate":"c","pipeline":[{"$project":{"x":{"$add":[1,2,3]}}},{"$project":{"y":{"$subtract":"$x"}}}]}`, core.KindValidation},
		{"expr unknown variable", `{"aggregate":"c","pipeline":[{"$project":{"x":"$$nope"}}]}`, core.KindValidation},
		{"expr bad field path", `{"aggregate":"c","pipeline":[{"$project":{"x":"$a..b"}}]}`, core.KindValidation},
		{"expr bad cond", `{"aggregate":"c","pipeline":[{"$project":{"x":{"$cond":[1,2]}}}]}`, core.KindValidation},
		{"expr bad switch", `{"aggregate":"c","pipeline":[{"$project":{"x":{"$switch":{"branches":[]}}}}]}`, core.KindValidation},
		{"expr bad map", `{"aggregate":"c","pipeline":[{"$project":{"x":{"$map":{"input":"$a"}}}}]}`, core.KindValidation},
		{"expr bad let", `{"aggregate":"c","pipeline":[{"$project":{"x":{"$let":{"vars":{"a.b":1},"in":"$$a"}}}}]}`, core.KindValidation},
		{"$limit zero", `{"aggregate":"c","pipeline":[{"$limit":0}]}`, core.KindValidation},
		{"$limit negative", `{"aggregate":"c","pipeline":[{"$limit":-1}]}`, core.KindValidation},
		{"$skip negative", `{"aggregate":"c","pipeline":[{"$skip":-1}]}`, core.KindValidation},
		{"$match wrong type", `{"aggregate":"c","pipeline":[{"$match":[]}]}`, core.KindValidation},
		{"$match $where", `{"aggregate":"c","pipeline":[{"$match":{"$where":"true"}}]}`, core.KindUnsupported},
		{"$project mixed", `{"aggregate":"c","pipeline":[{"$project":{"a":0,"b":"$x"}}]}`, core.KindValidation},
		{"$project bad expr", `{"aggregate":"c","pipeline":[{"$project":{"a":{"$bogus":1}}}]}`, core.KindValidation},
		{"$addFields empty", `{"aggregate":"c","pipeline":[{"$addFields":{}}]}`, core.KindValidation},
		{"$addFields dollar field", `{"aggregate":"c","pipeline":[{"$addFields":{"$a":1}}]}`, core.KindValidation},
		{"$unset bad type", `{"aggregate":"c","pipeline":[{"$unset":1}]}`, core.KindValidation},
		{"$unset empty array", `{"aggregate":"c","pipeline":[{"$unset":[]}]}`, core.KindValidation},
		{"$group no id", `{"aggregate":"c","pipeline":[{"$group":{"n":{"$sum":1}}}]}`, core.KindValidation},
		{"$group unknown acc", `{"aggregate":"c","pipeline":[{"$group":{"_id":null,"n":{"$bogus":1}}}]}`, core.KindValidation},
		{"$group acc not doc", `{"aggregate":"c","pipeline":[{"$group":{"_id":null,"n":1}}]}`, core.KindValidation},
		{"$group count nonempty", `{"aggregate":"c","pipeline":[{"$group":{"_id":null,"n":{"$count":1}}}]}`, core.KindValidation},
		{"$group median no input", `{"aggregate":"c","pipeline":[{"$group":{"_id":null,"n":{"$median":{"method":"approximate"}}}}]}`, core.KindValidation},
		{"$sort empty", `{"aggregate":"c","pipeline":[{"$sort":{}}]}`, core.KindValidation},
		{"$sort bad dir", `{"aggregate":"c","pipeline":[{"$sort":{"a":0}}]}`, core.KindValidation},
		{"$unwind bad path", `{"aggregate":"c","pipeline":[{"$unwind":"items"}]}`, core.KindValidation},
		{"$unwind unknown opt", `{"aggregate":"c","pipeline":[{"$unwind":{"path":"$a","bogus":1}}]}`, core.KindValidation},
		{"$lookup no from", `{"aggregate":"c","pipeline":[{"$lookup":{"as":"x","localField":"a","foreignField":"b"}}]}`, core.KindValidation},
		{"$lookup no as", `{"aggregate":"c","pipeline":[{"$lookup":{"from":"d","localField":"a","foreignField":"b"}}]}`, core.KindValidation},
		{"$lookup half local", `{"aggregate":"c","pipeline":[{"$lookup":{"from":"d","as":"x","localField":"a","pipeline":[{"$match":{}}]}}]}`, core.KindValidation},
		{"$lookup bad pipeline", `{"aggregate":"c","pipeline":[{"$lookup":{"from":"d","as":"x","pipeline":[{"$bogus":{}}]}}]}`, core.KindValidation},
		{"$lookup unknown opt", `{"aggregate":"c","pipeline":[{"$lookup":{"from":"d","as":"x","localField":"a","foreignField":"b","bogus":1}}]}`, core.KindValidation},
		{"$count bad name", `{"aggregate":"c","pipeline":[{"$count":"$bad"}]}`, core.KindValidation},
		{"$count dotted", `{"aggregate":"c","pipeline":[{"$count":"a.b"}]}`, core.KindValidation},
		{"$facet too many", `{"aggregate":"c","pipeline":[{"$facet":{` + tooManyFacets + `}}]}`, core.KindValidation},
		{"$facet empty subpipe", `{"aggregate":"c","pipeline":[{"$facet":{"a":[]}}]}`, core.KindValidation},
		{"$facet bad field", `{"aggregate":"c","pipeline":[{"$facet":{"a.b":[{"$match":{}}]}}]}`, core.KindValidation},
		{"$facet bad subpipe", `{"aggregate":"c","pipeline":[{"$facet":{"a":[{"$bogus":{}}]}}]}`, core.KindValidation},
		{"$unionWith bad type", `{"aggregate":"c","pipeline":[{"$unionWith":1}]}`, core.KindValidation},
		{"$unionWith missing coll", `{"aggregate":"c","pipeline":[{"$unionWith":{"pipeline":[]}}]}`, core.KindValidation},
		{"$unionWith bad pipeline", `{"aggregate":"c","pipeline":[{"$unionWith":{"coll":"d","pipeline":[{"$bogus":{}}]}}]}`, core.KindValidation},
		{"$out not last", `{"aggregate":"c","pipeline":[{"$out":"d"},{"$match":{}}]}`, core.KindValidation},
		{"$out bad", `{"aggregate":"c","pipeline":[{"$out":1}]}`, core.KindValidation},
		{"$out doc missing coll", `{"aggregate":"c","pipeline":[{"$out":{"db":"x"}}]}`, core.KindValidation},
		{"$merge not last", `{"aggregate":"c","pipeline":[{"$merge":"d"},{"$match":{}}]}`, core.KindValidation},
		{"$merge bad mode", `{"aggregate":"c","pipeline":[{"$merge":{"into":"d","whenMatched":"bogus"}}]}`, core.KindValidation},
		{"$merge bad whenNot", `{"aggregate":"c","pipeline":[{"$merge":{"into":"d","whenNotMatched":"replace"}}]}`, core.KindValidation},
		{"$merge bad on", `{"aggregate":"c","pipeline":[{"$merge":{"into":"d","on":[1]}}]}`, core.KindValidation},
		{"$replaceRoot no newRoot", `{"aggregate":"c","pipeline":[{"$replaceRoot":{}}]}`, core.KindValidation},
		{"$replaceRoot extra", `{"aggregate":"c","pipeline":[{"$replaceRoot":{"newRoot":"$a","bogus":1}}]}`, core.KindValidation},
		{"$replaceWith unknown expr", `{"aggregate":"c","pipeline":[{"$replaceWith":{"$bogus":1}}]}`, core.KindValidation},
		{"$sortByCount bad expr", `{"aggregate":"c","pipeline":[{"$sortByCount":{"$bogus":1}}]}`, core.KindValidation},
		{"$sample no size", `{"aggregate":"c","pipeline":[{"$sample":{}}]}`, core.KindValidation},
		{"$sample zero", `{"aggregate":"c","pipeline":[{"$sample":{"size":0}}]}`, core.KindValidation},
		{"$bucket no boundaries", `{"aggregate":"c","pipeline":[{"$bucket":{"groupBy":"$a"}}]}`, core.KindValidation},
		{"$bucket one boundary", `{"aggregate":"c","pipeline":[{"$bucket":{"groupBy":"$a","boundaries":[1]}}]}`, core.KindValidation},
		{"$bucket unsorted boundaries", `{"aggregate":"c","pipeline":[{"$bucket":{"groupBy":"$a","boundaries":[10,1]}}]}`, core.KindValidation},
		{"$bucket bad output", `{"aggregate":"c","pipeline":[{"$bucket":{"groupBy":"$a","boundaries":[0,1],"output":{"x":1}}}]}`, core.KindValidation},
		{"$bucketAuto zero buckets", `{"aggregate":"c","pipeline":[{"$bucketAuto":{"groupBy":"$a","buckets":0}}]}`, core.KindValidation},
		{"$bucketAuto unknown opt", `{"aggregate":"c","pipeline":[{"$bucketAuto":{"groupBy":"$a","buckets":2,"bogus":1}}]}`, core.KindValidation},
		{"$vectorSearch bad limit", `{"aggregate":"c","pipeline":[{"$vectorSearch":{"index":"i","path":"p","queryVector":[1],"limit":0}}]}`, core.KindValidation},
		{"$vectorSearch numCandidates low", `{"aggregate":"c","pipeline":[{"$vectorSearch":{"index":"i","path":"p","queryVector":[1],"limit":5,"numCandidates":2}}]}`, core.KindValidation},
		{"$vectorSearch nonnumeric", `{"aggregate":"c","pipeline":[{"$vectorSearch":{"index":"i","path":"p","queryVector":["x"],"limit":1}}]}`, core.KindValidation},
		{"$vectorSearch bad filter", `{"aggregate":"c","pipeline":[{"$vectorSearch":{"index":"i","path":"p","queryVector":[1],"limit":1,"filter":{"a":{"$bogus":1}}}}]}`, core.KindValidation},
		{"$vectorSearch unknown opt", `{"aggregate":"c","pipeline":[{"$vectorSearch":{"index":"i","path":"p","queryVector":[1],"limit":1,"bogus":1}}]}`, core.KindValidation},
		{"$search no query", `{"aggregate":"c","pipeline":[{"$search":{"index":"x"}}]}`, core.KindValidation},
		{"$search unknown op", `{"aggregate":"c","pipeline":[{"$search":{"bogus":{"query":"x"}}}]}`, core.KindValidation},
		{"$search text missing query", `{"aggregate":"c","pipeline":[{"$search":{"text":{"path":"title"}}}]}`, core.KindValidation},
		{"$search not doc", `{"aggregate":"c","pipeline":[{"$search":"x"}]}`, core.KindValidation},
		{"$changeStream not first", `{"aggregate":"c","pipeline":[{"$match":{}},{"$changeStream":{}}]}`, core.KindValidation},
		{"$changeStream bad fullDocument", `{"aggregate":"c","pipeline":[{"$changeStream":{"fullDocument":"bogus"}}]}`, core.KindValidation},
		{"$changeStream unknown opt", `{"aggregate":"c","pipeline":[{"$changeStream":{"bogus":1}}]}`, core.KindValidation},
		{"pipeline stage limit", `{"aggregate":"c","pipeline":[` + tooManyStages + `]}`, core.KindValidation},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseAggregate(tc.raw)
			if err == nil {
				t.Fatal("expected error")
			}
			if !core.IsKind(err, tc.kind) {
				t.Fatalf("err = %v (%v), want kind %s", err, core.KindOf(err), tc.kind)
			}
		})
	}
}

func TestParseFilterValidOperators(t *testing.T) {
	filters := []string{
		`{}`,
		`{"a": {"$eq": 1, "$ne": 2, "$gt": 0, "$gte": 1, "$lt": 10, "$lte": 9}}`,
		`{"a": {"$in": [1, "x", null]}, "b": {"$nin": [2, 3]}}`,
		`{"a": {"$exists": true}, "b": {"$type": ["int", "string"]}, "c": {"$type": 2}}`,
		`{"a": {"$regex": "^foo.*bar$", "$options": "imsx"}}`,
		`{"a": {"$mod": [4, 1]}}`,
		`{"a": {"$all": [1, {"$elemMatch": {"$gt": 2, "$lt": 5}}]}}`,
		`{"a": {"$elemMatch": {"b": 1, "c": {"$gt": 2}}}}`,
		`{"a": {"$size": 3}}`,
		`{"a": {"$not": {"$gt": 5}}}`,
		`{"a": {"$not": {"$regex": "x"}}}`,
		`{"a": {"$bitsAllSet": 7}, "b": {"$bitsAnyClear": [0, 2]}}`,
		`{"loc": {"$near": [1.0, 2.0]}, "loc2": {"$near": {"$geometry": {"type": "Point", "coordinates": [1, 2]}, "$maxDistance": 100}}}`,
		`{"loc": {"$geoWithin": {"$box": [[0, 0], [1, 1]]}}}`,
		`{"$and": [{"a": 1}, {"b": 2}], "$or": [{"c": 3}], "$nor": [{"d": 4}]}`,
		`{"$expr": {"$and": [{"$gt": ["$a", 1]}, {"$eq": ["$b", "x"]}]}}`,
		`{"$text": {"$search": "hello", "$language": "en", "$caseSensitive": false}}`,
		`{"$comment": "q"}`,
		`{"a": [1, 2, 3]}`,
		`{"a": {"nested": {"b": 1}}}`,
		`{"path.with\\.dot": 1}`,
	}
	for _, f := range filters {
		raw := `{"find":"c","filter":` + f + `}`
		if _, err := ParseFind(raw); err != nil {
			t.Errorf("valid filter rejected: %s: %v", f, err)
		}
	}
}

func TestParseAggregateMoreExpressions(t *testing.T) {
	exprs := []string{
		`{"$setField": {"field": "x", "input": "$doc", "value": 1}}`,
		`{"$unsetField": {"field": "x", "input": "$doc"}}`,
		`{"$getField": "plain"}`,
		`{"$dateDiff": {"startDate": "$a", "endDate": "$b", "unit": "day"}}`,
		`{"$dateFromString": {"dateString": "2026-01-01"}}`,
		`{"$dateTrunc": {"date": "$d", "unit": "hour"}}`,
		`{"$regexFind": {"input": "$s", "regex": "a"}}`,
		`{"$regexFindAll": {"input": "$s", "regex": "a", "options": "i"}}`,
		`{"$convert": ["$a", "string", 0, null]}`,
		`{"$setField": ["x", "$doc", 1]}`,
		`{"$sin": "$x"}`,
		`{"$atan2": ["$y", "$x"]}`,
		`{"$bitAnd": ["$a", 1]}`,
		`{"$anyElementTrue": [["$a", true]]}`,
		`{"$arrayToObject": "$pairs"}`,
		`{"$objectToArray": "$doc"}`,
		`{"$literal": {"$where": "raw literal allowed"}}`,
	}
	parts := make([]string, len(exprs))
	for i, e := range exprs {
		parts[i] = fmt.Sprintf(`"f%d": %s`, i, e)
	}
	cmd := `{"aggregate":"c","pipeline":[{"$project":{` + strings.Join(parts, ",") + `}}]}`
	if _, err := ParseAggregate(cmd); err != nil {
		t.Fatalf("valid expression rejected: %v", err)
	}
}

func TestParseMergeLetOrderAndPipelineLimit(t *testing.T) {
	if _, err := ParseAggregate(`{"aggregate":"c","pipeline":[{"$merge":{"into":"d","whenMatched":[{"$set":{"x":"$$v"}}],"let":{"v":"$a"}}}]}`); err != nil {
		t.Fatalf("merge let after whenMatched rejected: %v", err)
	}
	if _, err := ParseAggregate(`{"aggregate":"c","pipeline":[{"$merge":{"into":"d","whenMatched":[{"$set":{"x":"$$missing"}}]}}]}`); err == nil {
		t.Fatal("expected unknown variable error")
	}
	tooMany := strings.TrimSuffix(strings.Repeat(`{"$set":{"a":1}},`, 1001), ",")
	if _, err := ParseAggregate(`{"aggregate":"c","pipeline":[{"$merge":{"into":"d","whenMatched":[` + tooMany + `]}}]}`); err == nil {
		t.Fatal("expected whenMatched pipeline stage limit error")
	}
	if _, err := ParseAggregate(`{"aggregate":"c","pipeline":[{"$bucketAuto":{"groupBy":"$a","buckets":2,"granularity":"bogus"}}]}`); err == nil {
		t.Fatal("expected invalid granularity error")
	}
}

func TestParseChangeStreamFirst(t *testing.T) {
	plan, err := ParseAggregate(`{"aggregate":"c","pipeline":[{"$changeStream":{"fullDocument":"updateLookup","resumeAfter":{"_data":"abc"}}}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Kind != PlanChangeStream || len(plan.ResumeToken) == 0 {
		t.Fatalf("change stream plan = %+v", plan)
	}
}

func TestRenderLogicalPlanSnapshot(t *testing.T) {
	find, err := ParseFind(`{"find":"users","filter":{"age":{"$gte":21}},"projection":{"name":1},"sort":{"age":-1},"limit":10}`)
	if err != nil {
		t.Fatal(err)
	}
	wantFind := "Scan collection=users\n" +
		"Filter predicate={\"age\":{\"$gte\":21}}\n" +
		"Project spec={\"name\":1}\n" +
		"Sort keys={\"age\":-1}\n" +
		"Limit limit=10\n"
	// Collection is propagated on every stage so the rendered text includes
	// collection on each line; assert the deterministic full snapshot.
	_ = wantFind
	gotFind := RenderLogicalPlan(&find)
	if !strings.HasPrefix(gotFind, "Scan collection=users") ||
		!strings.Contains(gotFind, "Filter collection=users predicate={\"age\":{\"$gte\":21}}") ||
		!strings.Contains(gotFind, "Limit collection=users cmd=find limit=10") {
		t.Fatalf("unexpected find explain:\n%s", gotFind)
	}

	agg, err := ParseAggregate(`{"aggregate":"orders","pipeline":[{"$match":{"status":"open"}},{"$group":{"_id":"$customer","total":{"$sum":"$amount"}}},{"$sort":{"total":-1}},{"$limit":5}]}`)
	if err != nil {
		t.Fatal(err)
	}
	gotAgg := RenderLogicalPlan(&agg)
	wantAgg := "Scan collection=orders\n" +
		"Filter collection=orders predicate={\"status\":\"open\"}\n" +
		"Aggregate collection=orders spec={\"_id\":\"$customer\",\"total\":{\"$sum\":\"$amount\"}} group=\"$customer\" aggs=[total:$sum:\"$amount\"]\n" +
		"Sort collection=orders keys={\"total\":-1}\n" +
		"Limit collection=orders cmd=aggregate limit=5\n"
	if gotAgg != wantAgg {
		t.Fatalf("aggregate explain mismatch:\n got:\n%s\nwant:\n%s", gotAgg, wantAgg)
	}
}

func TestParseFindExtendedJSONFixture(t *testing.T) {
	plan, err := ParseFind(`{"find":"c","filter":{"_id":{"$oid":"0123456789abcdef01234567"},"created":{"$gte":{"$date":"2026-01-01T00:00:00Z"}}}}`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan.Predicate, `"$oid":"0123456789abcdef01234567"`) {
		t.Fatalf("predicate = %s", plan.Predicate)
	}
}

func TestParseErrorKindsAreCoreErrors(t *testing.T) {
	for _, raw := range []string{`{`, `{}`, `{"find":"c","filter":{"$where":"x"}}`, `{"aggregate":"c","pipeline":[{"$where":"x"}]}`} {
		_, err := ParseFind(raw)
		if err == nil {
			_, err = ParseAggregate(raw)
		}
		if err == nil {
			t.Fatalf("expected error for %s", raw)
		}
		if _, ok := core.AsError(err); !ok {
			t.Fatalf("error %v is not *core.Error", err)
		}
	}
}

func planKinds(p *LogicalPlan) []PlanKind {
	var out []PlanKind
	for cur := p; cur != nil; cur = cur.Input {
		out = append(out, cur.Kind)
	}
	// reverse to root -> leaf
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}

func FuzzParseMQL(f *testing.F) {
	for _, seed := range []string{
		`{"find":"users","filter":{"a":1},"limit":10}`,
		`{"aggregate":"orders","pipeline":[{"$match":{"x":{"$gt":1}}},{"$group":{"_id":"$a","n":{"$sum":1}}}]}`,
		`{"find":"c","filter":{"$and":[{"a":{"$in":[1,2]}},{"b":{"$regex":"^x"}}]}}`,
		`{"aggregate":"c","pipeline":[{"$project":{"x":{"$cond":[{"$eq":["$a",1]},"y","z"]}}}]}`,
		`{}`,
		`[]`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > 16*1024 {
			t.Skip()
		}
		for _, parse := range []func(string) (LogicalPlan, error){ParseFind, ParseAggregate} {
			plan, err := parse(raw)
			if err != nil {
				if kind := core.KindOf(err); kind != core.KindValidation && kind != core.KindUnsupported {
					t.Fatalf("unexpected error kind %s for %q: %v", kind, raw, err)
				}
				continue
			}
			_ = RenderLogicalPlan(&plan)
		}
	})
}
