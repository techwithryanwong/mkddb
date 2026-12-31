package observe

import (
	"context"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

func observeStr(s string) core.Value {
	return core.Value{Kind: core.KindString, Str: s}
}

func observeDoc(t *testing.T, s string) core.Document {
	t.Helper()
	d, err := codec.FromJSON(s)
	if err != nil {
		t.Fatalf("parse doc %s: %v", s, err)
	}
	return d
}

func advisorStats() query.CollectionStats {
	return query.CollectionStats{
		DocCount:   100000,
		AvgDocSize: 1000,
		Fields: map[string]query.FieldStats{
			"tenant":    {NDV: 1000},
			"status":    {NDV: 5},
			"email":     {NDV: 100000},
			"total":     {NDV: 10000},
			"createdAt": {NDV: 50000},
			"tags":      {NDV: 1000},
			"note":      {NDV: 1000},
		},
	}
}

func enabledAdvisorConfig() AdvisorConfig {
	cfg := DefaultAdvisorConfig()
	cfg.AI = AIConfig{Enabled: true, IndexAdvisor: true}
	return cfg
}

func TestAdvisorDisabledByDefaultAndConfigValidation(t *testing.T) {
	adv, err := NewAdvisor(AdvisorConfig{})
	if err != nil {
		t.Fatalf("NewAdvisor zero config: %v", err)
	}
	if adv.Enabled() {
		t.Fatal("advisor enabled by default")
	}
	adv.SetStats("shop.orders", advisorStats())
	adv.AddQuery(QueryShape{
		Collection: "shop.orders",
		Filter:     observeDoc(t, `{"email":"a@b.c"}`),
		Count:      10,
	})
	recs, err := adv.Analyze()
	if err != nil || len(recs) != 0 {
		t.Fatalf("disabled advisor produced recs=%v err=%v", recs, err)
	}

	// Feature flag validation: sub-feature without master switch.
	if err := (AIConfig{IndexAdvisor: true}).Validate(); err == nil {
		t.Fatal("sub-feature enabled without master switch accepted")
	}
	if err := (AIConfig{Enabled: true, AutoApproveIndexes: true}).Validate(); err == nil {
		t.Fatal("auto-approve without index advisor accepted")
	}
	if err := (AIConfig{Enabled: true, AutoRunReadOnly: true}).Validate(); err == nil {
		t.Fatal("auto-run without nl query accepted")
	}
	cfg := enabledAdvisorConfig()
	cfg.AI.AutoApproveIndexes = true
	if _, err := NewAdvisor(cfg); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("auto-approve without applier error = %v", err)
	}
	bad := enabledAdvisorConfig()
	bad.AutoApproveThresholdPct = -1
	if _, err := NewAdvisor(bad); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("bad threshold error = %v", err)
	}
}

func TestAdvisorRecommendationsCompoundSingleMultikeyAndCovering(t *testing.T) {
	adv, err := NewAdvisor(enabledAdvisorConfig())
	if err != nil {
		t.Fatal(err)
	}
	adv.SetStats("shop.orders", advisorStats())
	// Compound equality + sort + range shape with covering projection.
	adv.AddQuery(QueryShape{
		Collection: "shop.orders",
		Filter:     observeDoc(t, `{"tenant":"acme","status":"paid","total":{"$gte":100,"$lt":500}}`),
		Sort:       []SortKey{{Field: "createdAt", Descending: true}},
		Projection: []string{"status", "total", "createdAt"},
		Count:      20,
	})
	// Single-field equality shape.
	adv.AddQuery(QueryShape{
		Collection: "shop.orders",
		Filter:     observeDoc(t, `{"email":"a@b.c"}`),
		Count:      4,
	})
	// Multikey array predicate shape.
	adv.AddQuery(QueryShape{
		Collection: "shop.orders",
		Filter:     observeDoc(t, `{"tags":{"$elemMatch":{"name":"x"}}}`),
		Count:      3,
	})
	recs, err := adv.Analyze()
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) < 3 {
		t.Fatalf("got %d recommendations: %+v", len(recs), recs)
	}
	var compound, single, mk *Recommendation
	for i := range recs {
		r := &recs[i]
		if len(r.IndexSpec.Keys) == 4 && r.IndexSpec.Keys[0].Path == "tenant" {
			compound = r
		}
		if len(r.IndexSpec.Keys) == 1 && r.IndexSpec.Keys[0].Path == "email" {
			single = r
		}
		if len(r.IndexSpec.Keys) == 1 && r.IndexSpec.Keys[0].Path == "tags" {
			mk = r
		}
	}
	if compound == nil {
		t.Fatalf("missing compound rec: %+v", recs)
	}
	wantKeys := []string{"tenant", "status", "createdAt", "total"}
	for i, want := range wantKeys {
		if compound.IndexSpec.Keys[i].Path != want {
			t.Fatalf("compound key[%d] = %s want %s (%+v)", i, compound.IndexSpec.Keys[i].Path, want, compound.IndexSpec.Keys)
		}
	}
	if compound.IndexSpec.Keys[0].Dir != index.Asc || compound.IndexSpec.Keys[2].Dir != index.Desc {
		t.Fatalf("compound directions = %+v", compound.IndexSpec.Keys)
	}
	if compound.IndexSpec.Kind != index.KindBTree {
		t.Fatalf("compound kind = %v", compound.IndexSpec.Kind)
	}
	if compound.Action != ActionCreateIndex || compound.QueryCount != 20 || compound.EstimatedImprovementPct <= 50 {
		t.Fatalf("compound rec = %+v", compound)
	}
	if compound.IndexName == "" || compound.ID == "" || compound.Version != 1 || compound.Status != RecStatusProposed {
		t.Fatalf("compound metadata = %+v", compound)
	}
	if single == nil || single.EstimatedImprovementPct <= 50 {
		t.Fatalf("single rec = %+v", single)
	}
	if mk == nil || mk.IndexSpec.Kind != index.KindMultikey {
		t.Fatalf("multikey rec = %+v", mk)
	}
	if len(mk.IndexSpec.Keys) != 1 || mk.IndexSpec.Keys[0].Path != "tags" {
		t.Fatalf("multikey keys = %+v", mk.IndexSpec.Keys)
	}
	if len(adv.History()) == 0 {
		t.Fatal("recommendation history empty")
	}

	// Existing exact index suppresses the duplicate recommendation.
	adv2, _ := NewAdvisor(enabledAdvisorConfig())
	adv2.SetStats("shop.orders", advisorStats())
	adv2.AddQuery(QueryShape{
		Collection: "shop.orders",
		Filter:     observeDoc(t, `{"email":"a@b.c"}`),
		Count:      9,
	})
	adv2.SetIndexes("shop.orders", []IndexInfo{{
		Spec: index.IndexSpec{Name: "email_idx", Kind: index.KindBTree, Keys: []index.IndexField{{Path: "email", Dir: index.Asc}}},
	}})
	recs2, err := adv2.Analyze()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs2 {
		if r.Action == ActionCreateIndex && len(r.IndexSpec.Keys) == 1 && r.IndexSpec.Keys[0].Path == "email" {
			t.Fatalf("duplicate existing index recommended: %+v", r)
		}
	}

	// Covering extension recommendation when existing index prefix matches.
	adv3, _ := NewAdvisor(enabledAdvisorConfig())
	adv3.SetStats("shop.orders", advisorStats())
	adv3.AddQuery(QueryShape{
		Collection: "shop.orders",
		Filter:     observeDoc(t, `{"tenant":"acme","status":"paid"}`),
		Projection: []string{"note"},
		Count:      15,
	})
	baseSpec := index.IndexSpec{Name: "tenant_status", Kind: index.KindBTree, Keys: []index.IndexField{{Path: "tenant", Dir: index.Asc}, {Path: "status", Dir: index.Asc}}}
	adv3.SetIndexes("shop.orders", []IndexInfo{{Spec: baseSpec}})
	recs3, err := adv3.Analyze()
	if err != nil {
		t.Fatal(err)
	}
	var cover *Recommendation
	for i := range recs3 {
		if recs3[i].Action == ActionCoveringIndex {
			cover = &recs3[i]
		}
	}
	if cover == nil || len(cover.IndexSpec.Keys) != 3 || cover.IndexSpec.Keys[2].Path != "note" {
		t.Fatalf("covering rec = %+v (all=%+v)", cover, recs3)
	}

	// Reorder recommendation when existing index has same fields, wrong order.
	adv4, _ := NewAdvisor(enabledAdvisorConfig())
	adv4.SetStats("shop.orders", advisorStats())
	adv4.AddQuery(QueryShape{
		Collection: "shop.orders",
		Filter:     observeDoc(t, `{"status":"paid","tenant":"acme"}`),
		Count:      12,
	})
	adv4.SetIndexes("shop.orders", []IndexInfo{{
		Spec: index.IndexSpec{Name: "status_tenant", Kind: index.KindBTree, Keys: []index.IndexField{{Path: "status", Dir: index.Asc}, {Path: "tenant", Dir: index.Asc}}},
	}})
	recs4, err := adv4.Analyze()
	if err != nil {
		t.Fatal(err)
	}
	var reorder *Recommendation
	for i := range recs4 {
		if recs4[i].Action == ActionReorderIndex {
			reorder = &recs4[i]
		}
	}
	if reorder == nil || len(reorder.IndexSpec.Keys) != 2 || reorder.IndexSpec.Keys[0].Path != "tenant" {
		t.Fatalf("reorder rec = %+v (all=%+v)", reorder, recs4)
	}
	if !strings.Contains(reorder.Rationale, "status_tenant") {
		t.Fatalf("reorder rationale = %q", reorder.Rationale)
	}

	// QueryShapeFromFind helper parses find commands into shapes.
	shape, err := QueryShapeFromFind(`{"find":"orders","filter":{"status":"paid"},"sort":{"createdAt":-1},"projection":{"status":1,"total":1},"limit":5}`)
	if err != nil {
		t.Fatalf("QueryShapeFromFind: %v", err)
	}
	if shape.Collection != "orders" || len(shape.Sort) != 1 || !shape.Sort[0].Descending || shape.Limit != 5 || len(shape.Projection) != 2 {
		t.Fatalf("parsed shape = %+v", shape)
	}
}

type fakeIndexApplier struct {
	created []index.IndexSpec
	online  []bool
	dropped []string
	err     error
}

func (f *fakeIndexApplier) CreateIndex(_ context.Context, _ string, spec index.IndexSpec, online bool) error {
	if f.err != nil {
		return f.err
	}
	f.created = append(f.created, spec)
	f.online = append(f.online, online)
	return nil
}

func (f *fakeIndexApplier) DropIndex(_ context.Context, _ string, name string) error {
	if f.err != nil {
		return f.err
	}
	f.dropped = append(f.dropped, name)
	return nil
}

func TestAdvisorUnusedDuplicateDropAndAutoApproveApplyReject(t *testing.T) {
	var audits []string
	applier := &fakeIndexApplier{}
	cfg := enabledAdvisorConfig()
	cfg.Applier = applier
	cfg.AI.AutoApproveIndexes = true
	cfg.AutoApproveThresholdPct = 10
	cfg.AutoApproveMinQueries = 1
	cfg.Audit = func(event string, details map[string]any) error {
		audits = append(audits, event)
		return nil
	}
	adv, err := NewAdvisor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	adv.SetStats("shop.orders", advisorStats())
	adv.AddQuery(QueryShape{
		Collection: "shop.orders",
		Filter:     observeDoc(t, `{"email":"a@b.c"}`),
		Count:      25,
	})
	mkBTree := func(name, path string) index.IndexSpec {
		return index.IndexSpec{Name: name, Kind: index.KindBTree, Keys: []index.IndexField{{Path: path, Dir: index.Asc}}}
	}
	adv.SetIndexes("shop.orders", []IndexInfo{
		{Spec: mkBTree("idx_used", "used"), Usage: index.IndexStats{Lookups: 10}},
		{Spec: mkBTree("idx_unused", "unused")},
		{Spec: mkBTree("dup_a", "dup"), Usage: index.IndexStats{Lookups: 3}},
		{Spec: mkBTree("dup_b", "dup")},
		{Spec: index.IndexSpec{Name: "uniq", Kind: index.KindBTree, Unique: true, Keys: []index.IndexField{{Path: "uniq", Dir: index.Asc}}}},
		{Spec: mkBTree("_id_", "_id")},
	})
	recs, err := adv.Analyze()
	if err != nil {
		t.Fatalf("Analyze: %v", err)
	}
	var create, unusedDrop, dupDrop *Recommendation
	for i := range recs {
		r := &recs[i]
		switch {
		case r.Action == ActionCreateIndex && len(r.IndexSpec.Keys) == 1 && r.IndexSpec.Keys[0].Path == "email":
			create = r
		case r.Action == ActionDropIndex && r.DropIndex == "idx_unused":
			unusedDrop = r
		case r.Action == ActionDropIndex && r.DropIndex == "dup_b":
			dupDrop = r
		case r.Action == ActionDropIndex && (r.DropIndex == "idx_used" || r.DropIndex == "dup_a" || r.DropIndex == "uniq" || r.DropIndex == "_id_"):
			t.Fatalf("wrongly recommended dropping %q", r.DropIndex)
		}
	}
	if create == nil || create.Status != RecStatusApplied {
		t.Fatalf("auto-approved create rec = %+v", create)
	}
	if len(applier.created) != 1 || applier.created[0].Name != create.IndexName || !applier.online[0] {
		t.Fatalf("applier calls created=%+v online=%v", applier.created, applier.online)
	}
	if unusedDrop == nil || !strings.Contains(unusedDrop.Rationale, "unused") {
		t.Fatalf("unused drop rec = %+v", unusedDrop)
	}
	if dupDrop == nil || !strings.Contains(dupDrop.Rationale, "duplicate") {
		t.Fatalf("duplicate drop rec = %+v", dupDrop)
	}
	if len(applier.dropped) != 0 {
		t.Fatalf("auto-approve dropped indexes: %v", applier.dropped)
	}

	// Reject a recommendation, and manual apply a drop recommendation.
	if err := adv.Reject(unusedDrop.ID, "still used by batch job"); err != nil {
		t.Fatalf("Reject: %v", err)
	}
	updated := adv.Recommendations()
	foundRejected := false
	for _, r := range updated {
		if r.ID == unusedDrop.ID && r.Status == RecStatusRejected && r.RejectedReason == "still used by batch job" {
			foundRejected = true
		}
	}
	if !foundRejected {
		t.Fatalf("rejection not recorded: %+v", updated)
	}
	if err := adv.Apply(context.Background(), dupDrop.ID); err != nil {
		t.Fatalf("Apply drop: %v", err)
	}
	if len(applier.dropped) != 1 || applier.dropped[0] != "dup_b" {
		t.Fatalf("dropped = %v", applier.dropped)
	}
	if err := adv.Apply(context.Background(), dupDrop.ID); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("double apply error = %v", err)
	}
	if err := adv.Reject(create.ID, "no"); !core.IsKind(err, core.KindConflict) {
		t.Fatalf("reject applied error = %v", err)
	}
	if err := adv.Apply(context.Background(), "missing"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("missing rec error = %v", err)
	}
	hasAppliedAudit := false
	for _, ev := range audits {
		if ev == "ai.advisor.applied" {
			hasAppliedAudit = true
		}
	}
	if !hasAppliedAudit || len(audits) < 2 {
		t.Fatalf("audits = %v", audits)
	}
}
