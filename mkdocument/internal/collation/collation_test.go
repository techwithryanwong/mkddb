package collation

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestParseValidDefaultsAndOptions(t *testing.T) {
	c, err := Parse(`{"locale":"en"}`)
	if err != nil {
		t.Fatal(err)
	}
	if c.Locale != "en" || c.Strength != DefaultStrength || c.CaseFirst != DefaultCaseFirst ||
		c.Alternate != DefaultAlternate || c.MaxVariable != DefaultMaxVariable || c.CaseLevel || c.NumericOrdering || c.Normalization || c.Backwards {
		t.Fatalf("defaults wrong: %+v", c)
	}
	full, err := Parse(`{"locale":"fr-CA","strength":2,"caseLevel":true,"numericOrdering":true,"alternate":"shifted","normalization":true,"backwards":true,"caseFirst":"off","maxVariable":"punct"}`)
	if err != nil {
		t.Fatal(err)
	}
	if full.Locale != "fr-CA" || full.Strength != 2 || !full.CaseLevel || !full.NumericOrdering || full.Alternate != "shifted" || !full.Normalization || !full.Backwards {
		t.Fatalf("full spec parsed wrong: %+v", full)
	}
	if err := full.Validate(); err != nil {
		t.Fatalf("valid collation failed Validate: %v", err)
	}
	simple, err := Parse(`{"locale":"simple"}`)
	if err != nil || !simple.IsSimple() {
		t.Fatalf("simple parse: %+v err=%v", simple, err)
	}
	if !(Collation{}).IsSimple() {
		t.Fatal("zero collation should be simple")
	}
	if err := (Collation{}).Validate(); err != nil {
		t.Fatalf("zero collation invalid: %v", err)
	}
	// Underscore locale accepted.
	if c, err := Parse(`{"locale":"en_US"}`); err != nil || c.Locale != "en_US" {
		t.Fatalf("en_US: %+v err=%v", c, err)
	}
}

func TestParseAndValidateRejectsUnsupportedOptions(t *testing.T) {
	bad := []string{
		``,
		`   `,
		`{`,
		`[]`,
		`{"strength":2}`,
		`{"locale":""}`,
		`{"locale":"en","unknownOption":1}`,
		`{"locale":"en","strength":"two"}`,
		`{"locale":"en","strength":0}`,
		`{"locale":"en","strength":6}`,
		`{"locale":"en","caseFirst":"upper"}`,
		`{"locale":"en","caseFirst":"bogus"}`,
		`{"locale":"en","alternate":"bogus"}`,
		`{"locale":"en","maxVariable":"space"}`,
		`{"locale":"en","maxVariable":"bogus"}`,
		`{"locale":"xx"}`,
		`{"locale":"en"} trailing`,
		`{"locale":"simple","strength":2}`,
		`{"locale":"en","caseLevel":"yes"}`,
	}
	for _, spec := range bad {
		if _, err := Parse(spec); !core.IsKind(err, core.KindValidation) {
			t.Fatalf("spec %q err=%v want KindValidation", spec, err)
		}
	}
}

func TestSortKeyGoldenFixtures(t *testing.T) {
	// Simple/binary golden: raw UTF-8 bytes.
	if got := SimpleCollation().SortKey("abc"); !bytes.Equal(got, []byte("abc")) {
		t.Fatalf("simple key = %x", got)
	}
	if got := hex.EncodeToString(SimpleCollation().SortKey("héllo")); got != hex.EncodeToString([]byte("héllo")) {
		t.Fatalf("simple utf8 key = %s", got)
	}
	// Golden x/text keys for the documented subset (stable for the pinned x/text version).
	fixtures := []struct {
		spec string
		s    string
		want string
	}{
		{`{"locale":"en","strength":1}`, "a", "15ef"},
		{`{"locale":"en","strength":1}`, "resume", "17bd164c17f318361741164c"},
		{`{"locale":"en","strength":1}`, "Résumé", "17bd164c17f318361741164c"},
		{`{"locale":"en","strength":2}`, "a", "15ef00000020"},
		{`{"locale":"en"}`, "a", "15ef00000020000002"},
		{`{"locale":"en","numericOrdering":true}`, "file2", "168416cd1711164c14f0000114e800000020002000200020002000200020000002020202020202"},
		{`{"locale":"en","numericOrdering":true}`, "file10", "168416cd1711164c14f0000214e714e600000020002000200020002000200020002000000202020202020202"},
	}
	for _, f := range fixtures {
		c, err := Parse(f.spec)
		if err != nil {
			t.Fatalf("parse %s: %v", f.spec, err)
		}
		if got := hex.EncodeToString(c.SortKey(f.s)); got != f.want {
			t.Fatalf("golden %s %q = %s want %s", f.spec, f.s, got, f.want)
		}
	}
}

func TestCollationOrderingMatchesDocumentedSubset(t *testing.T) {
	s1, _ := Parse(`{"locale":"en","strength":1}`)
	s2, _ := Parse(`{"locale":"en","strength":2}`)
	s3, _ := Parse(`{"locale":"en","strength":3}`)
	if !s1.Equal("resume", "Résumé") {
		t.Fatalf("strength1 should ignore case/accent: compare=%d", s1.CompareString("resume", "Résumé"))
	}
	if s2.Equal("resume", "résumé") {
		t.Fatal("strength2 should distinguish accents")
	}
	if !s2.Equal("Resume", "resume") {
		t.Fatal("strength2 should ignore case")
	}
	if s3.Equal("Resume", "resume") {
		t.Fatal("strength3 should distinguish case")
	}
	// Equality and key comparison agree.
	for _, c := range []Collation{s1, s2, s3} {
		pairs := [][2]string{{"resume", "Résumé"}, {"Resume", "resume"}, {"abc", "abd"}, {"a", "B"}, {"", "a"}}
		for _, p := range pairs {
			cmp := c.CompareString(p[0], p[1])
			kcmp := bytes.Compare(c.SortKey(p[0]), c.SortKey(p[1]))
			if sign(cmp) != sign(kcmp) {
				t.Fatalf("%v compare(%q,%q)=%d keycmp=%d", c, p[0], p[1], cmp, kcmp)
			}
			if c.Equal(p[0], p[1]) != (cmp == 0) {
				t.Fatalf("Equal disagrees with Compare")
			}
		}
	}
	// numericOrdering.
	num, _ := Parse(`{"locale":"en","numericOrdering":true}`)
	noNum, _ := Parse(`{"locale":"en"}`)
	if !(num.CompareString("file2", "file10") < 0) {
		t.Fatal("numericOrdering: file2 should sort before file10")
	}
	if !(noNum.CompareString("file10", "file2") < 0) {
		t.Fatal("lexical: file10 should sort before file2")
	}
	// caseLevel: case differences at primary strength.
	cl, _ := Parse(`{"locale":"en","strength":1,"caseLevel":true}`)
	if cl.Equal("a", "A") {
		t.Fatal("caseLevel strength1 should distinguish case")
	}
	// alternate shifted: punctuation is shifted/ignored at primary levels.
	shifted, _ := Parse(`{"locale":"en","alternate":"shifted"}`)
	if !shifted.Equal("co-op", "coop") {
		t.Fatalf("shifted should make co-op == coop at default strength: cmp=%d", shifted.CompareString("co-op", "coop"))
	}
	// backwards (French secondary ordering) is accepted and deterministic.
	back, err := Parse(`{"locale":"fr","backwards":true}`)
	if err != nil {
		t.Fatal(err)
	}
	if back.SortKey("cote") == nil || back.CompareString("cote", "coté") == 0 {
		t.Fatal("backwards collation malfunction")
	}
	// normalization true equates decomposed/composed forms.
	normC, _ := Parse(`{"locale":"en","normalization":true,"strength":3}`)
	if !normC.Equal("e\u0301", "\u00e9") {
		t.Fatal("normalization should equate canonical forms")
	}
}

func sign(v int) int {
	switch {
	case v < 0:
		return -1
	case v > 0:
		return 1
	default:
		return 0
	}
}

func TestSortKeyStableAndHashGrouping(t *testing.T) {
	c, _ := Parse(`{"locale":"en","strength":2}`)
	inputs := []string{"alpha", "Beta", "beta", "gamma", "résumé", "resume", "", "123", "Straße"}
	for _, in := range inputs {
		k1 := c.SortKey(in)
		k2 := c.SortKey(in)
		if !bytes.Equal(k1, k2) {
			t.Fatalf("sort key not stable for %q", in)
		}
		if c.Equal(in, in) != (c.Hash(in) == c.Hash(in)) {
			t.Fatal("hash instability")
		}
	}
	if c.Hash("beta") != c.Hash("Beta") {
		t.Fatal("equal strings under collation must hash equal")
	}
	if c.Hash("beta") == c.Hash("gamma") {
		t.Fatal("distinct strings collided (extremely unlikely)")
	}
	// Supported locales list is non-empty and contains common bases.
	locs := SupportedLocales()
	if len(locs) < 10 {
		t.Fatalf("too few supported locales: %v", locs)
	}
	foundEn, foundSimple := false, false
	for _, l := range locs {
		if l == "en" {
			foundEn = true
		}
		if l == "simple" {
			foundSimple = true
		}
	}
	if !foundEn || !foundSimple {
		t.Fatalf("locales missing en/simple: %v", locs)
	}
	// Every listed locale parses and validates.
	for _, l := range locs {
		if _, err := Parse(fmt.Sprintf(`{"locale":%q}`, l)); err != nil {
			t.Fatalf("listed locale %q rejected: %v", l, err)
		}
	}
}

func TestIndexEqualityAndRangeWithCollation(t *testing.T) {
	c, _ := Parse(`{"locale":"en","strength":2}`)
	data := []string{"Apple", "apple", "Apr", "Banana", "banana", "Cherry", "date", "Éclair", "eclair", "Fig"}
	// Build key -> values index (unique equality keys merge under collation).
	index := make(map[string][]string)
	for _, s := range data {
		k := string(EncodeStringKey(c, s))
		index[k] = append(index[k], s)
	}
	// Equality query for "banana" returns all collation-equal strings.
	qKey := string(EncodeStringKey(c, "banana"))
	got := index[qKey]
	wantCount := 0
	for _, s := range data {
		if c.Equal(s, "banana") {
			wantCount++
		}
	}
	if len(got) != wantCount || wantCount != 2 {
		t.Fatalf("equality index got %v want count %d", got, wantCount)
	}
	// Range query between "B" and "D" using encoded key order matches Compare.
	lo := EncodeStringKey(c, "B")
	hi := EncodeStringKey(c, "D")
	var gotRange []string
	for _, s := range data {
		k := EncodeStringKey(c, s)
		if CompareKeys(lo, k) <= 0 && CompareKeys(k, hi) < 0 {
			gotRange = append(gotRange, s)
		}
	}
	var wantRange []string
	for _, s := range data {
		if c.CompareString("B", s) <= 0 && c.CompareString(s, "D") < 0 {
			wantRange = append(wantRange, s)
		}
	}
	if len(gotRange) != len(wantRange) || len(gotRange) == 0 {
		t.Fatalf("range mismatch got=%v want=%v", gotRange, wantRange)
	}
	for i := range gotRange {
		if gotRange[i] != wantRange[i] {
			t.Fatalf("range order mismatch: %v vs %v", gotRange, wantRange)
		}
	}
	// Unique equality: equal keys dedupe.
	if EqualKeys(EncodeStringKey(c, "Apple"), EncodeStringKey(c, "apple")) != true {
		t.Fatal("collation-equal keys differ")
	}
	if EqualKeys(EncodeStringKey(c, "Apple"), EncodeStringKey(c, "Apr")) {
		t.Fatal("distinct strings produced equal keys")
	}
}

func TestCollationConcurrentRace(t *testing.T) {
	c, _ := Parse(`{"locale":"en","strength":3,"numericOrdering":true}`)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g)))
			for i := 0; i < 200; i++ {
				a := fmt.Sprintf("item%d", r.Intn(100))
				b := fmt.Sprintf("Item%d", r.Intn(100))
				_ = c.CompareString(a, b)
				_ = c.SortKey(a)
				_ = c.Hash(b)
				_ = c.Equal(a, b)
			}
		}(g)
	}
	wg.Wait()
	// CompareKeys sanity.
	if CompareKeys([]byte("a"), []byte("b")) >= 0 {
		t.Fatal("CompareKeys wrong")
	}
}
