package index

import (
	"encoding/json"
	"math"
	"math/rand"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"unicode"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func newTextIndex(t *testing.T, fields []string, weights map[string]uint32) *InvertedIndex {
	t.Helper()
	spec := IndexSpec{Name: "fts", Kind: KindText}
	for _, f := range fields {
		spec.Keys = append(spec.Keys, IndexField{Path: f, Dir: Asc})
	}
	for f, w := range weights {
		spec.Weights = append(spec.Weights, FieldWeight{Path: f, Weight: w})
	}
	idx, err := NewInvertedIndex(spec)
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

func docFields(fields map[string]string) core.Document {
	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	doc := make(core.Document, 0, len(keys)+1)
	for _, k := range keys {
		doc = append(doc, core.Field{Key: k, Value: core.Value{Kind: core.KindString, Str: fields[k]}})
	}
	return doc
}

func TestPorterStemmerAndTokenizer(t *testing.T) {
	// Classic Porter (1980) evaluation pairs.
	cases := map[string]string{
		"caresses": "caress", "ponies": "poni", "cats": "cat", "feed": "feed",
		"plastered": "plaster", "motoring": "motor", "sing": "sing",
		"relational": "relat", "conditional": "condit", "rational": "ration",
		"digitizer": "digit", "feudalism": "feudal", "decisiveness": "decis",
		"hopefulness": "hope", "formaliti": "formal", "triplicate": "triplic",
		"formative": "form", "formalize": "formal", "electriciti": "electr",
		"electrical": "electr", "hopeful": "hope", "goodness": "good",
		"revival": "reviv", "allowance": "allow", "inference": "infer",
		"airliner": "airlin", "adjustable": "adjust", "defensible": "defens",
		"irritant": "irrit", "replacement": "replac", "adjustment": "adjust",
		"dependent": "depend", "adoption": "adopt", "homologou": "homolog",
		"communism": "commun", "activate": "activ", "homologous": "homolog",
		"effective": "effect", "bowdlerize": "bowdler", "probate": "probat",
		"cease": "ceas", "controll": "control", "roll": "roll",
		"running": "run", "flies": "fli", "happiness": "happi",
		"generalization": "gener",
	}
	keys := make([]string, 0, len(cases))
	for k := range cases {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, in := range keys {
		if got := porterStem(in); got != cases[in] {
			t.Errorf("porterStem(%q) = %q, want %q", in, got, cases[in])
		}
	}

	if got := Tokenize("Hello, World! 123 CAN'T"); !reflect.DeepEqual(got, []string{"hello", "world", "123", "can", "t"}) {
		t.Errorf("Tokenize latin = %v", got)
	}
	if got := Tokenize("Go语言测试"); !reflect.DeepEqual(got, []string{"go", "语", "言", "测", "试"}) {
		t.Errorf("Tokenize CJK = %v", got)
	}
	if got := Tokenize("café naïve"); !reflect.DeepEqual(got, []string{"café", "naïve"}) {
		t.Errorf("Tokenize unicode = %v", got)
	}
	// Stopwords are removed and stemming applies for English.
	if got := analyzeTokens("The runners were running", "english"); !reflect.DeepEqual(got, []string{"runner", "run"}) {
		t.Errorf("analyze english = %v", got)
	}
	if got := analyzeTokens("The runners were running", "none"); !reflect.DeepEqual(got, []string{"the", "runners", "were", "running"}) {
		t.Errorf("analyze none = %v", got)
	}
	if got := analyzeSingleToken("the", "english"); got != "" {
		t.Errorf("stopword should analyze to empty, got %q", got)
	}
}

func TestTokenizeProperties(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	alphabets := []string{
		"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 -_.,!?",
		"日本語テスト中文한국어",
		"éàüñçßøæœ",
		" \t\n\r\x00\x01\xff",
	}
	for round := 0; round < 300; round++ {
		alphabet := []rune(alphabets[round%len(alphabets)])
		n := rng.Intn(60)
		var b strings.Builder
		for i := 0; i < n; i++ {
			b.WriteRune(alphabet[rng.Intn(len(alphabet))])
		}
		text := b.String()
		a := Tokenize(text)
		c := Tokenize(text)
		if !reflect.DeepEqual(a, c) {
			t.Fatalf("tokenizer not deterministic for %q: %v vs %v", text, a, c)
		}
		for _, tok := range a {
			if tok == "" {
				t.Fatalf("empty token for %q", text)
			}
			for _, r := range tok {
				if unicode.IsUpper(r) {
					t.Fatalf("non-lowercased token %q in %q", tok, text)
				}
			}
		}
		_ = analyzeTokens(text, "english")
		_ = analyzeTokens(text, "none")
	}
}

func FuzzTokenize(f *testing.F) {
	for _, seed := range []string{"", "Hello, World!", "The quick brown fox", "日本語テキスト", "café naïve", "a*b~c \"quote\" -neg"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		first := Tokenize(s)
		second := Tokenize(s)
		if !reflect.DeepEqual(first, second) {
			t.Fatalf("non-deterministic tokenization of %q", s)
		}
		for _, tok := range first {
			if tok == "" {
				t.Fatalf("empty token in %q", s)
			}
		}
		_ = analyzeTokens(s, "english")
		_ = analyzeTokens(s, "none")
	})
}

func TestInvertedBM25RankingFieldsAndQueries(t *testing.T) {
	idx := newTextIndex(t, []string{"title", "body"}, map[string]uint32{"title": 2})
	add := func(id uint64, version uint64, title, body string) {
		t.Helper()
		if err := idx.AddDocument(DocRef{DocID: id, Version: version}, docFields(map[string]string{"title": title, "body": body})); err != nil {
			t.Fatalf("add %d: %v", id, err)
		}
	}
	add(1, 1, "apple", "alpha")
	add(2, 1, "apple apple apple", "beta")
	add(3, 1, "banana", "apple")
	add(4, 1, "banana", "cherry")
	add(5, 1, "quick brown fox", "jumps")
	add(6, 1, "quick fox brown", "jumps")
	add(7, 1, "applepie", "dessert")
	add(10, 1, "running", "runner") // default english -> run
	add(12, 1, "quick red fox", "none")

	hits, err := idx.Search("apple", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 3 {
		t.Fatalf("apple hits = %d, want 3: %+v", len(hits), hits)
	}
	// Higher tf and title weight must rank first.
	if hits[0].Doc.DocID != 2 {
		t.Errorf("top apple hit = %d, want 2 (tf=3): %+v", hits[0].Doc.DocID, hits)
	}
	if hits[1].Doc.DocID != 1 {
		t.Errorf("second apple hit = %d, want 1 (title weight): %+v", hits[1].Doc.DocID, hits)
	}
	if hits[2].Doc.DocID != 3 {
		t.Errorf("last apple hit = %d, want 3: %+v", hits[2].Doc.DocID, hits)
	}
	for i := 1; i < len(hits); i++ {
		if hits[i-1].Score < hits[i].Score {
			t.Fatalf("hits not sorted by score desc: %+v", hits)
		}
	}
	if hits[0].Score <= 0 {
		t.Fatalf("scores must be positive: %+v", hits)
	}
	if got, _ := idx.Search("apple", 2); len(got) != 2 {
		t.Fatalf("limit 2 returned %d", len(got))
	}

	// Phrase on positions.
	hits, err = idx.Search(`"quick brown"`, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 5 {
		t.Fatalf("phrase hits = %+v, want doc 5", hits)
	}
	// Negation excludes documents containing the term.
	hits, err = idx.Search("quick -brown", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].Doc.DocID != 12 {
		t.Fatalf("negation hits = %+v, want doc 12", hits)
	}
	// Prefix expansion.
	hits, err = idx.Search("appl*", 10)
	if err != nil {
		t.Fatal(err)
	}
	gotIDs := hitIDs(hits)
	wantIDs := []uint64{2, 1, 3, 7}
	sort.Slice(wantIDs, func(i, j int) bool { return wantIDs[i] < wantIDs[j] })
	sort.Slice(gotIDs, func(i, j int) bool { return gotIDs[i] < gotIDs[j] })
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Fatalf("prefix hit ids = %v, want %v", gotIDs, wantIDs)
	}
	// Fuzzy expansion (distance 1).
	hits, err = idx.Search("aple~1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if ids := hitIDs(hits); len(ids) != 3 {
		t.Fatalf("fuzzy apple hits = %v", ids)
	}
	if _, err := idx.Search("aple~5", 10); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("fuzzy distance > 2 err = %v", err)
	}
	if _, err := idx.Search(`"unterminated`, 10); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unterminated phrase err = %v", err)
	}

	// Language override: doc 10 is stemmed to "run" under english.
	hits, err = idx.Search("running", 10)
	if err != nil {
		t.Fatal(err)
	}
	if !containsID(hitIDs(hits), 10) {
		t.Fatalf("stemmed doc 10 not matched by 'running': %+v", hits)
	}
	// Per-document language: "none" disables stemming/stopwords.
	if err := idx.AddFieldsWithLanguage(DocRef{DocID: 11, Version: 1}, map[string]string{"title": "running the race", "body": ""}, "none"); err != nil {
		t.Fatal(err)
	}
	hits, err = idx.Search("running", 10)
	if err != nil {
		t.Fatal(err)
	}
	if containsID(hitIDs(hits), 11) {
		t.Fatalf("language:none doc matched stemmed query 'running' (english run): %+v", hits)
	}
	hits, err = idx.SearchOptions("running", TextSearchOptions{Limit: 10, Language: "none"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(hitIDs(hits), []uint64{11}) {
		t.Fatalf("language:none query hits = %v, want [11]", hitIDs(hits))
	}

	// Highlighting and field restriction.
	hl, err := idx.SearchOptions("apple", TextSearchOptions{Limit: 1, Highlight: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(hl) != 1 || hl[0].Doc.DocID != 2 {
		t.Fatalf("highlight hits = %+v", hl)
	}
	if got := hl[0].Highlights["title"]; !strings.Contains(got, "<em>apple</em>") {
		t.Fatalf("highlight title = %q", got)
	}
	bodyOnly, err := idx.SearchOptions("apple", TextSearchOptions{Limit: 10, Fields: []string{"body"}})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(hitIDs(bodyOnly), []uint64{3}) {
		t.Fatalf("body-only hits = %v, want [3]", hitIDs(bodyOnly))
	}
	if _, err := idx.SearchOptions("apple", TextSearchOptions{Fields: []string{"nope"}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unknown field err = %v", err)
	}
	stage, err := idx.SearchStage(SearchStageRequest{Query: "apple", Limit: 1, Highlight: true})
	if err != nil || len(stage) != 1 || stage[0].Doc.DocID != 2 {
		t.Fatalf("SearchStage = %+v err=%v", stage, err)
	}

	// LookupEq + unsupported range + stats.
	refs, err := idx.LookupEq(IndexKey{Bytes: []byte("apple")})
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 3 {
		t.Fatalf("LookupEq refs = %d want 3", len(refs))
	}
	if _, err := idx.LookupRange(nil, nil); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("LookupRange err = %v", err)
	}
	if st := idx.Stats(); st.Entries != 10 || st.Lookups == 0 {
		t.Fatalf("stats = %+v", st)
	}
	if _, err := NewInvertedIndex(IndexSpec{Kind: KindBTree}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("non-text kind err = %v", err)
	}
}

func hitIDs(hits []TextHit) []uint64 {
	out := make([]uint64, len(hits))
	for i, h := range hits {
		out[i] = h.Doc.DocID
	}
	return out
}

func containsID(ids []uint64, id uint64) bool {
	for _, v := range ids {
		if v == id {
			return true
		}
	}
	return false
}

func TestInvertedInsertKeyDecodeDeleteAndStats(t *testing.T) {
	idx := newTextIndex(t, []string{"title", "body"}, nil)
	doc := docFields(map[string]string{"title": "Alpha beta", "body": "gamma delta"})
	bsonBytes, err := codec.EncodeBSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Insert(IndexKey{Bytes: bsonBytes}, DocRef{DocID: 1, Version: 1}); err != nil {
		t.Fatal(err)
	}
	jsonText, err := codec.ToExtendedJSON(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Insert(IndexKey{Bytes: []byte(jsonText)}, DocRef{DocID: 2, Version: 1}); err != nil {
		t.Fatal(err)
	}
	// Non-document bytes are indexed as raw text in the first field.
	if err := idx.Insert(IndexKey{Bytes: []byte("gamma epsilon")}, DocRef{DocID: 3, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if h, _ := idx.Search("gamma", 10); len(h) != 3 {
		t.Fatalf("gamma hits = %+v", h)
	}
	if err := idx.Delete(DocRef{DocID: 2, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if h, _ := idx.Search("alpha", 10); len(h) != 1 || h[0].Doc.DocID != 1 {
		t.Fatalf("alpha after delete = %+v", h)
	}
	if err := idx.Remove(IndexKey{}, DocRef{DocID: 1, Version: 1}); err != nil {
		t.Fatal(err)
	}
	if h, _ := idx.Search("gamma", 10); len(h) != 1 || h[0].Doc.DocID != 3 {
		t.Fatalf("gamma after remove = %+v", h)
	}
	if err := idx.Insert(IndexKey{}, DocRef{DocID: 4, Version: 1}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty insert key err = %v", err)
	}
	if _, err := json.Marshal(idx); err != nil {
		t.Fatal(err)
	}
}

func TestPostingBlockEncodingSkipSeek(t *testing.T) {
	const n = 100
	posts := make([]textPosting, n)
	for i := 0; i < n; i++ {
		id := uint64(i*3 + 1)
		posts[i] = textPosting{
			DocID:     id,
			Version:   uint64(10 + i),
			Gen:       uint64(1 + i%7),
			Positions: []uint32{uint32(i), uint32(i + 3), uint32(i + 10)},
		}
	}
	blk := encodePostingBlock(posts)
	raw := append([]byte(nil), blk.raw...)
	dec, err := decodePostingBlock(raw)
	if err != nil {
		t.Fatal(err)
	}
	if dec.count != n {
		t.Fatalf("decoded count = %d", dec.count)
	}
	if len(dec.skips) != (n+postingSkipInterval-1)/postingSkipInterval {
		t.Fatalf("skip count = %d", len(dec.skips))
	}
	var got []textPosting
	if err := dec.forEach(func(p textPosting) error { got = append(got, p); return nil }); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, posts) {
		t.Fatalf("decoded postings differ")
	}
	// Skip-list seek returns the suffix starting at the target.
	for _, targetIdx := range []int{0, 1, 15, 16, 17, 63, 99} {
		target := posts[targetIdx].DocID
		var seeked []uint64
		if err := dec.forEachFromDocID(target, func(p textPosting) bool {
			seeked = append(seeked, p.DocID)
			return true
		}); err != nil {
			t.Fatal(err)
		}
		if len(seeked) != n-targetIdx || seeked[0] != target {
			t.Fatalf("seek target idx=%d got %v (len %d want %d)", targetIdx, seeked, len(seeked), n-targetIdx)
		}
	}
	// Target between postings.
	var between []uint64
	if err := dec.forEachFromDocID(posts[20].DocID+1, func(p textPosting) bool { between = append(between, p.DocID); return true }); err != nil {
		t.Fatal(err)
	}
	if len(between) != n-21 || between[0] != posts[21].DocID {
		t.Fatalf("between seek = %v", between[:min(3, len(between))])
	}
	// Early stop.
	count := 0
	if err := dec.forEachFromDocID(1, func(textPosting) bool { count++; return count < 3 }); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("early stop count = %d", count)
	}
	// Malformed blocks return KindCorrupt without panicking.
	malformed := [][]byte{nil, {0x01}, raw[:len(raw)-1], append(append([]byte(nil), raw...), 0xff)}
	for _, m := range malformed {
		if _, err := decodePostingBlock(m); !core.IsKind(err, core.KindCorrupt) {
			t.Errorf("malformed block err = %v, want corrupt", err)
		}
	}
	// Corrupt a varint inside the body.
	corrupt := append([]byte(nil), raw...)
	corrupt[2] = 0xff
	if _, err := decodePostingBlock(corrupt); err == nil {
		t.Errorf("corrupt body decoded without error")
	}
}

func TestInvertedIncrementalMergeEqualsRebuild(t *testing.T) {
	fields := []string{"title", "body"}
	idx := newTextIndex(t, fields, nil)
	idx.flushThreshold = 4
	live := make(map[uint64]map[string]string)
	versions := make(map[uint64]uint64)
	appendDoc := func(id, version uint64, title, body string) {
		f := map[string]string{"title": title, "body": body}
		if err := idx.AddFields(DocRef{DocID: id, Version: version}, f); err != nil {
			t.Fatalf("add %d: %v", id, err)
		}
		live[id] = f
		versions[id] = version
	}
	words := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
	rng := rand.New(rand.NewSource(7))
	randText := func(n int) string {
		out := make([]string, n)
		for i := range out {
			out[i] = words[rng.Intn(len(words))]
		}
		return strings.Join(out, " ")
	}
	for id := uint64(1); id <= 40; id++ {
		appendDoc(id, 1, randText(3), randText(6))
	}
	if idx.Segments() == 0 {
		t.Fatal("expected automatic segment flush")
	}
	// Update some docs with higher versions, delete others, add new docs.
	for id := uint64(1); id <= 5; id++ {
		appendDoc(id, 2, "updated "+words[int(id)%len(words)], "fresh content "+words[int(id+1)%len(words)])
	}
	for id := uint64(6); id <= 10; id++ {
		if err := idx.Delete(DocRef{DocID: id, Version: 1}); err != nil {
			t.Fatal(err)
		}
		delete(live, id)
		delete(versions, id)
	}
	for id := uint64(41); id <= 50; id++ {
		appendDoc(id, 1, "new "+randText(2), randText(4))
	}
	appendDoc(999, 1, "zombie unique", "zombie")
	if err := idx.Delete(DocRef{DocID: 999, Version: 1}); err != nil {
		t.Fatal(err)
	}
	delete(live, 999)
	delete(versions, 999)
	// Update doc 1 again (version 3), and flush so postings are split across segments + mem.
	appendDoc(1, 3, "third version alpha", "final body")
	if err := idx.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := idx.Merge(); err != nil {
		t.Fatal(err)
	}
	if idx.Segments() != 1 {
		t.Fatalf("segments after merge = %d, want 1", idx.Segments())
	}
	if idx.Tombstones() != 0 {
		t.Fatalf("tombstones after merge = %d, want 0", idx.Tombstones())
	}
	if idx.LiveDocuments() != len(live) {
		t.Fatalf("live docs = %d, want %d", idx.LiveDocuments(), len(live))
	}

	// Fresh rebuild from the final live state.
	rebuilt := newTextIndex(t, fields, nil)
	ids := make([]uint64, 0, len(live))
	for id := range live {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if err := rebuilt.AddFields(DocRef{DocID: id, Version: versions[id]}, live[id]); err != nil {
			t.Fatal(err)
		}
	}
	queries := []string{
		"alpha", "beta gamma", "fresh content", `"fresh content"`, "update*", "gamma~1",
		"new zeta", "-zombie", "theta delta epsilon", "final body",
	}
	for _, q := range queries {
		a, err := idx.Search(q, 0)
		if err != nil {
			t.Fatalf("search %q: %v", q, err)
		}
		b, err := rebuilt.Search(q, 0)
		if err != nil {
			t.Fatalf("rebuild search %q: %v", q, err)
		}
		if len(a) != len(b) {
			t.Fatalf("query %q: merged hits %d != rebuild hits %d", q, len(a), len(b))
		}
		for k := range a {
			if a[k].Doc.DocID != b[k].Doc.DocID {
				t.Fatalf("query %q hit %d: doc %d != %d", q, k, a[k].Doc.DocID, b[k].Doc.DocID)
			}
			if math.Abs(float64(a[k].Score-b[k].Score)) > 1e-4 {
				t.Fatalf("query %q hit %d: score %v != %v", q, k, a[k].Score, b[k].Score)
			}
		}
	}
	if h, _ := idx.Search("zombie", 10); len(h) != 0 {
		t.Fatalf("deleted doc still matched: %+v", h)
	}
	if idx.TermCount() != rebuilt.TermCount() {
		t.Fatalf("term count merged=%d rebuild=%d", idx.TermCount(), rebuilt.TermCount())
	}
	if idx.Merges() == 0 {
		t.Fatal("merge count was not recorded")
	}
}

func TestInvertedConcurrentSearchUpdate(t *testing.T) {
	idx := newTextIndex(t, []string{"title", "body"}, nil)
	idx.flushThreshold = 8
	for id := uint64(1); id <= 30; id++ {
		if err := idx.AddFields(DocRef{DocID: id, Version: 1}, map[string]string{
			"title": "alpha beta gamma", "body": "delta epsilon zeta"}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if _, err := idx.Search("alpha", 5); err != nil {
					errs <- err
					return
				}
				if _, err := idx.Search(`"alpha beta" -delta`, 5); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				id := uint64(w*10 + i%10 + 1)
				version := uint64(2 + i)
				if err := idx.AddFields(DocRef{DocID: id, Version: version}, map[string]string{
					"title": "alpha omega", "body": "different text"}); err != nil {
					errs <- err
					return
				}
				if i%5 == 0 {
					_ = idx.Delete(DocRef{DocID: id, Version: version})
				}
				if i%7 == 0 {
					_ = idx.Merge()
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
