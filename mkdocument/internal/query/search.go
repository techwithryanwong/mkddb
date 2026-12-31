package query

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync"
	"unicode"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"golang.org/x/text/unicode/norm"
)

// FilterMode controls whether a metadata filter is applied before or after an
// ANN search. The planner picks pre-filtering for selective filters and
// post-filtering for filters that match most of the collection.
type FilterMode string

const (
	FilterModeNone FilterMode = "none"
	FilterModePre  FilterMode = "pre"
	FilterModePost FilterMode = "post"
)

// SearchPlannerConfig tunes filter strategy selection.
type SearchPlannerConfig struct {
	PreFilterThreshold float64
}

func (c SearchPlannerConfig) threshold() float64 {
	if c.PreFilterThreshold <= 0 {
		return 0.2
	}
	return c.PreFilterThreshold
}

// SearchStage is the typed execution form of a $search stage.
type SearchStage struct {
	Index        string
	Kind         string
	Query        string
	Paths        []string
	Value        core.Value
	HasValue     bool
	MaxEdits     int
	PrefixLen    int
	MaxExp       int
	Must         []*SearchStage
	Should       []*SearchStage
	MustNot      []*SearchStage
	Filter       []*SearchStage
	Bounds       map[string]core.Value
	Path         string
	Limit        int
	ScoreDetails bool
	Weights      map[string]float64
	Raw          core.Document
}

// SearchHit is one scored text/vector/hybrid result.
type SearchHit struct {
	Doc     index.DocRef
	Score   float64
	Source  string
	Details map[string]float64
}

// ParseSearchStage parses a decoded $search stage document into a SearchStage.
func ParseSearchStage(stage core.Document) (*SearchStage, error) {
	if len(stage) == 0 {
		return nil, core.Newf(core.KindValidation, "$search requires a search operator")
	}
	out := &SearchStage{Limit: 0, Raw: stage.Clone()}
	seenOp := false
	for _, f := range stage {
		switch f.Key {
		case "index":
			if f.Value.Kind != core.KindString || strings.TrimSpace(f.Value.Str) == "" {
				return nil, core.Newf(core.KindValidation, "$search index must be a non-empty string")
			}
			out.Index = f.Value.Str
		case "scoreDetails":
			if f.Value.Kind != core.KindBool {
				return nil, core.Newf(core.KindValidation, "$search scoreDetails must be a boolean")
			}
			out.ScoreDetails = f.Value.Bool
		case "returnStoredSource", "highlight", "count":
			// Accepted execution hints; scoring/projection is handled by the pipeline.
		case "sort", "searchAfter", "searchBefore", "score":
			// Accepted for wire compatibility; ordering/score options are applied
			// by the surrounding pipeline in this subset.
		case "text", "phrase", "prefix", "fuzzy", "wildcard", "regex", "equals", "range", "exists", "compound", "queryString":
			if seenOp {
				return nil, core.Newf(core.KindValidation, "$search requires exactly one top-level query operator")
			}
			seenOp = true
			clause, err := parseSearchClause(f.Key, f.Value)
			if err != nil {
				return nil, err
			}
			out.Kind = clause.Kind
			out.Query = clause.Query
			out.Paths = clause.Paths
			out.Value = clause.Value
			out.HasValue = clause.HasValue
			out.MaxEdits = clause.MaxEdits
			out.PrefixLen = clause.PrefixLen
			out.MaxExp = clause.MaxExp
			out.Must = clause.Must
			out.Should = clause.Should
			out.MustNot = clause.MustNot
			out.Filter = clause.Filter
			out.Bounds = clause.Bounds
			out.Path = clause.Path
		case "near", "geoWithin", "geoShape", "span", "in", "autocomplete", "moreLikeThis":
			return nil, core.Newf(core.KindUnsupported, "$search operator %q is not implemented in the query engine yet", f.Key)
		default:
			return nil, core.Newf(core.KindValidation, "unsupported $search operator %q", f.Key)
		}
	}
	if !seenOp {
		return nil, core.Newf(core.KindValidation, "$search requires at least one search query operator")
	}
	return out, nil
}

// SearchStageFromPlan extracts a $search stage from a LogicalPlan.
func SearchStageFromPlan(plan *LogicalPlan) (*SearchStage, error) {
	if plan == nil {
		return nil, core.Newf(core.KindValidation, "nil plan")
	}
	if plan.Kind != PlanTextSearch {
		return nil, core.Newf(core.KindValidation, "plan kind %s is not text search", plan.Kind)
	}
	if strings.TrimSpace(plan.Spec) == "" {
		return nil, core.Newf(core.KindValidation, "$search plan has no stage specification")
	}
	doc, err := codec.FromJSON(plan.Spec)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "decode $search stage")
	}
	return ParseSearchStage(doc)
}

func parseSearchPaths(v core.Value, field string) ([]string, error) {
	switch v.Kind {
	case core.KindString:
		if strings.TrimSpace(v.Str) == "" {
			return nil, core.Newf(core.KindValidation, "$search %s path must not be empty", field)
		}
		if _, err := codec.ParsePath(v.Str); err != nil {
			return nil, core.Wrap(core.KindValidation, err, "invalid $search path %q", v.Str)
		}
		return []string{v.Str}, nil
	case core.KindArray:
		if len(v.Array) == 0 {
			return nil, core.Newf(core.KindValidation, "$search %s path array must not be empty", field)
		}
		out := make([]string, 0, len(v.Array))
		for _, e := range v.Array {
			if e.Kind != core.KindString || strings.TrimSpace(e.Str) == "" {
				return nil, core.Newf(core.KindValidation, "$search %s path elements must be non-empty strings", field)
			}
			if _, err := codec.ParsePath(e.Str); err != nil {
				return nil, core.Wrap(core.KindValidation, err, "invalid $search path %q", e.Str)
			}
			out = append(out, e.Str)
		}
		return out, nil
	default:
		return nil, core.Newf(core.KindValidation, "$search %s path must be a string or array of strings", field)
	}
}

func parseSearchClause(op string, v core.Value) (*SearchStage, error) {
	if v.Kind != core.KindDocument {
		return nil, core.Newf(core.KindValidation, "$search %s must be an object", op)
	}
	stage := &SearchStage{Kind: op}
	d := v.Doc
	switch op {
	case "text", "phrase", "prefix":
		allowed := map[string]bool{"query": true, "path": true, "synonyms": true}
		seen := map[string]bool{}
		haveQuery := false
		for _, f := range d {
			if !allowed[f.Key] {
				return nil, core.Newf(core.KindValidation, "unsupported $search %s option %q", op, f.Key)
			}
			if seen[f.Key] {
				return nil, core.Newf(core.KindValidation, "duplicate $search %s option %q", op, f.Key)
			}
			seen[f.Key] = true
			switch f.Key {
			case "query":
				if f.Value.Kind != core.KindString {
					return nil, core.Newf(core.KindValidation, "$search %s query must be a string", op)
				}
				stage.Query, haveQuery = f.Value.Str, true
			case "path":
				paths, err := parseSearchPaths(f.Value, op)
				if err != nil {
					return nil, err
				}
				stage.Paths = paths
			case "synonyms":
				if f.Value.Kind != core.KindString || f.Value.Str == "" {
					return nil, core.Newf(core.KindValidation, "$search synonyms must be a non-empty string")
				}
			}
		}
		if !haveQuery || strings.TrimSpace(stage.Query) == "" {
			return nil, core.Newf(core.KindValidation, "$search %s requires a non-empty string query", op)
		}
	case "fuzzy":
		allowed := map[string]bool{"query": true, "value": true, "path": true, "maxEdits": true, "prefixLength": true, "maxExpansions": true}
		seen := map[string]bool{}
		haveQuery := false
		stage.MaxEdits = 2
		stage.MaxExp = 50
		for _, f := range d {
			if !allowed[f.Key] {
				return nil, core.Newf(core.KindValidation, "unsupported $search fuzzy option %q", f.Key)
			}
			if seen[f.Key] {
				return nil, core.Newf(core.KindValidation, "duplicate $search fuzzy option %q", f.Key)
			}
			seen[f.Key] = true
			switch f.Key {
			case "query", "value":
				if f.Value.Kind != core.KindString {
					return nil, core.Newf(core.KindValidation, "$search fuzzy query must be a string")
				}
				if f.Key == "value" && haveQuery {
					return nil, core.Newf(core.KindValidation, "$search fuzzy cannot specify both query and value")
				}
				stage.Query, haveQuery = f.Value.Str, true
			case "path":
				paths, err := parseSearchPaths(f.Value, op)
				if err != nil {
					return nil, err
				}
				stage.Paths = paths
			case "maxEdits":
				n, ok := vectorInt(f.Value)
				if !ok || n < 1 || n > 2 {
					return nil, core.Newf(core.KindValidation, "$search fuzzy maxEdits must be 1 or 2")
				}
				stage.MaxEdits = int(n)
			case "prefixLength":
				n, ok := vectorInt(f.Value)
				if !ok || n < 0 {
					return nil, core.Newf(core.KindValidation, "$search fuzzy prefixLength must be a non-negative integer")
				}
				stage.PrefixLen = int(n)
			case "maxExpansions":
				n, ok := vectorInt(f.Value)
				if !ok || n < 1 {
					return nil, core.Newf(core.KindValidation, "$search fuzzy maxExpansions must be a positive integer")
				}
				stage.MaxExp = int(n)
			}
		}
		if !haveQuery || strings.TrimSpace(stage.Query) == "" {
			return nil, core.Newf(core.KindValidation, "$search fuzzy requires a non-empty string query")
		}
	case "wildcard", "regex":
		allowed := map[string]bool{"query": true, "regex": true, "path": true, "allowAnalyzedField": true}
		seen := map[string]bool{}
		haveQuery := false
		for _, f := range d {
			if !allowed[f.Key] {
				return nil, core.Newf(core.KindValidation, "unsupported $search %s option %q", op, f.Key)
			}
			if seen[f.Key] {
				return nil, core.Newf(core.KindValidation, "duplicate $search %s option %q", op, f.Key)
			}
			seen[f.Key] = true
			switch f.Key {
			case "query", "regex":
				if f.Value.Kind != core.KindString {
					return nil, core.Newf(core.KindValidation, "$search %s query must be a string", op)
				}
				stage.Query, haveQuery = f.Value.Str, true
			case "path":
				paths, err := parseSearchPaths(f.Value, op)
				if err != nil {
					return nil, err
				}
				stage.Paths = paths
			case "allowAnalyzedField":
				if f.Value.Kind != core.KindBool {
					return nil, core.Newf(core.KindValidation, "$search %s allowAnalyzedField must be bool", op)
				}
			}
		}
		if !haveQuery || stage.Query == "" {
			return nil, core.Newf(core.KindValidation, "$search %s requires a query", op)
		}
		if op == "regex" {
			if _, err := regexp.Compile("(?i)" + stage.Query); err != nil {
				return nil, core.Wrap(core.KindValidation, err, "invalid $search regex")
			}
		}
	case "equals":
		allowed := map[string]bool{"value": true, "path": true}
		haveVal, havePath := false, false
		for _, f := range d {
			if !allowed[f.Key] {
				return nil, core.Newf(core.KindValidation, "unsupported $search equals option %q", f.Key)
			}
			switch f.Key {
			case "value":
				stage.Value, stage.HasValue, haveVal = f.Value, true, true
			case "path":
				paths, err := parseSearchPaths(f.Value, "equals")
				if err != nil {
					return nil, err
				}
				if len(paths) != 1 {
					return nil, core.Newf(core.KindValidation, "$search equals path must be a single string")
				}
				stage.Paths, havePath = paths, true
			}
		}
		if !haveVal || !havePath {
			return nil, core.Newf(core.KindValidation, "$search equals requires value and path")
		}
	case "range":
		allowed := map[string]bool{"path": true, "gt": true, "gte": true, "lt": true, "lte": true}
		havePath := false
		stage.Bounds = map[string]core.Value{}
		for _, f := range d {
			if !allowed[f.Key] {
				return nil, core.Newf(core.KindValidation, "unsupported $search range option %q", f.Key)
			}
			if f.Key == "path" {
				paths, err := parseSearchPaths(f.Value, "range")
				if err != nil {
					return nil, err
				}
				if len(paths) != 1 {
					return nil, core.Newf(core.KindValidation, "$search range path must be a single string")
				}
				stage.Paths, havePath = paths, true
				continue
			}
			if _, dup := stage.Bounds[f.Key]; dup {
				return nil, core.Newf(core.KindValidation, "duplicate $search range bound %q", f.Key)
			}
			stage.Bounds[f.Key] = f.Value
		}
		if !havePath || len(stage.Bounds) == 0 {
			return nil, core.Newf(core.KindValidation, "$search range requires path and at least one bound")
		}
	case "exists":
		allowed := map[string]bool{"path": true}
		havePath := false
		for _, f := range d {
			if !allowed[f.Key] {
				return nil, core.Newf(core.KindValidation, "unsupported $search exists option %q", f.Key)
			}
			paths, err := parseSearchPaths(f.Value, "exists")
			if err != nil {
				return nil, err
			}
			if len(paths) != 1 {
				return nil, core.Newf(core.KindValidation, "$search exists path must be a single string")
			}
			stage.Paths, havePath = paths, true
		}
		if !havePath {
			return nil, core.Newf(core.KindValidation, "$search exists requires path")
		}
		stage.Path = stage.Paths[0]
	case "compound":
		allowed := map[string]bool{"must": true, "should": true, "mustNot": true, "filter": true, "minimumShouldMatch": true}
		for _, f := range d {
			if !allowed[f.Key] {
				return nil, core.Newf(core.KindValidation, "unsupported $search compound option %q", f.Key)
			}
			switch f.Key {
			case "must", "should", "mustNot", "filter":
				if f.Value.Kind != core.KindArray || len(f.Value.Array) == 0 {
					return nil, core.Newf(core.KindValidation, "$search compound %s must be a non-empty array", f.Key)
				}
				list := make([]*SearchStage, 0, len(f.Value.Array))
				for i, e := range f.Value.Array {
					if e.Kind != core.KindDocument || len(e.Doc) != 1 {
						return nil, core.Newf(core.KindValidation, "$search compound %s[%d] must be a single-operator clause", f.Key, i)
					}
					sub, err := parseSearchClause(e.Doc[0].Key, e.Doc[0].Value)
					if err != nil {
						return nil, err
					}
					list = append(list, sub)
				}
				switch f.Key {
				case "must":
					stage.Must = list
				case "should":
					stage.Should = list
				case "mustNot":
					stage.MustNot = list
				case "filter":
					stage.Filter = list
				}
			case "minimumShouldMatch":
				if _, ok := vectorInt(f.Value); !ok {
					return nil, core.Newf(core.KindValidation, "$search minimumShouldMatch must be an integer")
				}
			}
		}
		if len(stage.Must) == 0 && len(stage.Should) == 0 && len(stage.Filter) == 0 {
			return nil, core.Newf(core.KindValidation, "$search compound requires must, should or filter")
		}
	case "queryString":
		allowed := map[string]bool{"query": true, "defaultPath": true}
		haveQuery := false
		for _, f := range d {
			if !allowed[f.Key] {
				return nil, core.Newf(core.KindValidation, "unsupported $search queryString option %q", f.Key)
			}
			switch f.Key {
			case "query":
				if f.Value.Kind != core.KindString || strings.TrimSpace(f.Value.Str) == "" {
					return nil, core.Newf(core.KindValidation, "$search queryString requires a non-empty query")
				}
				stage.Query, haveQuery = f.Value.Str, true
			case "defaultPath":
				paths, err := parseSearchPaths(f.Value, "queryString")
				if err != nil {
					return nil, err
				}
				stage.Paths = paths
			}
		}
		if !haveQuery {
			return nil, core.Newf(core.KindValidation, "$search queryString requires query")
		}
	default:
		return nil, core.Newf(core.KindUnsupported, "unsupported $search operator %q", op)
	}
	return stage, nil
}

// SelectTextIndex selects the text index matching the $search stage.
func SelectTextIndex(stage *SearchStage, specs []index.IndexSpec) (*index.IndexSpec, error) {
	var found *index.IndexSpec
	for i := range specs {
		s := &specs[i]
		if s.Kind != index.KindText {
			continue
		}
		if stage.Index != "" && s.Name != stage.Index {
			continue
		}
		if found == nil {
			found = s
			if stage.Index == "" {
				break
			}
		}
	}
	if found == nil {
		name := stage.Index
		if name == "" {
			name = "default"
		}
		return nil, core.Newf(core.KindNotFound, "text index %q not found", name).WithDetail("resource", "index").WithDetail("index", name)
	}
	paths := stage.Paths
	if len(paths) == 0 && stage.Path != "" {
		paths = []string{stage.Path}
	}
	if len(paths) > 0 && len(found.Keys) > 0 {
		have := map[string]bool{}
		for _, k := range found.Keys {
			have[k.Path] = true
		}
		for _, p := range paths {
			if !have[p] {
				return nil, core.Newf(core.KindValidation, "$search path %q is not covered by text index %q", p, found.Name)
			}
		}
	}
	return found, nil
}

// SearchIndex is an in-memory BM25 text search index used by query execution
// and tests. Documents are keyed by DocID; Add replaces the same version/ID.
type SearchIndex struct {
	mu   sync.RWMutex
	docs map[uint64]searchIndexedDoc
}

type searchIndexedDoc struct {
	ref    index.DocRef
	doc    core.Document
	fields map[string][]string // field path -> token sequence
	all    []string            // all tokens across fields
	lens   map[string]int
}

// NewSearchIndex creates an empty SearchIndex.
func NewSearchIndex() *SearchIndex {
	return &SearchIndex{docs: make(map[uint64]searchIndexedDoc)}
}

// Add indexes a document.
func (s *SearchIndex) Add(ref index.DocRef, d core.Document) {
	fields := collectSearchFields(d, nil)
	all := make([]string, 0)
	lens := make(map[string]int, len(fields))
	for path, toks := range fields {
		all = append(all, toks...)
		lens[path] = len(toks)
	}
	s.mu.Lock()
	s.docs[ref.DocID] = searchIndexedDoc{ref: ref, doc: d.Clone(), fields: fields, all: all, lens: lens}
	s.mu.Unlock()
}

// Remove deletes a document from the index.
func (s *SearchIndex) Remove(docID uint64) {
	s.mu.Lock()
	delete(s.docs, docID)
	s.mu.Unlock()
}

// Len returns the number of indexed documents.
func (s *SearchIndex) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.docs)
}

func collectSearchFields(d core.Document, paths []string) map[string][]string {
	out := make(map[string][]string)
	if len(paths) > 0 {
		for _, pathStr := range paths {
			p, err := codec.ParsePath(pathStr)
			if err != nil {
				continue
			}
			vals := codec.GetPathAll(d, p)
			var toks []string
			for _, v := range vals {
				collectStringTokens(v, &toks)
			}
			if len(toks) > 0 {
				out[pathStr] = toks
			}
		}
		return out
	}
	var walk func(prefix string, v core.Value)
	walk = func(prefix string, v core.Value) {
		switch v.Kind {
		case core.KindDocument:
			for _, f := range v.Doc {
				path := f.Key
				if prefix != "" {
					path = prefix + "." + f.Key
				}
				walk(path, f.Value)
			}
		case core.KindArray:
			for _, e := range v.Array {
				walk(prefix, e)
			}
		case core.KindString:
			toks := searchTokenize(v.Str)
			if len(toks) > 0 {
				out[prefix] = append(out[prefix], toks...)
			}
		}
	}
	for _, f := range d {
		walk(f.Key, f.Value)
	}
	return out
}

func collectStringTokens(v core.Value, dst *[]string) {
	switch v.Kind {
	case core.KindString:
		*dst = append(*dst, searchTokenize(v.Str)...)
	case core.KindArray:
		for _, e := range v.Array {
			collectStringTokens(e, dst)
		}
	case core.KindDocument:
		for _, f := range v.Doc {
			collectStringTokens(f.Value, dst)
		}
	}
}

func searchTokenize(s string) []string {
	decomposed := norm.NFD.String(s)
	var tokens []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() == 0 {
			return
		}
		tokens = append(tokens, strings.ToLower(cur.String()))
		cur.Reset()
	}
	for _, r := range decomposed {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return tokens
}

// SearchText executes a text search stage over indexed documents.
func (s *SearchIndex) SearchText(stage *SearchStage, filter func(index.DocRef) bool) ([]SearchHit, error) {
	if stage == nil {
		return nil, core.Newf(core.KindValidation, "nil search stage")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := len(s.docs)
	if n == 0 {
		return nil, nil
	}
	// Only include documents that pass the callback for scoring stats too.
	candidates := make([]searchIndexedDoc, 0, n)
	totalLen := 0
	for _, d := range s.docs {
		if filter != nil && !filter(d.ref) {
			continue
		}
		candidates = append(candidates, d)
		totalLen += len(d.all)
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	avgdl := float64(totalLen) / float64(len(candidates))
	if avgdl == 0 {
		avgdl = 1
	}
	// Build document-frequency map for terms used by simple clauses.
	df := s.termDocFreq(candidates)
	ctx := &textEvalContext{n: len(candidates), avgdl: avgdl, df: df, weights: stage.Weights}
	var hits []SearchHit
	for _, d := range candidates {
		score, ok := evalSearchStage(stage, d, ctx)
		if !ok {
			continue
		}
		if score == 0 && stage.Kind != "equals" && stage.Kind != "range" && stage.Kind != "exists" {
			// A textual match always contributes a positive BM25 score; guard
			// against rounding to zero on tiny corpora.
			score = math.SmallestNonzeroFloat64
		}
		hit := SearchHit{Doc: d.ref, Score: score, Source: "text"}
		if stage.ScoreDetails {
			hit.Details = map[string]float64{"score": score}
		}
		hits = append(hits, hit)
	}
	sort.SliceStable(hits, func(i, j int) bool {
		if hits[i].Score != hits[j].Score {
			return hits[i].Score > hits[j].Score
		}
		if hits[i].Doc.DocID != hits[j].Doc.DocID {
			return hits[i].Doc.DocID < hits[j].Doc.DocID
		}
		return hits[i].Doc.Version < hits[j].Doc.Version
	})
	if stage.Limit > 0 && len(hits) > stage.Limit {
		hits = hits[:stage.Limit]
	}
	return hits, nil
}

type textEvalContext struct {
	n       int
	avgdl   float64
	df      map[string]int
	weights map[string]float64
}

func (s *SearchIndex) termDocFreq(docs []searchIndexedDoc) map[string]int {
	df := make(map[string]int)
	for _, d := range docs {
		seen := make(map[string]bool)
		for _, t := range d.all {
			if !seen[t] {
				seen[t] = true
				df[t]++
			}
		}
	}
	return df
}

func (c *textEvalContext) bm25(term string, tf int, dl int, weight float64) float64 {
	if tf <= 0 {
		return 0
	}
	if weight == 0 {
		weight = 1
	}
	df := c.df[term]
	idf := math.Log(1 + (float64(c.n)-float64(df)+0.5)/(float64(df)+0.5))
	const k1, b = 1.2, 0.75
	denom := float64(tf) + k1*(1-b+b*float64(dl)/c.avgdl)
	return weight * idf * (float64(tf) * (k1 + 1) / denom)
}

func fieldWeight(path string, weights map[string]float64) float64 {
	if len(weights) == 0 {
		return 1
	}
	if w, ok := weights[path]; ok && w > 0 {
		return w
	}
	// A weight for a parent path applies to descendant fields.
	best := 1.0
	for p, w := range weights {
		if w > 0 && (path == p || strings.HasPrefix(path, p+".")) {
			best = w
		}
	}
	return best
}

func evalSearchStage(stage *SearchStage, d searchIndexedDoc, ctx *textEvalContext) (float64, bool) {
	if stage == nil {
		return 0, true
	}
	switch stage.Kind {
	case "compound":
		total := 0.0
		for _, m := range stage.Must {
			sc, ok := evalSearchStage(m, d, ctx)
			if !ok {
				return 0, false
			}
			total += sc
		}
		for _, m := range stage.Filter {
			if _, ok := evalSearchStage(m, d, ctx); !ok {
				return 0, false
			}
		}
		for _, m := range stage.MustNot {
			if _, ok := evalSearchStage(m, d, ctx); ok {
				return 0, false
			}
		}
		shouldMatched := 0
		for _, m := range stage.Should {
			if sc, ok := evalSearchStage(m, d, ctx); ok {
				total += sc
				shouldMatched++
			}
		}
		if len(stage.Must) == 0 && len(stage.Filter) == 0 && len(stage.Should) > 0 && shouldMatched == 0 {
			return 0, false
		}
		return total, true
	case "text", "queryString":
		return evalSearchTextClauses(stage.Query, stage.Paths, d, ctx, false)
	case "phrase":
		return evalSearchTextClauses(stage.Query, stage.Paths, d, ctx, true)
	case "prefix":
		target := strings.ToLower(strings.TrimSpace(stage.Query))
		if target == "" {
			return 0, false
		}
		return evalSearchTokenPredicate(d, stage.Paths, ctx, func(tok string) bool {
			return strings.HasPrefix(tok, target)
		})
	case "wildcard":
		pat := regexp.QuoteMeta(strings.ToLower(stage.Query))
		pat = strings.ReplaceAll(pat, `\*`, `.*`)
		pat = strings.ReplaceAll(pat, `\?`, `.`)
		re, err := regexp.Compile("^" + pat + "$")
		if err != nil {
			return 0, false
		}
		return evalSearchTokenPredicate(d, stage.Paths, ctx, func(tok string) bool { return re.MatchString(tok) })
	case "regex":
		re, err := regexp.Compile("(?i)" + stage.Query)
		if err != nil {
			return 0, false
		}
		return evalSearchTokenPredicate(d, stage.Paths, ctx, func(tok string) bool { return re.MatchString(tok) })
	case "fuzzy":
		target := searchTokenize(stage.Query)
		if len(target) == 0 {
			return 0, false
		}
		q := target[0]
		maxEdits := stage.MaxEdits
		if maxEdits <= 0 {
			maxEdits = 2
		}
		prefix := stage.PrefixLen
		return evalSearchTokenPredicate(d, stage.Paths, ctx, func(tok string) bool {
			if prefix > 0 {
				if len(tok) < prefix || len(q) < prefix || tok[:prefix] != q[:prefix] {
					return false
				}
			}
			return levenshtein(q, tok) <= maxEdits
		})
	case "equals":
		if len(stage.Paths) == 0 {
			return 0, false
		}
		p, err := codec.ParsePath(stage.Paths[0])
		if err != nil {
			return 0, false
		}
		vals := codec.GetPathAll(d.doc, p)
		for _, v := range vals {
			if core.EqualBSON(v, stage.Value) || (v.Kind == core.KindArray && valueArrayContains(v, stage.Value)) {
				return 1, true
			}
		}
		return 0, false
	case "range":
		if len(stage.Paths) == 0 {
			return 0, false
		}
		p, err := codec.ParsePath(stage.Paths[0])
		if err != nil {
			return 0, false
		}
		vals := codec.GetPathAll(d.doc, p)
		for _, v := range vals {
			if rangeMatches(v, stage.Bounds) {
				return 1, true
			}
		}
		return 0, false
	case "exists":
		if len(stage.Paths) == 0 {
			return 0, false
		}
		p, err := codec.ParsePath(stage.Paths[0])
		if err != nil {
			return 0, false
		}
		vals := codec.GetPathAll(d.doc, p)
		if len(vals) > 0 {
			return 1, true
		}
		return 0, false
	default:
		return 0, false
	}
}

func valueArrayContains(arr core.Value, want core.Value) bool {
	for _, e := range arr.Array {
		if core.EqualBSON(e, want) || (e.Kind == core.KindArray && valueArrayContains(e, want)) {
			return true
		}
	}
	return false
}

func rangeMatches(v core.Value, bounds map[string]core.Value) bool {
	for key, b := range bounds {
		c := core.CompareBSON(v, b)
		switch key {
		case "gt":
			if !(c > 0) {
				return false
			}
		case "gte":
			if !(c >= 0) {
				return false
			}
		case "lt":
			if !(c < 0) {
				return false
			}
		case "lte":
			if !(c <= 0) {
				return false
			}
		}
	}
	return true
}

func fieldsMatchingPaths(d searchIndexedDoc, paths []string) map[string][]string {
	if len(paths) == 0 {
		return d.fields
	}
	out := make(map[string][]string)
	for _, p := range paths {
		for path, toks := range d.fields {
			if path == p || strings.HasPrefix(path, p+".") {
				out[path] = toks
			}
		}
	}
	return out
}

func evalSearchTextClauses(query string, paths []string, d searchIndexedDoc, ctx *textEvalContext, forcePhrase bool) (float64, bool) {
	clauses, err := parseSimpleSearchQuery(query)
	if err != nil {
		return 0, false
	}
	fields := fieldsMatchingPaths(d, paths)
	score := 0.0
	positiveMatched := false
	for _, cl := range clauses {
		matchedFields := make([]string, 0)
		for path, toks := range fields {
			if containsTokensSeq(toks, cl.tokens) {
				matchedFields = append(matchedFields, path)
			}
		}
		if cl.negate {
			if len(matchedFields) > 0 {
				return 0, false
			}
			continue
		}
		if len(matchedFields) == 0 {
			return 0, false
		}
		positiveMatched = true
		for _, path := range matchedFields {
			if forcePhrase {
				// Score each phrase term once for fields containing the phrase.
				for _, term := range cl.tokens {
					tf := 0
					for _, tok := range d.fields[path] {
						if tok == term {
							tf++
						}
					}
					score += ctx.bm25(term, tf, len(d.fields[path]), fieldWeight(path, ctx.weights))
				}
			} else {
				for _, term := range cl.tokens {
					tf := 0
					for _, tok := range d.fields[path] {
						if tok == term {
							tf++
						}
					}
					score += ctx.bm25(term, tf, len(d.fields[path]), fieldWeight(path, ctx.weights))
				}
			}
		}
	}
	if !positiveMatched && len(clauses) > 0 {
		// Query with only negations matches documents that do not contain them.
		return math.SmallestNonzeroFloat64, true
	}
	return score, true
}

type simpleSearchClause struct {
	negate bool
	tokens []string
}

func parseSimpleSearchQuery(q string) ([]simpleSearchClause, error) {
	r := []rune(q)
	var out []simpleSearchClause
	for i := 0; i < len(r); {
		for i < len(r) && unicode.IsSpace(r[i]) {
			i++
		}
		if i >= len(r) {
			break
		}
		neg := false
		if r[i] == '-' {
			neg = true
			i++
			if i >= len(r) || unicode.IsSpace(r[i]) {
				return nil, fmt.Errorf("dangling negation")
			}
		}
		var raw string
		if r[i] == '"' {
			i++
			var b strings.Builder
			closed := false
			for i < len(r) {
				if r[i] == '\\' && i+1 < len(r) {
					b.WriteRune(r[i+1])
					i += 2
					continue
				}
				if r[i] == '"' {
					i++
					closed = true
					break
				}
				b.WriteRune(r[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated quote")
			}
			raw = b.String()
		} else {
			var b strings.Builder
			for i < len(r) && !unicode.IsSpace(r[i]) {
				if r[i] == '"' {
					return nil, fmt.Errorf("unexpected quote")
				}
				b.WriteRune(r[i])
				i++
			}
			raw = b.String()
		}
		toks := searchTokenize(raw)
		if len(toks) == 0 {
			return nil, fmt.Errorf("empty search term")
		}
		out = append(out, simpleSearchClause{negate: neg, tokens: toks})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty query")
	}
	return out, nil
}

func containsTokensSeq(tokens, want []string) bool {
	if len(want) == 0 || len(want) > len(tokens) {
		return false
	}
	for i := 0; i+len(want) <= len(tokens); i++ {
		ok := true
		for j := range want {
			if tokens[i+j] != want[j] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func evalSearchTokenPredicate(d searchIndexedDoc, paths []string, ctx *textEvalContext, pred func(string) bool) (float64, bool) {
	fields := fieldsMatchingPaths(d, paths)
	score := 0.0
	matched := false
	for path, toks := range fields {
		tf := 0
		for _, tok := range toks {
			if pred(tok) {
				tf++
			}
		}
		if tf > 0 {
			matched = true
			score += ctx.bm25("__predicate__", tf, len(toks), fieldWeight(path, ctx.weights))
			if ctx.df["__predicate__"] == 0 {
				// BM25 lookup for synthetic term: use a neutral positive weight.
				score += float64(tf)
			}
		}
	}
	return score, matched
}

func levenshtein(a, b string) int {
	ar, br := []rune(a), []rune(b)
	if len(ar) == 0 {
		return len(br)
	}
	if len(br) == 0 {
		return len(ar)
	}
	prev := make([]int, len(br)+1)
	cur := make([]int, len(br)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ar); i++ {
		cur[0] = i
		for j := 1; j <= len(br); j++ {
			cost := 1
			if ar[i-1] == br[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, min(cur[j-1]+1, prev[j-1]+cost))
		}
		prev, cur = cur, prev
	}
	return prev[len(br)]
}

// RankedList is one input ranking for RRF fusion.
type RankedList struct {
	Source string
	Hits   []SearchHit
}

// FuseRRF fuses ranked result lists with reciprocal rank fusion
// sum(weight/(k+rank)), rank starting at 1, default k=60.
func FuseRRF(lists []RankedList, k int, weights map[string]float64) []SearchHit {
	if k <= 0 {
		k = 60
	}
	fused := make(map[uint64]SearchHit)
	order := make([]uint64, 0)
	for _, list := range lists {
		weight := 1.0
		if weights != nil {
			if w, ok := weights[list.Source]; ok {
				weight = w
			}
		}
		if weight == 0 {
			continue
		}
		for i, h := range list.Hits {
			key := h.Doc.DocID
			cur, ok := fused[key]
			if !ok {
				cur = SearchHit{Doc: h.Doc, Source: "hybrid", Details: make(map[string]float64)}
				order = append(order, key)
			}
			cur.Score += weight / float64(k+i+1)
			if cur.Details == nil {
				cur.Details = make(map[string]float64)
			}
			cur.Details[list.Source+"_rank"] = float64(i + 1)
			cur.Details[list.Source+"_score"] = h.Score
			fused[key] = cur
		}
	}
	out := make([]SearchHit, 0, len(order))
	for _, key := range order {
		out = append(out, fused[key])
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		if out[i].Doc.DocID != out[j].Doc.DocID {
			return out[i].Doc.DocID < out[j].Doc.DocID
		}
		return out[i].Doc.Version < out[j].Doc.Version
	})
	return out
}

// HybridOptions configures hybrid vector + text execution.
type HybridOptions struct {
	RRFK         int
	VectorWeight float64
	TextWeight   float64
	Limit        int
}

// DefaultHybridOptions returns RRF k=60, equal weights.
func DefaultHybridOptions() HybridOptions {
	return HybridOptions{RRFK: 60, VectorWeight: 1, TextWeight: 1}
}

// VectorHitsToSearchHits adapts VectorIndex hits into ranked SearchHits.
func VectorHitsToSearchHits(hits []index.VectorHit) []SearchHit {
	out := make([]SearchHit, len(hits))
	for i, h := range hits {
		out[i] = SearchHit{Doc: h.Doc, Score: VectorHitScore(h), Source: "vector",
			Details: map[string]float64{"distance": float64(h.Distance)}}
	}
	return out
}

// ExecuteHybridSearch runs vector search + BM25 text search and fuses them with
// weighted RRF (default k=60).
func ExecuteHybridSearch(vectorSpec VectorSearchSpec, vectorIdx *index.VectorIndex, vectorFilter func(index.DocRef) bool,
	textStage *SearchStage, textIdx *SearchIndex, textFilter func(index.DocRef) bool, opts HybridOptions) ([]SearchHit, error) {
	if opts.RRFK <= 0 {
		opts.RRFK = 60
	}
	if opts.VectorWeight == 0 && opts.TextWeight == 0 {
		opts.VectorWeight, opts.TextWeight = 1, 1
	}
	var lists []RankedList
	if vectorIdx != nil {
		vh, err := ExecuteVectorSearch(vectorSpec, vectorIdx, vectorFilter)
		if err != nil {
			return nil, err
		}
		lists = append(lists, RankedList{Source: "vector", Hits: VectorHitsToSearchHits(vh)})
	}
	if textIdx != nil && textStage != nil {
		th, err := textIdx.SearchText(textStage, textFilter)
		if err != nil {
			return nil, err
		}
		for i := range th {
			th[i].Source = "text"
		}
		lists = append(lists, RankedList{Source: "text", Hits: th})
	}
	weights := map[string]float64{"vector": opts.VectorWeight, "text": opts.TextWeight}
	out := FuseRRF(lists, opts.RRFK, weights)
	if opts.Limit > 0 && len(out) > opts.Limit {
		out = out[:opts.Limit]
	}
	if out == nil {
		out = []SearchHit{}
	}
	return out, nil
}

// EstimateFilterSelectivity estimates the fraction of documents satisfying a
// metadata filter from collection/field statistics. Filters without stats fall
// back to a conservative 0.5 estimate.
func EstimateFilterSelectivity(f *doc.Filter, stats CollectionStats) float64 {
	if f == nil || f.IsEmpty() {
		return 1.0
	}
	fields := f.Fields()
	if len(fields) == 0 {
		return 0.5
	}
	best := 1.0
	for _, field := range fields {
		fs, ok := stats.Fields[field]
		if !ok {
			continue
		}
		sel := 0.5
		if fs.NDV > 0 {
			sel = 1.0 / float64(fs.NDV)
		} else if len(fs.MCV) > 0 && fs.MCV[0].Freq > 0 {
			sel = fs.MCV[0].Freq
		}
		if sel < best {
			best = sel
		}
	}
	if best == 1.0 {
		return 0.5
	}
	if best < 1e-9 {
		best = 1e-9
	}
	if best > 1 {
		best = 1
	}
	return best
}

// ChooseFilterMode picks pre- vs post-filtering for a vector search based on
// estimated metadata filter selectivity.
func ChooseFilterMode(f *doc.Filter, stats CollectionStats, cfg ...SearchPlannerConfig) (FilterMode, float64) {
	if f == nil || f.IsEmpty() {
		return FilterModeNone, 1.0
	}
	var c SearchPlannerConfig
	if len(cfg) > 0 {
		c = cfg[0]
	}
	sel := EstimateFilterSelectivity(f, stats)
	if sel <= c.threshold() {
		return FilterModePre, sel
	}
	return FilterModePost, sel
}

// VectorSearchPlan is a validated $vectorSearch access plan with index choice
// and metadata filter strategy.
type VectorSearchPlan struct {
	Spec        VectorSearchSpec
	Index       *index.IndexSpec
	Filter      *doc.Filter
	FilterMode  FilterMode
	Selectivity float64
}

// PlanVectorSearch validates the stage, picks the vector index and chooses the
// metadata filter strategy from stats.
func NewVectorSearchPlan(spec VectorSearchSpec, specs []index.IndexSpec, stats CollectionStats, cfg ...SearchPlannerConfig) (*VectorSearchPlan, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	idxSpec, err := SelectVectorIndex(spec, specs)
	if err != nil {
		return nil, err
	}
	f, err := spec.CompileVectorFilter()
	if err != nil {
		return nil, err
	}
	mode, sel := ChooseFilterMode(f, stats, cfg...)
	return &VectorSearchPlan{Spec: spec, Index: idxSpec, Filter: f, FilterMode: mode, Selectivity: sel}, nil
}

// Execute runs the planned vector search, using pre-filtering for selective
// filters and post-filtering (with candidate expansion + exact fallback) when
// the filter matches most documents.
func (p *VectorSearchPlan) Execute(idx *index.VectorIndex, docs func(index.DocRef) (core.Document, bool, error), extraFilter func(index.DocRef, core.Document) bool) ([]index.VectorHit, error) {
	if p == nil {
		return nil, core.Newf(core.KindValidation, "nil vector search plan")
	}
	if idx == nil {
		return nil, core.Newf(core.KindValidation, "vector search requires a vector index")
	}
	needsFilter := p.Filter != nil || extraFilter != nil
	if !needsFilter {
		return ExecuteVectorSearch(p.Spec, idx, nil)
	}
	callback := func(ref index.DocRef) bool {
		if docs == nil {
			return false
		}
		d, ok, err := docs(ref)
		if err != nil || !ok {
			return false
		}
		if p.Filter != nil {
			ok, err := p.Filter.Match(d)
			if err != nil || !ok {
				return false
			}
		}
		if extraFilter != nil {
			return extraFilter(ref, d)
		}
		return true
	}
	if p.FilterMode == FilterModePost {
		postSpec := p.Spec
		expanded := p.Spec.NumCandidates
		if expanded <= 0 {
			expanded = p.Spec.K
		}
		if p.Selectivity > 0 && p.Selectivity < 1 {
			need := int(math.Ceil(float64(expanded) / p.Selectivity))
			if need > expanded {
				expanded = need
			}
		}
		if expanded > 1<<20 {
			expanded = 1 << 20
		}
		postSpec.NumCandidates = max(expanded, p.Spec.K)
		postSpec.Filter = ""
		postSpec.FilterDoc = nil
		hits, err := ExecuteVectorSearch(postSpec, idx, nil)
		if err != nil {
			return nil, err
		}
		filtered := hits[:0]
		for _, h := range hits {
			if callback(h.Doc) {
				filtered = append(filtered, h)
			}
		}
		if len(filtered) >= p.Spec.K {
			if len(filtered) > p.Spec.K {
				filtered = filtered[:p.Spec.K]
			}
			return filtered, nil
		}
		// Fall back to pre-filtering to preserve filtered-search exactness.
	}
	return ExecuteVectorSearch(p.Spec, idx, callback)
}

// ExplainSearchNode returns an ExplainNode for a search execution plan with the
// chosen index and filter strategy.
func ExplainSearchNode(p *VectorSearchPlan, idx *index.VectorIndex) *ExplainNode {
	if p == nil {
		return &ExplainNode{Operator: "VectorSearch", Details: map[string]string{"error": "nil plan"}}
	}
	name := p.Spec.Index
	kind := "vector"
	if p.Index != nil {
		if p.Index.Name != "" {
			name = p.Index.Name
		}
	}
	details := map[string]string{
		"index":         name,
		"indexKind":     kind,
		"path":          p.Spec.Path,
		"limit":         fmt.Sprintf("%d", p.Spec.K),
		"numCandidates": fmt.Sprintf("%d", p.Spec.NumCandidates),
		"filterMode":    string(p.FilterMode),
		"selectivity":   fmt.Sprintf("%.4f", p.Selectivity),
	}
	var entries uint64
	if idx != nil {
		entries = idx.Stats().Entries
		details["indexEntries"] = fmt.Sprintf("%d", entries)
	}
	return &ExplainNode{Operator: "VectorSearch", EstimatedRows: float64(p.Spec.K), Cost: float64(p.Spec.NumCandidates), Details: details}
}

// ExplainHybridNode returns an ExplainNode for a hybrid search plan.
func ExplainHybridNode(vp *VectorSearchPlan, ts *SearchStage, opts HybridOptions, idx *index.VectorIndex) *ExplainNode {
	child := ExplainSearchNode(vp, idx)
	details := map[string]string{"rrfK": fmt.Sprintf("%d", opts.RRFK)}
	if ts != nil {
		details["textIndex"] = ts.Index
		details["textQuery"] = ts.Query
	}
	return &ExplainNode{Operator: "HybridSearch", Details: details, Children: []ExplainNode{*child}}
}

// AttachSearchScore returns a copy of doc with scoreField set to score.
func AttachSearchScore(doc core.Document, scoreField string, score float64) core.Document {
	out := doc.Clone()
	if scoreField == "" {
		scoreField = "searchScore"
	}
	codec.Set(&out, scoreField, core.Value{Kind: core.KindDouble, Double: score})
	return out
}

// ProjectSearchMeta applies a $project stage that may include $meta score
// fields ({field: {$meta: "searchScore"}}) as well as normal inclusion/exclusion
// projections.
func ProjectSearchMeta(projection core.Document, doc core.Document, meta map[string]core.Value) (core.Document, error) {
	if len(projection) == 0 {
		return doc.Clone(), nil
	}
	inclusion := false
	for _, f := range projection {
		switch f.Value.Kind {
		case core.KindInt32:
			if f.Value.Int32 == 1 {
				inclusion = true
			} else if f.Value.Int32 != 0 {
				return nil, core.Newf(core.KindValidation, "$project %s must be 1 or 0", f.Key)
			}
		case core.KindInt64:
			if f.Value.Int64 == 1 {
				inclusion = true
			} else if f.Value.Int64 != 0 {
				return nil, core.Newf(core.KindValidation, "$project %s must be 1 or 0", f.Key)
			}
		case core.KindDouble:
			if f.Value.Double == 1 {
				inclusion = true
			} else if f.Value.Double != 0 {
				return nil, core.Newf(core.KindValidation, "$project %s must be 1 or 0", f.Key)
			}
		case core.KindBool:
			if f.Value.Bool {
				inclusion = true
			}
		case core.KindDocument:
			if len(f.Value.Doc) == 1 && f.Value.Doc[0].Key == "$meta" {
				if f.Value.Doc[0].Value.Kind != core.KindString {
					return nil, core.Newf(core.KindValidation, "$meta requires a string argument")
				}
				inclusion = true
			} else {
				return nil, core.Newf(core.KindUnsupported, "$project expression for %q is not supported here", f.Key)
			}
		default:
			return nil, core.Newf(core.KindValidation, "invalid $project value for %q", f.Key)
		}
	}
	if !inclusion {
		// Exclusion projection.
		out := doc.Clone()
		for _, f := range projection {
			exclude := (f.Value.Kind == core.KindInt32 && f.Value.Int32 == 0) ||
				(f.Value.Kind == core.KindInt64 && f.Value.Int64 == 0) ||
				(f.Value.Kind == core.KindDouble && f.Value.Double == 0) ||
				(f.Value.Kind == core.KindBool && !f.Value.Bool)
			if exclude {
				codec.Remove(&out, f.Key)
			}
		}
		return out, nil
	}
	out := core.Document{}
	handledID := false
	for _, f := range projection {
		if f.Key == "_id" {
			handledID = true
			include := true
			if f.Value.Kind == core.KindInt32 && f.Value.Int32 == 0 {
				include = false
			} else if f.Value.Kind == core.KindInt64 && f.Value.Int64 == 0 {
				include = false
			} else if f.Value.Kind == core.KindDouble && f.Value.Double == 0 {
				include = false
			} else if f.Value.Kind == core.KindBool && !f.Value.Bool {
				include = false
			}
			if include {
				if v, ok := codec.Get(doc, "_id"); ok {
					codec.Set(&out, "_id", v)
				}
			}
			continue
		}
		switch {
		case f.Value.Kind == core.KindDocument && len(f.Value.Doc) == 1 && f.Value.Doc[0].Key == "$meta":
			metaName := f.Value.Doc[0].Value.Str
			v, ok := meta[metaName]
			if !ok {
				return nil, core.Newf(core.KindValidation, "$meta %q is not available", metaName)
			}
			codec.Set(&out, f.Key, v)
		case isProjectIncludeValue(f.Value):
			if p, err := codec.ParsePath(f.Key); err == nil {
				if v, ok := codec.GetPath(doc, p); ok {
					codec.Set(&out, f.Key, v)
				}
			} else {
				if v, ok := codec.Get(doc, f.Key); ok {
					codec.Set(&out, f.Key, v)
				}
			}
		}
	}
	if !handledID {
		if v, ok := codec.Get(doc, "_id"); ok {
			withID := core.Document{{Key: "_id", Value: v}}
			withID = append(withID, out...)
			out = withID
		}
	}
	return out, nil
}

func isProjectIncludeValue(v core.Value) bool {
	switch v.Kind {
	case core.KindInt32:
		return v.Int32 == 1
	case core.KindInt64:
		return v.Int64 == 1
	case core.KindDouble:
		return v.Double == 1
	case core.KindBool:
		return v.Bool
	}
	return false
}
