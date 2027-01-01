package index

import (
	"encoding/binary"
	"encoding/json"
	"html"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
	"unicode/utf8"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// InvertedIndex is the full-text (BM25) index.
//
// Features:
//   - Unicode tokenizer/normalization (lowercase; CJK code points emitted as
//     single-character tokens), English stopwords, English Porter stemming,
//     per-document language override via the document's "language" field.
//   - Postings are delta-varint encoded blocks with skip lists and term
//     positions; per-field length norms and field weights.
//   - BM25 ranking, phrase/prefix/fuzzy/negation queries, highlighting.
//   - Incremental insert/update/delete with tombstone visibility by document
//     generation, immutable segments, automatic flushing and explicit Merge()
//     compaction whose results equal a fresh rebuild.
type InvertedIndex struct {
	spec IndexSpec

	mu              sync.RWMutex
	fields          []string
	paths           []codec.Path
	fieldIndex      map[string]int
	weights         []float32
	defaultLanguage string

	segments []*immutableSegment
	mem      *memSegment

	live           map[uint64]*liveTextDoc
	gens           map[uint64]uint64
	fieldTokenSum  []uint64
	tombstones     uint64
	merges         uint64
	flushThreshold int

	lookups    atomic.Uint64
	rangeScans atomic.Uint64
}

type liveTextDoc struct {
	ref  DocRef
	gen  uint64
	lang string
	lens []uint32
	text map[int]string
}

type postingKey struct {
	term  string
	field int
}

type textPosting struct {
	DocID     uint64
	Version   uint64
	Gen       uint64
	Positions []uint32
}

type immutableSegment struct {
	blocks   map[postingKey]*postingBlock
	terms    map[string]struct{}
	postings int
	bytes    int
}

type memSegment struct {
	postings map[postingKey]map[uint64]textPosting
	count    int
}

func newMemSegment() *memSegment {
	return &memSegment{postings: make(map[postingKey]map[uint64]textPosting)}
}

const (
	textDefaultFlushThreshold = 4096
	textMaxSegments           = 32
	postingSkipInterval       = 16
	bm25K1                    = 1.2
	bm25B                     = 0.75
	textMaxExpansions         = 64
	textMaxPositions          = 1 << 20
)

// NewInvertedIndex creates a text index for spec. Index keys are field paths
// (one token stream per path); Weights and DefaultLanguage configure BM25.
func NewInvertedIndex(spec IndexSpec) (*InvertedIndex, error) {
	if spec.Kind != KindText {
		return nil, core.Newf(core.KindValidation, "invalid text index kind %d", spec.Kind)
	}
	fields := make([]string, 0, len(spec.Keys))
	paths := make([]codec.Path, 0, len(spec.Keys))
	for _, k := range spec.Keys {
		if k.Dir > Desc {
			return nil, core.Newf(core.KindValidation, "invalid text index direction")
		}
		p, err := codec.ParsePath(k.Path)
		if err != nil {
			return nil, err
		}
		fields = append(fields, k.Path)
		paths = append(paths, p)
	}
	if len(fields) == 0 {
		fields = []string{"text"}
		p, _ := codec.ParsePath("text")
		paths = []codec.Path{p}
	}
	idx := &InvertedIndex{
		spec:            spec,
		fields:          fields,
		paths:           paths,
		fieldIndex:      make(map[string]int, len(fields)),
		weights:         make([]float32, len(fields)),
		defaultLanguage: strings.ToLower(spec.DefaultLanguage),
		mem:             newMemSegment(),
		live:            make(map[uint64]*liveTextDoc),
		gens:            make(map[uint64]uint64),
		fieldTokenSum:   make([]uint64, len(fields)),
		flushThreshold:  textDefaultFlushThreshold,
	}
	for i, f := range fields {
		if _, dup := idx.fieldIndex[f]; dup {
			return nil, core.Newf(core.KindValidation, "duplicate text index field %q", f)
		}
		idx.fieldIndex[f] = i
		idx.weights[i] = 1
	}
	for _, w := range spec.Weights {
		fi, ok := idx.fieldIndex[w.Path]
		if !ok || w.Weight == 0 {
			return nil, core.Newf(core.KindValidation, "invalid text field weight %q", w.Path)
		}
		idx.weights[fi] = float32(w.Weight)
	}
	return idx, nil
}

// TextHit is a scored text-search hit.
type TextHit struct {
	Doc          DocRef
	Score        float32
	MatchedTerms []string
	Highlights   map[string]string
}

// TextSearchOptions configures a text search.
type TextSearchOptions struct {
	// Limit caps the number of hits; <= 0 returns every matching document.
	Limit int
	// Language selects stemming/stopwords for the query; empty uses the index
	// default language.
	Language string
	// Highlight asks for <em>-wrapped matching tokens per field.
	Highlight bool
	// Fields restricts matching to the named index field paths (empty = all).
	Fields []string
}

// SearchStageRequest is the hook used by the query engine's $search stage.
type SearchStageRequest struct {
	Query     string
	Limit     int
	Language  string
	Highlight bool
	Fields    []string
}

// Search runs a BM25 query with limit results.
func (i *InvertedIndex) Search(query string, limit int) ([]TextHit, error) {
	return i.SearchOptions(query, TextSearchOptions{Limit: limit})
}

// SearchStage evaluates a $search-stage text request.
func (i *InvertedIndex) SearchStage(req SearchStageRequest) ([]TextHit, error) {
	return i.SearchOptions(req.Query, TextSearchOptions{
		Limit:     req.Limit,
		Language:  req.Language,
		Highlight: req.Highlight,
		Fields:    req.Fields,
	})
}

// SearchOptions runs a BM25 query with structured options.
func (i *InvertedIndex) SearchOptions(query string, opts TextSearchOptions) ([]TextHit, error) {
	i.lookups.Add(1)
	i.mu.RLock()
	defer i.mu.RUnlock()
	if len(i.live) == 0 {
		return nil, nil
	}
	lang := opts.Language
	if lang == "" {
		lang = i.defaultLanguage
	}
	lang = normalizeLanguage(lang)
	clauses, err := parseTextQuery(query, lang)
	if err != nil {
		return nil, err
	}
	if len(clauses) == 0 {
		return nil, nil
	}
	fieldFilter := make(map[int]bool)
	if len(opts.Fields) > 0 {
		for _, f := range opts.Fields {
			fi, ok := i.fieldIndex[f]
			if !ok {
				return nil, core.Newf(core.KindValidation, "unknown text index field %q", f)
			}
			fieldFilter[fi] = true
		}
	}
	allowed := func(field int) bool { return len(fieldFilter) == 0 || fieldFilter[field] }

	dfCache := make(map[string]int)
	df := func(term string) int {
		if v, ok := dfCache[term]; ok {
			return v
		}
		seen := make(map[uint64]struct{})
		i.forEachLivePosting(term, nil, func(_ int, p textPosting, _ *liveTextDoc) {
			seen[p.DocID] = struct{}{}
		})
		dfCache[term] = len(seen)
		return len(seen)
	}

	type accumulator struct {
		score float64
		terms map[string]struct{}
	}
	acc := make(map[uint64]*accumulator)
	excluded := make(map[uint64]struct{})
	addScore := func(docID uint64, score float64, term string) {
		a := acc[docID]
		if a == nil {
			a = &accumulator{terms: make(map[string]struct{})}
			acc[docID] = a
		}
		a.score += score
		if term != "" {
			a.terms[term] = struct{}{}
		}
	}
	scoreFieldPosting := func(term string, field int, p textPosting, live *liveTextDoc) float64 {
		n := len(i.live)
		d := df(term)
		if d == 0 {
			return 0
		}
		idf := math.Log(1 + (float64(n-d)+0.5)/(float64(d)+0.5))
		tf := float64(len(p.Positions))
		dl := float64(live.lens[field])
		avgdl := float64(i.fieldTokenSum[field]) / float64(n)
		if avgdl <= 0 {
			avgdl = 1
		}
		denom := tf + bm25K1*(1-bm25B+bm25B*dl/avgdl)
		if denom <= 0 {
			return 0
		}
		return float64(i.weights[field]) * idf * tf * (bm25K1 + 1) / denom
	}
	scoreTerm := func(term string, into map[uint64]struct{}) {
		if term == "" {
			return
		}
		if df(term) == 0 {
			return
		}
		i.forEachLivePosting(term, nil, func(field int, p textPosting, live *liveTextDoc) {
			if !allowed(field) {
				return
			}
			if into != nil {
				into[p.DocID] = struct{}{}
				return
			}
			addScore(p.DocID, scoreFieldPosting(term, field, p, live), term)
		})
	}
	scoreExpanded := func(expanded []string, into map[uint64]struct{}) {
		for _, t := range expanded {
			scoreTerm(t, into)
		}
	}
	phraseMatches := func(terms []string) map[uint64][]int {
		// docID -> per-field match flags encoded as field indices (which fields matched)
		matches := make(map[uint64][]int)
		for field := range i.fields {
			if !allowed(field) {
				continue
			}
			// docID -> term index -> positions
			byDoc := make(map[uint64][][]uint32)
			complete := true
			for ti, t := range terms {
				found := false
				i.forEachLivePostingField(t, field, func(p textPosting) {
					found = true
					perDoc := byDoc[p.DocID]
					if perDoc == nil {
						perDoc = make([][]uint32, len(terms))
						byDoc[p.DocID] = perDoc
					}
					perDoc[ti] = p.Positions
				})
				if !found {
					complete = false
					break
				}
			}
			if complete {
				for docID, perDoc := range byDoc {
					ok := true
					for _, pos := range perDoc[0] {
						valid := true
						for ti := 1; ti < len(terms); ti++ {
							if !containsPosition(perDoc[ti], pos+uint32(ti)) {
								valid = false
								break
							}
						}
						if valid {
							ok = true
							break
						}
						ok = false
					}
					if ok {
						matches[docID] = append(matches[docID], field)
					}
				}
			}
		}
		return matches
	}

	for _, cl := range clauses {
		switch cl.kind {
		case clauseTerm:
			if cl.negated {
				scoreTerm(cl.term, excluded)
			} else {
				scoreTerm(cl.term, nil)
			}
		case clausePrefix:
			expanded := i.expandPrefix(cl.term, textMaxExpansions)
			if cl.negated {
				scoreExpanded(expanded, excluded)
			} else {
				scoreExpanded(expanded, nil)
			}
		case clauseFuzzy:
			expanded := i.expandFuzzy(cl.term, cl.fuzziness, textMaxExpansions)
			if cl.negated {
				scoreExpanded(expanded, excluded)
			} else {
				scoreExpanded(expanded, nil)
			}
		case clausePhrase:
			matched := phraseMatches(cl.terms)
			if cl.negated {
				for docID := range matched {
					excluded[docID] = struct{}{}
				}
				continue
			}
			for docID, fieldIndexes := range matched {
				// Score the phrase by summing each phrase term's BM25 for matching fields.
				for _, field := range fieldIndexes {
					for _, term := range cl.terms {
						i.forEachLivePostingField(term, field, func(p textPosting) {
							if p.DocID != docID {
								return
							}
							live := i.live[p.DocID]
							if live == nil {
								return
							}
							addScore(docID, scoreFieldPosting(term, field, p, live), term)
						})
					}
				}
			}
		}
	}
	if len(acc) == 0 {
		return nil, nil
	}
	hits := make([]TextHit, 0, len(acc))
	for docID, a := range acc {
		if _, bad := excluded[docID]; bad {
			continue
		}
		live := i.live[docID]
		if live == nil {
			continue
		}
		hit := TextHit{Doc: live.ref, Score: float32(a.score)}
		if opts.Highlight {
			hit.MatchedTerms = sortedSetKeys(a.terms)
			hit.Highlights = i.highlightLocked(live, a.terms, lang)
		} else if len(a.terms) > 0 {
			hit.MatchedTerms = sortedSetKeys(a.terms)
		}
		hits = append(hits, hit)
	}
	sort.Slice(hits, func(a, b int) bool {
		if hits[a].Score != hits[b].Score {
			return hits[a].Score > hits[b].Score
		}
		return hits[a].Doc.DocID < hits[b].Doc.DocID
	})
	if opts.Limit > 0 && len(hits) > opts.Limit {
		hits = hits[:opts.Limit]
	}
	return hits, nil
}

func containsPosition(pos []uint32, target uint32) bool {
	idx := sort.Search(len(pos), func(i int) bool { return pos[i] >= target })
	return idx < len(pos) && pos[idx] == target
}

func sortedSetKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (i *InvertedIndex) highlightLocked(live *liveTextDoc, terms map[string]struct{}, lang string) map[string]string {
	out := make(map[string]string)
	for field, text := range live.text {
		if field < 0 || field >= len(i.fields) || strings.TrimSpace(text) == "" {
			continue
		}
		spans := rawTokenSpans(text)
		if len(spans) == 0 {
			continue
		}
		var b strings.Builder
		last := 0
		changed := false
		for _, sp := range spans {
			b.WriteString(html.EscapeString(text[last:sp.Start]))
			tok := analyzeSingleToken(sp.Token, lang)
			if tok != "" {
				if _, ok := terms[tok]; ok {
					b.WriteString("<em>")
					b.WriteString(html.EscapeString(text[sp.Start:sp.End]))
					b.WriteString("</em>")
					changed = true
					last = sp.End
					continue
				}
			}
			b.WriteString(html.EscapeString(text[sp.Start:sp.End]))
			last = sp.End
		}
		b.WriteString(html.EscapeString(text[last:]))
		if changed {
			out[i.fields[field]] = b.String()
		}
	}
	return out
}

// Spec returns the index spec.
func (i *InvertedIndex) Spec() *IndexSpec { return &i.spec }

// Insert indexes the document encoded in key (BSON or JSON; otherwise key bytes
// are treated as text for the first indexed field).
func (i *InvertedIndex) Insert(key IndexKey, doc DocRef) error {
	if len(key.Bytes) == 0 {
		return core.Newf(core.KindValidation, "text index insert requires document bytes")
	}
	if document, err := codec.DecodeBSON(key.Bytes); err == nil {
		return i.AddDocument(doc, document)
	}
	if document, err := codec.FromJSON(string(key.Bytes)); err == nil {
		return i.AddDocument(doc, document)
	}
	fields := map[string]string{i.fields[0]: string(key.Bytes)}
	return i.AddFields(doc, fields)
}

// Remove removes a document from the index.
func (i *InvertedIndex) Remove(_ IndexKey, doc DocRef) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.removeLocked(doc)
	return nil
}

// Delete removes a document's postings by DocRef.
func (i *InvertedIndex) Delete(doc DocRef) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.removeLocked(doc)
	return nil
}

func (i *InvertedIndex) removeLocked(doc DocRef) {
	live, ok := i.live[doc.DocID]
	if !ok {
		return
	}
	if doc.Version != 0 && live.ref.Version != 0 && doc.Version != live.ref.Version {
		return
	}
	for f, n := range live.lens {
		if uint64(n) <= i.fieldTokenSum[f] {
			i.fieldTokenSum[f] -= uint64(n)
		} else {
			i.fieldTokenSum[f] = 0
		}
	}
	delete(i.live, doc.DocID)
	i.tombstones++
}

// AddDocument extracts text values for the configured field paths and indexes
// them. A document "language" string field overrides the default language.
func (i *InvertedIndex) AddDocument(doc DocRef, document core.Document) error {
	fields := make(map[string]string, len(i.fields))
	for idx, path := range i.paths {
		var parts []string
		for _, v := range codec.GetPathAll(document, path) {
			appendTextValues(&parts, v)
		}
		fields[i.fields[idx]] = strings.Join(parts, " ")
	}
	lang := ""
	if v, ok := codec.Get(document, "language"); ok && v.Kind == core.KindString {
		lang = v.Str
	}
	return i.addFieldsLocked(doc, fields, lang)
}

// AddFields indexes field path -> text values (map keys must match configured
// field paths; unknown keys are ignored).
func (i *InvertedIndex) AddFields(doc DocRef, fields map[string]string) error {
	return i.addFieldsLocked(doc, fields, "")
}

// AddFieldsWithLanguage is AddFields with an explicit language override.
func (i *InvertedIndex) AddFieldsWithLanguage(doc DocRef, fields map[string]string, language string) error {
	return i.addFieldsLocked(doc, fields, language)
}

func appendTextValues(parts *[]string, v core.Value) {
	switch v.Kind {
	case core.KindString:
		if v.Str != "" {
			*parts = append(*parts, v.Str)
		}
	case core.KindArray:
		for _, e := range v.Array {
			appendTextValues(parts, e)
		}
	}
}

func (i *InvertedIndex) addFieldsLocked(doc DocRef, fields map[string]string, language string) error {
	if doc.DocID == 0 {
		return core.Newf(core.KindValidation, "text index document id must be non-zero")
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if old, ok := i.live[doc.DocID]; ok {
		for f, n := range old.lens {
			if uint64(n) <= i.fieldTokenSum[f] {
				i.fieldTokenSum[f] -= uint64(n)
			} else {
				i.fieldTokenSum[f] = 0
			}
		}
		i.tombstones++
	}
	lang := normalizeLanguage(language)
	if lang == "" {
		lang = normalizeLanguage(i.defaultLanguage)
	}
	gen := i.gens[doc.DocID] + 1
	i.gens[doc.DocID] = gen
	live := &liveTextDoc{
		ref:  doc,
		gen:  gen,
		lang: lang,
		lens: make([]uint32, len(i.fields)),
		text: make(map[int]string, len(i.fields)),
	}
	for idx, field := range i.fields {
		text := fields[field]
		tokens := analyzeTokens(text, lang)
		live.lens[idx] = uint32(len(tokens))
		i.fieldTokenSum[idx] += uint64(len(tokens))
		live.text[idx] = text
		if len(tokens) == 0 {
			continue
		}
		positions := make(map[string][]uint32)
		order := make([]string, 0)
		for pos, term := range tokens {
			if _, ok := positions[term]; !ok {
				order = append(order, term)
			}
			positions[term] = append(positions[term], uint32(pos))
		}
		for _, term := range order {
			key := postingKey{term: term, field: idx}
			byDoc := i.mem.postings[key]
			if byDoc == nil {
				byDoc = make(map[uint64]textPosting)
				i.mem.postings[key] = byDoc
			}
			if _, existed := byDoc[doc.DocID]; !existed {
				i.mem.count++
			}
			byDoc[doc.DocID] = textPosting{
				DocID:     doc.DocID,
				Version:   doc.Version,
				Gen:       gen,
				Positions: positions[term],
			}
		}
	}
	i.live[doc.DocID] = live
	if i.mem.count >= i.flushThreshold {
		i.flushLocked()
		if len(i.segments) >= textMaxSegments {
			i.mergeLocked()
		}
	}
	return nil
}

// --- postings encoding (delta-varint + skip list + positions) ---

type postingBlock struct {
	raw     []byte
	count   int
	bodyLen int
	skips   []postingSkip
}

type postingSkip struct {
	docID     uint64
	prevDocID uint64
	offset    int
}

func appendUvarint(dst []byte, v uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], v)
	return append(dst, buf[:n]...)
}

func encodePostingBlock(posts []textPosting) *postingBlock {
	var body []byte
	var skips []postingSkip
	prevID := uint64(0)
	for idx, p := range posts {
		if idx%postingSkipInterval == 0 {
			skips = append(skips, postingSkip{docID: p.DocID, prevDocID: prevID, offset: len(body)})
		}
		delta := p.DocID - prevID
		body = appendUvarint(body, delta)
		prevID = p.DocID
		body = appendUvarint(body, p.Version)
		body = appendUvarint(body, p.Gen)
		body = appendUvarint(body, uint64(len(p.Positions)))
		prevPos := int64(-1)
		for _, pos := range p.Positions {
			gap := int64(pos) - prevPos - 1
			if gap < 0 {
				gap = 0
			}
			body = appendUvarint(body, uint64(gap))
			prevPos = int64(pos)
		}
	}
	raw := make([]byte, 0, len(body)+len(skips)*24+16)
	raw = appendUvarint(raw, uint64(len(posts)))
	raw = appendUvarint(raw, uint64(len(body)))
	raw = append(raw, body...)
	raw = appendUvarint(raw, uint64(len(skips)))
	for _, s := range skips {
		raw = appendUvarint(raw, s.docID)
		raw = appendUvarint(raw, s.prevDocID)
		raw = appendUvarint(raw, uint64(s.offset))
	}
	return &postingBlock{raw: raw, count: len(posts), bodyLen: len(body), skips: skips}
}

func decodePostingBlock(raw []byte) (*postingBlock, error) {
	pos := 0
	read := func() (uint64, error) {
		if pos >= len(raw) {
			return 0, core.Newf(core.KindCorrupt, "truncated posting block")
		}
		v, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return 0, core.Newf(core.KindCorrupt, "invalid posting varint")
		}
		pos += n
		return v, nil
	}
	count, err := read()
	if err != nil {
		return nil, err
	}
	bodyLen, err := read()
	if err != nil {
		return nil, err
	}
	if count > uint64(len(raw)) || bodyLen > uint64(len(raw)-pos) {
		return nil, core.Newf(core.KindCorrupt, "posting block length mismatch")
	}
	pos += int(bodyLen)
	skipCount, err := read()
	if err != nil {
		return nil, err
	}
	if skipCount > count/postingSkipInterval+1 {
		return nil, core.Newf(core.KindCorrupt, "posting skip count out of range")
	}
	skips := make([]postingSkip, 0, skipCount)
	for s := uint64(0); s < skipCount; s++ {
		docID, err := read()
		if err != nil {
			return nil, err
		}
		prev, err := read()
		if err != nil {
			return nil, err
		}
		off, err := read()
		if err != nil {
			return nil, err
		}
		if off > bodyLen {
			return nil, core.Newf(core.KindCorrupt, "posting skip offset out of range")
		}
		skips = append(skips, postingSkip{docID: docID, prevDocID: prev, offset: int(off)})
	}
	if pos != len(raw) {
		return nil, core.Newf(core.KindCorrupt, "trailing bytes in posting block")
	}
	return &postingBlock{
		raw:     raw,
		count:   int(count),
		bodyLen: int(bodyLen),
		skips:   skips,
	}, nil
}

func (b *postingBlock) body() ([]byte, error) {
	pos := 0
	if _, n := binary.Uvarint(b.raw[pos:]); n <= 0 {
		return nil, core.Newf(core.KindCorrupt, "invalid posting block header")
	} else {
		pos += n
	}
	bodyLen, n := binary.Uvarint(b.raw[pos:])
	if n <= 0 || bodyLen > uint64(len(b.raw)-pos-n) {
		return nil, core.Newf(core.KindCorrupt, "invalid posting block body length")
	}
	pos += n
	return b.raw[pos : pos+int(bodyLen)], nil
}

func readPostingAt(body []byte, off int, prevDocID uint64) (textPosting, int, error) {
	p := textPosting{}
	read := func() (uint64, error) {
		if off >= len(body) {
			return 0, core.Newf(core.KindCorrupt, "truncated posting entry")
		}
		v, n := binary.Uvarint(body[off:])
		if n <= 0 {
			return 0, core.Newf(core.KindCorrupt, "invalid posting varint")
		}
		off += n
		return v, nil
	}
	delta, err := read()
	if err != nil {
		return p, off, err
	}
	p.DocID = prevDocID + delta
	p.Version, err = read()
	if err != nil {
		return p, off, err
	}
	p.Gen, err = read()
	if err != nil {
		return p, off, err
	}
	posCount, err := read()
	if err != nil {
		return p, off, err
	}
	if posCount > textMaxPositions || posCount > uint64(len(body)-off) {
		return p, off, core.Newf(core.KindCorrupt, "posting positions out of range")
	}
	p.Positions = make([]uint32, posCount)
	prev := int64(-1)
	for j := uint64(0); j < posCount; j++ {
		gap, err := read()
		if err != nil {
			return p, off, err
		}
		pos := prev + 1 + int64(gap)
		if pos < 0 || pos > math.MaxUint32 {
			return p, off, core.Newf(core.KindCorrupt, "posting position out of range")
		}
		p.Positions[j] = uint32(pos)
		prev = pos
	}
	return p, off, nil
}

func (b *postingBlock) forEach(fn func(textPosting) error) error {
	body, err := b.body()
	if err != nil {
		return err
	}
	off := 0
	prev := uint64(0)
	for n := 0; n < b.count; n++ {
		p, next, err := readPostingAt(body, off, prev)
		if err != nil {
			return err
		}
		if next <= off {
			return core.Newf(core.KindCorrupt, "posting cursor did not advance")
		}
		off = next
		prev = p.DocID
		if err := fn(p); err != nil {
			return err
		}
	}
	if off != len(body) {
		return core.Newf(core.KindCorrupt, "unused posting block bytes")
	}
	return nil
}

// forEachFromDocID uses the skip list to jump near targetDocID and iterates
// postings with DocID >= targetDocID until fn returns false.
func (b *postingBlock) forEachFromDocID(targetDocID uint64, fn func(textPosting) bool) error {
	if b.count == 0 {
		return nil
	}
	body, err := b.body()
	if err != nil {
		return err
	}
	start := postingSkip{offset: 0, prevDocID: 0}
	if ls := len(b.skips); ls > 0 {
		// Find the last skip whose first docID <= target.
		lo, hi := 0, ls
		for lo < hi {
			mid := (lo + hi) / 2
			if b.skips[mid].docID <= targetDocID {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo > 0 {
			start = b.skips[lo-1]
		}
	}
	off := start.offset
	prev := start.prevDocID
	for {
		if off >= len(body) {
			return nil
		}
		p, next, err := readPostingAt(body, off, prev)
		if err != nil {
			return err
		}
		if next <= off {
			return core.Newf(core.KindCorrupt, "posting cursor did not advance")
		}
		off = next
		prev = p.DocID
		if p.DocID >= targetDocID {
			if !fn(p) {
				return nil
			}
		}
	}
}

// --- segment maintenance ---

func (i *InvertedIndex) livePosting(p textPosting) *liveTextDoc {
	live := i.live[p.DocID]
	if live == nil || live.gen != p.Gen || live.ref.Version != p.Version {
		return nil
	}
	return live
}

func (i *InvertedIndex) forEachLivePosting(term string, fieldFilter map[int]bool, fn func(field int, p textPosting, live *liveTextDoc)) {
	for _, seg := range i.segments {
		for field := range i.fields {
			if fieldFilter != nil && !fieldFilter[field] {
				continue
			}
			blk, ok := seg.blocks[postingKey{term: term, field: field}]
			if !ok {
				continue
			}
			_ = blk.forEach(func(p textPosting) error {
				if live := i.livePosting(p); live != nil {
					fn(field, p, live)
				}
				return nil
			})
		}
	}
	for field := range i.fields {
		if fieldFilter != nil && !fieldFilter[field] {
			continue
		}
		byDoc := i.mem.postings[postingKey{term: term, field: field}]
		for _, p := range byDoc {
			if live := i.livePosting(p); live != nil {
				fn(field, p, live)
			}
		}
	}
}

func (i *InvertedIndex) forEachLivePostingField(term string, field int, fn func(p textPosting)) {
	if field < 0 || field >= len(i.fields) {
		return
	}
	for _, seg := range i.segments {
		blk, ok := seg.blocks[postingKey{term: term, field: field}]
		if !ok {
			continue
		}
		_ = blk.forEach(func(p textPosting) error {
			if i.livePosting(p) != nil {
				fn(p)
			}
			return nil
		})
	}
	for _, p := range i.mem.postings[postingKey{term: term, field: field}] {
		if i.livePosting(p) != nil {
			fn(p)
		}
	}
}

func (i *InvertedIndex) dictionaryTermsLocked() []string {
	set := make(map[string]struct{})
	for _, seg := range i.segments {
		for t := range seg.terms {
			set[t] = struct{}{}
		}
	}
	for key := range i.mem.postings {
		set[key.term] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for t := range set {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

func (i *InvertedIndex) expandPrefix(prefix string, limit int) []string {
	if prefix == "" {
		return nil
	}
	terms := i.dictionaryTermsLocked()
	out := make([]string, 0, min(limit, len(terms)))
	for _, t := range terms {
		if strings.HasPrefix(t, prefix) {
			out = append(out, t)
			if len(out) >= limit {
				break
			}
		}
	}
	return out
}

func (i *InvertedIndex) expandFuzzy(term string, maxDist, limit int) []string {
	if term == "" || maxDist <= 0 {
		return nil
	}
	type candidate struct {
		term string
		dist int
	}
	var cands []candidate
	for _, t := range i.dictionaryTermsLocked() {
		if absInt(len(t)-len(term)) > maxDist {
			continue
		}
		if d := levenshteinAtMost(term, t, maxDist); d <= maxDist {
			cands = append(cands, candidate{term: t, dist: d})
		}
	}
	sort.Slice(cands, func(a, b int) bool {
		if cands[a].dist != cands[b].dist {
			return cands[a].dist < cands[b].dist
		}
		return cands[a].term < cands[b].term
	})
	if len(cands) > limit {
		cands = cands[:limit]
	}
	out := make([]string, len(cands))
	for idx := range cands {
		out[idx] = cands[idx].term
	}
	return out
}

func absInt(x int) int {
	if x < 0 {
		return -x
	}
	return x
}

func levenshteinAtMost(a, b string, maxDist int) int {
	ar, br := []rune(a), []rune(b)
	if len(ar) > len(br) {
		ar, br = br, ar
	}
	if len(br)-len(ar) > maxDist {
		return maxDist + 1
	}
	prev := make([]int, len(ar)+1)
	curr := make([]int, len(ar)+1)
	for i := range prev {
		prev[i] = i
	}
	for j := 1; j <= len(br); j++ {
		curr[0] = j
		rowMin := curr[0]
		for i := 1; i <= len(ar); i++ {
			cost := 1
			if ar[i-1] == br[j-1] {
				cost = 0
			}
			curr[i] = min(min(curr[i-1]+1, prev[i]+1), prev[i-1]+cost)
			if curr[i] < rowMin {
				rowMin = curr[i]
			}
		}
		if rowMin > maxDist {
			return maxDist + 1
		}
		prev, curr = curr, prev
	}
	return prev[len(ar)]
}

func (i *InvertedIndex) flushLocked() {
	blocks := make(map[postingKey]*postingBlock)
	terms := make(map[string]struct{})
	postings, bytesTotal := 0, 0
	for key, byDoc := range i.mem.postings {
		list := make([]textPosting, 0, len(byDoc))
		for _, p := range byDoc {
			if i.livePosting(p) == nil {
				continue
			}
			p.Positions = append([]uint32(nil), p.Positions...)
			list = append(list, p)
		}
		if len(list) == 0 {
			continue
		}
		sort.Slice(list, func(a, b int) bool { return list[a].DocID < list[b].DocID })
		blk := encodePostingBlock(list)
		blocks[key] = blk
		terms[key.term] = struct{}{}
		postings += len(list)
		bytesTotal += len(blk.raw)
	}
	if len(blocks) > 0 {
		i.segments = append(i.segments, &immutableSegment{blocks: blocks, terms: terms, postings: postings, bytes: bytesTotal})
	}
	i.mem = newMemSegment()
}

// Merge compacts all segments and the memtable into a single immutable segment,
// dropping tombstones and stale versions. The result is identical to a fresh
// index built from the current live documents.
func (i *InvertedIndex) Merge() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.mergeLocked()
	return nil
}

func (i *InvertedIndex) mergeLocked() {
	combined := make(map[postingKey]map[uint64]textPosting)
	add := func(key postingKey, p textPosting) {
		if i.livePosting(p) == nil {
			return
		}
		byDoc := combined[key]
		if byDoc == nil {
			byDoc = make(map[uint64]textPosting)
			combined[key] = byDoc
		}
		p.Positions = append([]uint32(nil), p.Positions...)
		byDoc[p.DocID] = p
	}
	for _, seg := range i.segments {
		for key, blk := range seg.blocks {
			_ = blk.forEach(func(p textPosting) error {
				add(key, p)
				return nil
			})
		}
	}
	for key, byDoc := range i.mem.postings {
		for _, p := range byDoc {
			add(key, p)
		}
	}
	blocks := make(map[postingKey]*postingBlock)
	terms := make(map[string]struct{})
	postings, bytesTotal := 0, 0
	for key, byDoc := range combined {
		list := make([]textPosting, 0, len(byDoc))
		for _, p := range byDoc {
			list = append(list, p)
		}
		if len(list) == 0 {
			continue
		}
		sort.Slice(list, func(a, b int) bool { return list[a].DocID < list[b].DocID })
		blk := encodePostingBlock(list)
		blocks[key] = blk
		terms[key.term] = struct{}{}
		postings += len(list)
		bytesTotal += len(blk.raw)
	}
	i.segments = nil
	if len(blocks) > 0 {
		i.segments = append(i.segments, &immutableSegment{blocks: blocks, terms: terms, postings: postings, bytes: bytesTotal})
	}
	i.mem = newMemSegment()
	i.tombstones = 0
	i.merges++
}

// Flush moves the memtable into an immutable segment.
func (i *InvertedIndex) Flush() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.flushLocked()
	return nil
}

// Segments returns the number of immutable segments.
func (i *InvertedIndex) Segments() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return len(i.segments)
}

// Tombstones returns the number of logically deleted/stale document versions
// since the last merge.
func (i *InvertedIndex) Tombstones() uint64 {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.tombstones
}

// Merges returns how many merges have run.
func (i *InvertedIndex) Merges() uint64 {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.merges
}

// LiveDocuments returns the number of live documents.
func (i *InvertedIndex) LiveDocuments() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return len(i.live)
}

// TermCount returns the number of distinct live terms.
func (i *InvertedIndex) TermCount() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	n := 0
	for term := range i.liveTermsLocked() {
		_ = term
		n++
	}
	return n
}

func (i *InvertedIndex) liveTermsLocked() map[string]struct{} {
	out := make(map[string]struct{})
	addTerm := func(term string, p textPosting) {
		if i.livePosting(p) != nil {
			out[term] = struct{}{}
		}
	}
	for _, seg := range i.segments {
		for key, blk := range seg.blocks {
			found := false
			_ = blk.forEach(func(p textPosting) error {
				if i.livePosting(p) != nil {
					found = true
					return nil
				}
				return nil
			})
			if found {
				out[key.term] = struct{}{}
			}
		}
	}
	for key, byDoc := range i.mem.postings {
		for _, p := range byDoc {
			addTerm(key.term, p)
		}
	}
	return out
}

// LookupEq looks up a single raw term (indexed, any field) and returns matching
// document refs in DocID order.
func (i *InvertedIndex) LookupEq(k IndexKey) ([]DocRef, error) {
	term := analyzeSingleToken(string(k.Bytes), normalizeLanguage(i.defaultLanguage))
	if term == "" {
		return nil, nil
	}
	i.lookups.Add(1)
	i.mu.RLock()
	defer i.mu.RUnlock()
	seen := make(map[uint64]DocRef)
	i.forEachLivePosting(term, nil, func(_ int, p textPosting, live *liveTextDoc) {
		seen[p.DocID] = live.ref
	})
	out := make([]DocRef, 0, len(seen))
	for _, ref := range seen {
		out = append(out, ref)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].DocID < out[b].DocID })
	return out, nil
}

// LookupRange is unsupported on text indexes.
func (i *InvertedIndex) LookupRange(lo, hi *IndexKey) ([]DocRef, error) {
	i.rangeScans.Add(1)
	return nil, core.Newf(core.KindUnsupported, "range scan on text index")
}

// Stats reports live document count, estimated bytes and lookup counters.
func (i *InvertedIndex) Stats() IndexStats {
	i.mu.RLock()
	defer i.mu.RUnlock()
	var bytes uint64
	for _, seg := range i.segments {
		bytes += uint64(seg.bytes)
	}
	for _, live := range i.live {
		for _, text := range live.text {
			bytes += uint64(len(text))
		}
	}
	return IndexStats{
		Entries:    uint64(len(i.live)),
		Bytes:      bytes,
		Lookups:    i.lookups.Load(),
		RangeScans: i.rangeScans.Load(),
	}
}

var _ Index = (*InvertedIndex)(nil)

// --- tokenizer, stopwords, Porter stemmer ---

var englishStopwords = map[string]struct{}{
	"a": {}, "about": {}, "above": {}, "after": {}, "again": {}, "against": {}, "all": {}, "am": {}, "an": {}, "and": {},
	"any": {}, "are": {}, "as": {}, "at": {}, "be": {}, "because": {}, "been": {}, "before": {}, "being": {}, "below": {},
	"between": {}, "both": {}, "but": {}, "by": {}, "can": {}, "could": {}, "did": {}, "do": {}, "does": {}, "doing": {},
	"down": {}, "during": {}, "each": {}, "few": {}, "for": {}, "from": {}, "further": {}, "had": {}, "has": {}, "have": {},
	"having": {}, "he": {}, "her": {}, "here": {}, "hers": {}, "herself": {}, "him": {}, "himself": {}, "his": {}, "how": {},
	"i": {}, "if": {}, "in": {}, "into": {}, "is": {}, "it": {}, "its": {}, "itself": {}, "just": {}, "me": {}, "more": {},
	"most": {}, "my": {}, "myself": {}, "no": {}, "nor": {}, "not": {}, "now": {}, "of": {}, "off": {}, "on": {}, "once": {},
	"only": {}, "or": {}, "other": {}, "our": {}, "ours": {}, "ourselves": {}, "out": {}, "over": {}, "own": {}, "same": {},
	"she": {}, "should": {}, "so": {}, "some": {}, "such": {}, "than": {}, "that": {}, "the": {}, "their": {}, "theirs": {},
	"them": {}, "themselves": {}, "then": {}, "there": {}, "these": {}, "they": {}, "this": {}, "those": {}, "through": {},
	"to": {}, "too": {}, "under": {}, "until": {}, "up": {}, "very": {}, "was": {}, "we": {}, "were": {}, "what": {},
	"when": {}, "where": {}, "which": {}, "while": {}, "who": {}, "whom": {}, "why": {}, "will": {}, "with": {}, "would": {},
	"you": {}, "your": {}, "yours": {}, "yourself": {}, "yourselves": {},
}

func normalizeLanguage(lang string) string {
	lang = strings.ToLower(strings.TrimSpace(lang))
	if lang == "" {
		return "english"
	}
	return lang
}

func isEnglish(lang string) bool {
	return lang == "english" || lang == "en"
}

type tokenSpan struct {
	Start int
	End   int
	Token string
}

func isCJK(r rune) bool {
	return unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) ||
		unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r)
}

func rawTokenSpans(text string) []tokenSpan {
	var spans []tokenSpan
	var b strings.Builder
	start := -1
	flush := func(end int) {
		if start >= 0 && b.Len() > 0 {
			spans = append(spans, tokenSpan{Start: start, End: end, Token: b.String()})
		}
		b.Reset()
		start = -1
	}
	for pos := 0; pos < len(text); {
		r, size := utf8.DecodeRuneInString(text[pos:])
		next := pos + size
		if size == 1 && r == utf8.RuneError {
			flush(pos)
			pos = next
			continue
		}
		if isCJK(r) {
			flush(pos)
			spans = append(spans, tokenSpan{Start: pos, End: next, Token: string(unicode.ToLower(r))})
		} else if unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.Is(unicode.Mn, r) {
			if start < 0 {
				start = pos
			}
			b.WriteRune(unicode.ToLower(r))
		} else {
			flush(pos)
		}
		pos = next
	}
	flush(len(text))
	return spans
}

// Tokenize returns the raw normalized tokens (lowercase, CJK code points split)
// without stopword removal or stemming.
func Tokenize(text string) []string {
	spans := rawTokenSpans(text)
	out := make([]string, len(spans))
	for i, sp := range spans {
		out[i] = sp.Token
	}
	return out
}

func analyzeTokens(text, lang string) []string {
	spans := rawTokenSpans(text)
	out := make([]string, 0, len(spans))
	english := isEnglish(lang)
	for _, sp := range spans {
		tok := sp.Token
		if english {
			if _, stop := englishStopwords[tok]; stop {
				continue
			}
			tok = porterStem(tok)
		}
		if tok != "" {
			out = append(out, tok)
		}
	}
	return out
}

func analyzeSingleToken(token, lang string) string {
	english := isEnglish(lang)
	if english {
		if _, stop := englishStopwords[token]; stop {
			return ""
		}
		return porterStem(token)
	}
	return token
}

// --- query parsing ---

type clauseKind int

const (
	clauseTerm clauseKind = iota
	clausePhrase
	clausePrefix
	clauseFuzzy
)

type textClause struct {
	kind      clauseKind
	term      string
	terms     []string
	fuzziness int
	negated   bool
}

func parseTextQuery(query, lang string) ([]textClause, error) {
	var clauses []textClause
	i := 0
	for i < len(query) {
		for i < len(query) && unicode.IsSpace(rune(query[i])) {
			i++
		}
		if i >= len(query) {
			break
		}
		negated := false
		if query[i] == '-' && i+1 < len(query) {
			negated = true
			i++
		}
		if i < len(query) && query[i] == '"' {
			end := strings.IndexByte(query[i+1:], '"')
			if end < 0 {
				return nil, core.Newf(core.KindValidation, "unterminated quoted phrase in text query")
			}
			phrase := query[i+1 : i+1+end]
			i = i + 1 + end + 1
			terms := analyzeTokens(phrase, lang)
			if len(terms) > 0 {
				clauses = append(clauses, textClause{kind: clausePhrase, terms: terms, negated: negated})
			}
			continue
		}
		start := i
		for i < len(query) && !unicode.IsSpace(rune(query[i])) {
			i++
		}
		raw := query[start:i]
		if raw == "" {
			continue
		}
		if idx := strings.IndexByte(raw, '~'); idx >= 0 {
			base := raw[:idx]
			rest := raw[idx+1:]
			dist := 1
			if rest != "" {
				n := 0
				for _, ch := range rest {
					if ch < '0' || ch > '9' {
						return nil, core.Newf(core.KindValidation, "invalid fuzzy distance in text query %q", raw)
					}
					n = n*10 + int(ch-'0')
					if n > 10 {
						return nil, core.Newf(core.KindValidation, "fuzzy distance too large in text query %q", raw)
					}
				}
				dist = n
			}
			if dist > 2 {
				return nil, core.Newf(core.KindValidation, "fuzzy distance %d exceeds maximum 2", dist)
			}
			for _, tok := range analyzeTokens(base, lang) {
				if dist == 0 {
					clauses = append(clauses, textClause{kind: clauseTerm, term: tok, negated: negated})
				} else {
					clauses = append(clauses, textClause{kind: clauseFuzzy, term: tok, fuzziness: dist, negated: negated})
				}
			}
			continue
		}
		if strings.HasSuffix(raw, "*") && len(raw) > 1 {
			base := strings.TrimSuffix(raw, "*")
			for _, tok := range analyzeTokens(base, lang) {
				clauses = append(clauses, textClause{kind: clausePrefix, term: tok, negated: negated})
			}
			continue
		}
		for _, tok := range analyzeTokens(raw, lang) {
			clauses = append(clauses, textClause{kind: clauseTerm, term: tok, negated: negated})
		}
	}
	return clauses, nil
}

// --- Porter stemmer (English) ---

func isPorterVowel(b []byte, i int) bool {
	switch b[i] {
	case 'a', 'e', 'i', 'o', 'u':
		return true
	case 'y':
		if i == 0 {
			return false
		}
		return !isPorterVowel(b, i-1)
	}
	return false
}

func isPorterConsonant(b []byte, i int) bool { return !isPorterVowel(b, i) }

func porterMeasure(b []byte) int {
	n := len(b)
	i := 0
	m := 0
	for i < n && isPorterConsonant(b, i) {
		i++
	}
	for i < n {
		for i < n && !isPorterConsonant(b, i) {
			i++
		}
		if i >= n {
			break
		}
		for i < n && isPorterConsonant(b, i) {
			i++
		}
		m++
	}
	return m
}

func porterHasVowel(b []byte) bool {
	for i := range b {
		if isPorterVowel(b, i) {
			return true
		}
	}
	return false
}

func porterEndsDoubleConsonant(b []byte) bool {
	if len(b) < 2 || b[len(b)-1] != b[len(b)-2] {
		return false
	}
	switch b[len(b)-1] {
	case 'b', 'd', 'f', 'g', 'm', 'n', 'p', 'r', 't':
		return true
	}
	return false
}

func porterEndsCVC(b []byte) bool {
	n := len(b)
	if n < 3 {
		return false
	}
	if !isPorterConsonant(b, n-1) || !isPorterVowel(b, n-2) || !isPorterConsonant(b, n-3) {
		return false
	}
	switch b[n-1] {
	case 'w', 'x', 'y':
		return false
	}
	return true
}

func porterReplaceSuffix(b []byte, suffix, repl string) ([]byte, bool) {
	if len(b) < len(suffix) || string(b[len(b)-len(suffix):]) != suffix {
		return b, false
	}
	stem := b[:len(b)-len(suffix)]
	if porterMeasure(stem) <= 0 {
		return b, true
	}
	return append(stem, repl...), true
}

func porterStem(word string) string {
	if len(word) < 3 || len(word) >= 256 {
		return word
	}
	for i := 0; i < len(word); i++ {
		if word[i] < 'a' || word[i] > 'z' {
			return word
		}
	}
	b := []byte(word)

	// Step 1a
	switch {
	case strings.HasSuffix(word, "sses"):
		b = b[:len(b)-2]
	case strings.HasSuffix(word, "ies"):
		b = b[:len(b)-2]
	case strings.HasSuffix(word, "ss"):
	case strings.HasSuffix(word, "s"):
		b = b[:len(b)-1]
	}

	// Step 1b
	if strings.HasSuffix(string(b), "eed") {
		stem := b[:len(b)-3]
		if porterMeasure(stem) > 0 {
			b = b[:len(b)-1]
		}
	} else {
		stripped := false
		if strings.HasSuffix(string(b), "ed") && porterHasVowel(b[:len(b)-2]) {
			b = b[:len(b)-2]
			stripped = true
		} else if strings.HasSuffix(string(b), "ing") && porterHasVowel(b[:len(b)-3]) {
			b = b[:len(b)-3]
			stripped = true
		}
		if stripped {
			switch {
			case strings.HasSuffix(string(b), "at"), strings.HasSuffix(string(b), "bl"), strings.HasSuffix(string(b), "iz"):
				b = append(b, 'e')
			case porterEndsDoubleConsonant(b):
				b = b[:len(b)-1]
			case porterMeasure(b) == 1 && porterEndsCVC(b):
				b = append(b, 'e')
			}
		}
	}

	// Step 1c
	if strings.HasSuffix(string(b), "y") && porterHasVowel(b[:len(b)-1]) {
		b[len(b)-1] = 'i'
	}

	// Step 2
	step2 := []struct{ suffix, repl string }{
		{"ational", "ate"}, {"tional", "tion"}, {"enci", "ence"}, {"anci", "ance"},
		{"izer", "ize"}, {"abli", "able"}, {"alli", "al"}, {"entli", "ent"},
		{"eli", "e"}, {"ousli", "ous"}, {"ization", "ize"}, {"ation", "ate"},
		{"ator", "ate"}, {"alism", "al"}, {"iveness", "ive"}, {"fulness", "ful"},
		{"ousness", "ous"}, {"aliti", "al"}, {"iviti", "ive"}, {"biliti", "ble"},
		{"logi", "log"},
	}
	for _, r := range step2 {
		if nb, matched := porterReplaceSuffix(b, r.suffix, r.repl); matched {
			b = nb
			break
		}
	}

	// Step 3
	step3 := []struct{ suffix, repl string }{
		{"icate", "ic"}, {"ative", ""}, {"alize", "al"}, {"iciti", "ic"},
		{"ical", "ic"}, {"ful", ""}, {"ness", ""},
	}
	for _, r := range step3 {
		if nb, matched := porterReplaceSuffix(b, r.suffix, r.repl); matched {
			b = nb
			break
		}
	}

	// Step 4
	step4 := []struct {
		suffix    string
		ionEndsST bool
	}{
		{"ement", false}, {"ance", false}, {"ence", false}, {"able", false},
		{"ible", false}, {"ment", false}, {"ant", false}, {"ent", false},
		{"ion", true}, {"al", false}, {"er", false}, {"ic", false},
		{"ou", false}, {"ism", false}, {"ate", false}, {"iti", false},
		{"ous", false}, {"ive", false}, {"ize", false},
	}
	for _, rule := range step4 {
		suffix := rule.suffix
		if len(b) < len(suffix) || string(b[len(b)-len(suffix):]) != suffix {
			continue
		}
		stem := b[:len(b)-len(suffix)]
		if rule.ionEndsST {
			if len(stem) == 0 || (stem[len(stem)-1] != 's' && stem[len(stem)-1] != 't') {
				break
			}
		}
		if porterMeasure(stem) > 1 {
			b = stem
		}
		break
	}

	// Step 5a
	if strings.HasSuffix(string(b), "e") {
		stem := b[:len(b)-1]
		m := porterMeasure(stem)
		if m > 1 || (m == 1 && !porterEndsCVC(stem)) {
			b = stem
		}
	}

	// Step 5b
	if porterMeasure(b) > 1 && len(b) >= 2 && b[len(b)-1] == 'l' && b[len(b)-2] == 'l' {
		b = b[:len(b)-1]
	}
	return string(b)
}

// MarshalJSON encodes index metadata/stats for diagnostics.
func (i *InvertedIndex) MarshalJSON() ([]byte, error) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return json.Marshal(struct {
		Fields     []string `json:"fields"`
		Documents  int      `json:"documents"`
		Segments   int      `json:"segments"`
		Terms      int      `json:"terms"`
		Tombstones uint64   `json:"tombstones"`
	}{Fields: i.fields, Documents: len(i.live), Segments: len(i.segments), Terms: len(i.liveTermsLocked()), Tombstones: i.tombstones})
}
