package mkddb

import (
	"encoding/json"
	"path/filepath"
	"sort"
	"strings"
	"unicode"

	"world.local/playground/internal/mkddb/query"
)

type persistedFulltext struct {
	Version   uint64              `json:"version"`
	SlotCount uint64              `json:"slot_count"`
	Postings  map[string][]uint64 `json:"postings"`
	DocLens   map[uint64]int      `json:"doc_lens"`
}

func fulltextSidecarPath(dir, table, col string) string {
	return filepath.Join(dir, "ft-"+fileBase(strings.ToLower(table))+"-"+fileBase(strings.ToLower(col))+".json")
}

// fulltextIndexCache is a lazy in-memory inverted index over a FULLTEXT
// metadata index: tokens -> sorted slot postings, plus per-slot token counts
// used for natural-language relevance ordering.
type fulltextIndexCache struct {
	gen      uint64
	col      *Column
	postings map[string][]uint64
	docLens  map[uint64]int
}

func fulltextTokens(s string) []string {
	var out []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			out = append(out, cur.String())
			cur.Reset()
		}
	}
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			cur.WriteRune(unicode.ToLower(r))
		} else {
			flush()
		}
	}
	flush()
	return out
}

func fulltextIndexForLocked(db *DB, table string, col *Column) (*fulltextIndexCache, error) {
	t := db.tableOrNil(table)
	if t == nil || col == nil {
		return nil, nil
	}
	s := t.Schema
	ci := s.ColumnIndex(col.Name)
	if ci < 0 {
		return nil, nil
	}
	gen := db.tableGenValue(table)
	key := strings.ToLower(col.Name)
	db.ftIdxMu.Lock()
	defer db.ftIdxMu.Unlock()
	if db.ftIdx == nil {
		db.ftIdx = map[string]map[string]*fulltextIndexCache{}
	}
	if m := db.ftIdx[table]; m != nil {
		if c := m[key]; c != nil && c.gen == gen {
			return c, nil
		}
	}
	cache := &fulltextIndexCache{gen: gen, col: col, postings: map[string][]uint64{}, docLens: map[uint64]int{}}
	sidecar := fulltextSidecarPath(db.dir, table, col.Name)
	if db.activeTxCount() == 0 {
		if data, rerr := readColdSidecar(sidecar); rerr == nil {
			var pf persistedFulltext
			if json.Unmarshal(data, &pf) == nil && pf.Version == db.versionSnapshot() && pf.SlotCount == t.SlotCount() {
				if pf.Postings != nil {
					cache.postings = pf.Postings
				}
				if pf.DocLens != nil {
					cache.docLens = pf.DocLens
				}
				if db.ftIdx[table] == nil {
					db.ftIdx[table] = map[string]*fulltextIndexCache{}
				}
				db.ftIdx[table][key] = cache
				return cache, nil
			}
		}
	}
	err := t.Scan(func(slot uint64, raw []byte) error {
		if raw[0] != StatusLive {
			return nil
		}
		v, err := DecodeColumn(s, ci, raw)
		if err != nil {
			return err
		}
		text := ""
		switch x := v.(type) {
		case string:
			text = x
		case []byte:
			text = string(x)
		}
		if text == "" {
			return nil
		}
		toks := fulltextTokens(text)
		if len(toks) == 0 {
			return nil
		}
		cache.docLens[slot] = len(toks)
		seen := map[string]bool{}
		for _, tok := range toks {
			if seen[tok] {
				continue
			}
			seen[tok] = true
			cache.postings[tok] = append(cache.postings[tok], slot)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if db.ftIdx[table] == nil {
		db.ftIdx[table] = map[string]*fulltextIndexCache{}
	}
	db.ftIdx[table][key] = cache
	if db.activeTxCount() == 0 {
		pf := persistedFulltext{Version: db.versionSnapshot(), SlotCount: t.SlotCount(), Postings: cache.postings, DocLens: cache.docLens}
		if b, jerr := json.Marshal(pf); jerr == nil {
			_ = writeColdSidecar(sidecar, b)
		}
	}
	return cache, nil
}

// fulltextCandidateSlots returns the union of posting lists for the query
// tokens. Boolean-mode "+term" tokens are required and "-term" tokens exclude;
// natural-language mode matches any token. The exact WHERE predicate (MATCH
// AGAINST score) is still evaluated on candidate rows.
func (db *DB) fulltextCandidateSlots(table string, col *Column, modifier, against string) ([]uint64, error) {
	cache, err := fulltextIndexForLocked(db, table, col)
	if err != nil || cache == nil {
		return nil, err
	}
	mod := strings.ToUpper(modifier)
	if strings.Contains(mod, "BOOLEAN") {
		var required, excluded []string
		var optional []string
		for _, tok := range fulltextTokens(against) {
			// Re-tokenization strips +/- operators; scan the raw query tokens
			// separately for signs.
			_ = tok
		}
		fields := strings.Fields(against)
		for _, f := range fields {
			req := strings.HasPrefix(f, "+")
			ban := strings.HasPrefix(f, "-")
			for _, tok := range fulltextTokens(f) {
				switch {
				case req:
					required = append(required, tok)
				case ban:
					excluded = append(excluded, tok)
				default:
					optional = append(optional, tok)
				}
			}
		}
		var set map[uint64]struct{}
		if len(required) > 0 {
			for _, tok := range required {
				pl := cache.postings[tok]
				if len(pl) == 0 {
					return nil, nil
				}
			}
			for _, tok := range required {
				cur := map[uint64]struct{}{}
				for _, slot := range cache.postings[tok] {
					cur[slot] = struct{}{}
				}
				if set == nil {
					set = cur
				} else {
					for s := range set {
						if _, ok := cur[s]; !ok {
							delete(set, s)
						}
					}
				}
			}
		} else {
			set = map[uint64]struct{}{}
			for _, tok := range append(optional, excluded...) {
				for _, slot := range cache.postings[tok] {
					set[slot] = struct{}{}
				}
			}
		}
		for _, tok := range excluded {
			for _, slot := range cache.postings[tok] {
				delete(set, slot)
			}
		}
		out := make([]uint64, 0, len(set))
		for s := range set {
			out = append(out, s)
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out, nil
	}
	tokens := fulltextTokens(against)
	if len(tokens) == 0 {
		return nil, nil
	}
	set := map[uint64]struct{}{}
	for _, tok := range tokens {
		for _, slot := range cache.postings[tok] {
			set[slot] = struct{}{}
		}
	}
	out := make([]uint64, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// matchExprScore evaluates MATCH(cols...) AGAINST(query) as a relevance score.
// Natural-language mode sums matched token frequencies; boolean mode supports
// +/- operators and returns a count of matched boolean terms.
func matchExprScore(ctx *evalCtx, x *query.MatchExpr) (float64, error) {
	needle := ""
	if x.Against != nil {
		av, err := evalE(ctx, x.Against)
		if err != nil {
			return 0, err
		}
		needle = stringSQL(av)
	}
	if needle == "" {
		return 0, nil
	}
	texts := make([]string, 0, len(x.Columns))
	for _, ce := range x.Columns {
		cv, err := evalE(ctx, ce)
		if err != nil {
			return 0, err
		}
		texts = append(texts, stringSQL(cv))
	}
	if strings.Contains(strings.ToUpper(x.Modifier), "BOOLEAN") {
		allToks := map[string]bool{}
		for _, t := range texts {
			for _, tok := range fulltextTokens(t) {
				allToks[tok] = true
			}
		}
		matched := 0
		positive := 0
		for _, f := range strings.Fields(needle) {
			req := strings.HasPrefix(f, "+")
			ban := strings.HasPrefix(f, "-")
			toks := fulltextTokens(f)
			if len(toks) == 0 {
				continue
			}
			tok := toks[0]
			has := allToks[tok]
			if ban {
				if has {
					return 0, nil
				}
				continue
			}
			positive++
			if has {
				matched++
			} else if req {
				return 0, nil
			}
		}
		if positive == 0 {
			if matched > 0 {
				return 1, nil
			}
			return 0, nil
		}
		return float64(matched), nil
	}
	qToks := fulltextTokens(needle)
	if len(qToks) == 0 {
		return 0, nil
	}
	score := 0.0
	for _, q := range qToks {
		for _, t := range texts {
			for _, tok := range fulltextTokens(t) {
				if tok == q {
					score++
				}
			}
		}
	}
	return score, nil
}
