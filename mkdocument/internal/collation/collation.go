// Package collation implements the documented ICU-style collation subset used by
// filters, sorting, grouping, distinct, and index key encoding (COMPATIBILITY.md;
// task M2-15, audit G4).
//
// Supported collation specifications (JSON objects, Mongo style):
//
//	{
//	  "locale": "en",              // required; "simple" = UTF-8 binary collation
//	  "strength": 3,               // 1..5 (default 3; 5 = identical)
//	  "caseLevel": false,
//	  "caseFirst": "off",          // only "off" is supported (others return a clear error)
//	  "numericOrdering": false,
//	  "alternate": "non-ignorable",// "non-ignorable" | "shifted"
//	  "maxVariable": "punct",      // only "punct" is supported (others return a clear error)
//	  "normalization": false,      // true applies NFKC before collation
//	  "backwards": false
//	}
//
// Sort keys are produced by golang.org/x/text/collate (version pinned in
// go.mod), so they are deterministic across processes/platforms for a given
// module version. Key bytes compare lexicographically exactly like Compare.
//
// Integration contract for downstream lanes (M2-04 filters, M2-06 sort,
// M3-01 index keys):
//   - filters compare strings with Equal/Compare
//   - sort uses Compare (or SortKey bytes)
//   - group/distinct use SortKey/Hash for equality
//   - index keys encode strings with SortKey (index.EncodeTuple calls SortKey);
//     unique index equality is byte equality of the sort key
//   - zero-value Collation (Locale == "") means simple UTF-8 binary collation
package collation

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"golang.org/x/text/collate"
	"golang.org/x/text/language"
	"golang.org/x/text/unicode/norm"
)

// Collation describes a Mongo-compatible collation specification.
type Collation struct {
	Locale          string
	Strength        int
	CaseLevel       bool
	CaseFirst       string // "off" | "upper" | "lower"
	NumericOrdering bool
	Alternate       string // "non-ignorable" | "shifted"
	MaxVariable     string // "punct" | "space"
	Normalization   bool
	Backwards       bool
}

const (
	DefaultStrength       = 3
	DefaultCaseFirst      = "off"
	DefaultAlternate      = "non-ignorable"
	DefaultMaxVariable    = "punct"
	maxCollationSpecBytes = 64 * 1024
)

type rawCollationSpec struct {
	Locale          *string `json:"locale"`
	Strength        *int    `json:"strength"`
	CaseLevel       *bool   `json:"caseLevel"`
	CaseFirst       *string `json:"caseFirst"`
	NumericOrdering *bool   `json:"numericOrdering"`
	Alternate       *string `json:"alternate"`
	MaxVariable     *string `json:"maxVariable"`
	Normalization   *bool   `json:"normalization"`
	Backwards       *bool   `json:"backwards"`
}

// Parse parses a JSON collation document such as {"locale":"en","strength":2}.
// Unknown fields, wrong JSON types, trailing data and unsupported options return
// core.KindValidation errors. Defaults are filled in.
func Parse(spec string) (Collation, error) {
	if len(strings.TrimSpace(spec)) == 0 {
		return Collation{}, core.Newf(core.KindValidation, "collation specification must not be empty")
	}
	if len(spec) > maxCollationSpecBytes {
		return Collation{}, core.Newf(core.KindValidation, "collation specification too large (%d bytes)", len(spec))
	}
	dec := json.NewDecoder(strings.NewReader(spec))
	dec.DisallowUnknownFields()
	var raw rawCollationSpec
	if err := dec.Decode(&raw); err != nil {
		return Collation{}, core.Wrap(core.KindValidation, err, "invalid collation JSON")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return Collation{}, core.Newf(core.KindValidation, "trailing data after collation specification")
		}
		return Collation{}, core.Wrap(core.KindValidation, err, "trailing data after collation specification")
	}
	if raw.Locale == nil || strings.TrimSpace(*raw.Locale) == "" {
		return Collation{}, core.Newf(core.KindValidation, "collation locale is required")
	}
	c := Collation{
		Locale:      strings.TrimSpace(*raw.Locale),
		Strength:    DefaultStrength,
		CaseFirst:   DefaultCaseFirst,
		Alternate:   DefaultAlternate,
		MaxVariable: DefaultMaxVariable,
	}
	if raw.Strength != nil {
		if *raw.Strength < 1 || *raw.Strength > 5 {
			return Collation{}, core.Newf(core.KindValidation, "collation strength %d out of range 1..5", *raw.Strength)
		}
		c.Strength = *raw.Strength
	}
	if raw.CaseLevel != nil {
		c.CaseLevel = *raw.CaseLevel
	}
	if raw.CaseFirst != nil {
		c.CaseFirst = *raw.CaseFirst
	}
	if raw.NumericOrdering != nil {
		c.NumericOrdering = *raw.NumericOrdering
	}
	if raw.Alternate != nil {
		c.Alternate = *raw.Alternate
	}
	if raw.MaxVariable != nil {
		c.MaxVariable = *raw.MaxVariable
	}
	if raw.Normalization != nil {
		c.Normalization = *raw.Normalization
	}
	if raw.Backwards != nil {
		c.Backwards = *raw.Backwards
	}
	if err := c.Validate(); err != nil {
		return Collation{}, err
	}
	return c, nil
}

// SimpleCollation returns the UTF-8 binary/simple collation.
func SimpleCollation() Collation { return Collation{Locale: "simple"} }

// DefaultCollation is an alias for SimpleCollation (Mongo's default binary order).
func DefaultCollation() Collation { return SimpleCollation() }

// IsSimple reports whether c is the UTF-8 binary collation.
func (c Collation) IsSimple() bool {
	return c.Locale == "" || strings.EqualFold(c.Locale, "simple") || strings.EqualFold(c.Locale, "binary")
}

// normalize fills defaults so directly constructed Collation values behave like
// parsed ones.
func (c Collation) normalize() Collation {
	if c.Locale == "" {
		c.Locale = "simple"
	}
	if c.Strength == 0 {
		c.Strength = DefaultStrength
	}
	if c.CaseFirst == "" {
		c.CaseFirst = DefaultCaseFirst
	}
	if c.Alternate == "" {
		c.Alternate = DefaultAlternate
	}
	if c.MaxVariable == "" {
		c.MaxVariable = DefaultMaxVariable
	}
	return c
}

// Validate checks all collation options and rejects unsupported ones with a
// clear core.KindValidation error.
func (c Collation) Validate() error {
	cc := c.normalize()
	if cc.Locale == "" {
		return core.Newf(core.KindValidation, "collation locale must not be empty")
	}
	if cc.IsSimple() {
		if cc.Strength != DefaultStrength || cc.CaseLevel || cc.CaseFirst != DefaultCaseFirst ||
			cc.NumericOrdering || cc.Alternate != DefaultAlternate || cc.MaxVariable != DefaultMaxVariable ||
			cc.Normalization || cc.Backwards {
			return core.Newf(core.KindValidation, "simple collation does not accept collation options")
		}
		return nil
	}
	if cc.Strength < 1 || cc.Strength > 5 {
		return core.Newf(core.KindValidation, "collation strength %d out of range 1..5", c.Strength)
	}
	switch cc.CaseFirst {
	case "off":
		// supported
	case "upper", "lower":
		return core.Newf(core.KindValidation, "collation caseFirst %q is not supported (only \"off\")", cc.CaseFirst)
	default:
		return core.Newf(core.KindValidation, "invalid collation caseFirst %q", c.CaseFirst)
	}
	switch cc.Alternate {
	case "non-ignorable", "shifted":
	default:
		return core.Newf(core.KindValidation, "invalid collation alternate %q", c.Alternate)
	}
	switch cc.MaxVariable {
	case "punct":
		// supported
	case "space":
		return core.Newf(core.KindValidation, "collation maxVariable %q is not supported (only \"punct\")", cc.MaxVariable)
	default:
		return core.Newf(core.KindValidation, "invalid collation maxVariable %q", c.MaxVariable)
	}
	if _, err := normalizeLocaleTag(cc.Locale); err != nil {
		return err
	}
	return nil
}

// Validate is the function form of Collation.Validate.
func Validate(c Collation) error { return c.Validate() }

var (
	supportedOnce  sync.Once
	supportedExact map[string]bool
	supportedBase  map[string]bool
)

func loadSupportedLocales() {
	supportedOnce.Do(func() {
		supportedExact = make(map[string]bool)
		supportedBase = make(map[string]bool)
		for _, t := range collate.Supported() {
			supportedExact[t.String()] = true
			b, _ := t.Base()
			supportedBase[b.String()] = true
			// also allow bare language key from tag string before "-"
			if idx := strings.IndexByte(t.String(), '-'); idx > 0 {
				supportedBase[t.String()[:idx]] = true
			}
		}
	})
}

// SupportedLocales returns the sorted list of locales supported by the pinned
// x/text collation tables (plus "simple" for binary collation).
func SupportedLocales() []string {
	loadSupportedLocales()
	out := []string{"simple"}
	for loc := range supportedBase {
		if loc != "und" {
			out = append(out, loc)
		}
	}
	out = append(out, "und")
	sort.Strings(out)
	return out
}

func normalizeLocaleTag(locale string) (language.Tag, error) {
	loadSupportedLocales()
	loc := strings.ReplaceAll(strings.TrimSpace(locale), "_", "-")
	tag, err := language.Parse(loc)
	if err != nil {
		return language.Tag{}, core.Wrap(core.KindValidation, err, "invalid collation locale %q", locale)
	}
	canon := tag.String()
	base, _ := tag.Base()
	if supportedExact[canon] || supportedBase[base.String()] || supportedBase[strings.Split(canon, "-")[0]] {
		return tag, nil
	}
	return language.Tag{}, core.Newf(core.KindValidation, "unsupported collation locale %q (supported base languages: %s)", locale, strings.Join(SupportedLocales(), ", "))
}

type collatorKey struct {
	locale          string
	strength        int
	caseLevel       bool
	numericOrdering bool
	alternate       string
	backwards       bool
}

type collatorEntry struct {
	mu  sync.Mutex
	col *collate.Collator
}

var (
	collatorCache sync.Map // collatorKey -> *collatorEntry
)

func buildCollator(c Collation) (*collatorEntry, error) {
	cc := c.normalize()
	if cc.IsSimple() {
		return nil, nil
	}
	if err := cc.Validate(); err != nil {
		return nil, err
	}
	key := collatorKey{
		locale:          cc.Locale,
		strength:        cc.Strength,
		caseLevel:       cc.CaseLevel,
		numericOrdering: cc.NumericOrdering,
		alternate:       cc.Alternate,
		backwards:       cc.Backwards,
	}
	if v, ok := collatorCache.Load(key); ok {
		return v.(*collatorEntry), nil
	}
	base := strings.ReplaceAll(strings.TrimSpace(cc.Locale), "_", "-")
	ks := "level3"
	switch cc.Strength {
	case 1:
		ks = "level1"
	case 2:
		ks = "level2"
	case 3:
		ks = "level3"
	case 4:
		ks = "level4"
	case 5:
		ks = "identic"
	}
	var ext strings.Builder
	ext.WriteString("-u-ks-")
	ext.WriteString(ks)
	if cc.CaseLevel {
		ext.WriteString("-kc-true")
	}
	if cc.NumericOrdering {
		ext.WriteString("-kn-true")
	}
	if cc.Backwards {
		ext.WriteString("-kb-true")
	}
	if cc.Alternate == "shifted" {
		ext.WriteString("-ka-shifted")
	}
	tagStr := base + ext.String()
	tag, err := language.Parse(tagStr)
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "construct collation locale tag %q", tagStr)
	}
	col := collate.New(tag, collate.OptionsFromTag(tag))
	entry := &collatorEntry{col: col}
	if actual, loaded := collatorCache.LoadOrStore(key, entry); loaded {
		return actual.(*collatorEntry), nil
	}
	return entry, nil
}

func (c Collation) preNormalize(s string) string {
	if c.Normalization && !c.IsSimple() {
		return norm.NFKC.String(s)
	}
	return s
}

// SortKey returns a deterministic, comparable sort key for s under c. For the
// simple/zero collation it is the raw UTF-8 bytes; otherwise it is the x/text
// collation key. Invalid collation options fall back to binary order (call
// Validate/Parse first for error reporting).
func (c Collation) SortKey(s string) []byte {
	cc := c.normalize()
	if cc.IsSimple() {
		return append([]byte(nil), []byte(s)...)
	}
	entry, err := buildCollator(cc)
	if err != nil || entry == nil {
		return append([]byte(nil), []byte(s)...)
	}
	entry.mu.Lock()
	var buf collate.Buffer
	key := entry.col.KeyFromString(&buf, cc.preNormalize(s))
	entry.mu.Unlock()
	return append([]byte(nil), key...)
}

// Key is an alias for SortKey used by index key encoders.
func (c Collation) Key(s string) []byte { return c.SortKey(s) }

// CompareString compares two strings under the collation (-1, 0, +1).
func (c Collation) CompareString(a, b string) int {
	cc := c.normalize()
	if cc.IsSimple() {
		return strings.Compare(a, b)
	}
	entry, err := buildCollator(cc)
	if err != nil || entry == nil {
		return strings.Compare(a, b)
	}
	entry.mu.Lock()
	cmp := entry.col.CompareString(cc.preNormalize(a), cc.preNormalize(b))
	entry.mu.Unlock()
	return cmp
}

// Equal reports whether a and b are equal under the collation.
func (c Collation) Equal(a, b string) bool { return c.CompareString(a, b) == 0 }

// Less reports whether a sorts before b under the collation.
func (c Collation) Less(a, b string) bool { return c.CompareString(a, b) < 0 }

// Hash returns a stable 64-bit FNV-1a hash of the sort key, suitable for
// grouping/distinct hash tables (equal strings under the collation collide by
// construction).
func (c Collation) Hash(s string) uint64 {
	key := c.SortKey(s)
	var h uint64 = 14695981039346656037
	for _, b := range key {
		h ^= uint64(b)
		h *= 1099511628211
	}
	return h
}

// Compare compares two strings under c (-1, 0, +1).
func Compare(a, b string, c Collation) int { return c.CompareString(a, b) }

// Equal compares two strings under c.
func Equal(a, b string, c Collation) bool { return c.CompareString(a, b) == 0 }

// EncodeStringKey returns the index-key bytes for a string field under c.
// Equal strings under the collation produce identical bytes; byte comparison of
// keys matches Compare (unique/equality/range index semantics).
func EncodeStringKey(c Collation, s string) []byte { return c.SortKey(s) }

// CompareKeys compares two encoded string keys consistently with Compare.
func CompareKeys(a, b []byte) int { return bytes.Compare(a, b) }

// EqualKeys reports whether two encoded keys are equal.
func EqualKeys(a, b []byte) bool { return bytes.Equal(a, b) }

// String returns a compact human-readable spec description.
func (c Collation) String() string {
	cc := c.normalize()
	if cc.IsSimple() {
		return "simple"
	}
	return fmt.Sprintf("locale=%s strength=%d caseLevel=%v numeric=%v alternate=%s backwards=%v",
		cc.Locale, cc.Strength, cc.CaseLevel, cc.NumericOrdering, cc.Alternate, cc.Backwards)
}
