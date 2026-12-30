package mkddb

import (
	"bytes"
	"fmt"
	"strings"
	"unicode"

	"world.local/playground/internal/mkddb/query"
)

type collationInfo struct {
	Name    string
	Charset string
	ID      int
	Default bool
	NoPad   bool
}

var (
	collationInfoByName = map[string]collationInfo{}
	knownCollations     = map[string]int{}
	charsetInfoByName   = map[string]mysqlCharsetDef{}
)

func init() {
	for _, d := range mysqlCollationDefs {
		info := collationInfo{Name: d.Name, Charset: d.Charset, ID: d.ID, Default: d.Default, NoPad: d.NoPad}
		collationInfoByName[d.Name] = info
		knownCollations[d.Name] = d.ID
	}
	for _, c := range mysqlCharsetDefs {
		charsetInfoByName[c.Name] = c
	}
}

func canonicalCollationAlias(c string) string {
	if c == "utf8" {
		return "utf8mb3_general_ci"
	}
	if strings.HasPrefix(c, "utf8_") {
		if _, ok := collationInfoByName[c]; !ok {
			if alt := "utf8mb3_" + strings.TrimPrefix(c, "utf8_"); collationInfoByName[alt].Name != "" {
				return alt
			}
		}
	}
	return c
}

func lookupCollationInfo(c string) (collationInfo, bool) {
	c = strings.ToLower(strings.TrimSpace(strings.Trim(c, "'\"`")))
	c = canonicalCollationAlias(c)
	info, ok := collationInfoByName[c]
	return info, ok
}

// normalizeCollation canonicalizes a collation name (or charset alias).
func normalizeCollation(raw string) (string, error) {
	c := strings.ToLower(strings.TrimSpace(strings.Trim(raw, "'\"`")))
	if c == "" {
		return "utf8mb4_general_ci", nil
	}
	if _, ok := charsetInfoByName[c]; ok || c == "utf8" {
		return defaultCollationForCharset(c), nil
	}
	c = canonicalCollationAlias(c)
	if _, ok := collationInfoByName[c]; !ok {
		return "", &mysqlDiagnosticError{code: 1273, state: "HY000", message: fmt.Sprintf("Unknown collation: '%s'", c)}
	}
	return c, nil
}

// normalizeCharset validates a MySQL character set name (and aliases).
func normalizeCharset(raw string) (string, error) {
	c := strings.ToLower(strings.TrimSpace(strings.Trim(raw, "'\"`")))
	if c == "utf8" {
		c = "utf8mb3"
	}
	if _, ok := charsetInfoByName[c]; !ok {
		return "", &mysqlDiagnosticError{code: 1115, state: "42000", message: fmt.Sprintf("Unknown character set: '%s'", c)}
	}
	return c, nil
}

func charsetOfCollation(c string) string {
	if info, ok := lookupCollationInfo(c); ok {
		return info.Charset
	}
	if c == "" {
		return "utf8mb4"
	}
	if i := strings.IndexByte(c, '_'); i > 0 {
		return c[:i]
	}
	return c
}

func defaultCollationForCharset(cs string) string {
	c := strings.ToLower(strings.TrimSpace(strings.Trim(cs, "'\"`")))
	switch c {
	case "", "utf8mb4":
		return "utf8mb4_general_ci"
	case "utf8", "utf8mb3":
		return "utf8mb3_general_ci"
	case "latin1":
		return "latin1_swedish_ci"
	case "ascii":
		return "ascii_general_ci"
	case "binary":
		return "binary"
	}
	if info, ok := charsetInfoByName[c]; ok {
		return info.DefaultCollation
	}
	return "utf8mb4_general_ci"
}

func isBinaryCollation(c string) bool {
	c = canonicalCollationAlias(strings.ToLower(strings.TrimSpace(c)))
	return c == "binary" || strings.HasSuffix(c, "_bin")
}

func isNoPadCollation(c string) bool {
	c = canonicalCollationAlias(strings.ToLower(strings.TrimSpace(c)))
	if info, ok := collationInfoByName[c]; ok {
		return info.NoPad
	}
	return strings.HasPrefix(c, "utf8mb4_0900_")
}

func isCaseSensitiveCollation(c string) bool {
	c = canonicalCollationAlias(strings.ToLower(strings.TrimSpace(c)))
	return c == "binary" || strings.HasSuffix(c, "_bin") || strings.HasSuffix(c, "_cs")
}

func isAccentInsensitiveCollation(c string) bool {
	c = canonicalCollationAlias(strings.ToLower(strings.TrimSpace(c)))
	if isBinaryCollation(c) || isCaseSensitiveCollation(c) {
		return false
	}
	if strings.HasPrefix(c, "latin1_") {
		return strings.HasSuffix(c, "_ci")
	}
	if strings.HasPrefix(c, "ascii_") {
		return false
	}
	unicodeFamily := strings.HasPrefix(c, "utf8") || strings.HasPrefix(c, "utf16") || strings.HasPrefix(c, "utf32") || strings.HasPrefix(c, "ucs2")
	if !unicodeFamily {
		return false
	}
	if strings.Contains(c, "_0900_") {
		return strings.Contains(c, "_ai_ci")
	}
	return strings.HasSuffix(c, "_general_ci") || strings.Contains(c, "_unicode_") || strings.HasSuffix(c, "_unicode_ci")
}

// foldDiacritics strips common Latin accents and combining marks so
// unicode_ci/0900_ai_ci comparisons behave accent-insensitively.
func foldDiacritics(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		if mapped, ok := latinFold[r]; ok {
			b.WriteRune(mapped)
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

var latinFold = map[rune]rune{
	'À': 'a', 'Á': 'a', 'Â': 'a', 'Ã': 'a', 'Ä': 'a', 'Å': 'a', 'Æ': 'a',
	'Ç': 'c', 'È': 'e', 'É': 'e', 'Ê': 'e', 'Ë': 'e', 'Ì': 'i', 'Í': 'i',
	'Î': 'i', 'Ï': 'i', 'Ð': 'd', 'Ñ': 'n', 'Ò': 'o', 'Ó': 'o', 'Ô': 'o',
	'Õ': 'o', 'Ö': 'o', 'Ø': 'o', 'Ù': 'u', 'Ú': 'u', 'Û': 'u', 'Ü': 'u',
	'Ý': 'y', 'à': 'a', 'á': 'a', 'â': 'a', 'ã': 'a',
	'ä': 'a', 'å': 'a', 'æ': 'a', 'ç': 'c', 'è': 'e', 'é': 'e', 'ê': 'e',
	'ë': 'e', 'ì': 'i', 'í': 'i', 'î': 'i', 'ï': 'i', 'ð': 'd', 'ñ': 'n',
	'ò': 'o', 'ó': 'o', 'ô': 'o', 'õ': 'o', 'ö': 'o', 'ø': 'o', 'ù': 'u',
	'ú': 'u', 'û': 'u', 'ü': 'u', 'ý': 'y', 'ÿ': 'y',
}

func foldForCollation(s, coll string) string {
	if isBinaryCollation(coll) {
		return s
	}
	if isAccentInsensitiveCollation(coll) {
		s = foldDiacritics(s)
	}
	if !isCaseSensitiveCollation(coll) {
		s = strings.ToLower(s)
	}
	return s
}

// compareStringsCollated compares two strings under a MySQL collation name.
func is0900Collation(c string) bool {
	c = canonicalCollationAlias(strings.ToLower(strings.TrimSpace(c)))
	return strings.HasPrefix(c, "utf8mb4_0900_")
}

// collationLevels splits a string into UCA-style comparison levels:
// primary (base letters), secondary (accents), tertiary (case).
func collationLevels(s string) (string, string, string) {
	var primary, secondary, tertiary strings.Builder
	for _, r := range s {
		lower := unicode.ToLower(r)
		base := foldDiacritics(string(lower))
		primary.WriteString(base)
		accented := base != string(lower)
		if accented {
			secondary.WriteByte(1)
		} else {
			secondary.WriteByte(0)
		}
		if unicode.IsUpper(r) {
			tertiary.WriteByte(1)
		} else {
			tertiary.WriteByte(0)
		}
	}
	return primary.String(), secondary.String(), tertiary.String()
}

// fastASCIICollation reports whether ASCII string comparison under coll is
// equivalent to case folding plus optional trailing-space trimming.
func fastASCIICollation(coll string) (caseInsensitive, pad bool, ok bool) {
	c := canonicalCollationAlias(strings.ToLower(strings.TrimSpace(coll)))
	if c == "" {
		c = "utf8mb4_general_ci"
	}
	switch c {
	case "utf8mb4_general_ci", "utf8mb3_general_ci", "utf8_general_ci", "ascii_general_ci":
		return true, true, true
	case "binary", "utf8mb4_bin", "utf8mb3_bin", "utf8_bin", "ascii_bin", "latin1_bin",
		"utf8mb4_0900_bin", "utf8mb4_0900_as_cs":
		return false, !isNoPadCollation(c), true
	}
	return false, false, false
}

func asciiFoldCompare(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		ca, cb := asciiFoldByte(a[i]), asciiFoldByte(b[i])
		if ca != cb {
			if ca < cb {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	}
	return 0
}

func compareStringsCollated(a, b, coll string) int {
	if isASCIIString(a) && isASCIIString(b) {
		if ci, pad, ok := fastASCIICollation(coll); ok {
			if pad {
				a = strings.TrimRight(a, " ")
				b = strings.TrimRight(b, " ")
			}
			if ci {
				return asciiFoldCompare(a, b)
			}
			return strings.Compare(a, b)
		}
	}
	if p, ok := collationPlanFor(coll); ok && p != nil {
		return compareCollatedPlan(a, b, p)
	}
	if strings.EqualFold(coll, "binary") {
		return strings.Compare(a, b)
	}
	if !isNoPadCollation(coll) {
		a = strings.TrimRight(a, " ")
		b = strings.TrimRight(b, " ")
	}
	if isBinaryCollation(coll) {
		return strings.Compare(a, b)
	}
	if is0900Collation(coll) {
		pa, sa, ta := collationLevels(a)
		pb, sb, tb := collationLevels(b)
		if c := strings.Compare(pa, pb); c != 0 {
			return c
		}
		if !isAccentInsensitiveCollation(coll) {
			if c := strings.Compare(sa, sb); c != 0 {
				return c
			}
		}
		if isCaseSensitiveCollation(coll) {
			if c := strings.Compare(ta, tb); c != 0 {
				return c
			}
		}
		return 0
	}
	a = foldForCollation(a, coll)
	b = foldForCollation(b, coll)
	return strings.Compare(a, b)
}

func compareBytesCollated(a, b []byte, coll string) int {
	if p, ok := collationPlanFor(coll); ok && p != nil {
		switch p.kind {
		case "binary", "binary0900":
			return bytes.Compare(a, b)
		case "latin1_bytes", "ascii_bytes", "charset_bytes", "codepoint_bin":
			if p.pad {
				a = bytes.TrimRight(a, " ")
				b = bytes.TrimRight(b, " ")
			}
			return bytes.Compare(a, b)
		case "tolower":
			if p.pad {
				a = bytes.TrimRight(a, " ")
				b = bytes.TrimRight(b, " ")
			}
			return strings.Compare(strings.ToLower(string(a)), strings.ToLower(string(b)))
		default:
			if p.byteTable != nil || p.charTable != nil || p.kind == "charset_bytes" {
				la := p.weightLevelsBytes(a)
				lb := p.weightLevelsBytes(b)
				for li := 0; li < p.levels; li++ {
					if c := compareWeightSlices(la[li], lb[li]); c != 0 {
						return c
					}
				}
				return 0
			}
			return compareCollatedPlan(string(a), string(b), p)
		}
	}
	if isBinaryCollation(coll) {
		return bytes.Compare(a, b)
	}
	return compareStringsCollated(string(a), string(b), coll)
}

// columnCollation returns the effective collation for a relational column.
func columnCollation(c relColumn) string {
	if c.Collation != "" {
		return c.Collation
	}
	if c.HasType {
		switch c.Type.Kind {
		case TypeBinary, TypeVarBinary, TypeBlob, TypeGeometry:
			return "binary"
		case TypeChar, TypeVarchar, TypeText, TypeEnum, TypeSet:
			return "utf8mb4_general_ci"
		case TypeJSON:
			return "utf8mb4_bin"
		}
	}
	return ""
}

// exprCollationInfo returns the AST-derived collation of an expression and
// whether it was explicitly forced via COLLATE or BINARY.
func (ctx *evalCtx) exprCollationInfo(e query.Expr) (string, bool, error) {
	switch x := e.(type) {
	case *query.CollateExpr:
		c, err := normalizeCollation(x.Collation)
		if err != nil {
			return "", true, err
		}
		return c, true, nil
	case *query.UnaryExpr:
		if x.Op == "BINARY" || x.Op == "BINARY " {
			return "binary", true, nil
		}
		return ctx.exprCollationInfo(x.X)
	case *query.ColumnRef:
		for cur := ctx; cur != nil; cur = cur.outer {
			if cur.row == nil || cur.row.rel == nil {
				continue
			}
			idx, amb, found := findColumnInRel(cur.row.rel, x)
			if amb {
				continue
			}
			if found {
				return columnCollation(cur.row.rel.cols[idx]), false, nil
			}
		}
		// Select aliases may carry a known collation.
		return ctx.sessionCollation(), false, nil
	case *query.FuncCall:
		if len(x.Args) > 0 {
			c, explicit, err := ctx.exprCollationInfo(x.Args[0])
			if err != nil {
				return "", false, err
			}
			if c != "" || explicit {
				return c, explicit, nil
			}
		}
		return ctx.sessionCollation(), false, nil
	case *query.CastExpr:
		if x.Charset != "" {
			cs, err := normalizeCharset(x.Charset)
			if err != nil {
				return "", false, err
			}
			return defaultCollationForCharset(cs), false, nil
		}
		return ctx.sessionCollation(), false, nil
	}
	return ctx.sessionCollation(), false, nil
}

func (ctx *evalCtx) sessionCollation() string {
	if ctx != nil && ctx.db != nil {
		return ctx.db.Collation()
	}
	return "utf8mb4_general_ci"
}

// collationFor combines operand collations using MySQL coercibility: explicit
// COLLATE/BINARY wins; otherwise a column/derived collation wins over the
// session default; otherwise the session collation applies.
func (ctx *evalCtx) collationFor(exprs ...query.Expr) (string, error) {
	var chosen string
	explicitFound := false
	for _, e := range exprs {
		if e == nil {
			continue
		}
		c, explicit, err := ctx.exprCollationInfo(e)
		if err != nil {
			return "", err
		}
		if explicit && !explicitFound {
			chosen = c
			explicitFound = true
			continue
		}
		if explicit {
			continue
		}
		if chosen == "" && c != "" {
			chosen = c
		}
	}
	if chosen == "" {
		// Non-string expressions still use the session collation fallback; it is
		// only consulted when both compared values are strings.
		return ctx.sessionCollation(), nil
	}
	return chosen, nil
}

// compareWithCollation compares two values under an explicit collation.
func compareWithCollation(a, b any, coll string) (int, bool, error) {
	if coll == "" {
		coll = "utf8mb4_general_ci"
	}
	return compareSQLWithCollation(a, b, coll)
}

// likeMatchCollated performs a LIKE match using a MySQL collation's case and
// accent sensitivity rules.
func likeMatchCollated(pattern, s string, esc rune, coll string) bool {
	if p, ok := collationPlanFor(coll); ok && p != nil {
		switch p.kind {
		case "binary", "binary0900", "latin1_bytes", "ascii_bytes", "codepoint_bin", "tolower":
			return likeMatchSQL(pattern, s, esc, false)
		default:
			return likeMatchCollatedWeights(pattern, s, esc, p)
		}
	}
	if isBinaryCollation(coll) || isCaseSensitiveCollation(coll) {
		return likeMatchSQL(pattern, s, esc, false)
	}
	return likeMatchSQL(foldForCollation(pattern, coll), foldForCollation(s, coll), esc, false)
}
