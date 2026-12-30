package mkddb

import (
	"regexp"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

type regexpCacheEntry struct {
	re  *regexp.Regexp
	err error
}

var sqlRegexpCache sync.Map

func sqlRegexpDefaultCaseSensitive(coll string, binaryArg bool) bool {
	if binaryArg {
		return true
	}
	coll = strings.TrimSpace(coll)
	if coll == "" {
		coll = "utf8mb4_general_ci"
	}
	return isBinaryCollation(coll) || isCaseSensitiveCollation(coll)
}

func regexpSyntaxError(pattern, detail string) error {
	low := strings.ToLower(detail)
	switch {
	case strings.Contains(low, "missing closing )"):
		return &mysqlDiagnosticError{code: 3691, state: "HY000", message: "Mismatched parenthesis in regular expression."}
	case strings.Contains(low, "missing closing ]"):
		return &mysqlDiagnosticError{code: 3696, state: "HY000", message: "The regular expression contains an unclosed bracket expression."}
	case strings.Contains(low, "invalid repeat count"):
		// Distinguish {min,max} with max < min from other repeat errors.
		reRepeat := regexp.MustCompile(`\{(\d+),(\d+)\}`)
		for _, m := range reRepeat.FindAllStringSubmatch(pattern, -1) {
			lo, _ := strconv.Atoi(m[1])
			hi, _ := strconv.Atoi(m[2])
			if hi < lo {
				return &mysqlDiagnosticError{code: 3693, state: "HY000", message: "The maximum is less than the minumum in a {min,max} interval."}
			}
		}
		pos := 1
		if idx := strings.Index(pattern, "{"); idx >= 0 {
			pos = utf8.RuneCountInString(pattern[:idx]) + 1
		}
		return &mysqlDiagnosticError{code: 3688, state: "HY000", message: "Syntax error in regular expression on line 1, character " + strconv.Itoa(pos) + "."}
	case strings.Contains(low, "missing argument to repetition operator"):
		pos := 1
		for i, r := range pattern {
			if strings.ContainsRune("*+?", r) {
				pos = utf8.RuneCountInString(pattern[:i]) + 1
				break
			}
		}
		return &mysqlDiagnosticError{code: 3688, state: "HY000", message: "Syntax error in regular expression on line 1, character " + strconv.Itoa(pos) + "."}
	default:
		pos := 1
		if idx := strings.Index(detail, "at position"); idx >= 0 {
			if n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(detail[idx:], "at position"))); err == nil && n > 0 {
				pos = n
			}
		}
		return &mysqlDiagnosticError{code: 3688, state: "HY000", message: "Syntax error in regular expression on line 1, character " + strconv.Itoa(pos) + "."}
	}
}

func parseRegexpMatchType(matchType, fn string) (caseSet bool, caseInsensitive bool, multiline bool, dotAll bool, err error) {
	for _, r := range matchType {
		switch r {
		case 'c':
			caseSet = true
			caseInsensitive = false
		case 'i':
			caseSet = true
			caseInsensitive = true
		case 'm':
			multiline = true
		case 'n':
			dotAll = true
		case 'u':
			// ICU's Unix-only line ending mode: accepted; RE2 line handling
			// already uses \n only.
		default:
			return false, false, false, false, &mysqlDiagnosticError{code: 1210, state: "HY000", message: "Incorrect arguments to " + fn}
		}
	}
	return caseSet, caseInsensitive, multiline, dotAll, nil
}

func compileSQLRegexp(fn, pattern, matchType, coll string, binaryArg bool) (*regexp.Regexp, error) {
	caseSet, caseInsensitive, multiline, dotAll, err := parseRegexpMatchType(matchType, fn)
	if err != nil {
		return nil, err
	}
	if !caseSet {
		caseInsensitive = !sqlRegexpDefaultCaseSensitive(coll, binaryArg)
	}
	prefix := ""
	if caseInsensitive {
		prefix += "(?i)"
	}
	if multiline {
		prefix += "(?m)"
	}
	if dotAll {
		prefix += "(?s)"
	}
	key := prefix + "\x00" + pattern
	if v, ok := sqlRegexpCache.Load(key); ok {
		e := v.(regexpCacheEntry)
		return e.re, e.err
	}
	re, cerr := regexp.Compile(prefix + pattern)
	var entry regexpCacheEntry
	if cerr != nil {
		entry.err = regexpSyntaxError(pattern, cerr.Error())
	} else {
		entry.re = re
	}
	sqlRegexpCache.Store(key, entry)
	return entry.re, entry.err
}

func regexpValueBinary(v any) bool {
	_, ok := v.([]byte)
	return ok
}

func regexpRunePositionToByteOffset(s string, pos int) (int, bool) {
	if pos <= 1 {
		return 0, true
	}
	n := 1
	for i := range s {
		if n == pos {
			return i, true
		}
		n++
	}
	return 0, false
}

// regexpMatchIndices finds the occurrence-th match in s starting at the 1-based
// character position pos. Returns byte offsets [start,end] and submatch pairs.
func regexpMatchIndices(re *regexp.Regexp, s string, pos, occurrence int) ([]int, bool) {
	if occurrence < 1 {
		occurrence = 1
	}
	off, ok := regexpRunePositionToByteOffset(s, pos)
	if !ok {
		return nil, false
	}
	ms := re.FindAllStringSubmatchIndex(s[off:], occurrence)
	if len(ms) < occurrence {
		return nil, false
	}
	m := ms[occurrence-1]
	out := make([]int, len(m))
	for i, idx := range m {
		if idx < 0 {
			out[i] = -1
		} else {
			out[i] = idx + off
		}
	}
	return out, true
}

func regexpCharPos(s string, byteOff int) int64 {
	if byteOff < 0 {
		return 0
	}
	if byteOff > len(s) {
		byteOff = len(s)
	}
	return int64(utf8.RuneCountInString(s[:byteOff]) + 1)
}

// expandRegexpReplacement implements MySQL ICU-style replacement strings:
// $N numeric capture references and backslash escapes; a lone $ is literal.
func expandRegexpReplacement(re *regexp.Regexp, s string, m []int, repl string) string {
	if len(repl) == 0 {
		return ""
	}
	nGroups := re.NumSubexp()
	var b strings.Builder
	for i := 0; i < len(repl); {
		c := repl[i]
		if c == '\\' && i+1 < len(repl) {
			b.WriteByte(repl[i+1])
			i += 2
			continue
		}
		if c == '$' && i+1 < len(repl) && repl[i+1] >= '0' && repl[i+1] <= '9' {
			j := i + 1
			for j < len(repl) && repl[j] >= '0' && repl[j] <= '9' {
				j++
			}
			g, _ := strconv.Atoi(repl[i+1 : j])
			if g >= 0 && g <= nGroups && 2*g+1 < len(m) && m[2*g] >= 0 && m[2*g+1] >= 0 {
				b.WriteString(s[m[2*g]:m[2*g+1]])
			}
			i = j
			continue
		}
		b.WriteByte(c)
		i++
	}
	return b.String()
}

func sqlRegexpLike(subject, pattern, matchType, coll string, binaryArg bool) (any, error) {
	re, err := compileSQLRegexp("regexp_like", pattern, matchType, coll, binaryArg)
	if err != nil {
		return nil, err
	}
	return re.MatchString(subject), nil
}

func sqlRegexpSubstr(subject, pattern string, pos, occurrence int64, matchType, coll string, binaryArg bool) (any, error) {
	if pos <= 0 || occurrence < 0 {
		return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_substr'"}
	}
	re, err := compileSQLRegexp("regexp_substr", pattern, matchType, coll, binaryArg)
	if err != nil {
		return nil, err
	}
	m, ok := regexpMatchIndices(re, subject, int(pos), int(occurrence))
	if !ok {
		return nil, nil
	}
	return subject[m[0]:m[1]], nil
}

func sqlRegexpInstr(subject, pattern string, pos, occurrence, returnOption int64, matchType, coll string, binaryArg bool) (any, error) {
	if pos <= 0 || occurrence < 0 || returnOption < 0 {
		return nil, &mysqlDiagnosticError{code: 3686, state: "HY000", message: "Index out of bounds in regular expression search."}
	}
	re, err := compileSQLRegexp("regexp_instr", pattern, matchType, coll, binaryArg)
	if err != nil {
		return nil, err
	}
	m, ok := regexpMatchIndices(re, subject, int(pos), int(occurrence))
	if !ok {
		return int64(0), nil
	}
	if returnOption != 0 {
		return regexpCharPos(subject, m[1]), nil
	}
	return regexpCharPos(subject, m[0]), nil
}

func sqlRegexpReplace(subject, pattern, repl string, pos, occurrence int64, matchType, coll string, binaryArg bool) (string, error) {
	if pos <= 0 || occurrence < 0 {
		return "", &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_replace'"}
	}
	re, err := compileSQLRegexp("regexp_replace", pattern, matchType, coll, binaryArg)
	if err != nil {
		return "", err
	}
	off, ok := regexpRunePositionToByteOffset(subject, int(pos))
	if !ok {
		return subject, nil
	}
	prefix, tail := subject[:off], subject[off:]
	ms := re.FindAllStringSubmatchIndex(tail, -1)
	if len(ms) == 0 {
		return subject, nil
	}
	var b strings.Builder
	b.WriteString(prefix)
	last := 0
	for idx, m := range ms {
		occ := idx + 1
		if occurrence > 0 && int64(occ) != occurrence {
			continue
		}
		b.WriteString(tail[last:m[0]])
		b.WriteString(expandRegexpReplacement(re, tail, m, repl))
		last = m[1]
	}
	b.WriteString(tail[last:])
	return b.String(), nil
}
