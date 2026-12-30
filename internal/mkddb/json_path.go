package mkddb

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

type jsonPathKind byte

const (
	jpKey jsonPathKind = iota
	jpIndex
	jpLast
	jpWildcard
	jpRecursive
)

type jsonPathStep struct {
	kind jsonPathKind
	key  string
	idx  int
}

func jsonPathError(path string, pos int) error {
	return &mysqlDiagnosticError{code: 3143, state: "42000", message: fmt.Sprintf("Invalid JSON path expression. The error is around character position %d.", pos)}
}

// jsonParsePath parses a MySQL JSON path expression.
func jsonParsePath(path string) ([]jsonPathStep, error) {
	if path == "" {
		return nil, jsonPathError(path, 0)
	}
	if path[0] != '$' {
		return nil, jsonPathError(path, 1)
	}
	i := 1
	var steps []jsonPathStep
	for i < len(path) {
		switch path[i] {
		case '.':
			i++
			if i < len(path) && path[i] == '*' {
				if i+1 < len(path) && path[i+1] == '*' {
					steps = append(steps, jsonPathStep{kind: jpRecursive})
					i += 2
					continue
				}
				steps = append(steps, jsonPathStep{kind: jpWildcard})
				i++
				continue
			}
			if i < len(path) && path[i] == '"' {
				i++
				var sb strings.Builder
				closed := false
				for i < len(path) {
					c := path[i]
					if c == '\\' && i+1 < len(path) {
						sb.WriteByte(path[i+1])
						i += 2
						continue
					}
					if c == '"' {
						i++
						closed = true
						break
					}
					sb.WriteByte(c)
					i++
				}
				if !closed {
					return nil, jsonPathError(path, i)
				}
				steps = append(steps, jsonPathStep{kind: jpKey, key: sb.String()})
				continue
			}
			start := i
			for i < len(path) && path[i] != '.' && path[i] != '[' && path[i] != '*' {
				i++
			}
			if i == start {
				return nil, jsonPathError(path, i)
			}
			steps = append(steps, jsonPathStep{kind: jpKey, key: path[start:i]})
		case '[':
			start := i
			end := strings.IndexByte(path[i:], ']')
			if end < 0 {
				return nil, jsonPathError(path, len(path))
			}
			inner := strings.TrimSpace(path[i+1 : i+end])
			i += end + 1
			if inner == "*" {
				steps = append(steps, jsonPathStep{kind: jpWildcard})
				continue
			}
			if strings.EqualFold(inner, "last") {
				steps = append(steps, jsonPathStep{kind: jpLast, idx: 0})
				continue
			}
			if len(inner) >= 5 && strings.EqualFold(inner[:4], "last") {
				restSel := strings.TrimSpace(inner[4:])
				if strings.HasPrefix(restSel, "-") {
					off, err := strconv.Atoi(strings.TrimSpace(restSel[1:]))
					if err == nil && off >= 0 {
						steps = append(steps, jsonPathStep{kind: jpLast, idx: off})
						continue
					}
				}
			}
			idx, err := strconv.Atoi(inner)
			if err != nil || idx < 0 {
				return nil, jsonPathError(path, start+1)
			}
			steps = append(steps, jsonPathStep{kind: jpIndex, idx: idx})
		case '*':
			if i+1 < len(path) && path[i+1] == '*' {
				steps = append(steps, jsonPathStep{kind: jpRecursive})
				i += 2
				continue
			}
			return nil, jsonPathError(path, i)
		default:
			return nil, jsonPathError(path, i)
		}
	}
	return steps, nil
}

func jsonSortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if len(keys[i]) != len(keys[j]) {
			return len(keys[i]) < len(keys[j])
		}
		return keys[i] < keys[j]
	})
	return keys
}

// jsonApplyPath returns all values matched by steps (wildcards produce many).
func jsonApplyPath(cur any, steps []jsonPathStep) []any {
	if len(steps) == 0 {
		return []any{cur}
	}
	st := steps[0]
	rest := steps[1:]
	switch st.kind {
	case jpKey:
		m, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		v, ok := m[st.key]
		if !ok {
			return nil
		}
		return jsonApplyPath(v, rest)
	case jpIndex:
		arr, ok := cur.([]any)
		if !ok || st.idx < 0 || st.idx >= len(arr) {
			return nil
		}
		return jsonApplyPath(arr[st.idx], rest)
	case jpLast:
		arr, ok := cur.([]any)
		if !ok {
			return nil
		}
		idx := len(arr) - 1 - st.idx
		if idx < 0 || idx >= len(arr) {
			return nil
		}
		return jsonApplyPath(arr[idx], rest)
	case jpWildcard:
		var out []any
		switch x := cur.(type) {
		case []any:
			for _, v := range x {
				out = append(out, jsonApplyPath(v, rest)...)
			}
		case map[string]any:
			for _, k := range jsonSortedKeys(x) {
				out = append(out, jsonApplyPath(x[k], rest)...)
			}
		}
		return out
	case jpRecursive:
		var out []any
		out = append(out, jsonApplyPath(cur, rest)...)
		switch x := cur.(type) {
		case []any:
			for _, v := range x {
				out = append(out, jsonApplyPath(v, steps)...)
			}
		case map[string]any:
			for _, k := range jsonSortedKeys(x) {
				out = append(out, jsonApplyPath(x[k], steps)...)
			}
		}
		return out
	}
	return nil
}

func jsonStepsHaveWildcard(steps []jsonPathStep) bool {
	for _, s := range steps {
		if s.kind == jpWildcard || s.kind == jpRecursive {
			return true
		}
	}
	return false
}

func jsonUnmarshalAny(s string) (any, bool) {
	cur, err := jsonParseText(s)
	if err != nil {
		return nil, false
	}
	return cur, true
}

func jsonExtractValue(doc any, path string) (any, bool, bool) {
	steps, err := jsonParsePath(path)
	if err != nil {
		return nil, false, false
	}
	vals := jsonApplyPath(doc, steps)
	if len(vals) == 0 {
		return nil, false, jsonStepsHaveWildcard(steps)
	}
	if jsonStepsHaveWildcard(steps) || len(vals) > 1 {
		return vals, true, true
	}
	return vals[0], true, false
}

func jsonExtractSQL(doc string, path string) (any, bool) {
	cur, ok := jsonUnmarshalAny(doc)
	if !ok {
		return nil, false
	}
	if path == "$" {
		return cur, true
	}
	v, matched, _ := jsonExtractValue(cur, path)
	if !matched {
		return nil, false
	}
	return v, true
}

// jsonExtractChecked validates the document and path arguments (returning
// MySQL 3141/3143 errors) and extracts the selected value.
func jsonExtractChecked(doc, path, funcName string, docArg, pathArg int) (any, bool, error) {
	cur, err := parseJSONDocArg(doc, funcName, docArg)
	if err != nil {
		return nil, false, err
	}
	steps, err := jsonParsePath(path)
	if err != nil {
		return nil, false, err
	}
	if path == "$" {
		return cur, true, nil
	}
	vals := jsonApplyPath(cur, steps)
	if len(vals) == 0 {
		return nil, false, nil
	}
	if jsonStepsHaveWildcard(steps) || len(vals) > 1 {
		return vals, true, nil
	}
	return vals[0], true, nil
}

func jsonPathExists(doc string, path string) bool {
	cur, ok := jsonUnmarshalAny(doc)
	if !ok {
		return false
	}
	steps, err := jsonParsePath(path)
	if err != nil {
		return false
	}
	vals := jsonApplyPath(cur, steps)
	return len(vals) > 0
}

// jsonMarshalMySQL renders a JSON value with MySQL's canonical formatting:
// object keys sorted by (length, bytes) and ", "/": " separators.
func jsonMarshalMySQL(v any) string {
	var b strings.Builder
	jsonWriteMySQL(&b, v)
	return b.String()
}

func jsonWriteMySQL(b *strings.Builder, v any) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		if x {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case string:
		jsonWriteString(b, x)
	case float64:
		b.WriteString(jsonWriteFloatMySQL(x))
	case float32:
		jsonWriteMySQL(b, float64(x))
	case jsonDecimal:
		b.WriteString(string(x))
	case Decimal:
		b.WriteString(x.String())
	case json.Number:
		b.WriteString(jsonNormalizeNumberText(x.String()))
	case uint64:
		b.WriteString(strconv.FormatUint(x, 10))
	case uint:
		b.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint32:
		b.WriteString(strconv.FormatUint(uint64(x), 10))
	case int16:
		b.WriteString(strconv.FormatInt(int64(x), 10))
	case int8:
		b.WriteString(strconv.FormatInt(int64(x), 10))
	case int32:
		b.WriteString(strconv.FormatInt(int64(x), 10))
	case int64:
		b.WriteString(strconv.FormatInt(x, 10))
	case int:
		b.WriteString(strconv.Itoa(x))
	case []any:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteString(", ")
			}
			jsonWriteMySQL(b, e)
		}
		b.WriteByte(']')
	case map[string]any:
		b.WriteByte('{')
		keys := jsonSortedKeys(x)
		for i, k := range keys {
			if i > 0 {
				b.WriteString(", ")
			}
			jsonWriteString(b, k)
			b.WriteString(": ")
			jsonWriteMySQL(b, x[k])
		}
		b.WriteByte('}')
	default:
		b.WriteString(fmt.Sprint(v))
	}
}

func jsonWriteString(b *strings.Builder, s string) {
	b.WriteByte('"')
	for len(s) > 0 {
		r, size := utf8.DecodeRuneInString(s)
		if r == utf8.RuneError && size == 1 {
			fmt.Fprintf(b, "\\u%04x", s[0])
			s = s[1:]
			continue
		}
		s = s[size:]
		switch r {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		default:
			if r < 0x20 {
				fmt.Fprintf(b, "\\u%04x", r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
}

func jsonAppendValue(existing, val any) []any {
	if arr, ok := existing.([]any); ok {
		return append(arr, val)
	}
	return []any{existing, val}
}

// jsonMutateSteps applies a JSON_SET/INSERT/REPLACE/REMOVE/APPEND/ARRAY_INSERT
// mutation at the given path steps. Missing intermediate containers are never
// auto-created (matching MySQL).
func jsonMutateSteps(cur any, steps []jsonPathStep, val any, mode string) (any, bool, error) {
	if len(steps) == 0 {
		switch mode {
		case "remove":
			return nil, true, nil
		case "append", "array_append":
			return jsonAppendValue(cur, val), true, nil
		case "array_insert":
			return cur, false, nil
		case "insert":
			if cur == nil {
				return val, true, nil
			}
			return cur, false, nil
		default: // set, replace
			return val, true, nil
		}
	}
	st := steps[0]
	if st.kind == jpWildcard || st.kind == jpRecursive {
		return cur, false, &mysqlDiagnosticError{code: 3149, state: "22032", message: "In this situation, path expressions may not contain the * and ** tokens."}
	}
	rest := steps[1:]
	switch st.kind {
	case jpKey:
		m, ok := cur.(map[string]any)
		if !ok {
			return cur, false, nil
		}
		existing, exists := m[st.key]
		if len(rest) == 0 {
			switch mode {
			case "set":
				m[st.key] = val
				return m, true, nil
			case "insert":
				if !exists {
					m[st.key] = val
					return m, true, nil
				}
				return m, false, nil
			case "replace":
				if exists {
					m[st.key] = val
					return m, true, nil
				}
				return m, false, nil
			case "remove":
				if exists {
					delete(m, st.key)
					return m, true, nil
				}
				return m, false, nil
			case "append", "array_append":
				if exists {
					m[st.key] = jsonAppendValue(existing, val)
					return m, true, nil
				}
				return m, false, nil
			default:
				return m, false, nil
			}
		}
		if !exists {
			return m, false, nil
		}
		newChild, changed, err := jsonMutateSteps(existing, rest, val, mode)
		if err != nil {
			return m, false, err
		}
		if changed {
			m[st.key] = newChild
		}
		return m, changed, nil
	case jpIndex, jpLast:
		arr, ok := cur.([]any)
		if !ok {
			return cur, false, nil
		}
		idx := st.idx
		if st.kind == jpLast {
			idx = len(arr) - 1 - st.idx
			if idx < 0 {
				if len(rest) == 0 {
					switch mode {
					case "set", "insert", "array_insert":
						return append([]any{val}, arr...), true, nil
					}
				}
				return cur, false, nil
			}
		}
		if len(rest) == 0 {
			switch mode {
			case "set":
				if idx < len(arr) {
					arr[idx] = val
				} else {
					arr = append(arr, val)
				}
				return arr, true, nil
			case "insert":
				if idx >= len(arr) {
					arr = append(arr, val)
					return arr, true, nil
				}
				return arr, false, nil
			case "replace":
				if idx < len(arr) {
					arr[idx] = val
					return arr, true, nil
				}
				return arr, false, nil
			case "remove":
				if idx < len(arr) {
					arr = append(arr[:idx], arr[idx+1:]...)
					return arr, true, nil
				}
				return arr, false, nil
			case "append", "array_append":
				if idx < len(arr) {
					arr[idx] = jsonAppendValue(arr[idx], val)
					return arr, true, nil
				}
				return arr, false, nil
			case "array_insert":
				if idx > len(arr) {
					idx = len(arr)
				}
				arr = append(arr, nil)
				copy(arr[idx+1:], arr[idx:])
				arr[idx] = val
				return arr, true, nil
			default:
				return arr, false, nil
			}
		}
		if idx >= len(arr) {
			return arr, false, nil
		}
		newChild, changed, err := jsonMutateSteps(arr[idx], rest, val, mode)
		if err != nil {
			return arr, false, err
		}
		if changed {
			arr[idx] = newChild
		}
		return arr, changed, nil
	}
	return cur, false, nil
}

func jsonMutateSQLValue(doc any, path string, val any, mode string) (any, bool, error) {
	steps, err := jsonParsePath(path)
	if err != nil {
		return doc, false, err
	}
	return jsonMutateSteps(doc, steps, val, mode)
}
