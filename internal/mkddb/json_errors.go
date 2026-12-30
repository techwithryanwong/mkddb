package mkddb

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// jsonTextErrorMessage maps a Go JSON parse failure to MySQL's error text and
// byte position for JSON document arguments.
func jsonTextErrorMessage(doc string) (string, int) {
	if strings.TrimSpace(doc) == "" {
		return "The document is empty.", len(doc)
	}
	dec := json.NewDecoder(strings.NewReader(doc))
	dec.UseNumber()
	var v any
	err := dec.Decode(&v)
	if err != nil {
		if se, ok := err.(*json.SyntaxError); ok {
			pos := int(se.Offset) - 1
			if pos < 0 {
				pos = 0
			}
			return mapGoJSONSyntaxMessage(se.Error()), pos
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return classifyTruncatedJSON(doc)
		}
		return "Invalid value.", 0
	}
	firstEnd := int(dec.InputOffset())
	var extra any
	if err2 := dec.Decode(&extra); err2 == io.EOF {
		return "", 0
	}
	pos := firstEnd
	for pos < len(doc) && isJSONSpace(doc[pos]) {
		pos++
	}
	if pos >= len(doc) {
		pos = len(doc)
	}
	return "The document root must not be followed by other values.", pos
}

func isJSONSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

func mapGoJSONSyntaxMessage(msg string) string {
	switch {
	case strings.Contains(msg, "looking for beginning of object key string"):
		return "Missing a name for object member."
	case strings.Contains(msg, "after object key:value pair"):
		return "Missing a comma or '}' after an object member."
	case strings.Contains(msg, "after object key"):
		return "Missing a colon after a name of object member."
	case strings.Contains(msg, "after array element"):
		return "Missing a comma or ']' after an array element."
	case strings.Contains(msg, "in string escape code"), strings.Contains(msg, "in \\u hexadecimal"):
		return "Invalid escape character in string."
	case strings.Contains(msg, "in string literal"):
		return "Invalid value."
	}
	return "Invalid value."
}

// classifyTruncatedJSON inspects a valid JSON prefix that ended unexpectedly
// and reports what MySQL says was missing at the end.
func classifyTruncatedJSON(doc string) (string, int) {
	n := len(doc)
	end := n
	for end > 0 && isJSONSpace(doc[end-1]) {
		end--
	}
	type frame struct {
		object bool
		state  int
	}
	const (
		objKeyOrEnd = iota
		objKey
		objColon
		objValue
		objCommaOrEnd
		arrValueOrEnd
		arrValue
		arrCommaOrEnd
	)
	var stack []frame
	i := 0
	topExpectValue := true
	topDone := false
	skipWS := func() {
		for i < n && isJSONSpace(doc[i]) {
			i++
		}
	}
	finishValue := func() {
		if len(stack) == 0 {
			topExpectValue = false
			topDone = true
			return
		}
		f := &stack[len(stack)-1]
		if f.object {
			f.state = objCommaOrEnd
		} else {
			f.state = arrCommaOrEnd
		}
	}
	scanString := func() (string, bool) {
		// doc[i] == '"'
		i++
		for i < n {
			c := doc[i]
			if c == '\\' {
				i++
				if i >= n {
					return "Missing a closing quotation mark in string.", false
				}
				if doc[i] == 'u' {
					i++
					for k := 0; k < 4; k++ {
						if i >= n {
							return "Missing a closing quotation mark in string.", false
						}
						i++
					}
					continue
				}
				i++
				continue
			}
			if c == '"' {
				i++
				return "", true
			}
			i++
		}
		return "Missing a closing quotation mark in string.", false
	}
	parseValue := func() (string, bool) {
		skipWS()
		if i >= n {
			return "Invalid value.", false
		}
		c := doc[i]
		switch c {
		case '{':
			i++
			stack = append(stack, frame{object: true, state: objKeyOrEnd})
			return "", true
		case '[':
			i++
			stack = append(stack, frame{object: false, state: arrValueOrEnd})
			return "", true
		case '"':
			if msg, ok := scanString(); !ok {
				return msg, false
			}
			finishValue()
			return "", true
		case 't':
			if strings.HasPrefix(doc[i:], "true") {
				i += 4
				finishValue()
				return "", true
			}
			return "Invalid value.", false
		case 'f':
			if strings.HasPrefix(doc[i:], "false") {
				i += 5
				finishValue()
				return "", true
			}
			return "Invalid value.", false
		case 'n':
			if strings.HasPrefix(doc[i:], "null") {
				i += 4
				finishValue()
				return "", true
			}
			return "Invalid value.", false
		default:
			if c == '-' || (c >= '0' && c <= '9') {
				// Scan a JSON number and verify it is not cut off mid-token.
				j := i
				if doc[j] == '-' {
					j++
				}
				digits := 0
				for j < n && doc[j] >= '0' && doc[j] <= '9' {
					j++
					digits++
				}
				if j < n && doc[j] == '.' {
					j++
					frac := 0
					for j < n && doc[j] >= '0' && doc[j] <= '9' {
						j++
						frac++
					}
					if frac == 0 {
						return "Invalid value.", false
					}
				}
				if j < n && (doc[j] == 'e' || doc[j] == 'E') {
					j++
					if j < n && (doc[j] == '+' || doc[j] == '-') {
						j++
					}
					exp := 0
					for j < n && doc[j] >= '0' && doc[j] <= '9' {
						j++
						exp++
					}
					if exp == 0 {
						return "Invalid value.", false
					}
				}
				if digits == 0 {
					return "Invalid value.", false
				}
				i = j
				finishValue()
				return "", true
			}
			return "Invalid value.", false
		}
	}
	for {
		skipWS()
		if len(stack) == 0 {
			if topExpectValue && !topDone {
				if i >= n {
					return "Invalid value.", n
				}
				if msg, ok := parseValue(); !ok {
					return msg, end
				}
				continue
			}
			if topDone {
				if i >= n {
					return "Invalid value.", n
				}
				return "The document root must not be followed by other values.", i
			}
		}
		f := &stack[len(stack)-1]
		switch {
		case f.object && (f.state == objKeyOrEnd || f.state == objKey):
			if i >= n {
				return "Missing a name for object member.", end
			}
			if doc[i] == '}' && f.state == objKeyOrEnd {
				i++
				stack = stack[:len(stack)-1]
				finishValue()
				continue
			}
			if doc[i] == '"' {
				if msg, ok := scanString(); !ok {
					return msg, end
				}
				f.state = objColon
				continue
			}
			return "Missing a name for object member.", i
		case f.object && f.state == objColon:
			if i >= n {
				return "Missing a colon after a name of object member.", end
			}
			if doc[i] == ':' {
				i++
				f.state = objValue
				continue
			}
			return "Missing a colon after a name of object member.", i
		case f.object && f.state == objValue:
			if i >= n {
				return "Invalid value.", end
			}
			if msg, ok := parseValue(); !ok {
				return msg, end
			}
		case f.object && f.state == objCommaOrEnd:
			if i >= n {
				return "Missing a comma or '}' after an object member.", end
			}
			if doc[i] == '}' {
				i++
				stack = stack[:len(stack)-1]
				finishValue()
				continue
			}
			if doc[i] == ',' {
				i++
				f.state = objKey
				continue
			}
			return "Missing a comma or '}' after an object member.", i
		case !f.object && (f.state == arrValueOrEnd || f.state == arrValue):
			if i >= n {
				return "Invalid value.", end
			}
			if doc[i] == ']' && f.state == arrValueOrEnd {
				i++
				stack = stack[:len(stack)-1]
				finishValue()
				continue
			}
			if msg, ok := parseValue(); !ok {
				return msg, end
			}
		case !f.object && f.state == arrCommaOrEnd:
			if i >= n {
				return "Missing a comma or ']' after an array element.", end
			}
			if doc[i] == ']' {
				i++
				stack = stack[:len(stack)-1]
				finishValue()
				continue
			}
			if doc[i] == ',' {
				i++
				f.state = arrValue
				continue
			}
			return "Missing a comma or ']' after an array element.", i
		}
	}
}

// jsonTextError builds MySQL error 3141 for an invalid JSON document argument.
func jsonTextError(funcName string, argNum int, doc string) error {
	msg, pos := jsonTextErrorMessage(doc)
	return &mysqlDiagnosticError{
		code:  3141,
		state: "22032",
		message: fmt.Sprintf("Invalid JSON text in argument %d to function %s: %q at position %d.",
			argNum, strings.ToLower(funcName), msg, pos),
	}
}

// parseJSONDocArg validates a JSON document argument and returns the decoded
// value, or MySQL error 3141 referencing funcName/argNum.
func parseJSONDocArg(doc, funcName string, argNum int) (any, error) {
	cur, ok := jsonUnmarshalAny(doc)
	if !ok {
		return nil, jsonTextError(funcName, argNum, doc)
	}
	return cur, nil
}
