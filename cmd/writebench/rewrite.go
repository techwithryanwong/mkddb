package main

import (
	"fmt"
	"os"
	"regexp"
	"strings"
)

var createTableRe = regexp.MustCompile(`(?i)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?` + "`?" + `([A-Za-z0-9_]+)` + "`?")

// parseSeedTableNames extracts declared table names from a seed SQL file.
func parseSeedTableNames(path string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []string
	for _, m := range createTableRe.FindAllStringSubmatch(string(b), -1) {
		name := strings.ToLower(m[1])
		if name != "" && !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no CREATE TABLE statements found in %s", path)
	}
	return out, nil
}

// rewriteSQLIdentifiers rewrites table identifiers (and CONSTRAINT names so
// per-client copies remain unique in one MySQL schema) with suffix. String
// literals and comments are copied verbatim.
func rewriteSQLIdentifiers(sql string, tables map[string]bool, suffix string) string {
	var b strings.Builder
	b.Grow(len(sql) + len(sql)/20)
	prevWord := ""
	i := 0
	for i < len(sql) {
		c := sql[i]
		// Single-quoted string literal.
		if c == '\'' {
			start := i
			i++
			for i < len(sql) {
				if sql[i] == '\\' && i+1 < len(sql) {
					i += 2
					continue
				}
				if sql[i] == '\'' {
					if i+1 < len(sql) && sql[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			b.WriteString(sql[start:i])
			prevWord = ""
			continue
		}
		// Line comment.
		if c == '-' && i+1 < len(sql) && sql[i+1] == '-' || c == '#' {
			start := i
			for i < len(sql) && sql[i] != '\n' {
				i++
			}
			b.WriteString(sql[start:i])
			prevWord = ""
			continue
		}
		// Backtick-quoted identifier.
		if c == '`' {
			start := i
			i++
			var raw strings.Builder
			for i < len(sql) {
				if sql[i] == '`' {
					if i+1 < len(sql) && sql[i+1] == '`' {
						raw.WriteByte('`')
						i += 2
						continue
					}
					i++
					break
				}
				raw.WriteByte(sql[i])
				i++
			}
			name := raw.String()
			low := strings.ToLower(name)
			if tables[low] {
				b.WriteByte('`')
				b.WriteString(name + suffix)
				b.WriteByte('`')
			} else if prevWord == "constraint" {
				b.WriteByte('`')
				b.WriteString(name + suffix)
				b.WriteByte('`')
			} else {
				b.WriteString(sql[start:i])
			}
			prevWord = low
			continue
		}
		// Word token.
		if c == '_' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' {
			start := i
			i++
			for i < len(sql) {
				ch := sql[i]
				if ch == '_' || ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9' || ch == '$' {
					i++
					continue
				}
				break
			}
			tok := sql[start:i]
			low := strings.ToLower(tok)
			if tables[low] || prevWord == "constraint" {
				b.WriteString(tok + suffix)
			} else {
				b.WriteString(tok)
			}
			prevWord = low
			continue
		}
		if c != ' ' && c != '\t' && c != '\r' && c != '\n' {
			prevWord = ""
		}
		b.WriteByte(c)
		i++
	}
	return b.String()
}
