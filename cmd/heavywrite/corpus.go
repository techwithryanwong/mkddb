package main

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// CorpusQuery is one numbered statement parsed from REALHEAVYWRITETEST.md.
type CorpusQuery struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"` // read | write
	Label   string `json:"label"`
	SQL     string `json:"sql"`
	Section int    `json:"section,omitempty"`
}

type QueryCorpus struct {
	Queries  []CorpusQuery `json:"queries"`
	Reads    int           `json:"reads"`
	Writes   int           `json:"writes"`
	Sections int           `json:"sections"`
}

var (
	reQueryHeader   = regexp.MustCompile(`^--\s*(Q\d{4})\s*\|\s*(read|write)\s*\|\s*(.*?)\s*$`)
	reSectionHeader = regexp.MustCompile(`^##\s+(\d+)\.\s+`)
	reCreateTable   = regexp.MustCompile("(?s)CREATE TABLE\\s+`?([a-zA-Z0-9_]+)`?\\s*\\((.*?)\\)\\s*ENGINE=")
	reRefRow        = regexp.MustCompile("^\\|\\s*`?([a-z_]+)`?\\s*\\|\\s*([0-9,]+)\\s*\\|")
)

// ParseQueryCorpus extracts all Qnnnn statements from the markdown test set.
func ParseQueryCorpus(md []byte) (*QueryCorpus, error) {
	lines := strings.Split(strings.ReplaceAll(string(md), "\r\n", "\n"), "\n")
	out := &QueryCorpus{}
	inSQL := false
	inSchemaSection := false
	section := 0
	var cur *CorpusQuery
	flush := func() {
		if cur != nil {
			cur.SQL = strings.TrimSpace(cur.SQL)
			cur.SQL = strings.TrimSuffix(cur.SQL, ";")
			cur.SQL = strings.TrimSpace(cur.SQL)
			if cur.SQL != "" {
				out.Queries = append(out.Queries, *cur)
				if cur.Kind == "read" {
					out.Reads++
				} else {
					out.Writes++
				}
			}
			cur = nil
		}
	}
	for _, line := range lines {
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(line, "## Schema") {
			inSchemaSection = true
		} else if strings.HasPrefix(line, "## Query corpus") {
			inSchemaSection = false
		}
		if m := reSectionHeader.FindStringSubmatch(line); m != nil && !inSchemaSection && cur == nil {
			n, _ := strconv.Atoi(m[1])
			section = n
			out.Sections++
		}
		if strings.HasPrefix(trim, "```") {
			if inSQL {
				inSQL = false
				flush()
			} else if strings.EqualFold(trim, "```sql") {
				inSQL = true
			}
			continue
		}
		if !inSQL || inSchemaSection {
			continue
		}
		if m := reQueryHeader.FindStringSubmatch(trim); m != nil {
			flush()
			cur = &CorpusQuery{ID: m[1], Kind: m[2], Label: strings.TrimSpace(m[3]), Section: section}
			continue
		}
		if cur != nil {
			if cur.SQL != "" {
				cur.SQL += "\n"
			}
			cur.SQL += line
		}
	}
	flush()
	if len(out.Queries) == 0 {
		return nil, fmt.Errorf("no query statements found")
	}
	_ = section
	return out, nil
}

// ColDef describes one parsed table column.
type ColDef struct {
	Name          string
	TypeName      string
	Length        int
	Precision     int
	Scale         int
	Nullable      bool
	Primary       bool
	AutoIncrement bool
	Default       string
}

// TableDef describes a parsed schema table.
type TableDef struct {
	Name        string
	Columns     []ColDef
	PrimaryCols []string
	FKRefs      []string
}

// ParseSchemaDDL extracts CREATE TABLE definitions ordered as they appear.
func ParseSchemaDDL(md []byte) ([]TableDef, error) {
	var tables []TableDef
	for _, m := range reCreateTable.FindAllStringSubmatch(string(md), -1) {
		td, err := parseCreateTable(m[1], m[2])
		if err != nil {
			return nil, fmt.Errorf("table %s: %w", m[1], err)
		}
		tables = append(tables, td)
	}
	if len(tables) == 0 {
		return nil, fmt.Errorf("no CREATE TABLE definitions found")
	}
	return tables, nil
}

func splitTopLevelCommas(s string) []string {
	var parts []string
	depth := 0
	start := 0
	inQuote := rune(0)
	for i, r := range s {
		if inQuote != 0 {
			if r == inQuote {
				inQuote = 0
			}
			continue
		}
		switch r {
		case '\'', '"', '`':
			inQuote = r
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	if rest := strings.TrimSpace(s[start:]); rest != "" {
		parts = append(parts, rest)
	}
	return parts
}

var reTypeTok = regexp.MustCompile(`^([a-zA-Z]+)(?:\(([0-9]+)(?:\s*,\s*([0-9]+))?\))?`)

func parseCreateTable(name, body string) (TableDef, error) {
	td := TableDef{Name: strings.ToLower(name)}
	for _, part := range splitTopLevelCommas(body) {
		up := strings.ToUpper(strings.TrimSpace(part))
		switch {
		case strings.HasPrefix(up, "PRIMARY KEY"):
			open := strings.Index(part, "(")
			close := strings.LastIndex(part, ")")
			if open >= 0 && close > open {
				for _, c := range strings.Split(part[open+1:close], ",") {
					c = strings.Trim(strings.TrimSpace(c), "`")
					td.PrimaryCols = append(td.PrimaryCols, strings.ToLower(c))
				}
			}
			continue
		case strings.HasPrefix(up, "CONSTRAINT"), strings.HasPrefix(up, "UNIQUE KEY"),
			strings.HasPrefix(up, "KEY "), strings.HasPrefix(up, "FOREIGN KEY"),
			strings.HasPrefix(up, "CHECK"):
			if idx := strings.Index(up, "REFERENCES"); idx >= 0 {
				rest := strings.TrimSpace(part[idx+len("REFERENCES"):])
				fields := strings.Fields(rest)
				if len(fields) > 0 {
					ref := strings.ToLower(strings.Trim(fields[0], "`"))
					if i := strings.IndexByte(ref, '('); i >= 0 {
						ref = ref[:i]
					}
					td.FKRefs = append(td.FKRefs, ref)
				}
			}
			continue
		}
		fields := strings.Fields(part)
		if len(fields) < 2 {
			continue
		}
		col := ColDef{Name: strings.ToLower(strings.Trim(fields[0], "`")), Nullable: true}
		rest := strings.TrimSpace(strings.TrimPrefix(part, fields[0]))
		if tm := reTypeTok.FindStringSubmatch(rest); tm != nil {
			col.TypeName = strings.ToUpper(tm[1])
			if tm[2] != "" {
				col.Length, _ = strconv.Atoi(tm[2])
				col.Precision = col.Length
			}
			if tm[3] != "" {
				col.Scale, _ = strconv.Atoi(tm[3])
			}
		} else {
			col.TypeName = strings.ToUpper(fields[1])
		}
		upRest := strings.ToUpper(rest)
		if strings.Contains(upRest, "NOT NULL") {
			col.Nullable = false
		}
		if strings.Contains(upRest, "PRIMARY KEY") {
			col.Primary = true
			col.Nullable = false
			td.PrimaryCols = append(td.PrimaryCols, col.Name)
		}
		if strings.Contains(upRest, "AUTO_INCREMENT") {
			col.AutoIncrement = true
		}
		if idx := strings.Index(upRest, "DEFAULT "); idx >= 0 {
			col.Default = strings.TrimSpace(rest[idx+len("DEFAULT "):])
		}
		td.Columns = append(td.Columns, col)
	}
	return td, nil
}

// ParseReferenceCounts reads the reference row-count table from the markdown.
func ParseReferenceCounts(md []byte) map[string]int64 {
	out := map[string]int64{}
	inTable := false
	for _, line := range strings.Split(string(md), "\n") {
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(trim, "## Reference data scale") {
			inTable = true
			continue
		}
		if inTable && strings.HasPrefix(trim, "## ") {
			break
		}
		if !inTable {
			continue
		}
		m := reRefRow.FindStringSubmatch(trim)
		if m == nil {
			continue
		}
		nStr := strings.ReplaceAll(m[2], ",", "")
		n, err := strconv.ParseInt(nStr, 10, 64)
		if err != nil {
			continue
		}
		out[strings.ToLower(m[1])] = n
	}
	return out
}

// extractDDLStatements returns CREATE TABLE statements with IF NOT EXISTS
// stripped/newline-normalized for direct execution.
func extractDDLStatements(md []byte) []string {
	var out []string
	re := regexp.MustCompile("(?s)CREATE TABLE\\s+`?[a-zA-Z0-9_]+`?\\s*\\(.*?\\)\\s*ENGINE=[^;]+;")
	for _, stmt := range re.FindAllString(string(md), -1) {
		stmt = strings.Replace(stmt, "CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1)
		out = append(out, strings.TrimSpace(stmt))
	}
	return out
}

func sortedTableNames(counts map[string]int64) []string {
	names := make([]string, 0, len(counts))
	for n := range counts {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
