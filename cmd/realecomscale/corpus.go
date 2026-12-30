package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

type CorpusQuery struct {
	ID                   string   `json:"id"`
	Index                int      `json:"index"`
	Section              int      `json:"section"`
	Kind                 string   `json:"kind"` // read|write
	Class                string   `json:"class"`
	Label                string   `json:"label"`
	Text                 string   `json:"text"` // exact statement text, including trailing ;
	SQL                  string   `json:"sql"`  // trimmed for driver execution
	Tables               []string `json:"tables,omitempty"`
	FixtureKeys          []string `json:"fixture_keys,omitempty"`
	DependsOn            []string `json:"depends_on,omitempty"`
	ExpectedResultSHA256 string   `json:"expected_result_sha256,omitempty"`
	ExpectedAffectedRows *int64   `json:"expected_affected_rows,omitempty"`
}

type TableColumnDef struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

type TableSchema struct {
	Name           string           `json:"name"`
	Columns        []TableColumnDef `json:"columns"`
	PrimaryColumns []string         `json:"primary_columns,omitempty"`
	DDL            string           `json:"ddl"`
}

type Manifest struct {
	SourceFile               string            `json:"source_file"`
	SourceSHA256             string            `json:"source_sha256"`
	PRNGSeed                 int               `json:"prng_seed"`
	AnchorDate               string            `json:"anchor_date"`
	Sections                 int               `json:"sections"`
	QueryCount               int               `json:"query_count"`
	ReadCount                int               `json:"read_count"`
	WriteCount               int               `json:"write_count"`
	Tables                   []TableSchema     `json:"tables"`
	ReferenceCounts          map[string]int64  `json:"reference_counts"`
	Queries                  []CorpusQuery     `json:"queries"`
	ExpectedTableStateSHA256 map[string]string `json:"expected_table_state_sha256,omitempty"`
}

var (
	reQueryHeader  = regexp.MustCompile(`^--\s+(Q\d{4})\s*\|\s*(read|write)\s*\|\s*(.+)$`)
	reSectionHead  = regexp.MustCompile(`^##\s+(\d+)\.\s+`)
	reRefRow       = regexp.MustCompile("^\\|\\s*`([a-z_]+)`\\s*\\|\\s*([0-9,]+)\\s*\\|")
	reCreateTable  = regexp.MustCompile(`(?s)CREATE TABLE\s+` + "`?" + `([a-zA-Z0-9_]+)` + "`?" + `\s*\((.*?)\)\s*ENGINE=[^;]*;`)
	reIdent        = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)
	reFixtureWord  = regexp.MustCompile(`(?i)(SKU-ECOMTEST-[A-Za-z0-9_-]+|VAR-ECOMTEST-[A-Za-z0-9_-]+|BC-ECOMTEST-[A-Za-z0-9_-]+|ORD-9\d+|RET-9\d+|TRK-ECOMTEST[A-Za-z0-9_-]*|stripe_realecom[A-Za-z0-9_-]*|REALECOM[A-Za-z0-9_-]*|PROMO-\d{3}|WH-[A-Z]+|WELCOME10|SAVE20|FREESHIP|VIP15|SUMMER25|BLACKFRIDAY|CYBER30|CLEARANCE50|NEWYEAR15|LOYALTY5|BUNDLE20|APPONLY10|realecom\.[A-Za-z0-9._+-]+@example\.test)`)
	reLargeNumber  = regexp.MustCompile(`\b9\d{3,}\b`)
	reEmailLiteral = regexp.MustCompile(`(?i)['"]([a-z0-9._+-]+@[a-z0-9.-]+\.[a-z]{2,})['"]`)
	reTableRef     = regexp.MustCompile(`(?i)\b(?:from|into|update|join|delete\s+from|using)\s+` + "`?" + `([a-z_][a-z0-9_]*)`)
	reCorrAggSubq  = regexp.MustCompile(`(?is)\(\s*select\s+(?:distinct\s+)?(?:sum|avg|count|min|max)\s*\(`)
	reScalarSubq   = regexp.MustCompile(`(?is)\(\s*select\s+`)
	reWindowOver   = regexp.MustCompile(`(?i)\bover\s*\(`)
)

func parseCorpusMarkdown(data []byte) ([]CorpusQuery, []TableSchema, map[string]int64, error) {
	text := string(data)
	lines := strings.Split(text, "\n")
	var queries []CorpusQuery
	section := 0
	inSQL := false
	inCorpus := false
	var cur *CorpusQuery
	var sqlLines []string
	flushQuery := func() {
		if cur == nil {
			return
		}
		text := strings.TrimSpace(strings.Join(sqlLines, "\n"))
		cur.Text = text
		sql := strings.TrimSpace(text)
		for strings.HasSuffix(sql, ";") {
			sql = strings.TrimSpace(strings.TrimSuffix(sql, ";"))
		}
		cur.SQL = sql
		queries = append(queries, *cur)
		cur = nil
		sqlLines = nil
	}
	for _, rawLine := range lines {
		line := strings.TrimRight(rawLine, "\r")
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(trim, "## Query corpus") {
			inCorpus = true
			continue
		}
		if !inCorpus {
			continue
		}
		if m := reSectionHead.FindStringSubmatch(trim); m != nil {
			if n, err := strconv.Atoi(m[1]); err == nil {
				section = n
			}
			continue
		}
		if strings.HasPrefix(trim, "```") {
			if inSQL {
				flushQuery()
				inSQL = false
			} else if strings.HasPrefix(trim, "```sql") {
				inSQL = true
			}
			continue
		}
		if !inSQL {
			continue
		}
		if m := reQueryHeader.FindStringSubmatch(trim); m != nil {
			flushQuery()
			idx, _ := strconv.Atoi(strings.TrimPrefix(m[1], "Q"))
			cur = &CorpusQuery{ID: m[1], Index: idx, Section: section, Kind: m[2], Label: strings.TrimSpace(m[3])}
			continue
		}
		if cur != nil {
			sqlLines = append(sqlLines, line)
		}
	}
	flushQuery()
	if len(queries) == 0 {
		return nil, nil, nil, fmt.Errorf("no query markers found")
	}
	// Schema DDL statements live between "## Schema" and "## Query corpus".
	schemaStart := strings.Index(text, "## Schema")
	schemaEnd := strings.Index(text, "## Query corpus")
	schemaText := ""
	if schemaStart >= 0 && schemaEnd > schemaStart {
		schemaText = text[schemaStart:schemaEnd]
	}
	var tables []TableSchema
	for _, m := range reCreateTable.FindAllStringSubmatch(schemaText, -1) {
		name := strings.ToLower(m[1])
		full := m[0]
		tables = append(tables, parseTableColumns(name, m[2], full))
	}
	refs := map[string]int64{}
	for _, rawLine := range lines {
		if m := reRefRow.FindStringSubmatch(strings.TrimSpace(rawLine)); m != nil {
			n, err := strconv.ParseInt(strings.ReplaceAll(m[2], ",", ""), 10, 64)
			if err == nil {
				refs[strings.ToLower(m[1])] = n
			}
		}
	}
	return queries, tables, refs, nil
}

func parseTableColumns(name, body, ddl string) TableSchema {
	ts := TableSchema{Name: name, DDL: ddl}
	parts := splitTopLevelComma(body)
	rePKTable := regexp.MustCompile(`(?i)PRIMARY KEY\s*\(([^)]+)\)`)
	if m := rePKTable.FindStringSubmatch(ddl); m != nil {
		for _, c := range strings.Split(m[1], ",") {
			ts.PrimaryColumns = append(ts.PrimaryColumns, strings.ToLower(strings.TrimSpace(strings.Trim(c, "`"))))
		}
	}
	for _, part := range parts {
		trim := strings.TrimSpace(part)
		if trim == "" {
			continue
		}
		up := strings.ToUpper(trim)
		if strings.HasPrefix(up, "PRIMARY KEY") || strings.HasPrefix(up, "KEY ") || strings.HasPrefix(up, "UNIQUE KEY") ||
			strings.HasPrefix(up, "CONSTRAINT ") || strings.HasPrefix(up, "FOREIGN KEY") || strings.HasPrefix(up, "CHECK") || strings.HasPrefix(up, "INDEX") {
			continue
		}
		fields := strings.Fields(trim)
		if len(fields) < 2 {
			continue
		}
		colName := strings.ToLower(strings.Trim(fields[0], "`"))
		colType := strings.ToUpper(fields[1])
		nullable := !strings.Contains(up, "NOT NULL") && !strings.Contains(up, "PRIMARY KEY")
		ts.Columns = append(ts.Columns, TableColumnDef{Name: colName, Type: colType, Nullable: nullable})
		if strings.Contains(up, "PRIMARY KEY") && len(ts.PrimaryColumns) == 0 {
			ts.PrimaryColumns = []string{colName}
		}
	}
	return ts
}

func splitTopLevelComma(s string) []string {
	var parts []string
	depth := 0
	start := 0
	inQuote := byte(0)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote != 0 {
			if c == inQuote {
				inQuote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			inQuote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',':
			if depth == 0 {
				parts = append(parts, s[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, s[start:])
	return parts
}

func classifyQuery(q CorpusQuery) string {
	sql := q.SQL
	low := strings.ToLower(sql)
	compact := strings.Join(strings.Fields(low), " ")
	if q.Kind == "write" {
		isUpdate := strings.HasPrefix(compact, "update ")
		isDelete := strings.HasPrefix(compact, "delete ")
		if isUpdate && reCorrAggSubq.MatchString(sql) {
			return "correlated_subquery_dml"
		}
		if strings.Contains(compact, "join ") || strings.Contains(compact, " using ") ||
			(strings.HasPrefix(compact, "delete ") && strings.Contains(compact, " from ") && strings.Contains(compact, ",")) ||
			(isUpdate && strings.Contains(compact, " set ") && strings.Contains(compact, " from ")) {
			return "join_multitable_dml"
		}
		if isUpdate && strings.Contains(compact, "daily_sales") {
			return "rollup_recompute"
		}
		if strings.HasPrefix(compact, "insert") || strings.HasPrefix(compact, "replace") {
			if strings.HasPrefix(compact, "replace") || strings.Contains(compact, " on duplicate key") ||
				strings.Contains(compact, "ignore") || strings.Contains(compact, " select ") || regexp.MustCompile(`\),\s*\(`).MatchString(compact) {
				return "multi_row_upsert_insert_select"
			}
			return "single_row_insert"
		}
		if isUpdate || isDelete {
			whereIdx := strings.Index(compact, " where ")
			where := ""
			if whereIdx >= 0 {
				where = compact[whereIdx+7:]
			}
			where = strings.SplitN(where, " order by ", 2)[0]
			where = strings.SplitN(where, " limit ", 2)[0]
			if !strings.Contains(where, " and ") && !strings.Contains(where, " or ") && !strings.Contains(where, " between ") &&
				!strings.Contains(where, ">") && !strings.Contains(where, "<") &&
				regexp.MustCompile(`(?i)^(?:[a-z_]+\.)?(id|email|sku|slug|code|token|session_token|order_number|return_number|tracking_number|provider_ref)\s*=\s*`).MatchString(strings.TrimSpace(where)) {
				return "point_update_delete"
			}
			return "predicate_multirow_update_delete"
		}
		return "predicate_multirow_update_delete"
	}
	// Read classes.
	if strings.HasPrefix(compact, "with ") || strings.Contains(low, "union") || strings.Contains(low, "intersect") ||
		strings.Contains(low, "except") || reWindowOver.MatchString(sql) {
		return "cte_window_setop"
	}
	if reCorrAggSubq.MatchString(sql) {
		return "correlated_scalar_aggregate"
	}
	if strings.Contains(compact, " in (select") || strings.Contains(compact, "exists (") || strings.Contains(compact, "exists(") ||
		strings.Contains(compact, "> any (") || strings.Contains(compact, "> all (") || strings.Contains(compact, "> some (") ||
		strings.Contains(compact, "= any (") || strings.Contains(compact, "= all (") {
		return "semi_anti_subquery"
	}
	if strings.Contains(compact, " group by ") || strings.Contains(compact, " sum(") || strings.Contains(compact, " avg(") ||
		strings.Contains(compact, " count(") || strings.Contains(compact, " min(") || strings.Contains(compact, " max(") {
		// Avoid scalar functions on single rows being labelled aggregate only when
		// GROUP BY or aggregate over a table is present.
		if strings.Contains(compact, " group by ") || strings.Contains(compact, " count(*)") || strings.Contains(compact, " sum(") || strings.Contains(compact, " avg(") {
			return "grouped_aggregate"
		}
	}
	if strings.Contains(compact, " join ") {
		return "join"
	}
	point := regexp.MustCompile(`(?i)\bwhere\s+(?:[a-z_]+\.)?(id|email|sku|slug|code|token|session_token|order_number|return_number|tracking_number|provider_ref)\s*=\s*'?[^ ]+'?`)
	if point.MatchString(compact) && !strings.Contains(compact, " and ") && !strings.Contains(compact, " or ") &&
		!strings.Contains(compact, " between ") && !strings.Contains(compact, " in (") && !strings.Contains(compact, ">") && !strings.Contains(compact, "<") {
		return "point_lookup"
	}
	if strings.Contains(compact, " between ") || strings.Contains(compact, " like ") ||
		strings.Contains(compact, ">=") || strings.Contains(compact, "<=") || strings.Contains(compact, ">") || strings.Contains(compact, "<") {
		return "index_range_prefix"
	}
	if strings.Contains(compact, " limit ") || strings.Contains(compact, " offset ") {
		return "filtered_scan_pagination"
	}
	return "filtered_scan_pagination"
}

func extractTableRefs(sql string) []string {
	seen := map[string]bool{}
	for _, m := range reTableRef.FindAllStringSubmatch(sql, -1) {
		// Qualifier after the matched keyword may be a subquery alias token; skip
		// keywords commonly following FROM.
		name := strings.ToLower(m[1])
		if name == "select" || name == "dual" || name == "values" || name == "lateral" || name == "the" {
			continue
		}
		seen[name] = true
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func extractFixtureKeys(sql string) []string {
	seen := map[string]bool{}
	for _, m := range reFixtureWord.FindAllString(sql, -1) {
		seen[m] = true
	}
	for _, m := range reEmailLiteral.FindAllStringSubmatch(sql, -1) {
		// Keep anchor emails too; they identify which seed fixture row a query
		// depends on.
		if strings.Contains(strings.ToLower(m[1]), "shop.test") || strings.Contains(strings.ToLower(m[1]), "example.test") {
			seen[m[1]] = true
		}
	}
	for _, m := range reLargeNumber.FindAllString(sql, -1) {
		seen[m] = true
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func buildManifest(mdPath string, data []byte) (*Manifest, error) {
	queries, tables, refs, err := parseCorpusMarkdown(data)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	man := &Manifest{
		SourceFile:      mdPath,
		SourceSHA256:    hex.EncodeToString(sum[:]),
		PRNGSeed:        42,
		AnchorDate:      "2026-12-20 00:00:00",
		Tables:          tables,
		ReferenceCounts: refs,
		Queries:         queries,
	}
	seenSection := map[int]bool{}
	readCount, writeCount := 0, 0
	for i := range man.Queries {
		q := &man.Queries[i]
		q.Class = classifyQuery(*q)
		q.Text = strings.TrimSpace(q.Text)
		q.Tables = extractTableRefs(q.SQL)
		q.FixtureKeys = extractFixtureKeys(q.SQL)
		seenSection[q.Section] = true
		if q.Kind == "read" {
			readCount++
		} else {
			writeCount++
		}
	}
	man.Sections = len(seenSection)
	man.QueryCount = len(man.Queries)
	man.ReadCount = readCount
	man.WriteCount = writeCount
	// Build a conservative write dependency DAG: a write depends on an earlier
	// write that inserted/replaced the same fixture key.
	var writes []int
	for i, q := range man.Queries {
		if q.Kind == "write" {
			writes = append(writes, i)
		}
	}
	for wi, j := range writes {
		qj := &man.Queries[j]
		if len(qj.FixtureKeys) == 0 {
			continue
		}
		fj := map[string]bool{}
		for _, k := range qj.FixtureKeys {
			fj[k] = true
		}
		for _, i := range writes[:wi] {
			qi := &man.Queries[i]
			up := strings.ToUpper(strings.TrimSpace(qi.SQL))
			if !strings.HasPrefix(up, "INSERT") && !strings.HasPrefix(up, "REPLACE") {
				continue
			}
			shared := false
			for _, k := range qi.FixtureKeys {
				if fj[k] {
					shared = true
					break
				}
			}
			if shared {
				qj.DependsOn = append(qj.DependsOn, qi.ID)
			}
		}
	}
	return man, nil
}

func loadManifest(path string) (*Manifest, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func saveManifest(path string, m *Manifest) error {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	return os.WriteFile(path, b, 0o644)
}
