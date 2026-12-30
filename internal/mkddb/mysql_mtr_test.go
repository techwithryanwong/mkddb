package mkddb

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"world.local/playground/internal/mkddb/query"
)

// mtrItem is one executable item in a MySQL Test Framework style script:
// either an echoed line or a SQL statement with per-statement expectations.
type mtrItem struct {
	echo        string
	sql         string
	expectCodes []int
	sorted      bool
	skip        bool
}

func splitMTROneSQL(sql string) (string, string) {
	depth := 0
	var quote byte
	for i := 0; i < len(sql); i++ {
		c := sql[i]
		if quote != 0 {
			if c == '\\' && i+1 < len(sql) {
				i++
				continue
			}
			if c == quote {
				if i+1 < len(sql) && sql[i+1] == quote {
					i++
					continue
				}
				quote = 0
			}
			continue
		}
		switch c {
		case '\'', '"', '`':
			quote = c
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ';':
			if depth == 0 {
				return sql[:i], sql[i+1:]
			}
		}
	}
	return sql, ""
}

func parseMTRScript(src string) ([]mtrItem, error) {
	var items []mtrItem
	var pending mtrItem
	var sqlBuf strings.Builder
	flushSQL := func() error {
		rest := sqlBuf.String()
		sqlBuf.Reset()
		for {
			stmt, tail := splitMTROneSQL(rest)
			stmt = strings.TrimSpace(stmt)
			if stmt == "" {
				rest = tail
				if strings.TrimSpace(rest) == "" {
					return nil
				}
				continue
			}
			item := pending
			pending = mtrItem{}
			item.sql = stmt
			items = append(items, item)
			rest = tail
			if strings.TrimSpace(rest) == "" {
				return nil
			}
		}
	}
	for _, raw := range strings.Split(src, "\n") {
		line := strings.TrimRight(raw, "\r")
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "--") {
			if strings.TrimSpace(sqlBuf.String()) != "" {
				if err := flushSQL(); err != nil {
					return nil, err
				}
			}
			rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "--"))
			switch {
			case strings.HasPrefix(rest, "echo"):
				items = append(items, mtrItem{echo: strings.TrimPrefix(strings.TrimPrefix(rest, "echo"), " ")})
			case rest == "disable_warnings", rest == "enable_warnings":
				// Warnings are not failures unless a statement expects an error.
			case rest == "sorted_result":
				pending.sorted = true
			case rest == "skip":
				pending.skip = true
			case strings.HasPrefix(rest, "error"):
				codeStr := strings.TrimSpace(strings.TrimPrefix(rest, "error"))
				for _, part := range strings.Split(codeStr, ",") {
					part = strings.TrimSpace(part)
					if part == "" {
						continue
					}
					code, err := strconv.Atoi(part)
					if err != nil {
						return nil, fmt.Errorf("invalid --error code %q", part)
					}
					pending.expectCodes = append(pending.expectCodes, code)
				}
			default:
				// Other directives are comments in this subset.
			}
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			if strings.TrimSpace(sqlBuf.String()) != "" {
				if err := flushSQL(); err != nil {
					return nil, err
				}
			}
			continue
		}
		if strings.TrimSpace(line) == "" {
			if strings.TrimSpace(sqlBuf.String()) != "" {
				sqlBuf.WriteString("\n")
			}
			continue
		}
		if sqlBuf.Len() > 0 {
			sqlBuf.WriteString("\n")
		}
		sqlBuf.WriteString(line)
	}
	if strings.TrimSpace(sqlBuf.String()) != "" {
		if err := flushSQL(); err != nil {
			return nil, err
		}
	}
	return items, nil
}

func mtrValueText(v any) string {
	if v == nil {
		return "NULL"
	}
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	if d, ok := v.(Decimal); ok {
		return d.String()
	}
	return fmt.Sprint(v)
}

func mtrIsRowKind(kind string) bool {
	switch kind {
	case "select", "with_select", "values", "explain", "explain_other", "show", "describe", "desc", "vexplain":
		return true
	}
	return false
}

func runMTRScript(t *testing.T, src string) (string, error) {
	items, err := parseMTRScript(src)
	if err != nil {
		return "", err
	}
	db, _ := openTestDB(t)
	var out strings.Builder
	for _, item := range items {
		if item.echo != "" {
			out.WriteString(item.echo)
			out.WriteByte('\n')
			continue
		}
		if item.skip {
			continue
		}
		st, perr := query.Parse(item.sql)
		if perr != nil {
			if len(item.expectCodes) > 0 {
				return "", fmt.Errorf("parse %q failed before expected error: %v", item.sql, perr)
			}
			return "", fmt.Errorf("parse %q: %w", item.sql, perr)
		}
		var runErr error
		var rs *ResultSet
		if mtrIsRowKind(st.Kind) {
			rs, runErr = db.Query(item.sql)
		} else {
			_, runErr = db.Exec(item.sql)
		}
		if len(item.expectCodes) > 0 {
			if runErr == nil {
				return "", fmt.Errorf("%q: expected error code(s) %v, got success", item.sql, item.expectCodes)
			}
			code := diagCode(runErr)
			matched := false
			for _, want := range item.expectCodes {
				if code == want {
					matched = true
					break
				}
			}
			if !matched {
				return "", fmt.Errorf("%q: error code %d, want %v (%v)", item.sql, code, item.expectCodes, runErr)
			}
			out.WriteString(fmt.Sprintf("ERROR %d\n", code))
			continue
		}
		if runErr != nil {
			return "", fmt.Errorf("%q: unexpected error: %v", item.sql, runErr)
		}
		if rs == nil {
			continue
		}
		lines := make([]string, 0, len(rs.Rows))
		for _, row := range rs.Rows {
			parts := make([]string, len(row))
			for i, v := range row {
				parts[i] = mtrValueText(v)
			}
			lines = append(lines, strings.Join(parts, "\t"))
		}
		if item.sorted {
			sort.Strings(lines)
		}
		for _, l := range lines {
			out.WriteString(l)
			out.WriteByte('\n')
		}
	}
	return out.String(), nil
}

func TestMySQLTestStyleSuite(t *testing.T) {
	dir := filepath.Join("..", "..", "testdata", "mysql_mtr")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read mysql_mtr dir: %v", err)
	}
	update := os.Getenv("MKDB_MTR_UPDATE") == "1"
	found := 0
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".test") {
			continue
		}
		found++
		name := ent.Name()
		t.Run(strings.TrimSuffix(name, ".test"), func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			got, err := runMTRScript(t, string(raw))
			if err != nil {
				t.Fatalf("run %s: %v", name, err)
			}
			resultPath := filepath.Join(dir, strings.TrimSuffix(name, ".test")+".result")
			if update {
				if err := os.WriteFile(resultPath, []byte(got), 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			wantRaw, err := os.ReadFile(resultPath)
			if err != nil {
				t.Fatalf("read result %s (run with MKDB_MTR_UPDATE=1 to generate): %v", resultPath, err)
			}
			if got != string(wantRaw) {
				t.Fatalf("%s result mismatch:\n--- got ---\n%s\n--- want ---\n%s", name, got, string(wantRaw))
			}
		})
	}
	if found == 0 {
		t.Fatal("no mysql-test style .test files found")
	}
}
