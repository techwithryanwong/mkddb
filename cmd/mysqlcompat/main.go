// Command mysqlcompat runs the 1000-statement complex MySQL compatibility
// corpus against mkddb and (optionally) a real MySQL server, comparing results.
package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	_ "github.com/go-sql-driver/mysql"
)

type queryItem struct {
	Index    int
	Category string
	SQL      string
}

type failure struct {
	Index      int    `json:"index"`
	Category   string `json:"category"`
	SQL        string `json:"sql"`
	Kind       string `json:"kind"` // mkddb_error | mysql_error | mismatch
	MkddbError string `json:"mkddb_error,omitempty"`
	MysqlError string `json:"mysql_error,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

type categoryStat struct {
	Total       int `json:"total"`
	Pass        int `json:"pass"`
	MkddbErrors int `json:"mkddb_errors"`
	MysqlErrors int `json:"mysql_errors"`
	Mismatches  int `json:"mismatches"`
}

type report struct {
	Corpus      string                   `json:"corpus"`
	MkddbAddr   string                   `json:"mkddb_addr"`
	MysqlAddr   string                   `json:"mysql_addr"`
	Total       int                      `json:"total"`
	Pass        int                      `json:"pass"`
	MkddbErrors int                      `json:"mkddb_errors"`
	MysqlErrors int                      `json:"mysql_errors"`
	Mismatches  int                      `json:"mismatches"`
	Categories  map[string]*categoryStat `json:"categories"`
	Failures    []failure                `json:"failures,omitempty"`
	GeneratedAt string                   `json:"generated_at"`
	DurationSec float64                  `json:"duration_sec"`
}

func dsn(user, password, addr, db string) string {
	cred := user
	if password != "" {
		cred = user + ":" + password
	}
	return fmt.Sprintf("%s@tcp(%s)/%s?timeout=30s&readTimeout=30s&writeTimeout=30s&maxAllowedPacket=0", cred, addr, db)
}

type outcome struct {
	cols        []string
	rows        [][]any
	affected    int64
	hasAffected bool
	rowMode     bool
	err         error
	code        uint16
	state       string
	msg         string
}

func sqlErrDetails(err error) (uint16, string, string) {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		state := string(me.SQLState[:])
		return me.Number, state, me.Message
	}
	return 0, "", err.Error()
}

func isRowStatement(q string) bool {
	i := 0
	for i < len(q) {
		if q[i] == ' ' || q[i] == '\t' || q[i] == '\n' || q[i] == '(' {
			i++
			continue
		}
		break
	}
	rest := strings.ToUpper(q[i:])
	for _, kw := range []string{"SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "WITH", "VALUES", "TABLE"} {
		if strings.HasPrefix(rest, kw) {
			if len(rest) == len(kw) || !((rest[len(kw)] >= 'A' && rest[len(kw)] <= 'Z') || (rest[len(kw)] >= '0' && rest[len(kw)] <= '9') || rest[len(kw)] == '_') {
				return true
			}
		}
	}
	return false
}

func runStatement(ctx context.Context, db *sql.DB, q string) outcome {
	var out outcome
	if isRowStatement(q) {
		out.rowMode = true
		cols, rows, err := queryAll(ctx, db, q)
		if err != nil {
			out.err = err
			out.code, out.state, out.msg = sqlErrDetails(err)
			return out
		}
		out.cols = cols
		out.rows = rows
		return out
	}
	res, err := db.ExecContext(ctx, q)
	if err != nil {
		out.err = err
		out.code, out.state, out.msg = sqlErrDetails(err)
		return out
	}
	out.hasAffected = true
	if res != nil {
		if n, err := res.RowsAffected(); err == nil {
			out.affected = n
		}
	}
	return out
}

func normalizeDBMessage(msg, mkDB, myDB string) string {
	if mkDB == myDB || mkDB == "" || myDB == "" {
		return msg
	}
	msg = strings.ReplaceAll(msg, "`"+mkDB+"`.", "`"+myDB+"`.")
	msg = strings.ReplaceAll(msg, "'"+mkDB+".", "'"+myDB+".")
	return msg
}

func compareOutcomes(a, b outcome, category, mkDB, myDB string) (bool, string) {
	if a.err != nil || b.err != nil {
		if a.err == nil || b.err == nil {
			return false, fmt.Sprintf("error presence differs: mkddb=%v mysql=%v", a.err, b.err)
		}
		if a.code != b.code || a.state != b.state {
			return false, fmt.Sprintf("error code/state mkddb=%d/%s mysql=%d/%s mk=%q my=%q", a.code, a.state, b.code, b.state, a.msg, b.msg)
		}
		ma := normalizeDBMessage(a.msg, mkDB, myDB)
		mb := normalizeDBMessage(b.msg, mkDB, myDB)
		if (category == "errors" || category == "wire") && ma != mb {
			return false, fmt.Sprintf("error message differs: mkddb=%q mysql=%q", ma, mb)
		}
		return true, ""
	}
	if a.rowMode != b.rowMode {
		return false, "statement mode differs (rows vs exec)"
	}
	if a.rowMode {
		if len(a.cols) != len(b.cols) {
			return false, fmt.Sprintf("column count mkddb=%d mysql=%d", len(a.cols), len(b.cols))
		}
		if category == "wire" {
			for i := range a.cols {
				if !strings.EqualFold(a.cols[i], b.cols[i]) {
					return false, fmt.Sprintf("column name %d mkddb=%q mysql=%q", i, a.cols[i], b.cols[i])
				}
			}
		}
		return compareResults(a.cols, a.rows, b.cols, b.rows)
	}
	if category == "dml" && a.hasAffected && b.hasAffected && a.affected != b.affected {
		return false, fmt.Sprintf("affected rows mkddb=%d mysql=%d", a.affected, b.affected)
	}
	return true, ""
}

func loadQueries(path string) ([]queryItem, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var items []queryItem
	cat := ""
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 16<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "--") {
			if strings.HasPrefix(line, "-- category:") {
				rest := strings.TrimSpace(strings.TrimPrefix(line, "-- category:"))
				cat = strings.Fields(rest)[0]
			}
			continue
		}
		q := strings.TrimSuffix(line, ";")
		items = append(items, queryItem{Index: len(items) + 1, Category: cat, SQL: q})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func splitSeedSQL(text string) []string {
	var out []string
	for _, part := range strings.Split(text, ";") {
		s := strings.TrimSpace(part)
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

func seedDB(ctx context.Context, db *sql.DB, seedPath string) error {
	raw, err := os.ReadFile(seedPath)
	if err != nil {
		return err
	}
	stmts := []string{
		"DROP TABLE IF EXISTS orders",
		"DROP TABLE IF EXISTS users",
		"DROP TABLE IF EXISTS depts",
	}
	stmts = append(stmts, splitSeedSQL(string(raw))...)
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("seed statement failed: %v: %w", truncate(s, 120), err)
		}
	}
	// Verify row counts match the expected fixture size.
	for table, want := range map[string]int64{"depts": 5, "users": 40, "orders": 120} {
		var n int64
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table).Scan(&n); err != nil {
			return fmt.Errorf("verify %s: %w", table, err)
		}
		if n != want {
			return fmt.Errorf("verify %s: got %d rows, want %d", table, n, want)
		}
	}
	return nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func toFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case int64:
		return float64(x), true
	case int32:
		return float64(x), true
	case int:
		return float64(x), true
	case float64:
		return x, true
	case []byte:
		f, err := strconv.ParseFloat(strings.TrimSpace(string(x)), 64)
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		return f, err == nil
	}
	return 0, false
}

func normString(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case []byte:
		return string(x)
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	default:
		return fmt.Sprint(x)
	}
}

func cellEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	// Numeric comparison when both sides parse as numbers (handles MySQL
	// decimal/float rendering vs mkddb float rendering).
	if fa, oka := toFloat(a); oka {
		if fb, okb := toFloat(b); okb {
			diff := math.Abs(fa - fb)
			scale := math.Max(1, math.Max(math.Abs(fa), math.Abs(fb)))
			return diff <= 1e-5*scale
		}
	}
	sa, sb := normString(a), normString(b)
	if sa == sb {
		return true
	}
	// CHAR retrieval in MySQL strips trailing spaces; be tolerant only for
	// pure trailing-space differences.
	return strings.TrimRight(sa, " ") == strings.TrimRight(sb, " ")
}

func queryAll(ctx context.Context, db *sql.DB, q string) (cols []string, rows [][]any, err error) {
	r, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, nil, err
	}
	defer r.Close()
	cols, err = r.Columns()
	if err != nil {
		return nil, nil, err
	}
	for r.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := r.Scan(ptrs...); err != nil {
			return nil, nil, err
		}
		rows = append(rows, vals)
	}
	if err := r.Err(); err != nil {
		return nil, nil, err
	}
	return cols, rows, nil
}

func compareResults(colsA []string, rowsA [][]any, colsB []string, rowsB [][]any) (bool, string) {
	if len(colsA) != len(colsB) {
		return false, fmt.Sprintf("column count mkddb=%d mysql=%d", len(colsA), len(colsB))
	}
	if len(rowsA) != len(rowsB) {
		return false, fmt.Sprintf("row count mkddb=%d mysql=%d", len(rowsA), len(rowsB))
	}
	for ri := range rowsA {
		if len(rowsA[ri]) != len(rowsB[ri]) {
			return false, fmt.Sprintf("row %d value count mkddb=%d mysql=%d", ri, len(rowsA[ri]), len(rowsB[ri]))
		}
		for ci := range rowsA[ri] {
			if !cellEqual(rowsA[ri][ci], rowsB[ri][ci]) {
				return false, fmt.Sprintf("row %d col %d: mkddb=%q mysql=%q", ri, ci, normString(rowsA[ri][ci]), normString(rowsB[ri][ci]))
			}
		}
	}
	return true, ""
}

func main() {
	queriesPath := flag.String("queries", "testdata/mysql_compat/queries.sql", "corpus SQL file")
	seedPath := flag.String("seed", "testdata/mysql_compat/seed.sql", "seed schema/data SQL file")
	mkddbAddr := flag.String("mkddb-addr", "127.0.0.1:33061", "mkddb wire server address")
	mysqlAddr := flag.String("mysql-addr", "", "MySQL server address (empty = execute-only mkddb smoke)")
	mkddbDB := flag.String("mkddb-db", "mkddb", "mkddb database name")
	mysqlDB := flag.String("mysql-db", "compat", "MySQL database name")
	user := flag.String("user", "root", "username for both servers")
	password := flag.String("password", "", "password for both servers")
	outPath := flag.String("out", "", "write JSON report here")
	show := flag.Int("show", 20, "show this many failures on stdout")
	timeout := flag.Duration("timeout", 30*time.Second, "per-query timeout")
	flag.Parse()

	items, err := loadQueries(*queriesPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mysqlcompat:", err)
		os.Exit(2)
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	mkDB, err := sql.Open("mysql", dsn(*user, *password, *mkddbAddr, *mkddbDB))
	if err != nil {
		fmt.Fprintln(os.Stderr, "mysqlcompat: open mkddb:", err)
		os.Exit(1)
	}
	mkDB.SetMaxOpenConns(1)
	_ = mkDB.PingContext(ctx)
	if err := seedDB(ctx, mkDB, *seedPath); err != nil {
		fmt.Fprintln(os.Stderr, "mysqlcompat: seed mkddb:", err)
		os.Exit(1)
	}

	var myDB *sql.DB
	if *mysqlAddr != "" {
		myDB, err = sql.Open("mysql", dsn(*user, *password, *mysqlAddr, *mysqlDB))
		if err != nil {
			fmt.Fprintln(os.Stderr, "mysqlcompat: open mysql:", err)
			os.Exit(1)
		}
		myDB.SetMaxOpenConns(1)
		if err := myDB.PingContext(ctx); err != nil {
			fmt.Fprintln(os.Stderr, "mysqlcompat: ping mysql:", err)
			os.Exit(1)
		}
		if err := seedDB(ctx, myDB, *seedPath); err != nil {
			fmt.Fprintln(os.Stderr, "mysqlcompat: seed mysql:", err)
			os.Exit(1)
		}
	}

	rep := report{
		Corpus:      *queriesPath,
		MkddbAddr:   *mkddbAddr,
		MysqlAddr:   *mysqlAddr,
		Total:       len(items),
		Categories:  map[string]*categoryStat{},
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
	}
	for _, it := range items {
		st := rep.Categories[it.Category]
		if st == nil {
			st = &categoryStat{}
			rep.Categories[it.Category] = st
		}
		st.Total++
		qctx, qcancel := context.WithTimeout(ctx, *timeout)
		outA := runStatement(qctx, mkDB, it.SQL)
		var outB outcome
		if myDB != nil {
			outB = runStatement(qctx, myDB, it.SQL)
		}
		qcancel()
		if outA.err != nil || (myDB != nil && outB.err != nil) {
			kind := "mkddb_error"
			detail := ""
			if outA.err != nil && outB.err != nil {
				var ok bool
				ok, detail = compareOutcomes(outA, outB, it.Category, *mkddbDB, *mysqlDB)
				if ok {
					rep.Pass++
					st.Pass++
					continue
				}
				kind = "both_error"
				detail = "both engines rejected the statement: " + detail
			} else if outB.err != nil {
				kind = "mysql_error"
			}
			f := failure{Index: it.Index, Category: it.Category, SQL: it.SQL, Kind: kind, Detail: detail}
			if outA.err != nil {
				f.MkddbError = outA.err.Error()
				rep.MkddbErrors++
				st.MkddbErrors++
			}
			if outB.err != nil {
				f.MysqlError = outB.err.Error()
				rep.MysqlErrors++
				st.MysqlErrors++
			}
			if len(rep.Failures) < 300 {
				rep.Failures = append(rep.Failures, f)
			}
			continue
		}
		if myDB != nil {
			ok, detail := compareOutcomes(outA, outB, it.Category, *mkddbDB, *mysqlDB)
			if !ok {
				rep.Mismatches++
				st.Mismatches++
				if len(rep.Failures) < 300 {
					rep.Failures = append(rep.Failures, failure{Index: it.Index, Category: it.Category, SQL: it.SQL, Kind: "mismatch", Detail: detail})
				}
				continue
			}
		}
		rep.Pass++
		st.Pass++
	}
	rep.DurationSec = time.Since(start).Seconds()
	if *outPath != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*outPath, append(b, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "mysqlcompat: write report:", err)
			os.Exit(1)
		}
	}
	fmt.Printf("mysqlcompat: total=%d pass=%d mkddb_errors=%d mysql_errors=%d mismatches=%d duration=%.2fs\n",
		rep.Total, rep.Pass, rep.MkddbErrors, rep.MysqlErrors, rep.Mismatches, rep.DurationSec)
	for cat, st := range rep.Categories {
		fmt.Printf("  %-28s total=%3d pass=%3d mkddb_err=%2d mysql_err=%2d mismatch=%2d\n", cat, st.Total, st.Pass, st.MkddbErrors, st.MysqlErrors, st.Mismatches)
	}
	nshow := *show
	if nshow > len(rep.Failures) {
		nshow = len(rep.Failures)
	}
	for i := 0; i < nshow; i++ {
		f := rep.Failures[i]
		fmt.Printf("FAIL #%d [%s] %s\n  SQL: %s\n", f.Index, f.Category, f.Kind, truncate(f.SQL, 220))
		if f.MkddbError != "" {
			fmt.Printf("  mkddb: %s\n", f.MkddbError)
		}
		if f.MysqlError != "" {
			fmt.Printf("  mysql: %s\n", f.MysqlError)
		}
		if f.Detail != "" {
			fmt.Printf("  detail: %s\n", f.Detail)
		}
	}
	if rep.Pass != rep.Total {
		os.Exit(1)
	}
}
