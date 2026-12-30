package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type sqlCase struct {
	ID            string `json:"id"`
	Input         string `json:"input"`
	Output        string `json:"output,omitempty"`
	ExpectedError string `json:"expected_error,omitempty"`
}

type caseResult struct {
	ID         string `json:"id"`
	Input      string `json:"input"`
	Kind       string `json:"kind,omitempty"`
	Status     string `json:"status"` // valid: accepted | rejected_unsupported_v0 | rejected_mysql_gap; invalid: rejected_expected | accepted_unexpected
	Error      string `json:"error,omitempty"`
	ErrorNorm  string `json:"error_norm,omitempty"`
	ExecStatus string `json:"execution_status,omitempty"` // executed | expected_error | execution_failed
	ExecError  string `json:"execution_error,omitempty"`
}

type kindCount struct {
	Total       int `json:"total"`
	Accepted    int `json:"accepted"`
	Unsupported int `json:"rejected_unsupported_v0"`
	SyntaxGap   int `json:"rejected_mysql_gap"`
}

type resultsFile struct {
	SourceFile            string               `json:"source_file"`
	SourceSHA256          string               `json:"source_sha256"`
	ValidTotal            int                  `json:"valid_total"`
	ValidAccepted         int                  `json:"valid_accepted"`
	ValidExecutedOK       int                  `json:"valid_execution_smoke_passed"`
	ValidExecutionFail    int                  `json:"valid_execution_smoke_failed"`
	ValidExecutionExpect  int                  `json:"valid_execution_smoke_expected_errors"`
	ValidUnsupported      int                  `json:"valid_rejected_unsupported_v0"`
	ValidSyntaxGap        int                  `json:"valid_rejected_mysql_gap"`
	InvalidTotal          int                  `json:"invalid_total"`
	InvalidRejectedOK     int                  `json:"invalid_rejected_expected"`
	InvalidAcceptedBad    int                  `json:"invalid_accepted_unexpected"`
	AcceptedByKind        map[string]int       `json:"accepted_by_kind"`
	Kinds                 map[string]kindCount `json:"valid_by_kind"`
	TopErrorReasons       []reasonCount        `json:"top_rejection_reasons"`
	AcceptedCases         []caseResult         `json:"accepted_cases"`
	ExecutionFailures     []caseResult         `json:"execution_smoke_failures"`
	ExecutionExpectedErrs []caseResult         `json:"execution_smoke_expected_error_cases,omitempty"`
	UnexpectedInvalid     []caseResult         `json:"unexpected_accepted_invalid_cases"`
	RejectedUnsupported   []caseResult         `json:"rejected_unsupported_v0_cases,omitempty"`
	RejectedGaps          []caseResult         `json:"rejected_mysql_gap_cases,omitempty"`
}

type reasonCount struct {
	Reason string `json:"reason"`
	Count  int    `json:"count"`
}

func main() {
	source := flag.String("source", "testdata/mysql_syntax/vitess/parse_test.go", "vendored Vitess parse_test.go")
	dataDir := flag.String("data-dir", "testdata/mysql_syntax", "directory for extracted JSON")
	out := flag.String("out", "testdata/mysql_syntax/results.json", "results JSON path")
	doExtract := flag.Bool("extract", false, "extract validSQL/invalidSQL cases from the vendored Go test file")
	doRun := flag.Bool("run", false, "run the parse conformance tests against mkddb")
	flag.Parse()
	if !*doExtract && !*doRun {
		*doExtract = true
		*doRun = true
	}
	if *doExtract {
		if err := extract(*source, *dataDir); err != nil {
			fatal(err)
		}
	}
	if *doRun {
		if err := run(*source, *dataDir, *out); err != nil {
			fatal(err)
		}
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "mysqlsyntax:", err)
	os.Exit(1)
}

func extract(source, dataDir string) error {
	valid, invalid, err := extractCases(source)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}
	vb, err := json.MarshalIndent(valid, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dataDir, "vitess_valid_sql.json"), append(vb, '\n'), 0o644); err != nil {
		return err
	}
	ib, err := json.MarshalIndent(invalid, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dataDir, "vitess_invalid_sql.json"), append(ib, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Printf("extracted %d validSQL and %d invalidSQL cases from %s -> %s\n", len(valid), len(invalid), source, dataDir)
	return nil
}

func extractCases(source string) ([]sqlCase, []sqlCase, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, source, nil, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("parse Go test source: %w", err)
	}
	var valid, invalid []sqlCase
	for _, decl := range f.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range vs.Names {
				if i >= len(vs.Values) {
					continue
				}
				switch name.Name {
				case "validSQL":
					valid = extractComposite(vs.Values[i], "V", false)
				case "invalidSQL":
					invalid = extractComposite(vs.Values[i], "I", true)
				}
			}
		}
	}
	if len(valid) == 0 || len(invalid) == 0 {
		return nil, nil, fmt.Errorf("validSQL=%d invalidSQL=%d extracted (expected both non-empty)", len(valid), len(invalid))
	}
	return valid, invalid, nil
}

func extractComposite(expr ast.Expr, prefix string, isInvalid bool) []sqlCase {
	cl, ok := expr.(*ast.CompositeLit)
	if !ok {
		return nil
	}
	var out []sqlCase
	for idx, elt := range cl.Elts {
		ecl, ok := elt.(*ast.CompositeLit)
		if !ok {
			continue
		}
		c := sqlCase{}
		for _, fe := range ecl.Elts {
			kv, ok := fe.(*ast.KeyValueExpr)
			if !ok {
				continue
			}
			key, ok := kv.Key.(*ast.Ident)
			if !ok {
				continue
			}
			s, ok := stringExpr(kv.Value)
			if !ok {
				continue
			}
			switch key.Name {
			case "input":
				c.Input = s
			case "output":
				if isInvalid {
					// In Vitess's invalidSQL table the output field holds the expected error.
					c.ExpectedError = s
				} else {
					c.Output = s
				}
			case "err":
				c.ExpectedError = s
			}
		}
		if c.Input == "" {
			continue
		}
		c.ID = fmt.Sprintf("%s%04d", prefix, idx+1)
		out = append(out, c)
	}
	return out
}

func stringExpr(e ast.Expr) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind == token.STRING {
			s, err := strconv.Unquote(x.Value)
			if err == nil {
				return s, true
			}
		}
	case *ast.BinaryExpr:
		if x.Op == token.ADD {
			l, ok1 := stringExpr(x.X)
			r, ok2 := stringExpr(x.Y)
			if ok1 && ok2 {
				return l + r, true
			}
		}
	case *ast.ParenExpr:
		return stringExpr(x.X)
	}
	return "", false
}

func run(source, dataDir, outPath string) error {
	validBytes, err := os.ReadFile(filepath.Join(dataDir, "vitess_valid_sql.json"))
	if err != nil {
		return err
	}
	var valid []sqlCase
	if err := json.Unmarshal(validBytes, &valid); err != nil {
		return err
	}
	invalidBytes, err := os.ReadFile(filepath.Join(dataDir, "vitess_invalid_sql.json"))
	if err != nil {
		return err
	}
	var invalid []sqlCase
	if err := json.Unmarshal(invalidBytes, &invalid); err != nil {
		return err
	}
	res := resultsFile{
		SourceFile:     source,
		SourceSHA256:   fileSHA256(source),
		ValidTotal:     len(valid),
		InvalidTotal:   len(invalid),
		AcceptedByKind: map[string]int{},
		Kinds:          map[string]kindCount{},
	}
	errCounts := map[string]int{}
	for _, c := range valid {
		kind := statementKind(c.Input)
		st, errStr := parseCase(c.Input)
		cr := caseResult{ID: c.ID, Input: c.Input, Kind: kind, Status: st, Error: errStr}
		kc := res.Kinds[kind]
		kc.Total++
		switch st {
		case "accepted":
			res.ValidAccepted++
			res.AcceptedByKind[kind]++
			kc.Accepted++
			switch outcome, execErr := executeSmoke(c.ID, c.Input); outcome {
			case smokeOK:
				cr.ExecStatus = "executed"
				res.ValidExecutedOK++
			case smokeExpectedErr:
				cr.ExecStatus = "expected_error"
				cr.ExecError = execErr
				res.ValidExecutionExpect++
				res.ExecutionExpectedErrs = append(res.ExecutionExpectedErrs, cr)
			default:
				cr.ExecStatus = "execution_failed"
				cr.ExecError = execErr
				res.ValidExecutionFail++
				res.ExecutionFailures = append(res.ExecutionFailures, cr)
			}
			res.AcceptedCases = append(res.AcceptedCases, cr)
		case "rejected_unsupported_v0":
			res.ValidUnsupported++
			kc.Unsupported++
			cr.ErrorNorm = normalizeErr(errStr)
			errCounts[cr.ErrorNorm]++
			res.RejectedUnsupported = append(res.RejectedUnsupported, cr)
		default:
			res.ValidSyntaxGap++
			kc.SyntaxGap++
			cr.ErrorNorm = normalizeErr(errStr)
			errCounts[cr.ErrorNorm]++
			res.RejectedGaps = append(res.RejectedGaps, cr)
		}
		res.Kinds[kind] = kc
	}
	for _, c := range invalid {
		_, parseErr := query.Parse(c.Input)
		cr := caseResult{ID: c.ID, Input: c.Input}
		if parseErr == nil {
			cr.Status = "accepted_unexpected"
			res.InvalidAcceptedBad++
			res.UnexpectedInvalid = append(res.UnexpectedInvalid, cr)
		} else {
			cr.Status = "rejected_expected"
			cr.Error = parseErr.Error()
			res.InvalidRejectedOK++
		}
	}
	for reason, n := range errCounts {
		res.TopErrorReasons = append(res.TopErrorReasons, reasonCount{Reason: reason, Count: n})
	}
	sort.Slice(res.TopErrorReasons, func(i, j int) bool {
		if res.TopErrorReasons[i].Count != res.TopErrorReasons[j].Count {
			return res.TopErrorReasons[i].Count > res.TopErrorReasons[j].Count
		}
		return res.TopErrorReasons[i].Reason < res.TopErrorReasons[j].Reason
	})
	if len(res.TopErrorReasons) > 25 {
		res.TopErrorReasons = res.TopErrorReasons[:25]
	}
	// Sort rejected lists by ID for deterministic output, but keep accepted list order.
	// Write JSON results.
	if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(outPath, append(b, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Printf("Vitess MySQL syntax corpus vs mkddb parser\n")
	fmt.Printf("validSQL: total=%d accepted=%d (execution_smoke_ok=%d execution_smoke_expected_error=%d execution_smoke_fail=%d) rejected_unsupported_v0=%d rejected_mysql_gap=%d\n",
		res.ValidTotal, res.ValidAccepted, res.ValidExecutedOK, res.ValidExecutionExpect, res.ValidExecutionFail, res.ValidUnsupported, res.ValidSyntaxGap)
	fmt.Printf("invalidSQL: total=%d rejected_as_expected=%d accepted_unexpected=%d\n",
		res.InvalidTotal, res.InvalidRejectedOK, res.InvalidAcceptedBad)
	fmt.Printf("accepted by statement kind: ")
	var kinds []string
	for k := range res.AcceptedByKind {
		kinds = append(kinds, k)
	}
	sort.Strings(kinds)
	for _, k := range kinds {
		fmt.Printf("%s=%d ", k, res.AcceptedByKind[k])
	}
	fmt.Println()
	fmt.Println("top rejection reasons:")
	for _, rc := range res.TopErrorReasons[:min(15, len(res.TopErrorReasons))] {
		fmt.Printf("  %4d  %s\n", rc.Count, rc.Reason)
	}
	return nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func parseCase(sql string) (string, string) {
	_, err := query.Parse(sql)
	if err == nil {
		return "accepted", ""
	}
	msg := err.Error()
	if isUnsupportedV0(msg) {
		return "rejected_unsupported_v0", msg
	}
	return "rejected_mysql_gap", msg
}

func isUnsupportedV0(msg string) bool {
	l := strings.ToLower(msg)
	markers := []string{
		"unsupported",
		"only create table",
		"only drop table",
		"explain supports only",
		"only count(*) is supported",
		"expected sql statement",
	}
	for _, m := range markers {
		if strings.Contains(l, m) {
			return true
		}
	}
	return false
}

var (
	reLineNear = regexp.MustCompile(`^line \d+ near "[^"]*":\s*`)
	reLineOnly = regexp.MustCompile(`^line \d+:\s*`)
)

func normalizeErr(msg string) string {
	m := reLineNear.ReplaceAllString(msg, "")
	m = reLineOnly.ReplaceAllString(m, "")
	if len(m) > 160 {
		m = m[:160]
	}
	return m
}

var leadingComments = regexp.MustCompile(`(?s)^(?:\s|/\*.*?\*/|--[^\n]*\n|#[^\n]*\n)*`)

func statementKind(sql string) string {
	s := leadingComments.ReplaceAllString(sql, "")
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return "EMPTY"
	}
	w := strings.ToUpper(fields[0])
	w = strings.Trim(w, "(`")
	switch w {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "SHOW", "SET", "WITH", "REPLACE", "VALUES", "EXPLAIN", "USE", "START", "BEGIN", "COMMIT", "ROLLBACK", "LOCK", "UNLOCK", "RENAME", "TRUNCATE", "ANALYZE", "OPTIMIZE", "REPAIR", "CHECK", "LOAD", "GRANT", "REVOKE", "CALL", "DO", "HANDLER", "PREPARE", "EXECUTE", "DEALLOCATE", "FLUSH", "KILL", "RESET", "PURGE", "SAVEPOINT", "RELEASE", "XA", "DESCRIBE", "DESC":
		return w
	}
	return w
}

func fileSHA256(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return sha256Hex(b)
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
