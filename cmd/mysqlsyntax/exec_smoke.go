package main

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb"
	"world.local/playground/internal/mkddb/query"
)

type smokeOutcome int

const (
	smokeOK smokeOutcome = iota
	smokeExpectedErr
	smokeFailed
)

// smokeExpectedError pins one accepted MySQL-parity error for a corpus case.
type smokeExpectedError struct {
	Code  int
	State string
}

// smokeExpectedErrors lists corpus cases where the synthesized schema/statement
// is valid MySQL syntax but MySQL itself rejects execution with a specific
// diagnostic (for example partition DDL on a non-partitioned table). Each entry
// is exact: both error code and SQLSTATE must match, and only the final
// statement (not parsing or synthesized setup) may raise it.
var smokeExpectedErrors = map[string]smokeExpectedError{
	"V0040": {1067, "42000"},
	"V0041": {1067, "42000"},
	"V0594": {1067, "42000"},
	"V0632": {1505, "HY000"},
	"V0633": {1505, "HY000"},
	"V0639": {1505, "HY000"},
	"V0640": {1505, "HY000"},
	"V0641": {1505, "HY000"},
	"V0642": {1505, "HY000"},
	"V0643": {1505, "HY000"},
	"V0644": {1505, "HY000"},
	"V0672": {1505, "HY000"},
	"V0901": {1305, "42000"},
	"V0902": {1305, "42000"},
	"V1209": {1747, "HY000"},
	"V1210": {1747, "HY000"},
	"V1213": {1747, "HY000"},
	"V1214": {1747, "HY000"},
	"V1215": {1747, "HY000"},
	"V1216": {1747, "HY000"},
	"V1217": {1747, "HY000"},
	"V1379": {3141, "22032"},
	"V1448": {3141, "22032"},
	"V1455": {3141, "22032"},
	"V1461": {3141, "22032"},
	"V0084": {3516, "22S01"},
	"V1480": {1210, "HY000"},
}

func smokeErrorMatches(id string, err error) bool {
	exp, ok := smokeExpectedErrors[id]
	if !ok || err == nil {
		return false
	}
	code, state := mkddb.ErrorCode(err)
	if code == 0 {
		return false
	}
	if state == "" {
		var st interface{ MySQLState() string }
		if errors.As(err, &st) {
			state = st.MySQLState()
		}
	}
	return code == exp.Code && (exp.State == "" || state == exp.State)
}

// executeSmoke runs one parsed statement against a fresh mkddb database with a
// synthesized minimal schema derived from the statement AST. It is a smoke test
// of the executor, not a semantic oracle comparison against MySQL results.
func executeSmoke(id, sql string) (smokeOutcome, string) {
	stmt, err := query.Parse(sql)
	if err != nil {
		return smokeFailed, err.Error()
	}
	dir, err := os.MkdirTemp("", "mkddb-mysqlsyntax-*")
	if err != nil {
		return smokeFailed, err.Error()
	}
	defer os.RemoveAll(dir)
	db, err := mkddb.Open(dir)
	if err != nil {
		return smokeFailed, err.Error()
	}
	defer db.Close()

	setupSQL, err := buildSmokeSetup(stmt)
	if err != nil {
		return smokeFailed, "schema synthesis: " + err.Error()
	}
	if setupSQL != "" {
		for _, one := range strings.Split(setupSQL, ";\n") {
			one = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(one), ";"))
			if one == "" {
				continue
			}
			if _, err := db.Exec(one); err != nil {
				return smokeFailed, "setup: " + err.Error()
			}
		}
	}
	args := make([]any, stmt.PlaceholderCount)
	if isQuerySmokeKind(stmt.Kind) {
		if _, err := db.Query(sql, args...); err != nil {
			if smokeErrorMatches(id, err) {
				return smokeExpectedErr, err.Error()
			}
			return smokeFailed, err.Error()
		}
		return smokeOK, ""
	}
	if isExecSmokeKind(stmt.Kind) {
		if _, err := db.Exec(sql, args...); err != nil {
			if smokeErrorMatches(id, err) {
				return smokeExpectedErr, err.Error()
			}
			return smokeFailed, err.Error()
		}
		return smokeOK, ""
	}
	return smokeFailed, "unsupported statement kind " + stmt.Kind
}

func isQuerySmokeKind(kind string) bool {
	switch kind {
	case "select", "with_select", "values", "explain", "explain_other", "show", "describe", "desc", "vexplain":
		return true
	}
	return false
}

func isExecSmokeKind(kind string) bool {
	switch kind {
	case "create_table", "drop_table", "insert", "replace", "update", "delete",
		"set", "use", "transaction", "flush", "lock", "unlock", "table_admin", "reset", "kill", "grant",
		"truncate", "rename_table", "create_database", "drop_database", "alter_database",
		"alter_vschema", "alter_vitess_migration", "create_other", "drop_other", "alter_other", "rename_other",
		"do", "alter_table", "create_index", "drop_index", "create_view", "drop_view", "alter_view",
		"create_procedure", "create_function", "drop_routine", "call", "prepare", "execute", "deallocate",
		"drop_prepare", "load", "savepoint", "release", "purge", "revert", "stream", "vstream":
		return true
	}
	return false
}

type smokeTable struct {
	name       string
	cols       map[string]bool
	stringCols map[string]bool
}

type smokeScope struct {
	parent      *smokeScope
	aliases     map[string]string // qualifier (alias or table name) -> table name
	nonBase     map[string]bool   // CTE/derived/table-function qualifiers
	defaultTbl  string
	tablesOrder []string
}

type smokeBuilder struct {
	tables map[string]*smokeTable
	extras []string
}

func newSmokeBuilder() *smokeBuilder {
	return &smokeBuilder{tables: map[string]*smokeTable{}}
}

func (b *smokeBuilder) addExtra(sql string) {
	b.extras = append(b.extras, sql)
}

func (b *smokeBuilder) ensureTable(name string) *smokeTable {
	n := strings.ToLower(strings.TrimSpace(name))
	if i := strings.LastIndexByte(n, '.'); i >= 0 {
		n = n[i+1:]
	}
	t, ok := b.tables[n]
	if !ok {
		t = &smokeTable{name: n, cols: map[string]bool{}, stringCols: map[string]bool{}}
		b.tables[n] = t
	}
	return t
}

func (b *smokeBuilder) addCol(table, col string) {
	col = strings.ToLower(strings.TrimSpace(col))
	if col == "" {
		return
	}
	t := b.ensureTable(table)
	t.cols[col] = true
}

func (b *smokeBuilder) addStringCol(table, col string) {
	b.addCol(table, col)
	col = strings.ToLower(strings.TrimSpace(col))
	b.ensureTable(table).stringCols[col] = true
}

func (s *smokeScope) lookupTable(qual string) (string, bool, bool) {
	q := strings.ToLower(qual)
	for cur := s; cur != nil; cur = cur.parent {
		if tbl, ok := cur.aliases[q]; ok {
			return tbl, false, true
		}
		if cur.nonBase[q] {
			return "", true, true
		}
	}
	return "", false, false
}

func (s *smokeScope) defaultTable() string {
	for cur := s; cur != nil; cur = cur.parent {
		if cur.defaultTbl != "" {
			return cur.defaultTbl
		}
	}
	return ""
}

func (b *smokeBuilder) collectColumnRef(scope *smokeScope, ref *query.ColumnRef) {
	if scope == nil {
		return
	}
	if len(ref.Qualifiers) > 0 {
		q := ref.Qualifiers[len(ref.Qualifiers)-1]
		if tbl, nonBase, ok := scope.lookupTable(q); ok {
			if !nonBase {
				b.addCol(tbl, ref.Name)
			}
			return
		}
		if isSimpleSmokeIdent(q) {
			t := b.ensureTable(q)
			b.addCol(t.name, ref.Name)
		}
		return
	}
	if tbl := scope.defaultTable(); tbl != "" {
		b.addCol(tbl, ref.Name)
	}
}

func isSimpleSmokeIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' {
			continue
		}
		return false
	}
	return true
}

func (b *smokeBuilder) collectExpr(scope *smokeScope, e query.Expr) {
	if e == nil {
		return
	}
	switch x := e.(type) {
	case *query.Literal, *query.Placeholder, *query.VariableExpr, *query.DefaultExpr, *query.StarExpr:
		return
	case *query.ColumnRef:
		b.collectColumnRef(scope, x)
	case *query.UnaryExpr:
		b.collectExpr(scope, x.X)
	case *query.BinaryExpr:
		b.collectExpr(scope, x.Left)
		b.collectExpr(scope, x.Right)
	case *query.BetweenExpr:
		b.collectExpr(scope, x.X)
		b.collectExpr(scope, x.Low)
		b.collectExpr(scope, x.High)
	case *query.InExpr:
		b.collectExpr(scope, x.X)
		for _, it := range x.List {
			b.collectExpr(scope, it)
		}
		if x.Query != nil {
			b.collectQuery(x.Query, scope)
		}
	case *query.IsNullExpr:
		b.collectExpr(scope, x.X)
	case *query.LikeExpr:
		b.collectExpr(scope, x.X)
		b.collectExpr(scope, x.Pattern)
		b.collectExpr(scope, x.Escape)
	case *query.MemberOfExpr:
		b.collectExpr(scope, x.X)
		b.collectExpr(scope, x.Set)
	case *query.CaseExpr:
		b.collectExpr(scope, x.Operand)
		for _, w := range x.Whens {
			b.collectExpr(scope, w.Cond)
			b.collectExpr(scope, w.Value)
		}
		b.collectExpr(scope, x.Else)
	case *query.FuncCall:
		for _, a := range x.Args {
			b.collectExpr(scope, a)
		}
		if x.Over != nil {
			for _, pe := range x.Over.PartitionBy {
				b.collectExpr(scope, pe)
			}
			for _, o := range x.Over.OrderBy {
				b.collectExpr(scope, o.Expr)
			}
		}
		for _, o := range x.OrderBy {
			b.collectExpr(scope, o.Expr)
		}
		if x.Limit != nil {
			b.collectExpr(scope, x.Limit)
		}
	case *query.CastExpr:
		b.collectExpr(scope, x.X)
	case *query.IntervalExpr:
		b.collectExpr(scope, x.Value)
	case *query.CollateExpr:
		b.collectExpr(scope, x.X)
	case *query.ExistsExpr:
		if x.Query != nil {
			b.collectQuery(x.Query, scope)
		}
	case *query.SubqueryExpr:
		if x.Query != nil {
			b.collectQuery(x.Query, scope)
		}
	case *query.TupleExpr:
		for _, v := range x.Values {
			b.collectExpr(scope, v)
		}
	case *query.MatchExpr:
		for _, c := range x.Columns {
			b.collectExpr(scope, c)
		}
		b.collectExpr(scope, x.Against)
	case *query.RowExpr:
		for _, v := range x.Values {
			b.collectExpr(scope, v)
		}
	case *query.ExtractExpr:
		b.collectExpr(scope, x.X)
	case *query.TrimExpr:
		b.collectExpr(scope, x.X)
		b.collectExpr(scope, x.Rem)
	case *query.PositionExpr:
		b.collectExpr(scope, x.Substr)
		b.collectExpr(scope, x.Str)
	}
}

func (b *smokeBuilder) collectQuery(sel *query.Select, parent *smokeScope) {
	if sel == nil {
		return
	}
	scope := &smokeScope{parent: parent, aliases: map[string]string{}, nonBase: map[string]bool{}}
	if sel.With != nil {
		for _, cte := range sel.With.CTEs {
			scope.nonBase[strings.ToLower(cte.Name)] = true
		}
		for _, cte := range sel.With.CTEs {
			b.collectQuery(cte.Query, scope)
		}
	}
	if sel.From != nil {
		b.collectTableExpr(scope, sel.From)
	}
	if len(sel.Values) > 0 {
		for _, row := range sel.Values {
			for _, e := range row {
				b.collectExpr(scope, e)
			}
		}
	}
	for _, it := range sel.Items {
		if !it.Star {
			b.collectExpr(scope, it.Expr)
		}
	}
	b.collectExpr(scope, sel.Where)
	for _, g := range sel.GroupBy {
		if g.Expr != nil {
			b.collectExpr(scope, g.Expr)
		} else if g.Column != "" {
			b.collectColumnRef(scope, &query.ColumnRef{Name: g.Column})
		}
	}
	b.collectExpr(scope, sel.Having)
	for _, o := range sel.OrderBy {
		if o.Expr != nil {
			b.collectExpr(scope, o.Expr)
		} else if o.Column != "" {
			b.collectColumnRef(scope, &query.ColumnRef{Name: o.Column})
		}
	}
	for _, wd := range sel.Window {
		if wd.Spec != nil {
			for _, pe := range wd.Spec.PartitionBy {
				b.collectExpr(scope, pe)
			}
			for _, o := range wd.Spec.OrderBy {
				b.collectExpr(scope, o.Expr)
			}
		}
	}
	b.collectExpr(scope, sel.LimitExpr)
	b.collectExpr(scope, sel.OffsetExpr)
	for _, u := range sel.Unions {
		b.collectQuery(u.Select, parent)
	}
}

func (b *smokeBuilder) collectTableExpr(scope *smokeScope, te query.TableExpr) {
	if te == nil {
		return
	}
	switch x := te.(type) {
	case *query.TableName:
		name := strings.ToLower(x.Name)
		alias := name
		if x.HasAlias && x.Alias != "" {
			alias = strings.ToLower(x.Alias)
		}
		if name == "dual" && !x.HasAlias {
			return
		}
		qname := name
		if len(scope.nonBase) > 0 && scope.nonBase[name] {
			scope.nonBase[alias] = true
			return
		}
		t := b.ensureTable(qname)
		scope.aliases[alias] = t.name
		scope.aliases[name] = t.name
		if scope.defaultTbl == "" {
			scope.defaultTbl = t.name
		}
		seen := false
		for _, tn := range scope.tablesOrder {
			if tn == t.name {
				seen = true
				break
			}
		}
		if !seen {
			scope.tablesOrder = append(scope.tablesOrder, t.name)
		}
		for _, ca := range x.ColumnAliases {
			b.addCol(t.name, ca)
		}
	case *query.DerivedTable:
		b.collectQuery(x.Query, scope)
		if x.Query != nil && len(x.ColumnAliases) > 0 {
			if tn, ok := x.Query.From.(*query.TableName); ok && x.Query.Star {
				tbl := smokeCleanToken(tn.Name)
				if _, exists := b.tables[tbl]; exists {
					for _, ca := range x.ColumnAliases {
						b.addCol(tbl, ca)
					}
				}
			}
		}
		if x.HasAlias && x.Alias != "" {
			scope.nonBase[strings.ToLower(x.Alias)] = true
		}
	case *query.TableFunction:
		for _, a := range x.Args {
			b.collectExpr(scope, a)
		}
		if x.HasAlias && x.Alias != "" {
			scope.nonBase[strings.ToLower(x.Alias)] = true
		}
	case *query.JoinedTable:
		b.collectTableExpr(scope, x.Left)
		b.collectTableExpr(scope, x.Right)
		if len(x.Using) > 0 {
			tables := smokeBaseTables(scope, x.Left)
			tables = append(tables, smokeBaseTables(scope, x.Right)...)
			for _, col := range x.Using {
				for _, tbl := range tables {
					b.addCol(tbl, col)
				}
			}
		}
		b.collectExpr(scope, x.On)
	}
}

func smokeBaseTables(scope *smokeScope, te query.TableExpr) []string {
	var out []string
	switch x := te.(type) {
	case *query.TableName:
		name := strings.ToLower(x.Name)
		alias := name
		if x.HasAlias && x.Alias != "" {
			alias = strings.ToLower(x.Alias)
		}
		if tbl, ok := scope.aliases[alias]; ok {
			out = append(out, tbl)
		} else if tbl, ok := scope.aliases[name]; ok {
			out = append(out, tbl)
		}
	case *query.JoinedTable:
		out = append(out, smokeBaseTables(scope, x.Left)...)
		out = append(out, smokeBaseTables(scope, x.Right)...)
	}
	return out
}

func (b *smokeBuilder) collectUpdate(u *query.Update) {
	scope := &smokeScope{aliases: map[string]string{}, nonBase: map[string]bool{}}
	if u.From != nil {
		b.collectTableExpr(scope, u.From)
	} else if u.Table != "" {
		b.collectTableExpr(scope, &query.TableName{Name: u.Table})
	}
	for _, a := range u.Assignments {
		col := strings.ToLower(a.Column)
		if i := strings.LastIndexByte(col, '.'); i >= 0 {
			col = col[i+1:]
		}
		if len(a.Qualifiers) > 0 {
			q := strings.ToLower(a.Qualifiers[len(a.Qualifiers)-1])
			if tbl, nonBase, ok := scope.lookupTable(q); ok {
				if !nonBase {
					b.addCol(tbl, col)
				}
			}
		} else if t := scope.defaultTable(); t != "" {
			b.addCol(t, col)
		}
		b.collectExpr(scope, a.Expr)
	}
	b.collectExpr(scope, u.Where)
	for _, o := range u.OrderBy {
		b.collectExpr(scope, o.Expr)
	}
	b.collectExpr(scope, u.Limit)
}

func (b *smokeBuilder) collectDelete(d *query.Delete) {
	scope := &smokeScope{aliases: map[string]string{}, nonBase: map[string]bool{}}
	if d.FromTables != nil {
		b.collectTableExpr(scope, d.FromTables)
	} else if d.Table != "" {
		b.collectTableExpr(scope, &query.TableName{Name: d.Table})
	}
	b.collectExpr(scope, d.Where)
	for _, o := range d.OrderBy {
		b.collectExpr(scope, o.Expr)
	}
	b.collectExpr(scope, d.Limit)
}

func (b *smokeBuilder) collectInsert(in *query.Insert) {
	target := strings.ToLower(in.Table)
	if i := strings.LastIndexByte(target, '.'); i >= 0 {
		target = target[i+1:]
	}
	t := b.ensureTable(target)
	scope := &smokeScope{aliases: map[string]string{target: target}, nonBase: map[string]bool{}, defaultTbl: target}
	var onDupCols []string
	seenOnDup := map[string]bool{}
	for _, a := range in.OnDuplicate {
		cn := smokeCleanToken(a.Column)
		if cn != "" && !seenOnDup[cn] {
			seenOnDup[cn] = true
			onDupCols = append(onDupCols, cn)
		}
	}
	if len(in.Columns) > 0 {
		for _, c := range in.Columns {
			b.addCol(target, c)
		}
		for _, row := range in.Rows {
			for i, e := range row {
				if i < len(in.Columns) {
					b.collectExpr(scope, e)
					if isStringLiteralExpr(e) || isStringyExpr(e) {
						b.addStringCol(target, in.Columns[i])
					}
				}
			}
		}
	} else if len(in.Rows) > 0 {
		maxCols := 0
		for _, row := range in.Rows {
			if len(row) > maxCols {
				maxCols = len(row)
			}
		}
		if maxCols == 0 {
			b.addCol(target, "c1")
		} else {
			var targetCols []string
			if len(onDupCols) > 0 {
				targetCols = append(targetCols, onDupCols...)
			}
			for i := 0; len(targetCols) < maxCols; i++ {
				cand := fmt.Sprintf("c%d", i+1)
				dup := false
				for _, existing := range targetCols {
					if existing == cand {
						dup = true
						break
					}
				}
				if dup {
					continue
				}
				targetCols = append(targetCols, cand)
			}
			if len(targetCols) > maxCols {
				targetCols = targetCols[:maxCols]
			}
			for _, cn := range targetCols {
				b.addCol(target, cn)
			}
		}
		for _, row := range in.Rows {
			for i, e := range row {
				col := fmt.Sprintf("c%d", i+1)
				if len(in.Columns) > i {
					col = in.Columns[i]
				}
				b.collectExpr(scope, e)
				if isStringLiteralExpr(e) {
					b.addStringCol(target, col)
				}
			}
		}
	} else if len(in.SetAssignments) > 0 {
		for _, a := range in.SetAssignments {
			b.addCol(target, a.Column)
			b.collectExpr(scope, a.Expr)
			if isStringLiteralExpr(a.Expr) {
				b.addStringCol(target, a.Column)
			}
		}
	}
	for _, a := range in.OnDuplicate {
		b.addCol(target, a.Column)
		b.collectExpr(scope, a.Expr)
	}
	if in.SelectQuery != nil {
		b.collectQuery(in.SelectQuery, nil)
		if len(in.Columns) > 0 && in.SelectQuery.Star && in.SelectQuery.From != nil {
			if tn, ok := in.SelectQuery.From.(*query.TableName); ok {
				tbl := smokeCleanToken(tn.Name)
				for _, c := range in.Columns {
					b.addCol(tbl, c)
				}
			}
		}
		if len(in.Columns) == 0 {
			n := estimateSelectOutputCols(in.SelectQuery)
			if n > 0 && len(t.cols) < n {
				for i := 0; i < n; i++ {
					b.addCol(target, fmt.Sprintf("c%d", i+1))
				}
			}
		}
	}
	if len(t.cols) == 0 {
		b.addCol(target, "id")
	}
}

func estimateSelectOutputCols(sel *query.Select) int {
	if sel == nil {
		return 0
	}
	n := 0
	for _, it := range sel.Items {
		if it.Star {
			return 0
		}
		n++
	}
	return n
}

var reSmokeShowTable = regexp.MustCompile(`(?is)\bshow\s+(?:full\s+|extended\s+)*(?:create\s+table|columns|fields|index|indexes|keys)\s+(?:from|in)?\s*([^\s;]+)`)
var reSmokeDescribe = regexp.MustCompile(`(?is)^\s*(?:describe|desc)\s+([^\s;]+)`)

func (b *smokeBuilder) setupShow(raw string) {
	clean := regexp.MustCompile(`(?s)/\*.*?\*/`).ReplaceAllString(raw, " ")
	if m := reSmokeShowTable.FindStringSubmatch(clean); m != nil {
		t := b.ensureTable(smokeCleanToken(m[1]))
		if len(t.cols) == 0 {
			b.addCol(t.name, "id")
		}
	}
}

func (b *smokeBuilder) setupDescribe(raw string) {
	clean := regexp.MustCompile(`(?s)/\*.*?\*/`).ReplaceAllString(raw, " ")
	m := reSmokeDescribe.FindStringSubmatch(clean)
	if m == nil {
		return
	}
	rest := strings.ToLower(m[1])
	if rest == "select" || rest == "with" || rest == "insert" || rest == "update" || rest == "delete" || rest == "explain" {
		return
	}
	t := b.ensureTable(smokeCleanToken(m[1]))
	if len(t.cols) == 0 {
		b.addCol(t.name, "id")
	}
}

func smokeCleanToken(tok string) string {
	tok = strings.TrimSpace(strings.Trim(tok, ",;"))
	tok = strings.Trim(tok, "`'\"")
	if i := strings.LastIndexByte(tok, '.'); i >= 0 {
		tok = tok[i+1:]
	}
	tok = strings.Trim(tok, "`'\"()")
	return strings.ToLower(tok)
}

func smokeValidCol(s string) bool {
	return isSimpleSmokeIdent(s)
}

var reSmokeAlterTarget = regexp.MustCompile("(?is)^\\s*alter\\s+(?:online\\s+|offline\\s+|ignore\\s+)*table\\s+(?:if\\s+exists\\s+)?((?:`[^`]*`|`[^`]*``[^`]*`|[^\\s,]+))")
var reSmokeAlterModify = regexp.MustCompile(`(?is)\bmodify\s+(?:column\s+)?([^\s,()]+)`)
var reSmokeAlterChange = regexp.MustCompile(`(?is)\bchange\s+(?:column\s+)?([^\s,()]+)`)
var reSmokeAlterDrop = regexp.MustCompile(`(?is)\bdrop\s+(?:column\s+)?([^\s,()]+)`)
var reSmokeAlterRenameCol = regexp.MustCompile(`(?is)\brename\s+column\s+([^\s,()]+)`)
var reSmokeAlterAfter = regexp.MustCompile(`(?is)\bafter\s+([^\s,()]+)`)
var reSmokeAlterColumn = regexp.MustCompile(`(?is)\balter\s+(?:column\s+)?([^\s,()]+)`)
var reSmokeAlterKeyCols = regexp.MustCompile(`(?is)\badd\s+(?:constraint\s+\S+\s+)?(?:primary\s+key|unique(?:\s+(?:key|index))?|foreign\s+key|fulltext(?:\s+(?:key|index))?|spatial(?:\s+(?:key|index))?|key|index)(?:\s+[^\s(]+)?\s*\(([^)]*)\)`)
var reSmokeAlterDropFK = regexp.MustCompile(`(?is)\bdrop\s+foreign\s+key\s+(\S+)`)
var reSmokeAlterDropIndex = regexp.MustCompile(`(?is)\bdrop\s+(?:index|key)\s+(\S+)`)

func (b *smokeBuilder) setupAlterTable(raw string) {
	cleanRaw := regexp.MustCompile(`(?s)/\*.*?\*/`).ReplaceAllString(raw, " ")
	m := reSmokeAlterTarget.FindStringSubmatch(cleanRaw)
	if m == nil {
		return
	}
	table := smokeCleanToken(m[1])
	t := b.ensureTable(table)
	b.addCol(table, "__smoke_base")
	addName := func(tok string) {
		n := smokeCleanToken(tok)
		up := strings.ToUpper(n)
		switch up {
		case "PRIMARY", "FOREIGN", "INDEX", "KEY", "CHECK", "CONSTRAINT", "COLUMN", "PARTITION", "TO", "TABLESPACE":
			return
		}
		if n != "" && smokeValidCol(n) {
			t.cols[n] = true
		}
	}
	for _, re := range []*regexp.Regexp{reSmokeAlterModify, reSmokeAlterChange, reSmokeAlterDrop, reSmokeAlterRenameCol, reSmokeAlterAfter} {
		for _, mm := range re.FindAllStringSubmatch(cleanRaw, -1) {
			addName(mm[1])
		}
	}
	for _, mm := range reSmokeAlterColumn.FindAllStringSubmatch(cleanRaw, -1) {
		up := strings.ToUpper(smokeCleanToken(mm[1]))
		if up == "INDEX" || up == "CHECK" || up == "TABLE" {
			continue
		}
		addName(mm[1])
	}
	for _, mm := range reSmokeAlterKeyCols.FindAllStringSubmatch(cleanRaw, -1) {
		for _, c := range strings.Split(mm[1], ",") {
			addName(c)
		}
	}
	// Synth prerequisites for DROP constraints/indexes so those statements hit
	// a matching catalog object in the fresh smoke database.
	if strings.Contains(strings.ToLower(cleanRaw), "drop primary key") {
		b.addExtra("ALTER TABLE `" + table + "` ADD PRIMARY KEY (`__smoke_base`)")
	}
	for _, mm := range reSmokeAlterDropFK.FindAllStringSubmatch(cleanRaw, -1) {
		name := smokeCleanToken(mm[1])
		if name != "" {
			b.addExtra("ALTER TABLE `" + table + "` ADD CONSTRAINT `" + name + "` FOREIGN KEY (`__smoke_base`) REFERENCES `__smoke_ref` (`a`)")
		}
	}
	for _, mm := range reSmokeAlterDropIndex.FindAllStringSubmatch(cleanRaw, -1) {
		name := smokeCleanToken(mm[1])
		if name != "" {
			b.addExtra("CREATE INDEX `" + name + "` ON `" + table + "` (`__smoke_base`)")
		}
	}
}

var reSmokeCreateIndex = regexp.MustCompile(`(?is)^\s*create\s+(unique\s+|fulltext\s+|spatial\s+)?index\s+(?:if\s+not\s+exists\s+)?([^\s(]+)\s+(?:using\s+\S+\s+)?on\s+([^\s(]+)\s*\(([^)]*)\)`)
var reSmokeDropIndex = regexp.MustCompile(`(?is)^\s*drop\s+index\s+([^\s]+)\s+on\s+([^\s;]+)`)

func (b *smokeBuilder) setupIndex(kind, raw string) {
	raw = regexp.MustCompile(`(?s)/\*.*?\*/`).ReplaceAllString(raw, " ")
	switch kind {
	case "create_index":
		m := reSmokeCreateIndex.FindStringSubmatch(raw)
		if m == nil {
			return
		}
		table := smokeCleanToken(m[3])
		b.ensureTable(table)
		for _, c := range strings.Split(m[4], ",") {
			tok, _ := splitFirstSmokeToken(strings.TrimSpace(c))
			n := smokeCleanToken(tok)
			if n != "" && smokeValidCol(n) {
				b.addCol(table, n)
			}
		}
	case "drop_index":
		m := reSmokeDropIndex.FindStringSubmatch(raw)
		if m == nil {
			return
		}
		idxName := smokeCleanToken(m[1])
		table := smokeCleanToken(m[2])
		b.ensureTable(table)
		b.addCol(table, "id")
		b.addExtra("CREATE INDEX `" + idxName + "` ON `" + table + "` (`id`)")
	}
}

func splitFirstSmokeToken(s string) (string, string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	if s[0] == '`' {
		i := 1
		for i < len(s) {
			if s[i] == '`' {
				if i+1 < len(s) && s[i+1] == '`' {
					i += 2
					continue
				}
				i++
				break
			}
			i++
		}
		return s[:i], strings.TrimSpace(s[i:])
	}
	i := 0
	for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '(' && s[i] != ')' && s[i] != ',' && s[i] != ';' {
		i++
	}
	return s[:i], strings.TrimSpace(s[i:])
}

func smokeParseView(raw string) (name string, querySQL string, ok bool) {
	low := strings.ToLower(raw)
	idx := strings.Index(low, " view ")
	if idx < 0 {
		return "", "", false
	}
	rest := strings.TrimSpace(raw[idx+len(" view "):])
	nameTok, rest := splitFirstSmokeToken(rest)
	name = smokeCleanToken(nameTok)
	if strings.HasPrefix(rest, "(") {
		if end := strings.IndexByte(rest, ')'); end >= 0 {
			rest = strings.TrimSpace(rest[end+1:])
		}
	}
	lowerRest := strings.ToLower(rest)
	asIdx := strings.Index(lowerRest, " as ")
	if asIdx < 0 {
		if strings.HasPrefix(lowerRest, "as ") {
			rest = strings.TrimSpace(rest[3:])
		} else {
			return name, "", false
		}
	} else {
		rest = strings.TrimSpace(rest[asIdx+4:])
	}
	q := strings.TrimSpace(rest)
	if i := strings.LastIndex(strings.ToLower(q), " with "); i >= 0 && strings.Contains(strings.ToLower(q[i:]), "check option") {
		q = strings.TrimSpace(q[:i])
	}
	q = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(q), ";"))
	return name, q, name != ""
}

func (b *smokeBuilder) setupView(kind, raw string) {
	switch kind {
	case "create_view", "alter_view":
		name, q, ok := smokeParseView(raw)
		if ok && q != "" {
			if st, err := query.Parse(q); err == nil && st.Select != nil {
				b.collectQuery(st.Select, nil)
			}
		}
		if kind == "alter_view" && name != "" {
			b.addExtra("CREATE VIEW `" + name + "` AS SELECT 1")
		}
	case "drop_view":
		rest := raw
		low := strings.ToLower(rest)
		if i := strings.Index(low, "drop view"); i >= 0 {
			rest = strings.TrimSpace(rest[i+len("drop view"):])
		}
		if strings.HasPrefix(strings.ToUpper(rest), "IF EXISTS ") {
			rest = strings.TrimSpace(rest[len("IF EXISTS "):])
		}
		for _, n := range strings.Split(strings.TrimSuffix(rest, ";"), ",") {
			nm := smokeCleanToken(n)
			if nm != "" {
				b.addExtra("CREATE VIEW `" + nm + "` AS SELECT 1")
			}
		}
	}
}

var reSmokeCall = regexp.MustCompile(`(?is)^\s*call\s+([^\s(]+)`)
var reSmokePrepare = regexp.MustCompile(`(?is)^\s*prepare\s+([A-Za-z0-9_$]+)\s+from\s+(.+)$`)
var reSmokeExecute = regexp.MustCompile(`(?is)^\s*execute\s+([A-Za-z0-9_$]+)(?:\s+using\s+(.+))?$`)
var reSmokeDealloc = regexp.MustCompile(`(?is)^\s*(?:deallocate|drop)\s+prepare\s+([A-Za-z0-9_$]+)`)

func (b *smokeBuilder) setupPrepare(kind, raw string) {
	raw = regexp.MustCompile(`(?s)/\*.*?\*/`).ReplaceAllString(raw, " ")
	switch kind {
	case "prepare":
		m := reSmokePrepare.FindStringSubmatch(raw)
		if m == nil {
			return
		}
		src := strings.TrimSpace(m[2])
		if strings.HasPrefix(src, "@") {
			b.addExtra("SET " + src + " = 'SELECT 1'")
		}
	case "execute":
		m := reSmokeExecute.FindStringSubmatch(raw)
		if m == nil {
			return
		}
		name := m[1]
		n := 0
		if strings.TrimSpace(m[2]) != "" {
			for _, v := range strings.Split(m[2], ",") {
				v = strings.TrimSpace(v)
				n++
				if strings.HasPrefix(v, "@") {
					b.addExtra("SET " + v + " = " + fmt.Sprintf("%d", n))
				}
			}
		}
		if n == 0 {
			b.addExtra("PREPARE " + name + " FROM 'SELECT 1'")
		} else {
			ph := strings.TrimSuffix(strings.Repeat("?,", n), ",")
			b.addExtra("PREPARE " + name + " FROM 'SELECT " + ph + "'")
		}
	case "deallocate", "drop_prepare":
		if m := reSmokeDealloc.FindStringSubmatch(raw); m != nil {
			b.addExtra("PREPARE " + m[1] + " FROM 'SELECT 1'")
		}
	}
}

func (b *smokeBuilder) setupCall(raw string) {
	m := reSmokeCall.FindStringSubmatch(raw)
	if m == nil {
		return
	}
	name := smokeCleanToken(m[1])
	if name != "" {
		b.addExtra("CREATE PROCEDURE `" + name + "`() SELECT 1")
	}
}

func buildSmokeSetup(stmt *query.Statement) (string, error) {
	if stmt == nil {
		return "", fmt.Errorf("nil statement")
	}
	b := newSmokeBuilder()
	switch stmt.Kind {
	case "create_table":
		ct := stmt.Create
		if ct == nil {
			return "", nil
		}
		scope := &smokeScope{aliases: map[string]string{}, nonBase: map[string]bool{}}
		if ct.LikeTable != "" {
			liket := strings.ToLower(ct.LikeTable)
			if i := strings.LastIndexByte(liket, '.'); i >= 0 {
				liket = liket[i+1:]
			}
			b.ensureTable(liket)
		}
		if ct.HasSelect && ct.AsQuery != nil {
			b.collectQuery(ct.AsQuery, scope)
		}
	case "drop_table":
		names := stmt.Drop.Names
		if len(names) == 0 && stmt.Drop.Name != "" {
			names = []string{stmt.Drop.Name}
		}
		for _, n := range names {
			b.ensureTable(n)
		}
	case "insert", "replace":
		b.collectInsert(stmt.Insert)
	case "select", "with_select", "values":
		b.collectQuery(stmt.Select, nil)
	case "explain":
		if stmt.Explain != nil && stmt.Explain.Select != nil {
			b.collectQuery(stmt.Explain.Select, nil)
		}
	case "explain_other":
		return "", nil
	case "update":
		b.collectUpdate(stmt.Update)
	case "delete":
		b.collectDelete(stmt.Delete)
	case "alter_table":
		b.setupAlterTable(stmt.Raw)
	case "create_index", "drop_index":
		b.setupIndex(stmt.Kind, stmt.Raw)
	case "create_view", "drop_view", "alter_view":
		b.setupView(stmt.Kind, stmt.Raw)
	case "call":
		b.setupCall(stmt.Raw)
	case "prepare", "execute", "deallocate", "drop_prepare":
		b.setupPrepare(stmt.Kind, stmt.Raw)
	case "drop_routine":
		// Create a routine with the dropped name so DROP succeeds.
		rest := strings.TrimSpace(stmt.Raw)
		low := strings.ToLower(rest)
		if i := strings.Index(low, "drop"); i >= 0 {
			rest = strings.TrimSpace(rest[i+4:])
			if w, r2 := splitFirstSmokeToken(rest); strings.EqualFold(w, "procedure") || strings.EqualFold(w, "function") {
				rest = r2
			}
			if strings.HasPrefix(strings.ToUpper(rest), "IF EXISTS ") {
				rest = strings.TrimSpace(rest[len("IF EXISTS "):])
			}
			nm := smokeCleanToken(strings.TrimSuffix(rest, ";"))
			if nm != "" {
				b.addExtra("CREATE PROCEDURE `" + nm + "`() SELECT 1")
			}
		}
	case "truncate":
		raw := strings.TrimSpace(regexp.MustCompile(`(?is)^\s*truncate(?:\s+table)?\s+([^\s;]+)`).FindStringSubmatch(stmt.Raw)[1])
		if raw != "" {
			b.ensureTable(smokeCleanToken(raw))
		}
	case "rename_table":
		raw := stmt.Raw
		low := strings.ToLower(raw)
		if i := strings.Index(low, "rename table"); i >= 0 {
			rest := strings.TrimSpace(raw[i+len("rename table"):])
			for _, part := range strings.Split(strings.TrimSuffix(rest, ";"), ",") {
				lp := strings.ToLower(part)
				if j := strings.Index(lp, " to "); j >= 0 {
					b.ensureTable(smokeCleanToken(part[:j]))
				}
			}
		}
	case "show":
		b.setupShow(stmt.Raw)
	case "describe", "desc":
		b.setupDescribe(stmt.Raw)
	case "purge", "revert", "stream", "vstream", "set", "use", "transaction", "flush", "lock", "unlock", "table_admin", "reset", "kill",
		"savepoint", "release", "create_database", "drop_database", "alter_database", "create_procedure", "create_function",
		"do", "vexplain", "load", "grant", "alter_vschema", "alter_vitess_migration", "create_other", "drop_other", "alter_other", "rename_other":
		// no table setup synthesized unless more specific parsing exists
	default:
		return "", fmt.Errorf("unsupported statement kind %q", stmt.Kind)
	}
	if len(b.tables) == 0 {
		if len(b.extras) == 0 {
			return "", nil
		}
		return strings.Join(b.extras, ";\n"), nil
	}
	names := make([]string, 0, len(b.tables))
	for n := range b.tables {
		names = append(names, n)
	}
	sort.Strings(names)
	var parts []string
	for _, n := range names {
		t := b.tables[n]
		cols := make([]string, 0, len(t.cols))
		for c := range t.cols {
			cols = append(cols, c)
		}
		if len(cols) == 0 {
			cols = []string{"id"}
		}
		sort.Strings(cols)
		var sb strings.Builder
		sb.WriteString("CREATE TABLE ")
		sb.WriteString("`" + strings.ReplaceAll(n, "`", "``") + "`")
		sb.WriteString(" (")
		for i, c := range cols {
			if i > 0 {
				sb.WriteString(", ")
			}
			typ := "BIGINT"
			if t.stringCols[c] {
				typ = "CHAR(64)"
			}
			sb.WriteString("`" + strings.ReplaceAll(c, "`", "``") + "` ")
			sb.WriteString(typ)
			sb.WriteString(" NULL")
		}
		sb.WriteString(")")
		parts = append(parts, sb.String())
	}
	parts = append(parts, b.extras...)
	return strings.Join(parts, ";\n"), nil
}

func isStringyExpr(e query.Expr) bool {
	switch x := e.(type) {
	case *query.FuncCall:
		switch strings.ToUpper(x.Name) {
		case "CONCAT", "NOW", "CURRENT_TIMESTAMP", "DATE_FORMAT", "UUID", "VERSION", "DATABASE", "UPPER", "LOWER", "SUBSTRING", "LEFT", "RIGHT":
			return true
		}
	case *query.Literal:
		_, ok := x.Value.(string)
		return ok
	}
	return false
}

func isStringLiteralExpr(e query.Expr) bool {
	switch x := e.(type) {
	case *query.Literal:
		_, ok := x.Value.(string)
		return ok
	case *query.UnaryExpr:
		return isStringLiteralExpr(x.X)
	}
	return false
}
