package mkddb

import (
	"fmt"
	"regexp"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

var reViewAS = regexp.MustCompile(`(?is)\bas\s+(.+)$`)
var reCheckOption = regexp.MustCompile(`(?is)\s+with\s+(?:cascaded\s+|local\s+)?check\s+option\s*;?\s*$`)
var reViewDefiner = regexp.MustCompile(`(?i)\bdefiner\s*=\s*(current_user(?:\s*\(\s*\))?|'[^']*'@'[^']*'|"[^"]*"@"[^"]*"|\x60[^\x60]*\x60@\x60[^\x60]*\x60|\S+)`)
var reViewSecurity = regexp.MustCompile(`(?is)\bsql\s+security\s+(definer|invoker)\b`)

func splitFirstToken(s string) (tok, rest string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	if s[0] == '`' {
		var b strings.Builder
		i := 1
		for i < len(s) {
			if s[i] == '`' {
				if i+1 < len(s) && s[i+1] == '`' {
					b.WriteByte('`')
					i += 2
					continue
				}
				i++
				break
			}
			b.WriteByte(s[i])
			i++
		}
		return b.String(), strings.TrimSpace(s[i:])
	}
	i := 0
	for i < len(s) && s[i] != ' ' && s[i] != '\t' && s[i] != '\n' && s[i] != '\r' && s[i] != '(' && s[i] != ')' && s[i] != ',' && s[i] != ';' {
		i++
	}
	return s[:i], strings.TrimSpace(s[i:])
}

func parseViewDefinition(sql string) (name string, cols []string, querySQL string, err error) {
	s := strings.TrimSpace(stripSQLComments(sql))
	low := strings.ToLower(s)
	idx := strings.Index(low, " view ")
	if idx < 0 {
		if strings.HasPrefix(low, "view ") {
			idx = -1
			s = " " + s
		} else {
			return "", nil, "", fmt.Errorf("missing VIEW keyword")
		}
	}
	rest := strings.TrimSpace(s[idx+len(" view "):])
	nameTok, rest := splitFirstToken(rest)
	name = cleanTableToken(nameTok)
	if name == "" {
		return "", nil, "", fmt.Errorf("CREATE/ALTER VIEW requires a view name")
	}
	if strings.HasPrefix(rest, "(") {
		end := strings.IndexByte(rest, ')')
		if end < 0 {
			return "", nil, "", fmt.Errorf("unterminated view column list")
		}
		for _, c := range strings.Split(rest[1:end], ",") {
			cols = append(cols, cleanTableToken(c))
		}
		rest = strings.TrimSpace(rest[end+1:])
	}
	m := reViewAS.FindStringSubmatch(rest)
	if m == nil {
		return "", nil, "", fmt.Errorf("VIEW requires AS query")
	}
	q := strings.TrimSpace(reCheckOption.ReplaceAllString(m[1], ""))
	q = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(q), ";"))
	if _, err := query.Parse(q); err != nil {
		return "", nil, "", fmt.Errorf("invalid view query: %w", err)
	}
	return name, cols, q, nil
}

func (db *DB) execViewSQL(kind, sql string) (Result, bool, error) {
	up := strings.ToUpper(strings.TrimSpace(sql))
	switch kind {
	case "create_view", "alter_view":
		orReplace := strings.Contains(up, "CREATE OR REPLACE")
		name, cols, q, err := parseViewDefinition(sql)
		if err != nil {
			return Result{}, true, err
		}
		existing, exists := db.views[name]
		if exists && kind == "create_view" && !orReplace {
			return Result{}, true, fmt.Errorf("view %q already exists", name)
		}
		if !exists && kind == "alter_view" {
			return Result{}, true, fmt.Errorf("view %q does not exist", name)
		}
		vd := &ViewDef{Name: name, Columns: cols, QuerySQL: q, Security: "DEFINER"}
		invoker, _, _ := db.currentSecurityIdentity()
		vd.Definer = invoker + "@localhost"
		if m := reViewDefiner.FindStringSubmatch(sql); m != nil {
			raw := strings.TrimSpace(m[1])
			if !strings.HasPrefix(strings.ToUpper(raw), "CURRENT_USER") {
				u, h := splitDefinerUserHost(raw)
				vd.Definer = u + "@" + h
			}
		}
		if m := reViewSecurity.FindStringSubmatch(sql); m != nil {
			vd.Security = strings.ToUpper(m[1])
		}
		if existing != nil {
			vd.Definer = existing.Definer
			vd.Security = existing.Security
			vd.Algorithm = existing.Algorithm
		}
		db.views[name] = vd
		if db.cat.Views == nil {
			db.cat.Views = map[string]*ViewDef{}
		}
		db.cat.Views[name] = vd
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("view %s %s", name, map[bool]string{true: "altered", false: "created"}[kind == "alter_view"])}, true, nil
	case "drop_view":
		rest := strings.TrimSpace(stripSQLComments(sql))
		low := strings.ToLower(rest)
		if i := strings.Index(low, "drop view"); i >= 0 {
			rest = strings.TrimSpace(rest[i+len("drop view"):])
		}
		ifExists := false
		if strings.HasPrefix(strings.ToUpper(rest), "IF EXISTS ") {
			ifExists = true
			rest = strings.TrimSpace(rest[len("IF EXISTS "):])
		}
		rest = strings.TrimSpace(strings.TrimSuffix(rest, ";"))
		var names []string
		for _, n := range strings.Split(rest, ",") {
			nm := cleanTableToken(n)
			if nm != "" {
				names = append(names, nm)
			}
		}
		if len(names) == 0 {
			return Result{}, true, fmt.Errorf("DROP VIEW requires a view name")
		}
		for _, nm := range names {
			if _, ok := db.views[nm]; !ok {
				if ifExists {
					continue
				}
				return Result{}, true, fmt.Errorf("view %q does not exist", nm)
			}
			delete(db.views, nm)
			delete(db.cat.Views, nm)
		}
		if err := writeCatalog(db.dir, db.cat); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "view dropped"}, true, nil
	}
	return Result{}, true, fmt.Errorf("unsupported view statement")
}

func (db *DB) viewRelationCtx(name string, ctx *evalCtx) (*relation, bool, error) {
	v, ok := db.views[strings.ToLower(name)]
	if !ok {
		return nil, false, nil
	}
	if ctx.viewStack != nil && ctx.viewStack[strings.ToLower(name)] {
		return nil, true, fmt.Errorf("recursive view reference %q", name)
	}
	child := ctx.childForQuery()
	child.viewStack = map[string]bool{}
	for k, v := range ctx.viewStack {
		child.viewStack[k] = v
	}
	child.viewStack[strings.ToLower(name)] = true
	st, err := query.Parse(v.QuerySQL)
	if err != nil {
		return nil, true, err
	}
	effUser, effRole, verr := db.viewEffectiveSecurity(v, st.Select)
	if verr != nil {
		return nil, true, verr
	}
	db.pushSecurityFrame(effUser, effRole)
	rel, err := child.evalQuerySelect(st.Select)
	db.popSecurityFrame()
	if err != nil {
		return nil, true, fmt.Errorf("view %s: %w", name, err)
	}
	if len(v.Columns) > 0 {
		if len(v.Columns) > len(rel.cols) {
			return nil, true, fmt.Errorf("view %s has more column aliases than query columns", name)
		}
		for i, cn := range v.Columns {
			rel.cols[i].Name = cn
		}
	}
	rel.origins = nil
	return rel, true, nil
}
