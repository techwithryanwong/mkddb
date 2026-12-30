package mkddb

import (
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

// AuthGrant is one table/database/routine privilege grant.
type AuthGrant struct {
	Database   string   `json:"database"` // "*" matches any (single database engine)
	Table      string   `json:"table"`    // "*" matches any table, or routine name
	ObjectType string   `json:"object_type,omitempty"`
	Privileges []string `json:"privileges"`
}

// AuthUser stores a user's native-password verifier and direct grants/roles.
type AuthUser struct {
	Stage1         string      `json:"stage1,omitempty"` // hex SHA1(password)
	Stage2         string      `json:"stage2,omitempty"` // hex SHA256(password) for caching_sha2_password
	Grants         []AuthGrant `json:"grants,omitempty"`
	Roles          []string    `json:"roles,omitempty"`
	Locked         bool        `json:"locked,omitempty"`
	Plugin         string      `json:"plugin,omitempty"`
	RequireSSL     bool        `json:"require_ssl,omitempty"`
	RequireX509    bool        `json:"require_x509,omitempty"`
	RequireSubject string      `json:"require_subject,omitempty"`
	RequireIssuer  string      `json:"require_issuer,omitempty"`
}

// AuthUserTLSRequirement returns the per-account TLS/X.509 REQUIRE policy.
func (db *DB) AuthUserTLSRequirement(user string) (requireSSL, requireX509 bool, subject, issuer string, exists bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return false, false, "", "", false
	}
	u, ok := db.authz.Users[normalizeAuthUser(user)]
	if !ok || u == nil {
		return false, false, "", "", false
	}
	return u.RequireSSL, u.RequireX509, u.RequireSubject, u.RequireIssuer, true
}

// AuthUserPlugin returns the explicit authentication plugin configured for a
// SQL user, if any.
func (db *DB) AuthUserPlugin(user string) (string, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return "", false
	}
	u, ok := db.authz.Users[normalizeAuthUser(user)]
	if !ok {
		return "", false
	}
	return strings.ToLower(strings.TrimSpace(u.Plugin)), true
}

// AuthUserAvailable reports whether a SQL user exists and is not locked.
func (db *DB) AuthUserAvailable(user string) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return false
	}
	u, ok := db.authz.Users[normalizeAuthUser(user)]
	return ok && !u.Locked
}

// VerifyUserPlainPassword verifies a cleartext password against either the
// SHA-256 (caching_sha2_password) or SHA-1 (native) verifier stored for a SQL
// user. Returns (ok, exists).
func (db *DB) VerifyUserPlainPassword(user, password string) (bool, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return false, false
	}
	u, ok := db.authz.Users[normalizeAuthUser(user)]
	if !ok {
		return false, false
	}
	if u.Locked {
		return false, true
	}
	if u.Stage2 != "" {
		return subtle.ConstantTimeCompare([]byte(cachingSHA2Stage2Hex(password)), []byte(u.Stage2)) == 1, true
	}
	if u.Stage1 != "" {
		return subtle.ConstantTimeCompare([]byte(nativeStage1Hex(password)), []byte(u.Stage1)) == 1, true
	}
	return password == "", true
}

func cachingSHA2Stage2Hex(password string) string {
	s := sha256.Sum256([]byte(password))
	return hex.EncodeToString(s[:])
}

// AuthenticateCachingSHA2Token verifies a caching_sha2_password fast-auth token.
func (db *DB) AuthenticateCachingSHA2Token(user string, scramble, response []byte) (bool, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return false, false
	}
	u, ok := db.authz.Users[normalizeAuthUser(user)]
	if !ok {
		return false, false
	}
	if u.Locked {
		return false, true
	}
	stage2, err := hex.DecodeString(u.Stage2)
	if err != nil || len(stage2) != sha256.Size {
		if u.Stage1 != "" && len(response) == 0 {
			empty := sha256.Sum256(nil)
			return subtle.ConstantTimeCompare([]byte(cachingSHA2Stage2Hex("")), []byte(hex.EncodeToString(empty[:]))) == 1, true
		}
		return false, true
	}
	if len(response) == 0 {
		empty := sha256.Sum256(nil)
		return subtle.ConstantTimeCompare(stage2, empty[:]) == 1, true
	}
	if len(response) != sha256.Size {
		return false, true
	}
	stage3 := sha256.Sum256(stage2)
	h := sha256.New()
	h.Write(stage3[:])
	h.Write(scramble)
	mix := h.Sum(nil)
	candidate := make([]byte, sha256.Size)
	for i := range candidate {
		candidate[i] = response[i] ^ mix[i]
	}
	return subtle.ConstantTimeCompare(candidate, stage2) == 1, true
}

// AuthRole is a named collection of grants and nested roles.
type AuthRole struct {
	Grants []AuthGrant `json:"grants,omitempty"`
	Roles  []string    `json:"roles,omitempty"`
}

type authzState struct {
	Users map[string]*AuthUser `json:"users"`
	Roles map[string]*AuthRole `json:"roles"`
}

func authzPath(dir string) string { return filepath.Join(dir, "authz.json") }

func newAuthzState() *authzState {
	return &authzState{Users: map[string]*AuthUser{}, Roles: map[string]*AuthRole{}}
}

func loadAuthz(dir string) (*authzState, error) {
	state := newAuthzState()
	data, err := os.ReadFile(authzPath(dir))
	if err != nil {
		if os.IsNotExist(err) {
			return state, nil
		}
		return nil, err
	}
	if len(data) == 0 {
		return state, nil
	}
	if err := json.Unmarshal(data, state); err != nil {
		return nil, fmt.Errorf("parse authz.json: %w", err)
	}
	if state.Users == nil {
		state.Users = map[string]*AuthUser{}
	}
	if state.Roles == nil {
		state.Roles = map[string]*AuthRole{}
	}
	return state, nil
}

func (db *DB) saveAuthzLocked() error {
	data, err := json.MarshalIndent(db.authz, "", "  ")
	if err != nil {
		return err
	}
	return atomicWriteFile(authzPath(db.dir), data)
}

func nativeStage1Hex(password string) string {
	s := sha1.Sum([]byte(password))
	return hex.EncodeToString(s[:])
}

// NativePasswordStage1 returns SHA1(password) used by mysql_native_password.
func NativePasswordStage1(password string) []byte {
	s := sha1.Sum([]byte(password))
	return s[:]
}

func normalizeAuthUser(name string) string {
	n := strings.TrimSpace(name)
	if i := strings.IndexByte(n, '@'); i >= 0 {
		n = n[:i]
	}
	n = strings.Trim(n, "'\"`")
	return strings.ToLower(n)
}

func normalizeAuthRole(name string) string {
	return strings.ToLower(strings.Trim(strings.TrimSpace(name), "'\"`"))
}

// HasAuthzUsers reports whether SQL-managed users exist (enables DB auth/RBAC).
func (db *DB) HasAuthzUsers() bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return db.authz != nil && len(db.authz.Users) > 0
}

// VerifyUserPassword checks a cleartext password against stored user state.
// Returns (ok, exists).
func (db *DB) VerifyUserPassword(user, password string) (bool, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return false, false
	}
	u, ok := db.authz.Users[normalizeAuthUser(user)]
	if !ok {
		return false, false
	}
	if u.Locked {
		return false, true
	}
	want := nativeStage1Hex(password)
	return subtle.ConstantTimeCompare([]byte(want), []byte(u.Stage1)) == 1, true
}

// AuthenticateNativeToken verifies a mysql_native_password challenge response
// against the stored stage-1 hash. Returns (ok, exists).
func (db *DB) AuthenticateNativeToken(user string, scramble, response []byte) (bool, bool) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return false, false
	}
	u, ok := db.authz.Users[normalizeAuthUser(user)]
	if !ok {
		return false, false
	}
	if u.Locked {
		return false, true
	}
	stage1, err := hex.DecodeString(u.Stage1)
	if err != nil || len(stage1) != sha1.Size {
		return false, true
	}
	if len(response) == 0 {
		empty := sha1.Sum(nil)
		return subtle.ConstantTimeCompare(stage1, empty[:]) == 1, true
	}
	if len(response) != sha1.Size {
		return false, true
	}
	s2 := sha1.Sum(stage1)
	h := sha1.New()
	h.Write(scramble)
	h.Write(s2[:])
	sc := h.Sum(nil)
	candidate := make([]byte, sha1.Size)
	for i := range candidate {
		candidate[i] = response[i] ^ sc[i]
	}
	return subtle.ConstantTimeCompare(candidate, stage1) == 1, true
}

// AuthorizeStatement enforces RBAC for SQL-managed users. When no SQL users
// exist (auth/RBAC not configured), all statements are permitted.
func (db *DB) AuthorizeStatement(user, currentRole string, st *query.Statement, sql string) error {
	if db.authz == nil || len(db.authz.Users) == 0 {
		return nil
	}
	user = normalizeAuthUser(user)
	if user == "" {
		user = "root"
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if _, ok := db.authz.Users[user]; !ok {
		// Unknown user for DB-managed auth: only root (or CLI-auth configured
		// elsewhere) is allowed when no explicit user entry exists.
		if user != "root" {
			return fmt.Errorf("Access denied; you need (at least one of) the USAGE privilege(s) for this operation")
		}
	}
	if user == "root" {
		return nil
	}
	privs := db.effectivePrivilegesLocked(user, currentRole)
	checks := statementPrivilegeChecks(st, sql)
	for _, chk := range checks {
		if !privsAllow(privs, chk.table, chk.action) {
			return fmt.Errorf("%s command denied to user '%s'@'localhost' for table '%s'", chk.action, user, chk.table)
		}
	}
	return nil
}

type privilegeCheck struct {
	action string
	table  string
}

type effectivePrivilege struct {
	database string
	table    string
	objType  string
	actions  map[string]bool
}

func (db *DB) effectivePrivilegesLocked(user, currentRole string) []effectivePrivilege {
	var out []effectivePrivilege
	addGrants := func(gs []AuthGrant) {
		for _, g := range gs {
			ep := effectivePrivilege{database: strings.ToLower(g.Database), table: strings.ToLower(g.Table), objType: strings.ToUpper(g.ObjectType), actions: map[string]bool{}}
			for _, p := range g.Privileges {
				ep.actions[strings.ToUpper(p)] = true
			}
			out = append(out, ep)
		}
	}
	seenRoles := map[string]bool{}
	var addRole func(name string)
	addRole = func(name string) {
		name = normalizeAuthRole(name)
		if name == "" || seenRoles[name] {
			return
		}
		seenRoles[name] = true
		r, ok := db.authz.Roles[name]
		if !ok {
			return
		}
		addGrants(r.Grants)
		for _, nested := range r.Roles {
			addRole(nested)
		}
	}
	var addUser func(name string)
	addUser = func(name string) {
		u, ok := db.authz.Users[normalizeAuthUser(name)]
		if !ok {
			return
		}
		addGrants(u.Grants)
		for _, r := range u.Roles {
			addRole(r)
		}
	}
	addUser(user)
	if currentRole != "" {
		cr := strings.ToUpper(strings.TrimSpace(currentRole))
		if cr != "NONE" && cr != "DEFAULT" {
			if cr == "ALL" {
				if u, ok := db.authz.Users[user]; ok {
					for _, r := range u.Roles {
						addRole(r)
					}
				}
			} else {
				for _, r := range strings.Split(currentRole, ",") {
					addRole(r)
				}
			}
		}
	}
	return out
}

func privilegesInclude(actions map[string]bool, action string) bool {
	if actions["ALL"] || actions["ALL PRIVILEGES"] {
		return true
	}
	if actions[strings.ToUpper(action)] {
		return true
	}
	if action == "USAGE" {
		return len(actions) > 0
	}
	return false
}

func privsAllow(privs []effectivePrivilege, table, action string) bool {
	target := strings.ToLower(table)
	actionU := strings.ToUpper(action)
	if actionU == "USAGE" {
		return true
	}
	for _, p := range privs {
		if p.table != "*" && p.table != target {
			continue
		}
		if privilegesInclude(p.actions, actionU) {
			return true
		}
	}
	return false
}

// privsAllowRoutine checks EXECUTE (or another routine privilege) against
// global, database-level and routine-specific grants.
func privsAllowRoutine(privs []effectivePrivilege, dbName, name, kind, action string) bool {
	target := strings.ToLower(strings.TrimSpace(name))
	dbName = strings.ToLower(strings.TrimSpace(dbName))
	kind = strings.ToUpper(strings.TrimSpace(kind))
	actionU := strings.ToUpper(action)
	for _, p := range privs {
		dbMatch := p.database == "*" || p.database == "" || p.database == dbName
		if !dbMatch {
			continue
		}
		if p.table == "*" && privilegesInclude(p.actions, actionU) {
			return true
		}
		if p.table == target && privilegesInclude(p.actions, actionU) {
			if p.objType == "" || p.objType == kind {
				return true
			}
		}
	}
	return false
}

func collectSelectTables(sel *query.Select) []string {
	if sel == nil {
		return nil
	}
	var out []string
	seen := map[string]bool{}
	add := func(name string) {
		name = cleanTableToken(strings.ToLower(name))
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		out = append(out, name)
	}
	var walkTable func(te query.TableExpr)
	walkTable = func(te query.TableExpr) {
		switch x := te.(type) {
		case *query.TableName:
			if !strings.EqualFold(x.Name, "dual") {
				add(x.Name)
			}
		case *query.JoinedTable:
			walkTable(x.Left)
			walkTable(x.Right)
		case *query.DerivedTable:
			for _, tn := range collectSelectTables(x.Query) {
				add(tn)
			}
		}
	}
	if sel.Table != "" {
		add(sel.Table)
	}
	if sel.From != nil {
		walkTable(sel.From)
	}
	for _, u := range sel.Unions {
		if u.Select != nil {
			for _, tn := range collectSelectTables(u.Select) {
				add(tn)
			}
		}
	}
	return out
}

func statementPrivilegeChecks(st *query.Statement, sql string) []privilegeCheck {
	if st == nil {
		return []privilegeCheck{{action: "USAGE"}}
	}
	lowerSQL := strings.ToLower(stripSQLComments(sql))
	switch st.Kind {
	case "select", "with_select", "values":
		if st.Select != nil {
			var checks []privilegeCheck
			for _, t := range collectSelectTables(st.Select) {
				checks = append(checks, privilegeCheck{action: "SELECT", table: t})
			}
			if len(checks) == 0 {
				checks = append(checks, privilegeCheck{action: "SELECT", table: "*"})
			}
			return checks
		}
		return []privilegeCheck{{action: "SELECT", table: "*"}}
	case "explain", "vexplain":
		if st.Explain != nil && st.Explain.Select != nil {
			var checks []privilegeCheck
			for _, t := range collectSelectTables(st.Explain.Select) {
				checks = append(checks, privilegeCheck{action: "SELECT", table: t})
			}
			return checks
		}
		return []privilegeCheck{{action: "SELECT", table: "*"}}
	case "insert", "replace":
		if st.Insert != nil {
			tbl := cleanTableToken(strings.ToLower(st.Insert.Table))
			checks := []privilegeCheck{{action: "INSERT", table: tbl}}
			if st.Insert.SelectQuery != nil {
				for _, t := range collectSelectTables(st.Insert.SelectQuery) {
					checks = append(checks, privilegeCheck{action: "SELECT", table: t})
				}
			}
			return checks
		}
	case "update":
		if st.Update != nil {
			return []privilegeCheck{{action: "UPDATE", table: cleanTableToken(strings.ToLower(st.Update.Table))}}
		}
	case "delete":
		if st.Delete != nil {
			return []privilegeCheck{{action: "DELETE", table: cleanTableToken(strings.ToLower(st.Delete.Table))}}
		}
	case "create_table":
		if st.Create != nil {
			return []privilegeCheck{{action: "CREATE", table: cleanTableToken(strings.ToLower(st.Create.Name))}}
		}
	case "drop_table":
		if st.Drop != nil {
			var checks []privilegeCheck
			for _, n := range st.Drop.Names {
				checks = append(checks, privilegeCheck{action: "DROP", table: cleanTableToken(strings.ToLower(n))})
			}
			if st.Drop.Name != "" {
				checks = append(checks, privilegeCheck{action: "DROP", table: cleanTableToken(strings.ToLower(st.Drop.Name))})
			}
			return checks
		}
	case "truncate":
		tbl := regexCapture(lowerSQL, `truncate(?:\s+table)?\s+([^\s;]+)`)
		return []privilegeCheck{{action: "DROP", table: cleanTableToken(tbl)}}
	case "truncaterow":
		tbl := cleanTableToken(st.TruncateRowTable)
		if tbl == "" {
			tbl = cleanTableToken(regexCapture(lowerSQL, `truncaterow(?:\s+table)?\s*\(?\s*['"]?([^\s;)'"]+)`))
		}
		return []privilegeCheck{{action: "DROP", table: tbl}}
	case "rename_table":
		return []privilegeCheck{{action: "ALTER", table: "*"}}
	case "create_index", "drop_index":
		tbl := regexCapture(lowerSQL, `\bon\s+([^\s(;]+)`)
		return []privilegeCheck{{action: "INDEX", table: cleanTableToken(tbl)}}
	case "alter_table":
		tbl := regexCapture(lowerSQL, `alter\s+table\s+([^\s;]+)`)
		return []privilegeCheck{{action: "ALTER", table: cleanTableToken(tbl)}}
	case "create_view", "alter_view":
		tbl := regexCapture(lowerSQL, `view\s+([^\s(;]+)`)
		return []privilegeCheck{{action: "CREATE", table: cleanTableToken(tbl)}}
	case "drop_view":
		tbl := regexCapture(lowerSQL, `view\s+([^\s;]+)`)
		return []privilegeCheck{{action: "DROP", table: cleanTableToken(tbl)}}
	case "create_procedure", "create_function":
		return []privilegeCheck{{action: "CREATE ROUTINE", table: "*"}}
	case "drop_routine":
		return []privilegeCheck{{action: "ALTER ROUTINE", table: "*"}}
	case "create_database", "drop_database", "alter_database", "create_other", "drop_other", "alter_other", "rename_other":
		// Users/roles/grants are validated separately by the authz SQL parser;
		// require ALL for other admin/unknown DDL.
		if strings.HasPrefix(lowerSQL, "create user") || strings.HasPrefix(lowerSQL, "create role") ||
			strings.HasPrefix(lowerSQL, "drop user") || strings.HasPrefix(lowerSQL, "drop role") ||
			strings.HasPrefix(lowerSQL, "grant ") || strings.HasPrefix(lowerSQL, "revoke ") ||
			strings.HasPrefix(lowerSQL, "set role") {
			return []privilegeCheck{{action: "ALL", table: "*"}}
		}
		return []privilegeCheck{{action: "ALL", table: "*"}}
	case "grant":
		return []privilegeCheck{{action: "ALL", table: "*"}}
	case "set", "use", "do", "transaction", "savepoint", "release", "prepare", "execute", "deallocate", "drop_prepare", "call":
		return []privilegeCheck{{action: "USAGE", table: "*"}}
	case "show", "describe", "desc", "table_admin":
		return []privilegeCheck{{action: "USAGE", table: "*"}}
	default:
		return []privilegeCheck{{action: "USAGE", table: "*"}}
	}
	return []privilegeCheck{{action: "USAGE", table: "*"}}
}

func regexCapture(s, pattern string) string {
	re := regexp.MustCompile(`(?is)` + pattern)
	m := re.FindStringSubmatch(s)
	if len(m) >= 2 {
		return m[1]
	}
	return ""
}

// ---- SQL parsing for CREATE USER / ROLE / GRANT / REVOKE ----

var (
	reCreateUser   = regexp.MustCompile(`(?is)^\s*create\s+user\s+(if\s+not\s+exists\s+)?(.+?)\s+identified\s+(?:with\s+([a-z0-9_]+)(?:\s+by\s+('[^']*'|"[^"]*"|\S+))?|by\s+('[^']*'|"[^"]*"|\S+))`)
	reDropUser     = regexp.MustCompile(`(?is)^\s*drop\s+user\s+(if\s+exists\s+)?(.+)$`)
	reCreateRole   = regexp.MustCompile(`(?is)^\s*create\s+role\s+(if\s+not\s+exists\s+)?(.+)$`)
	reDropRole     = regexp.MustCompile(`(?is)^\s*drop\s+role\s+(if\s+exists\s+)?(.+)$`)
	reGrant        = regexp.MustCompile(`(?is)^\s*grant\s+(.+?)\s+on\s+([^\s]+)\s+to\s+(.+?)(\s+with\s+grant\s+option)?\s*;?\s*$`)
	reGrantObject  = regexp.MustCompile(`(?is)^\s*grant\s+(.+?)\s+on\s+(procedure|function)\s+([^\s]+)\s+to\s+(.+?)(\s+with\s+grant\s+option)?\s*;?\s*$`)
	reRevokeObject = regexp.MustCompile(`(?is)^\s*revoke\s+(.+?)\s+on\s+(procedure|function)\s+([^\s]+)\s+from\s+(.+?)\s*;?\s*$`)
	reGrantRole    = regexp.MustCompile(`(?is)^\s*grant\s+(.+?)\s+to\s+(.+?)\s*;?\s*$`)
	reRevoke       = regexp.MustCompile(`(?is)^\s*revoke\s+(.+?)\s+on\s+([^\s]+)\s+from\s+(.+?)\s*;?\s*$`)
	reRevokeRole   = regexp.MustCompile(`(?is)^\s*revoke\s+(.+?)\s+from\s+(.+?)\s*;?\s*$`)
)

func unquoteSQLToken(s string) string {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "'\"`")
	return s
}

func splitAuthList(s string) []string {
	var out []string
	var cur strings.Builder
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			cur.WriteByte(c)
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
			cur.WriteByte(c)
			continue
		}
		if c == ',' {
			p := strings.TrimSpace(cur.String())
			if p != "" {
				out = append(out, p)
			}
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	if p := strings.TrimSpace(cur.String()); p != "" {
		out = append(out, p)
	}
	return out
}

func normalizePrivilege(raw string) string {
	p := strings.ToUpper(strings.TrimSpace(raw))
	p = strings.TrimSpace(p)
	if i := strings.IndexByte(p, '('); i >= 0 {
		p = strings.TrimSpace(p[:i])
	}
	p = strings.Join(strings.Fields(p), " ")
	switch p {
	case "ALL PRIVILEGES":
		return "ALL"
	case "ALL":
		return "ALL"
	case "SELECT", "INSERT", "UPDATE", "DELETE", "CREATE", "DROP", "INDEX", "ALTER", "EXECUTE", "CREATE VIEW", "SHOW VIEW", "TRIGGER", "REFERENCES":
		return p
	case "GRANT OPTION":
		return "GRANT OPTION"
	case "USAGE":
		return "USAGE"
	}
	return p
}

func parseGrantTarget(raw string) (database, table string) {
	r := strings.ReplaceAll(strings.TrimSpace(raw), "`", "")
	r = strings.ReplaceAll(r, "'", "")
	r = strings.ReplaceAll(r, "\"", "")
	if i := strings.IndexByte(r, '.'); i >= 0 {
		database = strings.ToLower(strings.TrimSpace(r[:i]))
		table = strings.ToLower(strings.TrimSpace(r[i+1:]))
	} else {
		table = strings.ToLower(r)
		database = "*"
	}
	if database == "" {
		database = "*"
	}
	if table == "" {
		table = "*"
	}
	return
}

type authRequirePolicy struct {
	ssl     bool
	x509    bool
	subject string
	issuer  string
}

func parseAuthRequireSQL(sql string) authRequirePolicy {
	var out authRequirePolicy
	low := strings.ToLower(sql)
	idx := strings.Index(low, " require ")
	if idx < 0 {
		return out
	}
	part := strings.TrimSpace(sql[idx+len(" require "):])
	part = strings.TrimRight(part, "; ")
	// Stop the REQUIRE clause at other account clauses.
	stop := len(part)
	plow := strings.ToLower(part)
	for _, kw := range []string{" with ", " password ", " account ", " identified "} {
		if j := strings.Index(plow, kw); j >= 0 && j < stop {
			stop = j
		}
	}
	part = part[:stop]
	if re := regexp.MustCompile(`(?i)\brequire\b`); re.MatchString(sql) {
		// parse from part only
	}
	if m := regexp.MustCompile(`(?i)\b(ssl|x509|none)\b`).FindAllStringSubmatch(part, -1); m != nil {
		for _, g := range m {
			switch strings.ToLower(g[1]) {
			case "ssl":
				out.ssl = true
			case "x509":
				out.ssl = true
				out.x509 = true
			case "none":
				out = authRequirePolicy{}
			}
		}
	}
	if m := regexp.MustCompile(`(?i)\bsubject\s+('(?:[^']|'')*'|"(?:[^"]|"")*")`).FindStringSubmatch(part); m != nil {
		out.ssl = true
		out.subject = unquoteSQLToken(strings.ReplaceAll(m[1], "''", "'"))
	}
	if m := regexp.MustCompile(`(?i)\bissuer\s+('(?:[^']|'')*'|"(?:[^"]|"")*")`).FindStringSubmatch(part); m != nil {
		out.ssl = true
		out.issuer = unquoteSQLToken(strings.ReplaceAll(m[1], "''", "'"))
	}
	return out
}

func parseAccountToken(s string) (account, rest string) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", ""
	}
	// Capture a quoted or bare user, optionally followed by @host.
	re := regexp.MustCompile(`^(?:'(?:[^']|'')*'|"(?:[^"]|"")*"|` + "`[^`]*`" + `|[^\s'"]+)(?:@(?:'(?:[^']|'')*'|"(?:[^"]|"")*"|` + "`[^`]*`" + `|[^\s]+))?`)
	tok := re.FindString(s)
	if tok == "" {
		return "", s
	}
	return tok, strings.TrimSpace(s[len(tok):])
}

func (db *DB) execAlterUserSQL(trimmed string) (Result, error) {
	rest := trimmed
	up := strings.ToUpper(strings.TrimSpace(rest))
	if i := strings.Index(up, "ALTER USER"); i >= 0 {
		rest = trimmed[i+len("ALTER USER"):]
	}
	rest = strings.TrimSpace(rest)
	if strings.HasPrefix(strings.ToUpper(rest), "IF EXISTS ") {
		rest = strings.TrimSpace(rest[len("IF EXISTS "):])
	}
	acct, tail := parseAccountToken(rest)
	if acct == "" {
		return Result{}, fmt.Errorf("invalid ALTER USER statement")
	}
	user := normalizeAuthUser(acct)
	u, exists := db.authz.Users[user]
	if !exists {
		if strings.Contains(strings.ToUpper(trimmed), "IF EXISTS") {
			return Result{Message: "user does not exist"}, nil
		}
		return Result{}, &mysqlDiagnosticError{code: 1396, state: "HY000", message: fmt.Sprintf("Operation ALTER USER failed for '%s'", user)}
	}
	lowTail := strings.ToLower(tail)
	if strings.Contains(lowTail, "require ") {
		req := parseAuthRequireSQL(" require " + tail[strings.Index(lowTail, "require ")+len("require "):])
		u.RequireSSL, u.RequireX509, u.RequireSubject, u.RequireIssuer = req.ssl, req.x509, req.subject, req.issuer
	}
	if strings.Contains(lowTail, "account lock") {
		u.Locked = true
	} else if strings.Contains(lowTail, "account unlock") {
		u.Locked = false
	}
	if re := regexp.MustCompile(`(?is)identified\s+(?:with\s+([a-z0-9_]+)(?:\s+by\s+('[^']*'|"[^"]*"|\S+))?|by\s+('[^']*'|"[^"]*"|\S+))`); true {
		if m := re.FindStringSubmatch(tail); m != nil {
			if strings.TrimSpace(m[1]) != "" {
				plugin := strings.ToLower(strings.TrimSpace(m[1]))
				if !isSupportedAuthPluginName(plugin) || !db.pluginInstalled(plugin) {
					return Result{}, &mysqlDiagnosticError{code: 1524, message: fmt.Sprintf("Plugin '%s' is not loaded", m[1])}
				}
				u.Plugin = plugin
			}
			passRaw := m[2]
			if passRaw == "" {
				passRaw = m[3]
			}
			if strings.TrimSpace(passRaw) != "" {
				pass := unquoteSQLToken(passRaw)
				u.Stage1 = nativeStage1Hex(pass)
				u.Stage2 = cachingSHA2Stage2Hex(pass)
			}
		}
	}
	if err := db.saveAuthzLocked(); err != nil {
		return Result{}, err
	}
	return Result{Message: fmt.Sprintf("user %s altered", user)}, nil
}

func ensureUserLocked(state *authzState, name string) *AuthUser {
	name = normalizeAuthUser(name)
	if u, ok := state.Users[name]; ok {
		return u
	}
	u := &AuthUser{}
	state.Users[name] = u
	return u
}

// execAuthzSQL handles user/role/grant management statements. It returns
// handled=true when the raw SQL matched an authz management form.
func (db *DB) execAuthzSQL(sql string) (Result, bool, error) {
	trimmed := strings.TrimSpace(stripSQLComments(sql))
	up := strings.ToUpper(trimmed)
	if !(strings.HasPrefix(up, "CREATE USER") || strings.HasPrefix(up, "DROP USER") ||
		strings.HasPrefix(up, "ALTER USER") ||
		strings.HasPrefix(up, "CREATE ROLE") || strings.HasPrefix(up, "DROP ROLE") ||
		strings.HasPrefix(up, "GRANT ") || strings.HasPrefix(up, "REVOKE ") ||
		strings.HasPrefix(up, "SET ROLE") || strings.HasPrefix(up, "SET DEFAULT ROLE")) {
		return Result{}, false, nil
	}
	if db.authz == nil {
		db.authz = newAuthzState()
	}
	if strings.HasPrefix(up, "ALTER USER") {
		res, err := db.execAlterUserSQL(trimmed)
		return res, true, err
	}
	if m := reCreateUser.FindStringSubmatch(trimmed); m != nil {
		user := normalizeAuthUser(strings.TrimSpace(m[2]))
		if user == "" {
			return Result{}, true, fmt.Errorf("invalid CREATE USER statement")
		}
		if _, exists := db.authz.Users[user]; exists {
			if strings.TrimSpace(m[1]) == "" {
				return Result{}, true, fmt.Errorf("operation CREATE USER failed: user '%s' already exists", user)
			}
			return Result{Message: "user already exists"}, true, nil
		}
		passRaw := m[4]
		if passRaw == "" {
			passRaw = m[5]
		}
		pass := unquoteSQLToken(passRaw)
		plugin := strings.ToLower(strings.TrimSpace(m[3]))
		if plugin != "" {
			if !isSupportedAuthPluginName(plugin) || !db.pluginInstalled(plugin) {
				return Result{}, true, &mysqlDiagnosticError{code: 1524, message: fmt.Sprintf("Plugin '%s' is not loaded", m[3])}
			}
		}
		req := parseAuthRequireSQL(trimmed)
		db.authz.Users[user] = &AuthUser{Stage1: nativeStage1Hex(pass), Stage2: cachingSHA2Stage2Hex(pass), Plugin: plugin,
			RequireSSL: req.ssl, RequireX509: req.x509, RequireSubject: req.subject, RequireIssuer: req.issuer,
			Locked: strings.Contains(strings.ToLower(trimmed), "account lock")}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("user %s created", user)}, true, nil
	}
	if strings.HasPrefix(up, "CREATE USER") {
		rest := strings.TrimSpace(trimmed[len("CREATE USER"):])
		ifNotExists := false
		if strings.HasPrefix(strings.ToUpper(rest), "IF NOT EXISTS ") {
			ifNotExists = true
			rest = strings.TrimSpace(rest[len("IF NOT EXISTS "):])
		}
		acct, tail := parseAccountToken(rest)
		user := normalizeAuthUser(acct)
		if user == "" {
			return Result{}, true, fmt.Errorf("invalid CREATE USER statement")
		}
		if _, exists := db.authz.Users[user]; exists {
			if !ifNotExists {
				return Result{}, true, fmt.Errorf("operation CREATE USER failed: user '%s' already exists", user)
			}
			return Result{Message: "user already exists"}, true, nil
		}
		plugin := ""
		pass := ""
		if m := regexp.MustCompile(`(?is)identified\s+(?:with\s+([a-z0-9_]+)(?:\s+by\s+('[^']*'|"[^"]*"|\S+))?|by\s+('[^']*'|"[^"]*"|\S+))`).FindStringSubmatch(tail); m != nil {
			plugin = strings.ToLower(strings.TrimSpace(m[1]))
			passRaw := m[2]
			if passRaw == "" {
				passRaw = m[3]
			}
			pass = unquoteSQLToken(passRaw)
		}
		if plugin != "" {
			if !isSupportedAuthPluginName(plugin) || !db.pluginInstalled(plugin) {
				return Result{}, true, &mysqlDiagnosticError{code: 1524, message: fmt.Sprintf("Plugin '%s' is not loaded", plugin)}
			}
		}
		req := parseAuthRequireSQL(" " + trimmed)
		db.authz.Users[user] = &AuthUser{Stage1: nativeStage1Hex(pass), Stage2: cachingSHA2Stage2Hex(pass), Plugin: plugin,
			RequireSSL: req.ssl, RequireX509: req.x509, RequireSubject: req.subject, RequireIssuer: req.issuer,
			Locked: strings.Contains(strings.ToLower(trimmed), "account lock")}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("user %s created", user)}, true, nil
	}
	if m := reDropUser.FindStringSubmatch(trimmed); m != nil {
		ifExists := strings.TrimSpace(m[1]) != ""
		for _, part := range splitAuthList(m[2]) {
			u := normalizeAuthUser(part)
			if _, ok := db.authz.Users[u]; !ok {
				if !ifExists {
					return Result{}, true, fmt.Errorf("operation DROP USER failed: user '%s' does not exist", u)
				}
				continue
			}
			delete(db.authz.Users, u)
		}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "user dropped"}, true, nil
	}
	if m := reCreateRole.FindStringSubmatch(trimmed); m != nil {
		ifNot := strings.TrimSpace(m[1]) != ""
		name := normalizeAuthRole(unquoteSQLToken(m[2]))
		if _, ok := db.authz.Roles[name]; ok {
			if ifNot {
				return Result{Message: "role already exists"}, true, nil
			}
			return Result{}, true, fmt.Errorf("operation CREATE ROLE failed: role '%s' already exists", name)
		}
		db.authz.Roles[name] = &AuthRole{}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("role %s created", name)}, true, nil
	}
	if m := reDropRole.FindStringSubmatch(trimmed); m != nil {
		ifExists := strings.TrimSpace(m[1]) != ""
		for _, part := range splitAuthList(m[2]) {
			name := normalizeAuthRole(unquoteSQLToken(part))
			if _, ok := db.authz.Roles[name]; !ok {
				if !ifExists {
					return Result{}, true, fmt.Errorf("operation DROP ROLE failed: role '%s' does not exist", name)
				}
				continue
			}
			delete(db.authz.Roles, name)
		}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "role dropped"}, true, nil
	}
	if m := reGrantObject.FindStringSubmatch(trimmed); m != nil {
		privs := splitAuthList(m[1])
		actions := make([]string, 0, len(privs))
		for _, p := range privs {
			actions = append(actions, normalizePrivilege(p))
		}
		if strings.TrimSpace(m[5]) != "" {
			actions = append(actions, "GRANT OPTION")
		}
		kind := strings.ToUpper(m[2])
		database, routine := parseGrantTarget(m[3])
		principals := splitAuthList(m[4])
		for _, p := range principals {
			tok := unquoteSQLToken(p)
			if u, exists := db.authz.Users[normalizeAuthUser(tok)]; exists {
				u.Grants = append(u.Grants, AuthGrant{Database: database, Table: routine, ObjectType: kind, Privileges: actions})
				continue
			}
			if r, exists := db.authz.Roles[normalizeAuthRole(tok)]; exists {
				r.Grants = append(r.Grants, AuthGrant{Database: database, Table: routine, ObjectType: kind, Privileges: actions})
				continue
			}
			return Result{}, true, fmt.Errorf("grant target '%s' does not exist", tok)
		}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "grant applied"}, true, nil
	}
	if m := reGrant.FindStringSubmatch(trimmed); m != nil {
		privs := splitAuthList(m[1])
		actions := make([]string, 0, len(privs))
		for _, p := range privs {
			actions = append(actions, normalizePrivilege(p))
		}
		if strings.TrimSpace(m[4]) != "" {
			actions = append(actions, "GRANT OPTION")
		}
		database, table := parseGrantTarget(m[2])
		principals := splitAuthList(m[3])
		for _, p := range principals {
			tok := unquoteSQLToken(p)
			if u, exists := db.authz.Users[normalizeAuthUser(tok)]; exists {
				u.Grants = append(u.Grants, AuthGrant{Database: database, Table: table, Privileges: actions})
				continue
			}
			if r, exists := db.authz.Roles[normalizeAuthRole(tok)]; exists {
				r.Grants = append(r.Grants, AuthGrant{Database: database, Table: table, Privileges: actions})
				continue
			}
			return Result{}, true, fmt.Errorf("grant target '%s' does not exist", tok)
		}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "grant applied"}, true, nil
	}
	if m := reGrantRole.FindStringSubmatch(trimmed); m != nil {
		rolesRaw := splitAuthList(m[1])
		principals := splitAuthList(m[2])
		for _, pr := range principals {
			tok := unquoteSQLToken(pr)
			user := normalizeAuthUser(tok)
			u, userExists := db.authz.Users[user]
			roleTarget, roleExists := db.authz.Roles[normalizeAuthRole(tok)]
			if !userExists && !roleExists {
				return Result{}, true, fmt.Errorf("grant target '%s' does not exist", tok)
			}
			for _, r := range rolesRaw {
				rname := normalizeAuthRole(unquoteSQLToken(r))
				if _, ok := db.authz.Roles[rname]; !ok {
					return Result{}, true, fmt.Errorf("role '%s' does not exist", rname)
				}
				if userExists {
					if !containsStringFold(u.Roles, rname) {
						u.Roles = append(u.Roles, rname)
					}
				} else if !containsStringFold(roleTarget.Roles, rname) {
					roleTarget.Roles = append(roleTarget.Roles, rname)
				}
			}
		}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "role granted"}, true, nil
	}
	if m := reRevokeObject.FindStringSubmatch(trimmed); m != nil {
		remove := map[string]bool{}
		for _, p := range splitAuthList(m[1]) {
			remove[normalizePrivilege(p)] = true
		}
		kind := strings.ToUpper(m[2])
		database, routine := parseGrantTarget(m[3])
		stripGrants := func(gs []AuthGrant) []AuthGrant {
			var kept []AuthGrant
			for _, g := range gs {
				if strings.ToLower(g.Database) == database && strings.ToLower(g.Table) == routine && strings.ToUpper(g.ObjectType) == kind {
					var remaining []string
					for _, act := range g.Privileges {
						if !remove[act] {
							remaining = append(remaining, act)
						}
					}
					if len(remaining) > 0 {
						g.Privileges = remaining
						kept = append(kept, g)
					}
				} else {
					kept = append(kept, g)
				}
			}
			return kept
		}
		for _, p := range splitAuthList(m[4]) {
			tok := unquoteSQLToken(p)
			if u, exists := db.authz.Users[normalizeAuthUser(tok)]; exists {
				u.Grants = stripGrants(u.Grants)
				continue
			}
			if r, exists := db.authz.Roles[normalizeAuthRole(tok)]; exists {
				r.Grants = stripGrants(r.Grants)
				continue
			}
			return Result{}, true, fmt.Errorf("revoke target '%s' does not exist", tok)
		}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "privileges revoked"}, true, nil
	}
	if m := reRevoke.FindStringSubmatch(trimmed); m != nil {
		remove := map[string]bool{}
		for _, p := range splitAuthList(m[1]) {
			remove[normalizePrivilege(p)] = true
		}
		database, table := parseGrantTarget(m[2])
		stripGrants := func(gs []AuthGrant) []AuthGrant {
			var kept []AuthGrant
			for _, g := range gs {
				if strings.ToLower(g.Database) == database && strings.ToLower(g.Table) == table {
					var remaining []string
					for _, act := range g.Privileges {
						if !remove[act] {
							remaining = append(remaining, act)
						}
					}
					if len(remaining) > 0 {
						g.Privileges = remaining
						kept = append(kept, g)
					}
				} else {
					kept = append(kept, g)
				}
			}
			return kept
		}
		for _, p := range splitAuthList(m[3]) {
			tok := unquoteSQLToken(p)
			if u, exists := db.authz.Users[normalizeAuthUser(tok)]; exists {
				u.Grants = stripGrants(u.Grants)
				continue
			}
			if r, exists := db.authz.Roles[normalizeAuthRole(tok)]; exists {
				r.Grants = stripGrants(r.Grants)
				continue
			}
			return Result{}, true, fmt.Errorf("revoke target '%s' does not exist", tok)
		}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "privileges revoked"}, true, nil
	}
	if m := reRevokeRole.FindStringSubmatch(trimmed); m != nil {
		rolesRaw := splitAuthList(m[1])
		for _, p := range splitAuthList(m[2]) {
			tok := unquoteSQLToken(p)
			removeRoles := func(in []string) []string {
				var kept []string
				for _, existing := range in {
					drop := false
					for _, r := range rolesRaw {
						if existing == normalizeAuthRole(unquoteSQLToken(r)) {
							drop = true
							break
						}
					}
					if !drop {
						kept = append(kept, existing)
					}
				}
				return kept
			}
			if u, exists := db.authz.Users[normalizeAuthUser(tok)]; exists {
				u.Roles = removeRoles(u.Roles)
				continue
			}
			if r, exists := db.authz.Roles[normalizeAuthRole(tok)]; exists {
				r.Roles = removeRoles(r.Roles)
				continue
			}
			return Result{}, true, fmt.Errorf("revoke target '%s' does not exist", tok)
		}
		if err := db.saveAuthzLocked(); err != nil {
			return Result{}, true, err
		}
		return Result{Message: "role revoked"}, true, nil
	}
	if strings.HasPrefix(up, "SET ROLE") || strings.HasPrefix(up, "SET DEFAULT ROLE") {
		return Result{Message: "role set accepted"}, true, nil
	}
	return Result{}, false, nil
}

func containsStringFold(list []string, v string) bool {
	for _, x := range list {
		if strings.EqualFold(x, v) {
			return true
		}
	}
	return false
}

// AuthzUserInfo is a snapshot row used by mysql.* system schema views.
type AuthzUserInfo struct {
	User   string
	Plugin string
	Locked bool
	Grants []AuthGrant
	Roles  []string
}

// AuthzRoleInfo is a snapshot of a named SQL role.
type AuthzRoleInfo struct {
	Name   string
	Grants []AuthGrant
	Roles  []string
}

// AuthzUsersInfo returns all SQL users sorted by name.
func (db *DB) AuthzUsersInfo() []AuthzUserInfo {
	if db == nil {
		return nil
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return nil
	}
	names := make([]string, 0, len(db.authz.Users))
	for n := range db.authz.Users {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]AuthzUserInfo, 0, len(names))
	for _, n := range names {
		u := db.authz.Users[n]
		if u == nil {
			continue
		}
		out = append(out, AuthzUserInfo{
			User:   n,
			Plugin: strings.ToLower(strings.TrimSpace(u.Plugin)),
			Locked: u.Locked,
			Grants: append([]AuthGrant(nil), u.Grants...),
			Roles:  append([]string(nil), u.Roles...),
		})
	}
	return out
}

// AuthzRolesInfo returns all named roles sorted by name.
func (db *DB) AuthzRolesInfo() []AuthzRoleInfo {
	if db == nil {
		return nil
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil {
		return nil
	}
	names := make([]string, 0, len(db.authz.Roles))
	for n := range db.authz.Roles {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]AuthzRoleInfo, 0, len(names))
	for _, n := range names {
		r := db.authz.Roles[n]
		if r == nil {
			continue
		}
		out = append(out, AuthzRoleInfo{Name: n, Grants: append([]AuthGrant(nil), r.Grants...), Roles: append([]string(nil), r.Roles...)})
	}
	return out
}

// AuthzGrantsRows renders GRANT statements for a user, including role-derived
// grants (MySQL SHOW GRANTS format).
func (db *DB) AuthzGrantsRows(user string) []string {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.authz == nil || len(db.authz.Users) == 0 {
		return nil
	}
	u := normalizeAuthUser(user)
	userRec, ok := db.authz.Users[u]
	if !ok {
		return []string{fmt.Sprintf("GRANT USAGE ON *.* TO `%s`@`localhost`", u)}
	}
	var out []string
	render := func(g AuthGrant) string {
		privs := strings.Join(g.Privileges, ", ")
		dbName := g.Database
		tbl := g.Table
		if dbName == "" {
			dbName = "*"
		}
		if tbl == "" {
			tbl = "*"
		}
		return fmt.Sprintf("GRANT %s ON `%s`.`%s` TO `%s`@`localhost`", privs, dbName, tbl, u)
	}
	for _, g := range userRec.Grants {
		out = append(out, render(g))
	}
	for _, role := range userRec.Roles {
		out = append(out, fmt.Sprintf("GRANT `%s`@`%%` TO `%s`@`localhost`", role, u))
	}
	if len(out) == 0 {
		out = append(out, fmt.Sprintf("GRANT USAGE ON *.* TO `%s`@`localhost`", u))
	}
	sort.Strings(out)
	return out
}
