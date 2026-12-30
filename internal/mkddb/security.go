package mkddb

import (
	"fmt"
	"strings"

	"world.local/playground/internal/mkddb/query"
)

type securityFrame struct {
	user string
	role string
}

// SetSessionUser records the authenticated account for this DB/session view.
func (db *DB) SetSessionUser(user string) {
	if db == nil {
		return
	}
	u := normalizeAuthUser(user)
	if u == "" {
		u = "root"
	}
	db.sessionUser = u
}

// SetSessionRole records the active role for this DB/session view.
func (db *DB) SetSessionRole(role string) {
	if db == nil {
		return
	}
	db.sessionRole = role
}

// SessionUser returns the authenticated account (root when unset).
func (db *DB) SessionUser() string {
	if db == nil || db.sessionUser == "" {
		return "root"
	}
	return db.sessionUser
}

// SessionRole returns the active role for session identity.
func (db *DB) SessionRole() string {
	if db == nil {
		return ""
	}
	return db.sessionRole
}

func (db *DB) pushSecurityFrame(user, role string) {
	db.securityStack = append(db.securityStack, securityFrame{user: normalizeAuthUser(user), role: role})
}

func (db *DB) popSecurityFrame() {
	if n := len(db.securityStack); n > 0 {
		db.securityStack = db.securityStack[:n-1]
	}
}

func (db *DB) currentSecurityIdentity() (user, role string, framed bool) {
	if n := len(db.securityStack); n > 0 {
		f := db.securityStack[n-1]
		return f.user, f.role, true
	}
	return db.SessionUser(), db.SessionRole(), false
}

func splitDefinerUserHost(def string) (user, host string) {
	s := strings.TrimSpace(def)
	s = strings.Trim(s, "'\"`")
	if i := strings.IndexByte(s, '@'); i >= 0 {
		u := strings.Trim(strings.TrimSpace(s[:i]), "'\"`")
		h := strings.Trim(strings.TrimSpace(s[i+1:]), "'\"`")
		u = normalizeAuthUser(u)
		if u == "" {
			u = "root"
		}
		if h == "" {
			h = "localhost"
		}
		return u, strings.ToLower(h)
	}
	u := normalizeAuthUser(s)
	if u == "" {
		u = "root"
	}
	return u, "localhost"
}

func (db *DB) authzHasUsersLocked() bool {
	return db.authz != nil && len(db.authz.Users) > 0
}

func (db *DB) securityUserExists(user string) bool {
	u, _ := splitDefinerUserHost(user)
	if !db.authzHasUsersLocked() || u == "root" {
		return true
	}
	_, ok := db.authz.Users[u]
	return ok
}

func hasSetAnyDefiner(privs []effectivePrivilege) bool {
	for _, p := range privs {
		if privilegesInclude(p.actions, "ALL") || privilegesInclude(p.actions, "ALL PRIVILEGES") ||
			privilegesInclude(p.actions, "SUPER") || privilegesInclude(p.actions, "SET_ANY_DEFINER") {
			return true
		}
	}
	return false
}

// prepareRoutineDefiner validates/normalizes a routine's DEFINER for the
// current session identity before CREATE PROCEDURE/FUNCTION persists it.
func (db *DB) prepareRoutineDefiner(rd *RoutineDef) error {
	if rd == nil {
		return nil
	}
	invoker, invRole, _ := db.currentSecurityIdentity()
	def := strings.TrimSpace(rd.Definer)
	if def == "" || strings.EqualFold(strings.Trim(def, "'\"`"), "current_user") ||
		strings.HasPrefix(strings.ToUpper(def), "CURRENT_USER(") {
		rd.Definer = invoker + "@localhost"
		return nil
	}
	u, h := splitDefinerUserHost(def)
	rd.Definer = u + "@" + h
	if !db.authzHasUsersLocked() {
		return nil
	}
	if invoker != "root" && !strings.EqualFold(u, invoker) {
		privs := db.effectivePrivilegesLocked(invoker, invRole)
		if !hasSetAnyDefiner(privs) {
			return &mysqlDiagnosticError{code: 1227, state: "42000", message: "Access denied; you need (at least one of) the SUPER or SET_ANY_DEFINER privilege(s) for this operation"}
		}
	}
	if invoker != "root" && !db.securityUserExists(u) {
		return &mysqlDiagnosticError{code: 1449, state: "HY000", message: fmt.Sprintf("The user specified as a definer ('%s'@'%s') does not exist", u, h)}
	}
	return nil
}

// checkRoutineDDLPrivilege enforces CREATE/ALTER ROUTINE for routine DDL.
func (db *DB) checkRoutineDDLPrivilege(action, name, kind string) error {
	if !db.authzHasUsersLocked() {
		return nil
	}
	invoker, invRole, _ := db.currentSecurityIdentity()
	if invoker == "root" {
		return nil
	}
	privs := db.effectivePrivilegesLocked(invoker, invRole)
	if privsAllow(privs, "*", action) {
		return nil
	}
	if name != "" && privsAllowRoutine(privs, baseDirName(db.dir), name, kind, action) {
		return nil
	}
	return &mysqlDiagnosticError{code: 1227, state: "42000", message: fmt.Sprintf("Access denied; you need (at least one of) the %s privilege(s) for this operation", action)}
}

// authorizeRoutineInvoke checks EXECUTE and resolves the effective execution
// identity according to SQL SECURITY DEFINER/INVOKER.
func (db *DB) authorizeRoutineInvoke(rd *RoutineDef, kindWord string) (effUser, effRole string, err error) {
	invoker, invRole, _ := db.currentSecurityIdentity()
	if !db.authzHasUsersLocked() {
		return invoker, invRole, nil
	}
	dbName := strings.ToLower(baseDirName(db.dir))
	if invoker != "root" {
		privsInv := db.effectivePrivilegesLocked(invoker, invRole)
		if !privsAllowRoutine(privsInv, dbName, rd.Name, kindWord, "EXECUTE") {
			return "", "", &mysqlDiagnosticError{code: 1370, state: "42000",
				message: fmt.Sprintf("execute command denied to user '%s'@'localhost' for routine '%s.%s'", invoker, dbName, rd.Name)}
		}
	}
	sec := strings.ToUpper(strings.TrimSpace(rd.Security))
	if sec != "INVOKER" {
		sec = "DEFINER"
	}
	if sec == "INVOKER" {
		return invoker, invRole, nil
	}
	defUser, defHost := splitDefinerUserHost(rd.Definer)
	if !db.securityUserExists(defUser) {
		return "", "", &mysqlDiagnosticError{code: 1449, state: "HY000",
			message: fmt.Sprintf("The user specified as a definer ('%s'@'%s') does not exist", defUser, defHost)}
	}
	return defUser, "", nil
}

// authorizeFrameStatement enforces table/DDL privileges for SQL executed inside
// a routine body under the active security frame.
func (db *DB) authorizeFrameStatement(st *query.Statement, sql string) error {
	if len(db.securityStack) == 0 || !db.authzHasUsersLocked() {
		return nil
	}
	user, role, _ := db.currentSecurityIdentity()
	if user == "root" {
		return nil
	}
	privs := db.effectivePrivilegesLocked(user, role)
	for _, chk := range statementPrivilegeChecks(st, sql) {
		act := strings.ToUpper(chk.action)
		if act == "USAGE" {
			continue
		}
		if privsAllow(privs, chk.table, act) {
			continue
		}
		return &mysqlDiagnosticError{code: 1142, state: "42000",
			message: fmt.Sprintf("%s command denied to user '%s'@'localhost' for table '%s'", act, user, chk.table)}
	}
	return nil
}

func (db *DB) denyTablePrivilege(user, action, table string) error {
	return &mysqlDiagnosticError{code: 1142, state: "42000",
		message: fmt.Sprintf("%s command denied to user '%s'@'localhost' for table '%s'", strings.ToUpper(action), user, table)}
}

// viewEffectiveSecurity checks view access for the current invoker and
// resolves the effective identity for evaluating the view body.
func (db *DB) viewEffectiveSecurity(vd *ViewDef, sel *query.Select) (effUser, effRole string, err error) {
	invoker, invRole, _ := db.currentSecurityIdentity()
	if !db.authzHasUsersLocked() {
		return invoker, invRole, nil
	}
	if invoker != "root" {
		privsInv := db.effectivePrivilegesLocked(invoker, invRole)
		if !privsAllow(privsInv, vd.Name, "SELECT") {
			return "", "", db.denyTablePrivilege(invoker, "SELECT", vd.Name)
		}
	}
	sec := strings.ToUpper(strings.TrimSpace(vd.Security))
	if sec != "INVOKER" {
		sec = "DEFINER"
	}
	effUser, effRole = invoker, invRole
	if sec == "DEFINER" {
		defUser, defHost := splitDefinerUserHost(vd.Definer)
		if !db.securityUserExists(defUser) {
			return "", "", &mysqlDiagnosticError{code: 1449, state: "HY000",
				message: fmt.Sprintf("The user specified as a definer ('%s'@'%s') does not exist", defUser, defHost)}
		}
		effUser, effRole = defUser, ""
	}
	if effUser != "root" && sel != nil {
		privs := db.effectivePrivilegesLocked(effUser, effRole)
		for _, t := range collectSelectTables(sel) {
			if !privsAllow(privs, t, "SELECT") {
				return "", "", db.denyTablePrivilege(effUser, "SELECT", t)
			}
		}
	}
	return effUser, effRole, nil
}
