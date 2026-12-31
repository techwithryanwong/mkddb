package protocol

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

// Protocol security commands (task M12-16): createUser, updateUser, dropUser,
// usersInfo, grantRoles and revokeRoles. Commands are validated strictly here
// and delegated to the security.UserStore; Dispatcher authorization/audit
// hooks enforce RBAC/ABAC and record DCL/auth events.

// Authorizer is the RBAC/ABAC authorization seam (security.RoleRegistry
// satisfies it).
type Authorizer interface {
	Allows(principal security.Principal, resource string, action security.Action) bool
}

// AuditSink is the protocol audit seam. security.AuditLog satisfies it via its
// Emit method.
type AuditSink interface {
	Emit(principal, sourceIP, action, resource, outcome string, details any) error
}

// SecurityConfig wires protocol authentication/user administration to the
// security package. Zero values leave protocol behavior unchanged.
type SecurityConfig struct {
	Users          *security.UserStore
	Authz          Authorizer
	Audit          AuditSink
	AllowBootstrap bool
}

// RoleSpec is one role reference in user administration commands.
type RoleSpec struct {
	Role string
	DB   string
}

// CreateUserRequest is the parsed createUser command.
type CreateUserRequest struct {
	Username   string
	Source     string
	Pwd        string
	Roles      []RoleSpec
	CustomData json.RawMessage
	Mechanisms []string
}

// UpdateUserRequest is the parsed updateUser command.
type UpdateUserRequest struct {
	Username   string
	Source     string
	Pwd        string
	HasPwd     bool
	Roles      []RoleSpec
	HasRoles   bool
	CustomData json.RawMessage
	HasCustom  bool
}

// DropUserRequest is the parsed dropUser command.
type DropUserRequest struct {
	Username string
	Source   string
}

// UserQuery is one usersInfo selector.
type UserQuery struct {
	Username  string
	Source    string
	ForAllDBs bool
}

// UsersInfoRequest is the parsed usersInfo command.
type UsersInfoRequest struct {
	Queries         []UserQuery
	ShowPrivileges  bool
	ShowCredentials bool
	ShowCustomData  bool
}

// GrantRolesRequest is the parsed grantRoles/revokeRoles command.
type GrantRolesRequest struct {
	Username string
	Source   string
	Roles    []RoleSpec
	Revoke   bool
}

func securitySource(db string) string {
	if db == "" {
		return "admin"
	}
	return db
}

func parseRoleSpecs(field string, v core.Value, defaultDB string) ([]RoleSpec, error) {
	arr, err := wantArray(field, v)
	if err != nil {
		return nil, err
	}
	if len(arr) > 1000 {
		return nil, badValuef("BSON field '%s' array has %d elements, exceeding maximum 1000", field, len(arr))
	}
	out := make([]RoleSpec, 0, len(arr))
	for i, e := range arr {
		switch e.Kind {
		case core.KindString:
			if e.Str == "" {
				return nil, badValuef("BSON field '%s[%d]' must be a non-empty role name", field, i)
			}
			out = append(out, RoleSpec{Role: e.Str, DB: defaultDB})
		case core.KindDocument:
			var spec RoleSpec
			spec.DB = defaultDB
			for _, f := range e.Doc {
				switch f.Key {
				case "role":
					s, err := wantNonEmptyString(fmt.Sprintf("%s[%d].role", field, i), f.Value)
					if err != nil {
						return nil, err
					}
					spec.Role = s
				case "db":
					s, err := wantNonEmptyString(fmt.Sprintf("%s[%d].db", field, i), f.Value)
					if err != nil {
						return nil, err
					}
					spec.DB = s
				default:
					return nil, badValuef("BSON field '%s[%d].%s' is an unknown field", field, i, f.Key)
				}
			}
			if spec.Role == "" {
				return nil, badValuef("BSON field '%s[%d].role' is missing but a required field", field, i)
			}
			out = append(out, spec)
		default:
			return nil, typeErr(fmt.Sprintf("%s[%d]", field, i), "string or object", e)
		}
	}
	return out, nil
}

func parseCustomData(field string, v core.Value) (json.RawMessage, error) {
	d, err := wantDoc(field, v)
	if err != nil {
		return nil, err
	}
	s, err := codec.ToRelaxedJSON(d)
	if err != nil {
		return nil, badValuef("invalid %s: %v", field, err)
	}
	if !json.Valid([]byte(s)) {
		return nil, badValuef("invalid %s document", field)
	}
	return json.RawMessage(s), nil
}

func parseMechanisms(field string, v core.Value) ([]string, error) {
	arr, err := wantArray(field, v)
	if err != nil {
		return nil, err
	}
	if len(arr) == 0 {
		return nil, badValuef("BSON field '%s' must not be empty", field)
	}
	out := make([]string, 0, len(arr))
	for i, e := range arr {
		s, err := wantNonEmptyString(fmt.Sprintf("%s[%d]", field, i), e)
		if err != nil {
			return nil, err
		}
		if s != "SCRAM-SHA-256" {
			return nil, badValuef("unsupported authentication mechanism %q", s)
		}
		out = append(out, s)
	}
	return out, nil
}

func parseCreateUserRequest(r *argReader, cmd string, env *CommandEnvelope) (*CreateUserRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	username, err := wantNonEmptyString(cmd, v)
	if err != nil {
		return nil, err
	}
	pwdV, err := r.require("pwd")
	if err != nil {
		return nil, err
	}
	pwd, err := wantNonEmptyString("pwd", pwdV)
	if err != nil {
		return nil, err
	}
	req := &CreateUserRequest{Username: username, Source: securitySource(env.DB), Pwd: pwd}
	if rv, ok := r.get("roles"); ok {
		req.Roles, err = parseRoleSpecs("roles", rv, req.Source)
		if err != nil {
			return nil, err
		}
	}
	if cv, ok := r.get("customData"); ok {
		req.CustomData, err = parseCustomData("customData", cv)
		if err != nil {
			return nil, err
		}
	}
	if mv, ok := r.get("mechanisms"); ok {
		req.Mechanisms, err = parseMechanisms("mechanisms", mv)
		if err != nil {
			return nil, err
		}
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseUpdateUserRequest(r *argReader, cmd string, env *CommandEnvelope) (*UpdateUserRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	username, err := wantNonEmptyString(cmd, v)
	if err != nil {
		return nil, err
	}
	req := &UpdateUserRequest{Username: username, Source: securitySource(env.DB)}
	if pv, ok := r.get("pwd"); ok {
		pwd, err := wantNonEmptyString("pwd", pv)
		if err != nil {
			return nil, err
		}
		req.Pwd, req.HasPwd = pwd, true
	}
	if rv, ok := r.get("roles"); ok {
		req.Roles, err = parseRoleSpecs("roles", rv, req.Source)
		if err != nil {
			return nil, err
		}
		req.HasRoles = true
	}
	if cv, ok := r.get("customData"); ok {
		req.CustomData, err = parseCustomData("customData", cv)
		if err != nil {
			return nil, err
		}
		req.HasCustom = true
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseDropUserRequest(r *argReader, cmd string, env *CommandEnvelope) (*DropUserRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	username, err := wantNonEmptyString(cmd, v)
	if err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &DropUserRequest{Username: username, Source: securitySource(env.DB)}, nil
}

func parseUsersInfoRequest(r *argReader, cmd string, env *CommandEnvelope) (*UsersInfoRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	defaultSource := securitySource(env.DB)
	parseOne := func(field string, val core.Value) (UserQuery, error) {
		q := UserQuery{Username: "*", Source: defaultSource}
		switch val.Kind {
		case core.KindInt32, core.KindInt64, core.KindDouble:
			n, ok := numericInt64(val)
			if !ok || n != 1 {
				return q, badValuef("BSON field '%s' must be 1", field)
			}
			q.ForAllDBs = true
			q.Source = ""
			return q, nil
		case core.KindString:
			if val.Str == "" {
				return q, badValuef("BSON field '%s' must be a non-empty string", field)
			}
			q.Username = val.Str
			return q, nil
		case core.KindDocument:
			seenUser, seenDB, seenAll := false, false, false
			for _, f := range val.Doc {
				switch f.Key {
				case "user":
					s, err := wantNonEmptyString(field+".user", f.Value)
					if err != nil {
						return q, err
					}
					q.Username, seenUser = s, true
				case "db":
					s, err := wantNonEmptyString(field+".db", f.Value)
					if err != nil {
						return q, err
					}
					q.Source, seenDB = s, true
				case "forAllDBs":
					b, err := wantBool(field+".forAllDBs", f.Value)
					if err != nil {
						return q, err
					}
					q.ForAllDBs, seenAll = b, true
				default:
					return q, badValuef("BSON field '%s.%s' is an unknown field", field, f.Key)
				}
			}
			if seenDB && seenAll && q.ForAllDBs {
				return q, badValuef("BSON field '%s' cannot specify both db and forAllDBs", field)
			}
			if q.ForAllDBs {
				q.Source = ""
			} else if !seenDB {
				q.Source = defaultSource
			}
			_ = seenUser
			return q, nil
		default:
			return q, typeErr(field, "string, object or 1", val)
		}
	}
	req := &UsersInfoRequest{}
	switch v.Kind {
	case core.KindArray:
		if len(v.Array) == 0 || len(v.Array) > 100 {
			return nil, badValuef("BSON field '%s' array must have 1..100 elements", cmd)
		}
		for i, e := range v.Array {
			q, err := parseOne(fmt.Sprintf("%s[%d]", cmd, i), e)
			if err != nil {
				return nil, err
			}
			req.Queries = append(req.Queries, q)
		}
	default:
		q, err := parseOne(cmd, v)
		if err != nil {
			return nil, err
		}
		req.Queries = []UserQuery{q}
	}
	if sv, ok := r.get("showPrivileges"); ok {
		b, err := wantBool("showPrivileges", sv)
		if err != nil {
			return nil, err
		}
		req.ShowPrivileges = b
	}
	if sv, ok := r.get("showCredentials"); ok {
		b, err := wantBool("showCredentials", sv)
		if err != nil {
			return nil, err
		}
		req.ShowCredentials = b
	}
	if sv, ok := r.get("showCustomData"); ok {
		b, err := wantBool("showCustomData", sv)
		if err != nil {
			return nil, err
		}
		req.ShowCustomData = b
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return req, nil
}

func parseGrantRolesRequest(r *argReader, cmd string, env *CommandEnvelope, revoke bool) (*GrantRolesRequest, error) {
	v, err := r.require(cmd)
	if err != nil {
		return nil, err
	}
	username, err := wantNonEmptyString(cmd, v)
	if err != nil {
		return nil, err
	}
	rv, err := r.require("roles")
	if err != nil {
		return nil, err
	}
	source := securitySource(env.DB)
	roles, err := parseRoleSpecs("roles", rv, source)
	if err != nil {
		return nil, err
	}
	if err := r.finish(); err != nil {
		return nil, err
	}
	return &GrantRolesRequest{Username: username, Source: source, Roles: roles, Revoke: revoke}, nil
}

func roleNames(specs []RoleSpec) []string {
	out := make([]string, 0, len(specs))
	for _, s := range specs {
		out = append(out, s.Role)
	}
	return out
}

func rolesArrayValue(src string, names []string) core.Value {
	arr := make([]core.Value, 0, len(names))
	for _, n := range names {
		arr = append(arr, core.Value{Kind: core.KindDocument, Doc: core.Document{
			{Key: "role", Value: core.Value{Kind: core.KindString, Str: n}},
			{Key: "db", Value: core.Value{Kind: core.KindString, Str: src}},
		}})
	}
	return core.Value{Kind: core.KindArray, Array: arr}
}

func okDoc() core.Document {
	return core.Document{{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}}}
}

func userInfoDoc(u security.User) core.Document {
	src := u.Source
	if src == "" {
		src = "admin"
	}
	doc := core.Document{
		{Key: "_id", Value: core.Value{Kind: core.KindString, Str: src + "." + u.Username}},
		{Key: "user", Value: core.Value{Kind: core.KindString, Str: u.Username}},
		{Key: "db", Value: core.Value{Kind: core.KindString, Str: src}},
		{Key: "roles", Value: rolesArrayValue(src, u.Roles)},
	}
	if len(u.CustomData) > 0 {
		if d, err := codec.FromJSON(string(u.CustomData)); err == nil {
			doc = append(doc, core.Field{Key: "customData", Value: core.Value{Kind: core.KindDocument, Doc: d}})
		}
	}
	return doc
}

// handleSecurityCommand executes a user/role administration command.
func (d *Dispatcher) handleSecurityCommand(ctx context.Context, sess *Session, req *Request) (core.Document, error) {
	var users *security.UserStore
	if d.Security != nil {
		users = d.Security.Users
	}
	if users == nil {
		return nil, core.Newf(core.KindUnsupported, "user administration is not configured")
	}
	if err := d.requireSecurityAdmin(sess, req); err != nil {
		return nil, err
	}
	switch req.Command {
	case "createUser":
		u := security.User{
			Username:   req.CreateUser.Username,
			Source:     req.CreateUser.Source,
			Roles:      roleNames(req.CreateUser.Roles),
			CustomData: req.CreateUser.CustomData,
		}
		if err := users.CreateUser(u, req.CreateUser.Pwd); err != nil {
			return nil, mapSecurityError(err)
		}
		return okDoc(), nil
	case "updateUser":
		u := security.User{
			Username: req.UpdateUser.Username,
			Source:   req.UpdateUser.Source,
		}
		if req.UpdateUser.HasRoles {
			u.Roles = roleNames(req.UpdateUser.Roles)
			if len(u.Roles) == 0 {
				u.Roles = []string{}
			}
		}
		if req.UpdateUser.HasCustom {
			u.CustomData = req.UpdateUser.CustomData
		}
		if err := users.UpdateUser(u, req.UpdateUser.Pwd); err != nil {
			return nil, mapSecurityError(err)
		}
		return okDoc(), nil
	case "dropUser":
		if err := users.DropUser(req.DropUser.Username, req.DropUser.Source); err != nil {
			return nil, mapSecurityError(err)
		}
		return okDoc(), nil
	case "usersInfo":
		out := make([]core.Value, 0)
		seen := map[string]bool{}
		for _, q := range req.UsersInfo.Queries {
			username := q.Username
			if username == "*" {
				username = ""
			}
			var infos []security.User
			var err error
			if q.ForAllDBs || q.Source == "" {
				infos, err = users.UsersInfo(username)
			} else {
				infos, err = users.UsersInfo(username, q.Source)
			}
			if err != nil {
				return nil, mapSecurityError(err)
			}
			for _, u := range infos {
				key := u.Source + "\x00" + u.Username
				if seen[key] {
					continue
				}
				seen[key] = true
				out = append(out, core.Value{Kind: core.KindDocument, Doc: userInfoDoc(u)})
			}
		}
		return core.Document{
			{Key: "users", Value: core.Value{Kind: core.KindArray, Array: out}},
			{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: 1}},
		}, nil
	case "grantRoles", "revokeRoles":
		g := req.GrantRoles
		cred := security.Credential{Username: g.Username, Source: g.Source}
		var err error
		if g.Revoke {
			err = users.RevokeRoles(cred, roleNames(g.Roles)...)
		} else {
			err = users.GrantRoles(cred, roleNames(g.Roles)...)
		}
		if err != nil {
			return nil, mapSecurityError(err)
		}
		return okDoc(), nil
	}
	return nil, core.Newf(core.KindUnsupported, "command %q is not a security command", req.Command)
}

func mapSecurityError(err error) error {
	if err == nil {
		return nil
	}
	if core.IsKind(err, core.KindDuplicateKey) {
		return err
	}
	if core.IsKind(err, core.KindNotFound) {
		e, _ := core.AsError(err)
		if e != nil && e.Details["mongo_code"] == "" {
			return NewCodeError(11, e.Msg) // UserNotFound
		}
	}
	return err
}

// principalIsAdmin mirrors security's admin-role classification.
// principalHasLegacyAdminRole covers admin role names seeded by the security
// bootstrap that are not in the built-in RoleRegistry privilege table.
func principalHasLegacyAdminRole(p security.Principal) bool {
	for _, r := range p.Roles {
		if r == "userAdminAnyDatabase" || r == "userAdmin" {
			return true
		}
	}
	return false
}

func principalIsAdmin(p security.Principal) bool {
	for _, r := range p.Roles {
		switch r {
		case "root", "userAdminAnyDatabase", "userAdmin", "dbAdmin":
			return true
		}
	}
	return false
}

func (d *Dispatcher) requireSecurityAdmin(sess *Session, req *Request) error {
	if d.Security == nil {
		return nil
	}
	p, auth := GetSessionPrincipal(sess)
	if !auth || p.Name == "" {
		if d.Security.AllowBootstrap && req.Command == "createUser" && d.Security.Users != nil && d.Security.Users.Count() == 0 {
			return nil
		}
		return NewCodeError(CodeUnauthorized, fmt.Sprintf("command %s requires authentication", req.Command))
	}
	p = d.refreshPrincipal(p)
	if d.Security.Authz != nil {
		if d.Security.Authz.Allows(p, securitySource(req.DB), security.ActionAdmin) || principalHasLegacyAdminRole(p) {
			return nil
		}
		return NewCodeError(CodeUnauthorized, fmt.Sprintf("not authorized on %s to execute command %s", securitySource(req.DB), req.Command))
	}
	if !principalIsAdmin(p) {
		return NewCodeError(CodeUnauthorized, fmt.Sprintf("not authorized on %s to execute command %s", securitySource(req.DB), req.Command))
	}
	return nil
}

// refreshPrincipal refreshes cached roles from the user store so revocations
// take effect immediately.
func (d *Dispatcher) refreshPrincipal(p security.Principal) security.Principal {
	if d.Security == nil || d.Security.Users == nil || p.Name == "" {
		return p
	}
	source := "admin"
	if p.Attributes != nil && p.Attributes["source"] != "" {
		source = p.Attributes["source"]
	}
	u, ok, err := d.Security.Users.Lookup(p.Name, source)
	if err != nil || !ok {
		return p
	}
	p.Roles = append([]string(nil), u.Roles...)
	return p
}

// commandAccess maps a request to (action, resource, skipAuth).
func commandAccess(req *Request) (security.Action, string, bool) {
	if req == nil {
		return security.ActionAdmin, "", true
	}
	db := securitySource(req.DB)
	coll := ""
	switch req.Command {
	case "hello", "isMaster", "ping", "buildInfo", "saslStart", "saslContinue",
		"saslSupportedMechs", "endSessions", "refreshSessions", "logout":
		return security.ActionFind, db, true
	case "find":
		if req.Find != nil {
			coll = req.Find.Collection
		}
		return security.ActionFind, resource(db, coll), false
	case "count":
		if req.Count != nil {
			coll = req.Count.Collection
		}
		return security.ActionFind, resource(db, coll), false
	case "distinct":
		if req.Distinct != nil {
			coll = req.Distinct.Collection
		}
		return security.ActionFind, resource(db, coll), false
	case "aggregate":
		if req.Aggregate != nil {
			coll = req.Aggregate.Collection
		}
		return security.ActionFind, resource(db, coll), false
	case "listIndexes":
		if req.ListIndexes != nil {
			coll = req.ListIndexes.Collection
		}
		return security.ActionFind, resource(db, coll), false
	case "listCollections", "listDatabases":
		return security.ActionFind, db, false
	case "getMore":
		if req.GetMore != nil {
			coll = req.GetMore.Collection
		}
		return security.ActionFind, resource(db, coll), false
	case "killCursors":
		if req.KillCursors != nil {
			coll = req.KillCursors.Collection
		}
		return security.ActionFind, resource(db, coll), false
	case "insert":
		if req.Insert != nil {
			coll = req.Insert.Collection
		}
		return security.ActionInsert, resource(db, coll), false
	case "update":
		if req.Update != nil {
			coll = req.Update.Collection
		}
		return security.ActionUpdate, resource(db, coll), false
	case "findAndModify":
		if req.FindAndModify != nil {
			coll = req.FindAndModify.Collection
		}
		return security.ActionUpdate, resource(db, coll), false
	case "delete":
		if req.Delete != nil {
			coll = req.Delete.Collection
		}
		return security.ActionRemove, resource(db, coll), false
	case "bulkWrite":
		if req.BulkWrite != nil && len(req.BulkWrite.Namespaces) > 0 {
			coll = req.BulkWrite.Namespaces[0]
			if i := indexByte(coll, '.'); i >= 0 {
				coll = coll[i+1:]
			}
		}
		return security.ActionUpdate, resource(db, coll), false
	case "create":
		if req.Create != nil {
			coll = req.Create.Collection
		}
		return security.ActionCreateCollection, resource(db, coll), false
	case "drop":
		if req.Drop != nil {
			coll = req.Drop.Collection
		}
		return security.ActionDropCollection, resource(db, coll), false
	case "renameCollection":
		if req.RenameCollection != nil {
			coll = req.RenameCollection.FromColl
		}
		return security.ActionDropCollection, resource(db, coll), false
	case "createIndexes":
		if req.CreateIndexes != nil {
			coll = req.CreateIndexes.Collection
		}
		return security.ActionCreateIndex, resource(db, coll), false
	case "dropIndexes":
		if req.DropIndexes != nil {
			coll = req.DropIndexes.Collection
		}
		return security.ActionCreateIndex, resource(db, coll), false
	case "collMod":
		if req.CollMod != nil {
			coll = req.CollMod.Collection
		}
		return security.ActionAdmin, resource(db, coll), false
	default:
		return security.ActionAdmin, db, false
	}
}

func resource(db, coll string) string {
	if coll == "" {
		return db
	}
	return db + "." + coll
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}

// authorizeCommand enforces RBAC/ABAC when Security is configured.
func (d *Dispatcher) authorizeCommand(sess *Session, req *Request) error {
	if d.Security == nil {
		return nil
	}
	action, res, skip := commandAccess(req)
	if skip {
		return nil
	}
	p, auth := GetSessionPrincipal(sess)
	if d.Security.AllowBootstrap && req.Command == "createUser" && d.Security.Users != nil && d.Security.Users.Count() == 0 {
		return nil
	}
	if !auth || p.Name == "" {
		return NewCodeError(CodeUnauthorized, fmt.Sprintf("command %s requires authentication", req.Command))
	}
	p = d.refreshPrincipal(p)
	if d.Security.Authz != nil {
		if !d.Security.Authz.Allows(p, res, action) {
			if !(action == security.ActionAdmin && principalHasLegacyAdminRole(p)) {
				return NewCodeError(CodeUnauthorized, fmt.Sprintf("not authorized on %s to execute command %s", res, req.Command))
			}
		}
		return nil
	}
	if action == security.ActionAdmin && !principalIsAdmin(p) {
		return NewCodeError(CodeUnauthorized, fmt.Sprintf("not authorized on %s to execute command %s", res, req.Command))
	}
	return nil
}

// auditAuth records a SASL authentication event.
func (d *Dispatcher) auditAuth(sess *Session, username, action, outcome string, details any) {
	if d.Security == nil || d.Security.Audit == nil {
		return
	}
	principal := username
	if principal == "" && sess != nil {
		if p, _ := GetSessionPrincipal(sess); p.Name != "" {
			principal = p.Name
		}
	}
	if principal == "" {
		principal = "unknown"
	}
	if action == "" {
		action = "authenticate"
	}
	_ = d.Security.Audit.Emit(principal, "", "auth."+action, "auth", outcome, details)
}

// auditCommand records DDL/DCL/admin and explicit $audit command events.
func (d *Dispatcher) auditCommand(sess *Session, req *Request, res core.Document, err error, explicit bool) {
	if d.Security == nil || d.Security.Audit == nil || req == nil {
		return
	}
	action, resourceName, _ := commandAccess(req)
	if !explicit && !isAuditedCommand(req.Command) {
		return
	}
	principal := "anonymous"
	if sess != nil {
		if p, auth := GetSessionPrincipal(sess); auth && p.Name != "" {
			principal = p.Name
		}
	}
	outcome := "success"
	if err != nil {
		outcome = "failure"
	}
	details := map[string]any{
		"command": req.Command,
		"db":      securitySource(req.DB),
		"action":  action.String(),
	}
	if err != nil {
		details["error"] = err.Error()
	}
	_ = d.Security.Audit.Emit(principal, "", req.Command, resourceName, outcome, details)
}

func isAuditedCommand(cmd string) bool {
	switch cmd {
	case "createUser", "updateUser", "dropUser", "usersInfo", "grantRoles", "revokeRoles",
		"create", "drop", "collMod", "renameCollection", "createIndexes", "dropIndexes",
		"serverStatus", "getParameter", "addShard", "listShards", "shardCollection",
		"clusterGetConfig", "clusterApplyConfig",
		"replSetInitiate", "replSetReconfig", "replSetGetStatus", "replSetStepDown",
		"replSetSyncFrom", "replSetGetConfig":
		return true
	}
	return false
}

// onAuthSuccess records the authenticated principal on the session.
func (d *Dispatcher) onAuthSuccess(sess *Session, username, source string) {
	if source == "" {
		source = "admin"
	}
	p := security.Principal{Name: username, Attributes: map[string]string{"source": source}}
	if d.Security != nil && d.Security.Users != nil {
		if u, ok, err := d.Security.Users.Lookup(username, source); err == nil && ok {
			p.Roles = append([]string(nil), u.Roles...)
		}
	}
	SetSessionPrincipal(sess, p, true)
	d.auditAuth(sess, username, "scram", "success", map[string]any{"source": source})
}

// defaultSCRAMLookup resolves credentials from Security.Users when no explicit
// SCRAM lookup was configured.
func (d *Dispatcher) defaultSCRAMLookup() SCRAMLookup {
	if d.LookupSCRAM != nil {
		return d.LookupSCRAM
	}
	if d.Security == nil || d.Security.Users == nil {
		return nil
	}
	users := d.Security.Users
	return func(username, source string) (SCRAMCredential, bool, error) {
		cred, ok, err := users.GetSCRAM(username, source)
		if err != nil || !ok {
			return SCRAMCredential{}, ok, err
		}
		return SCRAMCredential{
			Salt:       append([]byte(nil), cred.Salt...),
			Iterations: cred.Iterations,
			StoredKey:  append([]byte(nil), cred.StoredKey...),
			ServerKey:  append([]byte(nil), cred.ServerKey...),
		}, true, nil
	}
}
