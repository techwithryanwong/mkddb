package security

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Principal is an authenticated identity.
type Principal struct {
	Name       string
	Roles      []string
	Attributes map[string]string
}

// Action is an authorized operation.
type Action uint8

const (
	ActionFind Action = iota
	ActionInsert
	ActionUpdate
	ActionRemove
	ActionCreateCollection
	ActionDropCollection
	ActionCreateIndex
	ActionAdmin
	ActionChangeStream
	ActionView
)

func (a Action) String() string {
	switch a {
	case ActionFind:
		return "find"
	case ActionInsert:
		return "insert"
	case ActionUpdate:
		return "update"
	case ActionRemove:
		return "remove"
	case ActionCreateCollection:
		return "createCollection"
	case ActionDropCollection:
		return "dropCollection"
	case ActionCreateIndex:
		return "createIndex"
	case ActionAdmin:
		return "admin"
	case ActionChangeStream:
		return "changeStream"
	case ActionView:
		return "view"
	}
	return "unknown"
}

// Role is a named set of privileges.
type Role struct {
	Name       string
	Privileges map[string][]Action // resource -> allowed actions
	Inherits   []string
	DocPolicy  string
}

// ABACRule defines an attribute-based allow/deny rule.
type ABACRule struct {
	Effect    string // "allow" or "deny"
	Resource  string
	Action    Action
	Attribute string
	Equals    string // principal attr value must equal doc attr value? stored as "principal.attr == doc.attr" or literal
}

// RoleRegistry manages roles and authz epoch.
type RoleRegistry struct {
	mu    sync.RWMutex
	roles map[string]Role
	rules []ABACRule
	epoch uint64
}

func NewRoleRegistry() *RoleRegistry {
	r := &RoleRegistry{roles: map[string]Role{}, epoch: 1}
	// seed built-ins
	for _, br := range builtinRoles() {
		r.roles[br.Name] = br
	}
	return r
}

func builtinRoles() []Role {
	allActions := []Action{ActionFind, ActionInsert, ActionUpdate, ActionRemove, ActionCreateCollection, ActionDropCollection, ActionCreateIndex, ActionAdmin, ActionChangeStream, ActionView}
	return []Role{
		{Name: "root", Privileges: map[string][]Action{"*": allActions}},
		{Name: "readWriteAnyDatabase", Privileges: map[string][]Action{"*": {ActionFind, ActionInsert, ActionUpdate, ActionRemove, ActionView, ActionChangeStream}}},
		{Name: "readAnyDatabase", Privileges: map[string][]Action{"*": {ActionFind, ActionView, ActionChangeStream}}},
		{Name: "dbAdmin", Privileges: map[string][]Action{"*": {ActionCreateCollection, ActionDropCollection, ActionCreateIndex, ActionAdmin, ActionView}}},
		{Name: "read", Privileges: map[string][]Action{"*": {ActionFind, ActionView}}},
		{Name: "readWrite", Privileges: map[string][]Action{"*": {ActionFind, ActionInsert, ActionUpdate, ActionRemove, ActionView}}},
	}
}

// Allows checks whether the role permits action on resource (direct only).
func (r Role) Allows(resource string, action Action) bool {
	if acts, ok := r.Privileges[resource]; ok {
		for _, a := range acts {
			if a == action {
				return true
			}
		}
	}
	if acts, ok := r.Privileges["*"]; ok {
		for _, a := range acts {
			if a == action {
				return true
			}
		}
	}
	return false
}

// ResolveRoles resolves role names to Role objects following inheritance, cycle-safe.
func (reg *RoleRegistry) ResolveRoles(names []string) []Role {
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	seen := map[string]bool{}
	var out []Role
	var visit func(string)
	visit = func(name string) {
		if seen[name] {
			return
		}
		seen[name] = true
		r, ok := reg.roles[name]
		if !ok {
			return
		}
		out = append(out, r)
		for _, inh := range r.Inherits {
			visit(inh)
		}
	}
	for _, n := range names {
		visit(n)
	}
	return out
}

// RegistryAllows checks principal permissions.
func (reg *RoleRegistry) Allows(principal Principal, resource string, action Action) bool {
	roles := reg.ResolveRoles(principal.Roles)
	for _, r := range roles {
		if r.Allows(resource, action) {
			// ABAC deny overrides
			if reg.abacDeny(principal, resource, action) {
				return false
			}
			return true
		}
	}
	// ABAC allow may grant
	if reg.abacAllow(principal, resource, action) {
		return true
	}
	return false
}

func (reg *RoleRegistry) abacDeny(principal Principal, resource string, action Action) bool {
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	for _, rule := range reg.rules {
		if rule.Effect == "deny" && (rule.Resource == "*" || rule.Resource == resource) && rule.Action == action {
			if evalABAC(rule, principal, nil) {
				return true
			}
		}
	}
	return false
}

func (reg *RoleRegistry) abacAllow(principal Principal, resource string, action Action) bool {
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	for _, rule := range reg.rules {
		if rule.Effect == "allow" && (rule.Resource == "*" || rule.Resource == resource) && rule.Action == action {
			if evalABAC(rule, principal, nil) {
				return true
			}
		}
	}
	return false
}

func evalABAC(rule ABACRule, principal Principal, docAttrs map[string]string) bool {
	// rule.Attribute: principal attribute name; Equals: expected value or "doc:<attr>"
	if principal.Attributes == nil {
		return false
	}
	pv, ok := principal.Attributes[rule.Attribute]
	if !ok {
		return false
	}
	expected := rule.Equals
	if len(expected) > 4 && expected[:4] == "doc:" {
		if docAttrs == nil {
			return false
		}
		dv, ok := docAttrs[expected[4:]]
		if !ok {
			return false
		}
		return pv == dv
	}
	return pv == expected
}

// AddRole adds/updates a role and bumps epoch.
func (reg *RoleRegistry) AddRole(r Role) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	reg.roles[r.Name] = r
	reg.bumpEpochLocked()
}

// AddABACRule adds a rule and bumps epoch.
func (reg *RoleRegistry) AddABACRule(rule ABACRule) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	reg.rules = append(reg.rules, rule)
	reg.bumpEpochLocked()
}

// RemoveRole removes a role and bumps epoch.
func (reg *RoleRegistry) RemoveRole(name string) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	delete(reg.roles, name)
	reg.bumpEpochLocked()
}

func (reg *RoleRegistry) bumpEpochLocked() {
	atomic.AddUint64(&reg.epoch, 1)
}

// AuthzEpoch returns current epoch.
func (reg *RoleRegistry) AuthzEpoch() uint64 {
	return atomic.LoadUint64(&reg.epoch)
}

// BumpAuthzEpoch increments epoch.
func (reg *RoleRegistry) BumpAuthzEpoch() {
	atomic.AddUint64(&reg.epoch, 1)
}

// Global epoch helpers (package-level) for simple callers.
var globalEpoch uint64 = 1

func AuthzEpoch() uint64 { return atomic.LoadUint64(&globalEpoch) }
func BumpAuthzEpoch()    { atomic.AddUint64(&globalEpoch, 1) }

// Cycle detection for role inheritance.
func (reg *RoleRegistry) HasCycle() bool {
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	// DFS
	state := map[string]int{} // 0 unvisited,1 visiting,2 done
	var dfs func(string) bool
	dfs = func(name string) bool {
		if state[name] == 1 {
			return true
		}
		if state[name] == 2 {
			return false
		}
		state[name] = 1
		if r, ok := reg.roles[name]; ok {
			for _, inh := range r.Inherits {
				if dfs(inh) {
					return true
				}
			}
		}
		state[name] = 2
		return false
	}
	for name := range reg.roles {
		if dfs(name) {
			return true
		}
	}
	return false
}

// CompilePolicy compiles a document-level policy expression to an MQL filter string.
// Supports simple expressions like "tenantId == principal.tenant".
func (reg *RoleRegistry) CompilePolicy(principal Principal, collection string, role Role) (string, error) {
	expr := role.DocPolicy
	if expr == "" {
		return "{}", nil
	}
	// Substitute principal attributes
	filter := map[string]any{}
	// If expr contains "==", parse
	parts := splitExpr(expr)
	for _, p := range parts {
		p = trimSpace(p)
		if p == "" {
			continue
		}
		// expect field == principal.attr or field == 'literal'
		if idx := indexOf(p, "=="); idx >= 0 {
			field := trimSpace(p[:idx])
			rhs := trimSpace(p[idx+2:])
			var val any
			if len(rhs) > len("principal.") && rhs[:len("principal.")] == "principal." {
				attr := rhs[len("principal."):]
				val = principal.Attributes[attr]
			} else {
				val = parseLiteral(rhs)
			}
			filter[field] = val
		}
	}
	b, err := json.Marshal(filter)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (reg *RoleRegistry) strictPolicy(principal Principal, collection string, role Role) (string, error) {
	expr := role.DocPolicy
	if expr == "" {
		return "{}", nil
	}
	tests := make([]any, 0)
	for _, part := range splitExpr(expr) {
		left, right, found := strings.Cut(part, "==")
		field, value := strings.TrimSpace(left), strings.TrimSpace(right)
		if !found || field == "" || strings.HasPrefix(field, "$") || value == "" {
			return "", core.Newf(core.KindValidation, "invalid policy expression")
		}
		var literal any
		if attr, ok := strings.CutPrefix(value, "principal."); ok {
			v, exists := principal.Attributes[attr]
			if !exists {
				return `{"$expr":{"$eq":[true,false]}}`, nil
			}
			literal = v
		} else {
			literal = parseLiteral(value)
		}
		tests = append(tests, map[string]any{"$eq": []any{"$" + field, map[string]any{"$literal": literal}}})
	}
	if len(tests) == 0 {
		return "", core.Newf(core.KindValidation, "empty policy expression")
	}
	data, err := json.Marshal(map[string]any{"$expr": map[string]any{"$and": tests}})
	return string(data), err
}

// DocumentFilter combines role policies and document-dependent ABAC rules.
// A deny rule always takes precedence over an allow.
func (reg *RoleRegistry) DocumentFilter(p Principal, coll string, action Action) (string, error) {
	var allows, denies []any
	for _, role := range reg.ResolveRoles(p.Roles) {
		if !role.Allows(coll, action) {
			continue
		}
		raw, err := reg.strictPolicy(p, coll, role)
		if err != nil {
			return "", err
		}
		allows = append(allows, json.RawMessage(raw))
	}
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	for _, rule := range reg.rules {
		if (rule.Resource != "*" && rule.Resource != coll) || rule.Action != action {
			continue
		}
		if field, ok := strings.CutPrefix(rule.Equals, "doc:"); ok {
			value, ok := p.Attributes[rule.Attribute]
			if !ok || field == "" {
				continue
			}
			expr := map[string]any{"$expr": map[string]any{"$eq": []any{"$" + field, map[string]any{"$literal": value}}}}
			if rule.Effect == "deny" {
				denies = append(denies, expr)
			}
			if rule.Effect == "allow" {
				allows = append(allows, expr)
			}
		} else if evalABAC(rule, p, nil) {
			if rule.Effect == "deny" {
				return "", core.Newf(core.KindValidation, "document access denied")
			}
			if rule.Effect == "allow" {
				allows = append(allows, map[string]any{})
			}
		}
	}
	if len(allows) == 0 {
		return "", core.Newf(core.KindValidation, "document access denied")
	}
	out := map[string]any{"$or": allows}
	if len(denies) > 0 {
		out["$nor"] = denies
	}
	data, err := json.Marshal(out)
	return string(data), err
}

// Package-level convenience: compile for a principal using first role with policy.
func CompilePolicy(principal Principal, collection string) (string, error) {
	reg := NewRoleRegistry()
	// use global roles? none; return empty filter
	for _, rn := range principal.Roles {
		if r, ok := reg.roles[rn]; ok {
			return reg.CompilePolicy(principal, collection, r)
		}
	}
	return "{}", nil
}

// TenantFilter returns a filter restricting to principal's tenant.
func TenantFilter(principal Principal) string {
	t := ""
	if principal.Attributes != nil {
		t = principal.Attributes["tenant"]
		if t == "" {
			t = principal.Attributes["tenantId"]
		}
	}
	b, _ := json.Marshal(map[string]any{"tenantId": t})
	return string(b)
}

// PolicyHook-compatible filter string for doc layer (returns JSON).
func (reg *RoleRegistry) PolicyFilter(principal Principal, collection string) string {
	for _, rn := range principal.Roles {
		if r, ok := reg.roles[rn]; ok && r.DocPolicy != "" {
			f, _ := reg.CompilePolicy(principal, collection, r)
			if f != "" {
				return f
			}
		}
	}
	return "{}"
}

// Role methods for compatibility with plan: Allows on Role already defined.

// Helpers
func splitExpr(s string) []string {
	// split by && or comma
	s = replaceAll(s, "&&", ",")
	return splitByComma(s)
}
func replaceAll(s, old, new string) string {
	for {
		i := indexOf(s, old)
		if i < 0 {
			break
		}
		s = s[:i] + new + s[i+len(old):]
	}
	return s
}
func splitByComma(s string) []string {
	var out []string
	cur := ""
	for _, c := range s {
		if c == ',' {
			out = append(out, cur)
			cur = ""
		} else {
			cur += string(c)
		}
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}
func trimSpace(s string) string {
	start := 0
	end := len(s)
	for start < end && (s[start] == ' ' || s[start] == '\t' || s[start] == '\n') {
		start++
	}
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t' || s[end-1] == '\n') {
		end--
	}
	return s[start:end]
}
func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
func parseLiteral(s string) any {
	s = trimSpace(s)
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		return s[1 : len(s)-1]
	}
	if s == "true" {
		return true
	}
	if s == "false" {
		return false
	}
	// number
	var n int
	_, err := fmt.Sscan(s, &n)
	if err == nil {
		return n
	}
	return s
}

// Ensure core import used
var _ = core.Newf
var _ = sync.Mutex{}
var _ = atomic.LoadUint64
var _ = fmt.Sprintf
var _ = json.Marshal
