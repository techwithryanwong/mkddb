package mkddb

import (
	"fmt"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
)

type ResourceGroupDef struct {
	Name           string `json:"name"`
	Type           string `json:"type"`
	Enabled        bool   `json:"enabled"`
	VCPUIDs        string `json:"vcpu_ids"`
	ThreadPriority int    `json:"thread_priority"`
	Default        bool   `json:"-"`
}

var (
	reCreateResourceGroup = regexp.MustCompile(`(?is)^\s*create\s+resource\s+group\s+([^\s;]+)\s+(.+?);?\s*$`)
	reAlterResourceGroup  = regexp.MustCompile(`(?is)^\s*alter\s+resource\s+group\s+([^\s;]+)\s+(.*?);?\s*$`)
	reDropResourceGroup   = regexp.MustCompile(`(?is)^\s*drop\s+resource\s+group\s+([^\s;]+)\s*;?\s*$`)
	reSetResourceGroup    = regexp.MustCompile(`(?is)^\s*set\s+resource\s+group\s+([^\s;]+)(?:\s+for\s+(.+?))?\s*;?\s*$`)
	reRGType              = regexp.MustCompile(`(?i)\bTYPE\s*=\s*([A-Za-z_]+)`)
	reRGVCPU              = regexp.MustCompile(`(?i)\bVCPU\s*=\s*([^\s]+)`)
	reRGThreadPriority    = regexp.MustCompile(`(?i)\bTHREAD_PRIORITY\s*=\s*(-?[0-9]+)`)
	reRGEnableDisable     = regexp.MustCompile(`(?i)\b(ENABLE|DISABLE)\b`)
)

func defaultResourceGroupVCPU() string {
	n := runtime.NumCPU()
	if n < 1 {
		n = 1
	}
	if n > 128 {
		n = 128
	}
	if n == 1 {
		return "0"
	}
	return "0-" + strconv.Itoa(n-1)
}

func (db *DB) initResourceGroups() {
	if db == nil || db.core == nil {
		return
	}
	vcpu := defaultResourceGroupVCPU()
	c := db.core
	c.rgMu.Lock()
	defer c.rgMu.Unlock()
	c.resourceGroups = map[string]*ResourceGroupDef{
		"usr_default": {Name: "USR_default", Type: "USER", Enabled: true, VCPUIDs: vcpu, ThreadPriority: 0, Default: true},
		"sys_default": {Name: "SYS_default", Type: "SYSTEM", Enabled: true, VCPUIDs: vcpu, ThreadPriority: 0, Default: true},
	}
	c.threadResourceGroups = map[uint64]string{}
	if db.cat != nil && db.cat.ResourceGroups != nil {
		for _, g := range db.cat.ResourceGroups {
			if g == nil {
				continue
			}
			key := strings.ToLower(g.Name)
			if key == "usr_default" || key == "sys_default" || key == "" {
				continue
			}
			cp := *g
			cp.Default = false
			c.resourceGroups[key] = &cp
		}
	}
}

func cleanResourceGroupName(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.Trim(s, "`\"'")
	return s
}

func (db *DB) persistResourceGroupsLocked() itemResultError {
	c := db.core
	custom := map[string]*ResourceGroupDef{}
	for k, g := range c.resourceGroups {
		if g.Default {
			continue
		}
		custom[k] = g
	}
	if db.cat != nil {
		db.cat.ResourceGroups = custom
	}
	return writeCatalog(db.dir, db.cat)
}

type itemResultError = error

func (db *DB) findResourceGroupLocked(name string) (*ResourceGroupDef, bool) {
	c := db.core
	c.rgMu.Lock()
	defer c.rgMu.Unlock()
	g, ok := c.resourceGroups[strings.ToLower(name)]
	if !ok {
		return nil, false
	}
	cp := *g
	return &cp, true
}

func (db *DB) saveResourceGroupLocked(g *ResourceGroupDef) error {
	c := db.core
	c.rgMu.Lock()
	defer c.rgMu.Unlock()
	c.resourceGroups[strings.ToLower(g.Name)] = g
	return db.persistResourceGroupsLocked()
}

func (db *DB) deleteResourceGroupLocked(name string) error {
	c := db.core
	c.rgMu.Lock()
	defer c.rgMu.Unlock()
	delete(c.resourceGroups, strings.ToLower(name))
	return db.persistResourceGroupsLocked()
}

func parseResourceVCPU(raw string) (string, error) {
	compact := strings.ReplaceAll(strings.TrimSpace(raw), " ", "")
	if compact == "" {
		return "", rgSyntaxError(raw)
	}
	for _, part := range strings.Split(compact, ",") {
		if part == "" {
			return "", rgSyntaxError(raw)
		}
		fields := strings.Split(part, "-")
		if len(fields) > 2 {
			return "", rgSyntaxError(raw)
		}
		lo, err := strconv.Atoi(fields[0])
		if err != nil {
			return "", rgSyntaxError(raw)
		}
		hi := lo
		if len(fields) == 2 {
			hi, err = strconv.Atoi(fields[1])
			if err != nil {
				return "", rgSyntaxError(raw)
			}
		}
		if lo > hi {
			return "", &mysqlDiagnosticError{code: 3652, state: "HY000", message: fmt.Sprintf("Invalid cpu id %d", lo)}
		}
		if lo < 0 || hi > 127 {
			bad := lo
			if lo >= 0 && lo <= 127 {
				bad = hi
			}
			return "", &mysqlDiagnosticError{code: 3652, state: "HY000", message: fmt.Sprintf("Invalid cpu id %d", bad)}
		}
	}
	return compact, nil
}

func rgSyntaxError(near string) error {
	if strings.TrimSpace(near) == "" {
		return &mysqlDiagnosticError{code: 1064, state: "42000", message: "You have an error in your SQL syntax"}
	}
	return &mysqlDiagnosticError{code: 1064, state: "42000", message: fmt.Sprintf("You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near '%s'", near)}
}

type parsedRGSpec struct {
	Type           string
	HasType        bool
	VCPU           string
	HasVCPU        bool
	ThreadPriority int
	HasPriority    bool
	Enabled        bool
	HasEnabled     bool
}

func parseResourceGroupSpec(body string, isCreate bool) (parsedRGSpec, error) {
	var out parsedRGSpec
	body = strings.TrimSpace(body)
	if m := reRGType.FindStringSubmatch(body); m != nil {
		t := strings.ToUpper(m[1])
		if t != "SYSTEM" && t != "USER" {
			return out, rgSyntaxError(m[1])
		}
		out.Type = t
		out.HasType = true
	} else if isCreate && regexp.MustCompile(`(?i)\bTYPE\b`).MatchString(body) {
		return out, rgSyntaxError(body)
	}
	if m := reRGVCPU.FindStringSubmatch(body); m != nil {
		vc, err := parseResourceVCPU(m[1])
		if err != nil {
			return out, err
		}
		out.VCPU = vc
		out.HasVCPU = true
	} else if isCreate && regexp.MustCompile(`(?i)\bVCPU\b`).MatchString(body) {
		return out, rgSyntaxError(body)
	}
	if m := reRGThreadPriority.FindStringSubmatch(body); m != nil {
		n, err := strconv.Atoi(m[1])
		if err != nil {
			return out, rgSyntaxError(m[1])
		}
		if n < -20 || n > 19 {
			return out, &mysqlDiagnosticError{code: 3653, state: "HY000", message: fmt.Sprintf("Invalid thread priority %d", n)}
		}
		out.ThreadPriority = n
		out.HasPriority = true
	} else if regexp.MustCompile(`(?i)\bTHREAD_PRIORITY\b`).MatchString(body) {
		return out, rgSyntaxError(body)
	}
	if all := reRGEnableDisable.FindAllStringSubmatch(body, -1); len(all) > 0 {
		out.HasEnabled = true
		out.Enabled = strings.EqualFold(all[len(all)-1][1], "ENABLE")
	}
	if isCreate {
		if !out.HasType || !out.HasVCPU {
			return out, rgSyntaxError(body)
		}
	}
	return out, nil
}

func (db *DB) execResourceGroupSQL(sql string) (Result, bool, error) {
	trimmed := strings.TrimSpace(sql)
	low := strings.ToLower(trimmed)
	if !strings.HasPrefix(low, "create resource group") && !strings.HasPrefix(low, "alter resource group") &&
		!strings.HasPrefix(low, "drop resource group") && !strings.HasPrefix(low, "set resource group") {
		return Result{}, false, nil
	}
	if m := reCreateResourceGroup.FindStringSubmatch(trimmed); m != nil {
		name := cleanResourceGroupName(m[1])
		if name == "" {
			return Result{}, true, rgSyntaxError(m[1])
		}
		if _, exists := db.findResourceGroupLocked(name); exists {
			return Result{}, true, &mysqlDiagnosticError{code: 3650, state: "HY000", message: fmt.Sprintf("Resource Group '%s' exists", name)}
		}
		spec, err := parseResourceGroupSpec(m[2], true)
		if err != nil {
			return Result{}, true, err
		}
		enabled := true
		if spec.HasEnabled {
			enabled = spec.Enabled
		}
		rg := &ResourceGroupDef{Name: name, Type: spec.Type, Enabled: enabled, VCPUIDs: spec.VCPU, ThreadPriority: spec.ThreadPriority}
		if err := db.saveResourceGroupLocked(rg); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("Resource Group '%s' created", name)}, true, nil
	}
	if m := reAlterResourceGroup.FindStringSubmatch(trimmed); m != nil {
		name := cleanResourceGroupName(m[1])
		existing, ok := db.findResourceGroupLocked(name)
		if !ok {
			return Result{}, true, &mysqlDiagnosticError{code: 3651, state: "HY000", message: fmt.Sprintf("Resource Group '%s' does not exist.", name)}
		}
		if existing.Default {
			return Result{}, true, &mysqlDiagnosticError{code: 3655, state: "HY000", message: "Alter operation is disallowed on default resource groups."}
		}
		spec, err := parseResourceGroupSpec(m[2], false)
		if err != nil {
			return Result{}, true, err
		}
		if spec.HasType {
			existing.Type = spec.Type
		}
		if spec.HasVCPU {
			existing.VCPUIDs = spec.VCPU
		}
		if spec.HasPriority {
			existing.ThreadPriority = spec.ThreadPriority
		}
		if spec.HasEnabled {
			existing.Enabled = spec.Enabled
		}
		if err := db.saveResourceGroupLocked(existing); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("Resource Group '%s' altered", name)}, true, nil
	}
	if m := reDropResourceGroup.FindStringSubmatch(trimmed); m != nil {
		name := cleanResourceGroupName(m[1])
		existing, ok := db.findResourceGroupLocked(name)
		if !ok {
			return Result{}, true, &mysqlDiagnosticError{code: 3651, state: "HY000", message: fmt.Sprintf("Resource Group '%s' does not exist.", name)}
		}
		if existing.Default {
			return Result{}, true, &mysqlDiagnosticError{code: 3655, state: "HY000", message: "Drop operation  operation is disallowed on default resource groups."}
		}
		if err := db.deleteResourceGroupLocked(name); err != nil {
			return Result{}, true, err
		}
		return Result{Message: fmt.Sprintf("Resource Group '%s' dropped", name)}, true, nil
	}
	if m := reSetResourceGroup.FindStringSubmatch(trimmed); m != nil {
		name := cleanResourceGroupName(m[1])
		rg, ok := db.findResourceGroupLocked(name)
		if !ok {
			return Result{}, true, &mysqlDiagnosticError{code: 3651, state: "HY000", message: fmt.Sprintf("Resource Group '%s' does not exist.", name)}
		}
		if strings.TrimSpace(m[2]) == "" {
			db.sessionResourceGroup = rg.Name
		} else {
			for _, part := range strings.Split(m[2], ",") {
				tid, err := strconv.ParseUint(strings.TrimSpace(part), 10, 64)
				if err != nil || tid == 0 {
					return Result{}, true, rgSyntaxError(strings.TrimSpace(part))
				}
				db.core.rgMu.Lock()
				if db.core.threadResourceGroups == nil {
					db.core.threadResourceGroups = map[uint64]string{}
				}
				db.core.threadResourceGroups[tid] = rg.Name
				db.core.rgMu.Unlock()
			}
		}
		return Result{Message: fmt.Sprintf("Resource Group '%s' assigned", name)}, true, nil
	}
	return Result{}, true, rgSyntaxError(trimmed)
}

func (db *DB) resourceGroupForThread(tid uint64) string {
	if db == nil || db.core == nil {
		return "USR_default"
	}
	db.core.rgMu.Lock()
	mapped := db.core.threadResourceGroups[tid]
	db.core.rgMu.Unlock()
	if mapped != "" {
		return mapped
	}
	if tid == db.ownerID && db.sessionResourceGroup != "" {
		return db.sessionResourceGroup
	}
	if db.sessionResourceGroup != "" {
		return db.sessionResourceGroup
	}
	return "USR_default"
}

func (db *DB) resourceGroupRows() [][]any {
	if db == nil || db.core == nil {
		return nil
	}
	db.core.rgMu.Lock()
	defs := make([]*ResourceGroupDef, 0, len(db.core.resourceGroups))
	for _, g := range db.core.resourceGroups {
		cp := *g
		defs = append(defs, &cp)
	}
	db.core.rgMu.Unlock()
	sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
	rows := make([][]any, 0, len(defs))
	for _, g := range defs {
		enabled := int64(0)
		if g.Enabled {
			enabled = int64(1)
		}
		rows = append(rows, []any{g.Name, g.Type, enabled, g.VCPUIDs, int64(g.ThreadPriority)})
	}
	return rows
}
