package mkddb

import (
	"fmt"
	"regexp"
	"strings"
)

// PluginDef describes one built-in or installable server plugin.
type PluginDef struct {
	Name             string
	Type             string
	Library          string
	Description      string
	Author           string
	License          string
	LoadOption       string
	Builtin          bool
	DefaultInstalled bool
	Installable      bool
}

var pluginOrder []string
var pluginRegistry = map[string]*PluginDef{}

func init() {
	add := func(p PluginDef) {
		cp := p
		pluginRegistry[strings.ToLower(p.Name)] = &cp
		pluginOrder = append(pluginOrder, strings.ToLower(p.Name))
	}
	add(PluginDef{Name: "mysql_native_password", Type: "AUTHENTICATION", Description: "Native password authentication", Author: "", License: "GPL", LoadOption: "FORCE", Builtin: true, DefaultInstalled: true})
	add(PluginDef{Name: "caching_sha2_password", Type: "AUTHENTICATION", Description: "Caching SHA2 password authentication", License: "GPL", LoadOption: "FORCE", Builtin: true, DefaultInstalled: true})
	add(PluginDef{Name: "sha256_password", Type: "AUTHENTICATION", Description: "SHA256 password authentication", License: "GPL", LoadOption: "FORCE", Builtin: true, DefaultInstalled: true})
	add(PluginDef{Name: "mysql_clear_password", Type: "AUTHENTICATION", Description: "Clear password authentication", License: "GPL", LoadOption: "FORCE", Builtin: true, DefaultInstalled: true})
	add(PluginDef{Name: "auth_socket", Type: "AUTHENTICATION", Description: "Unix socket authentication", License: "GPL", LoadOption: "FORCE", Builtin: true, DefaultInstalled: true})
	add(PluginDef{Name: "x509", Type: "AUTHENTICATION", Description: "X.509 certificate authentication", License: "GPL", LoadOption: "FORCE", Builtin: true, DefaultInstalled: true})
	add(PluginDef{Name: "authentication_pam", Type: "AUTHENTICATION", Library: "authentication_pam.so", Description: "PAM authentication", License: "GPL", LoadOption: "FORCE", DefaultInstalled: true, Installable: true})
	add(PluginDef{Name: "authentication_ldap_simple", Type: "AUTHENTICATION", Library: "authentication_ldap_simple.so", Description: "LDAP simple bind authentication", License: "GPL", LoadOption: "FORCE", DefaultInstalled: true, Installable: true})
	add(PluginDef{Name: "authentication_ldap_sasl", Type: "AUTHENTICATION", Library: "authentication_ldap_sasl.so", Description: "LDAP SASL authentication", License: "GPL", LoadOption: "FORCE", DefaultInstalled: true, Installable: true})
	add(PluginDef{Name: "authentication_kerberos", Type: "AUTHENTICATION", Library: "authentication_kerberos.so", Description: "Kerberos/GSSAPI authentication", License: "GPL", LoadOption: "FORCE", DefaultInstalled: true, Installable: true})
	add(PluginDef{Name: "group_replication", Type: "GROUP REPLICATION", Library: "group_replication.so", Description: "Group Replication", License: "GPL", LoadOption: "FORCE", DefaultInstalled: false, Installable: true})
}

func isSupportedAuthPluginName(name string) bool {
	def := pluginRegistry[strings.ToLower(strings.TrimSpace(name))]
	return def != nil && def.Type == "AUTHENTICATION"
}

func (db *DB) pluginInstalled(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "group_replication" && db != nil && db.core != nil {
		db.core.groupMu.Lock()
		installed := db.core.groupInstalled
		db.core.groupMu.Unlock()
		return installed
	}
	if db != nil && db.pluginState != nil {
		if v, ok := db.pluginState[lower]; ok {
			return v
		}
	}
	def := pluginRegistry[lower]
	return def != nil && def.DefaultInstalled
}

func (db *DB) initPluginState() {
	state := make(map[string]bool, len(pluginRegistry))
	for name, def := range pluginRegistry {
		if name == "group_replication" {
			continue
		}
		state[name] = def.DefaultInstalled
	}
	if db.cat != nil {
		for name, installed := range db.cat.Plugins {
			lower := strings.ToLower(name)
			if lower == "group_replication" {
				continue
			}
			if _, ok := pluginRegistry[lower]; ok {
				state[lower] = installed
			}
		}
	}
	db.pluginState = state
}

func (db *DB) setPluginState(name string, installed bool) error {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "group_replication" {
		return nil
	}
	if db.pluginState == nil {
		db.initPluginState()
	}
	db.pluginState[lower] = installed
	if db.cat != nil {
		if db.cat.Plugins == nil {
			db.cat.Plugins = map[string]bool{}
		}
		db.cat.Plugins[lower] = installed
		return writeCatalog(db.dir, db.cat)
	}
	return nil
}

func (db *DB) activePlugins() []*PluginDef {
	var out []*PluginDef
	for _, name := range pluginOrder {
		if db.pluginInstalled(name) {
			out = append(out, pluginRegistry[name])
		}
	}
	return out
}

var (
	reInstallPlugin   = regexp.MustCompile(`(?is)^\s*install\s+plugin\s+(\S+)(?:\s+soname\s*=?\s*('(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|\S+))?\s*;?\s*$`)
	reUninstallPlugin = regexp.MustCompile(`(?is)^\s*uninstall\s+plugin\s+(\S+)\s*;?\s*$`)
	rePluginNameValid = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
)

func cleanPluginToken(tok string) string {
	return strings.Trim(strings.TrimSpace(tok), "`'\"")
}

func (db *DB) execPluginSQL(sql string) (Result, bool, error) {
	trimmed := strings.TrimSpace(stripSQLComments(sql))
	up := strings.ToUpper(trimmed)
	if strings.HasPrefix(up, "INSTALL PLUGIN") {
		m := reInstallPlugin.FindStringSubmatch(trimmed)
		if m == nil {
			return Result{}, true, &mysqlDiagnosticError{code: 1064, state: "42000", message: "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'INSTALL PLUGIN'"}
		}
		name := cleanPluginToken(m[1])
		lower := strings.ToLower(name)
		if !rePluginNameValid.MatchString(name) {
			return Result{}, true, &mysqlDiagnosticError{code: 1968, state: "HY000", message: fmt.Sprintf("Invalid plugin name: '%s'", name)}
		}
		soname := cleanPluginToken(m[2])
		def := pluginRegistry[lower]
		if def == nil {
			lib := soname
			if lib == "" {
				lib = name + ".so"
			}
			for _, cand := range pluginRegistry {
				if cand.Library != "" && strings.EqualFold(cand.Library, lib) {
					return Result{}, true, &mysqlDiagnosticError{code: 1127, state: "HY000", message: fmt.Sprintf("Can't find symbol '%s' in library '%s'", name, lib)}
				}
			}
			return Result{}, true, &mysqlDiagnosticError{code: 1126, state: "HY000", message: fmt.Sprintf("Can't open shared library '%s' (errno: 2 %s: cannot open shared object file: No such file or directory)", lib, lib)}
		}
		if def.Builtin {
			return Result{}, true, &mysqlDiagnosticError{code: 1524, state: "HY000", message: fmt.Sprintf("Plugin '%s' is already installed", name)}
		}
		if soname != "" && !strings.EqualFold(soname, def.Library) {
			return Result{}, true, &mysqlDiagnosticError{code: 1126, state: "HY000", message: fmt.Sprintf("Can't open shared library '%s' (errno: 2 %s: cannot open shared object file: No such file or directory)", soname, soname)}
		}
		if db.pluginInstalled(lower) {
			return Result{}, true, &mysqlDiagnosticError{code: 1520, state: "HY000", message: fmt.Sprintf("Plugin '%s' is already installed", name)}
		}
		if lower == "group_replication" {
			db.InstallGroupReplication(true)
		} else if err := db.setPluginState(lower, true); err != nil {
			return Result{}, true, err
		}
		if lower == "group_replication" {
			if db.cat != nil {
				if db.cat.Plugins == nil {
					db.cat.Plugins = map[string]bool{}
				}
				db.cat.Plugins[lower] = true
				if err := writeCatalog(db.dir, db.cat); err != nil {
					return Result{}, true, err
				}
			}
		}
		return Result{Message: fmt.Sprintf("Plugin '%s' installed", name)}, true, nil
	}
	if strings.HasPrefix(up, "UNINSTALL PLUGIN") {
		m := reUninstallPlugin.FindStringSubmatch(trimmed)
		if m == nil {
			return Result{}, true, &mysqlDiagnosticError{code: 1064, state: "42000", message: "You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version for the right syntax to use near 'UNINSTALL PLUGIN'"}
		}
		name := cleanPluginToken(m[1])
		lower := strings.ToLower(name)
		def := pluginRegistry[lower]
		if def == nil {
			return Result{}, true, &mysqlDiagnosticError{code: 1305, state: "42000", message: fmt.Sprintf("PLUGIN '%s' does not exist", name)}
		}
		if def.Builtin {
			return Result{}, true, &mysqlDiagnosticError{code: 3213, state: "HY000", message: fmt.Sprintf("Plugin '%s' is permanent and cannot be uninstalled", name)}
		}
		if !db.pluginInstalled(lower) {
			return Result{}, true, &mysqlDiagnosticError{code: 1305, state: "42000", message: fmt.Sprintf("PLUGIN '%s' does not exist", name)}
		}
		if lower == "group_replication" {
			if db.core != nil {
				db.core.groupMu.Lock()
				running := db.core.groupRunning
				db.core.groupMu.Unlock()
				if running {
					return Result{}, true, &mysqlDiagnosticError{code: 1524, state: "HY000", message: "Plugin 'group_replication' is busy"}
				}
			}
			db.InstallGroupReplication(false)
		} else if err := db.setPluginState(lower, false); err != nil {
			return Result{}, true, err
		}
		if lower == "group_replication" {
			if db.cat != nil {
				if db.cat.Plugins == nil {
					db.cat.Plugins = map[string]bool{}
				}
				delete(db.cat.Plugins, lower)
				if err := writeCatalog(db.dir, db.cat); err != nil {
					return Result{}, true, err
				}
			}
		}
		return Result{Message: fmt.Sprintf("Plugin '%s' uninstalled", name)}, true, nil
	}
	return Result{}, false, nil
}
