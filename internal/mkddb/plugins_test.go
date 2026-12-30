package mkddb

import (
	"path/filepath"
	"strings"
	"testing"
)

func pluginNames(t *testing.T, db *DB) map[string]bool {
	t.Helper()
	rs := testQuery(t, db, `SHOW PLUGINS`)
	out := map[string]bool{}
	for _, row := range rs.Rows {
		out[asText(row[0])] = true
	}
	return out
}

func TestPluginRegistryInstallUninstallAndGating(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "plugins.db")
	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := pluginNames(t, db)
	if !names["mysql_native_password"] || !names["authentication_pam"] {
		t.Fatalf("default SHOW PLUGINS missing entries: %v", names)
	}
	if names["group_replication"] {
		t.Fatalf("group_replication should not be installed by default")
	}

	// Group replication variables are unknown until the plugin is installed.
	if _, err := db.Exec(`SET GLOBAL group_replication_group_name='11111111-2222-3333-4444-555555555555'`); err == nil || diagCode(err) != 1193 {
		t.Fatalf("group var before install err=%v code=%d want 1193", err, diagCode(err))
	}

	// Install/uninstall external auth plugin and metadata consistency.
	testExec(t, db, `UNINSTALL PLUGIN authentication_pam`)
	names = pluginNames(t, db)
	if names["authentication_pam"] {
		t.Fatal("authentication_pam still in SHOW PLUGINS after uninstall")
	}
	for _, q := range []string{
		`SELECT COUNT(*) FROM mysql.plugin WHERE name='authentication_pam'`,
		`SELECT COUNT(*) FROM information_schema.PLUGINS WHERE PLUGIN_NAME='authentication_pam'`,
	} {
		if n := asI64(t, mustQueryOne(t, db, q)); n != 0 {
			t.Fatalf("%s count=%d after uninstall", q, n)
		}
	}
	if _, err := db.Exec(`CREATE USER 'pamu'@'%' IDENTIFIED WITH authentication_pam BY 'pw'`); err == nil || diagCode(err) != 1524 {
		t.Fatalf("CREATE USER with uninstalled plugin err=%v code=%d want 1524", err, diagCode(err))
	}
	testExec(t, db, `INSTALL PLUGIN authentication_pam SONAME 'authentication_pam.so'`)
	names = pluginNames(t, db)
	if !names["authentication_pam"] {
		t.Fatal("authentication_pam missing after install")
	}
	testExec(t, db, `CREATE USER 'pamu'@'%' IDENTIFIED WITH authentication_pam BY 'pw'`)

	// Duplicate install / unknown plugin / invalid name / builtin uninstall errors.
	if _, err := db.Exec(`INSTALL PLUGIN authentication_pam SONAME 'authentication_pam.so'`); err == nil {
		t.Fatal("duplicate INSTALL PLUGIN succeeded")
	}
	if _, err := db.Exec(`INSTALL PLUGIN no_such_plugin SONAME 'no_such_plugin.so'`); err == nil || diagCode(err) != 1126 {
		t.Fatalf("unknown plugin/lib err=%v code=%d want 1126", err, diagCode(err))
	}
	if _, err := db.Exec(`INSTALL PLUGIN no_such_symbol SONAME 'authentication_pam.so'`); err == nil || diagCode(err) != 1127 {
		t.Fatalf("unknown symbol err=%v code=%d want 1127", err, diagCode(err))
	}
	if _, err := db.Exec(`INSTALL PLUGIN bad-name SONAME 'x.so'`); err == nil || diagCode(err) != 1968 {
		t.Fatalf("invalid plugin name err=%v code=%d want 1968", err, diagCode(err))
	}
	if _, err := db.Exec(`UNINSTALL PLUGIN mysql_native_password`); err == nil || diagCode(err) != 3213 {
		t.Fatalf("uninstall builtin err=%v code=%d want 3213", err, diagCode(err))
	}
	if _, err := db.Exec(`UNINSTALL PLUGIN no_such_plugin`); err == nil || diagCode(err) != 1305 {
		t.Fatalf("uninstall unknown err=%v code=%d want 1305", err, diagCode(err))
	}

	// Uninstall one plugin, persist state across reopen.
	testExec(t, db, `UNINSTALL PLUGIN authentication_ldap_simple`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	names = pluginNames(t, db2)
	if names["authentication_ldap_simple"] {
		t.Fatal("uninstalled plugin state not persisted")
	}
	if !names["authentication_pam"] {
		t.Fatal("installed plugin state not persisted")
	}
	if !strings.Contains(asText(testQuery(t, db2, `SHOW PLUGINS`).Rows[0][0]), "") {
		t.Fatal("unreachable")
	}
	// Installed group plugin still exposes SHOW PLUGINS and accepts its variables.
	testExec(t, db2, `INSTALL PLUGIN group_replication SONAME 'group_replication.so'`)
	names = pluginNames(t, db2)
	if !names["group_replication"] {
		t.Fatal("group_replication not shown after install")
	}
	testExec(t, db2, `SET GLOBAL group_replication_group_name='11111111-2222-3333-4444-555555555555'`)
	testExec(t, db2, `UNINSTALL PLUGIN group_replication`)
}
