package mysqlwire

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestWireCompressionRoundTrip(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dsn := fmt.Sprintf("root@tcp(%s)/mkddb?compress=true&timeout=5s&readTimeout=5s&writeTimeout=5s", addr)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, `CREATE TABLE czw (id BIGINT PRIMARY KEY, pad CHAR(96))`); err != nil {
		t.Fatalf("create: %v", err)
	}
	pad := strings.Repeat("abcd", 24)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 80; i++ {
		if _, err := tx.ExecContext(ctx, `INSERT INTO czw VALUES (?, ?)`, i, pad); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	// Large result set (>512 bytes, compressible) exercises compressed framing.
	rows, err := db.QueryContext(ctx, `SELECT id, pad FROM czw ORDER BY id`)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	n := 0
	for rows.Next() {
		var id int64
		var p string
		if err := rows.Scan(&id, &p); err != nil {
			t.Fatal(err)
		}
		n++
		if id != int64(n) || p != pad {
			t.Fatalf("row %d id=%d pad=%q", n, id, p)
		}
	}
	if err := rows.Err(); err != nil || n != 80 {
		t.Fatalf("rows n=%d err=%v", n, err)
	}
	rows.Close()
	// Prepared statements and parameterized calls still work compressed.
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM czw WHERE id >= ?`, 10).Scan(&cnt); err != nil || cnt != 71 {
		t.Fatalf("prepared count=%d err=%v", cnt, err)
	}
}

func TestSQLUsersRolesRBACAndAuthPlugins(t *testing.T) {
	addr, _, _ := startConfiguredWireServer(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	adminDSN := fmt.Sprintf("root@tcp(%s)/mkddb?timeout=5s", addr)
	admin, err := sql.Open("mysql", adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if _, err := admin.ExecContext(ctx, `CREATE TABLE docs (id BIGINT PRIMARY KEY, body CHAR(32))`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, `CREATE TABLE secrets (id BIGINT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, `INSERT INTO docs VALUES (1, 'hello')`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, `INSERT INTO secrets VALUES (1, 42)`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, `CREATE USER 'app'@'localhost' IDENTIFIED BY 's3cret'`); err != nil {
		t.Fatalf("create user: %v", err)
	}
	if _, err := admin.ExecContext(ctx, `CREATE ROLE reader`); err != nil {
		t.Fatalf("create role: %v", err)
	}
	if _, err := admin.ExecContext(ctx, `GRANT SELECT ON docs TO reader`); err != nil {
		t.Fatalf("grant role select: %v", err)
	}
	if _, err := admin.ExecContext(ctx, `GRANT reader TO app`); err != nil {
		t.Fatalf("grant role to user: %v", err)
	}

	// Wrong password is denied at handshake.
	bad, _ := sql.Open("mysql", fmt.Sprintf("app:nope@tcp(%s)/mkddb?timeout=5s", addr))
	defer bad.Close()
	err = bad.PingContext(ctx)
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != 1045 {
		t.Fatalf("wrong password err=%v want 1045", err)
	}

	appDSN := fmt.Sprintf("app:s3cret@tcp(%s)/mkddb?timeout=5s", addr)
	app, err := sql.Open("mysql", appDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	if err := app.PingContext(ctx); err != nil {
		t.Fatalf("app auth failed: %v", err)
	}
	var body string
	if err := app.QueryRowContext(ctx, `SELECT body FROM docs WHERE id = 1`).Scan(&body); err != nil || body != "hello" {
		t.Fatalf("app select docs: body=%q err=%v", body, err)
	}
	// SELECT on ungranted table denied with 1142.
	err = app.QueryRowContext(ctx, `SELECT v FROM secrets WHERE id = 1`).Scan(new(int64))
	if !errors.As(err, &me) || me.Number != 1142 {
		t.Fatalf("app select secrets err=%v want 1142", err)
	}
	// INSERT on docs denied via role (role has only SELECT).
	_, err = app.ExecContext(ctx, `INSERT INTO docs VALUES (2, 'nope')`)
	if !errors.As(err, &me) || me.Number != 1142 {
		t.Fatalf("app insert docs err=%v want 1142", err)
	}
	if _, err := admin.ExecContext(ctx, `GRANT INSERT ON docs TO app`); err != nil {
		t.Fatalf("grant insert: %v", err)
	}
	if _, err := app.ExecContext(ctx, `INSERT INTO docs VALUES (2, 'yes')`); err != nil {
		t.Fatalf("app insert after grant: %v", err)
	}
	// SHOW GRANTS lists user grants and roles.
	grows, err := app.QueryContext(ctx, `SHOW GRANTS FOR app`)
	if err != nil {
		t.Fatalf("show grants: %v", err)
	}
	var grants []string
	for grows.Next() {
		var g string
		if err := grows.Scan(&g); err != nil {
			t.Fatal(err)
		}
		grants = append(grants, g)
	}
	grows.Close()
	joined := strings.Join(grants, "\n")
	if !strings.Contains(joined, "INSERT") || !strings.Contains(joined, "reader") {
		t.Fatalf("grants=%v", grants)
	}
	// Revoking the role's SELECT removes app's role-derived access.
	if _, err := admin.ExecContext(ctx, `REVOKE SELECT ON docs FROM reader`); err != nil {
		t.Fatalf("revoke role privilege: %v", err)
	}
	err = app.QueryRowContext(ctx, `SELECT body FROM docs WHERE id = 1`).Scan(&body)
	if !errors.As(err, &me) || me.Number != 1142 {
		t.Fatalf("app select after revoke err=%v want 1142", err)
	}
	// A user with only grant option can be denied unknown admin statements.
	if _, err := admin.ExecContext(ctx, `CREATE USER limited IDENTIFIED BY 'pw'`); err != nil {
		t.Fatal(err)
	}
	limited, _ := sql.Open("mysql", fmt.Sprintf("limited:pw@tcp(%s)/mkddb?timeout=5s", addr))
	defer limited.Close()
	_, err = limited.ExecContext(ctx, `CREATE USER other IDENTIFIED BY 'x'`)
	if !errors.As(err, &me) || me.Number != 1142 {
		t.Fatalf("limited create user err=%v want 1142", err)
	}
	if _, err := admin.ExecContext(ctx, `CREATE ROLE r2`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.ExecContext(ctx, `REVOKE reader FROM app`); err != nil {
		t.Fatalf("revoke role: %v", err)
	}
	if _, err := admin.ExecContext(ctx, `DROP ROLE r2`); err != nil {
		t.Fatalf("drop role: %v", err)
	}
	if _, err := admin.ExecContext(ctx, `DROP USER limited`); err != nil {
		t.Fatalf("drop user: %v", err)
	}
}

type testAuthPlugin struct{ name string }

func (p testAuthPlugin) Name() string { return p.name }
func (p testAuthPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	return user == "pluginuser" && string(response) == "plugin-secret"
}

func TestAuthPluginRegistryAndSelection(t *testing.T) {
	addr, srv, _ := startConfiguredWireServer(t, nil)
	RegisterAuthPlugin(testAuthPlugin{name: "test_auth_plugin"})
	if err := srv.ConfigureAuthPlugin("does_not_exist"); err == nil {
		t.Fatal("expected error configuring unknown auth plugin")
	}
	if err := srv.ConfigureAuthPlugin("test_auth_plugin"); err != nil {
		t.Fatalf("configure plugin: %v", err)
	}
	if got := srv.authPlugin().Name(); got != "test_auth_plugin" {
		t.Fatalf("advertised plugin=%q", got)
	}
	if !srv.verifyAuth(nil, "pluginuser", []byte("scramble"), []byte("plugin-secret"), "test_auth_plugin") {
		t.Fatal("custom plugin verify rejected valid credentials")
	}
	if srv.verifyAuth(nil, "pluginuser", nil, []byte("wrong"), "test_auth_plugin") {
		t.Fatal("custom plugin verify accepted invalid credentials")
	}
	// Built-in native plugin remains selectable and works with configured auth.
	if err := srv.ConfigureAuthPlugin("mysql_native_password"); err != nil {
		t.Fatalf("configure native: %v", err)
	}
	srv.ConfigureAuth("app", "pw")
	scramble := []byte("12345678901234567890")
	resp := nativePasswordToken("pw", scramble)
	if !srv.verifyAuth(nil, "app", scramble, resp, "mysql_native_password") {
		t.Fatal("native plugin rejected valid CLI-auth token")
	}
	_ = addr
}
