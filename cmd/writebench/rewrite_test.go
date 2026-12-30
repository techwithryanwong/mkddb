package main

import (
	"strings"
	"testing"
)

func TestRewriteSQLIdentifiers(t *testing.T) {
	tables := map[string]bool{"users": true, "posts": true}
	in := "CREATE TABLE users (id BIGINT, CONSTRAINT fk_x FOREIGN KEY (id) REFERENCES posts(id)); INSERT INTO users VALUES ('users'); UPDATE users SET id=1 WHERE id=2;"
	out := rewriteSQLIdentifiers(in, tables, "_c3")
	for _, want := range []string{
		"CREATE TABLE users_c3",
		"CONSTRAINT fk_x_c3",
		"REFERENCES posts_c3(id)",
		"INSERT INTO users_c3 VALUES ('users')",
		"UPDATE users_c3 SET",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in %q", want, out)
		}
	}
}
