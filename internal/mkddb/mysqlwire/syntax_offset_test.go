package mysqlwire

import (
	"strings"
	"testing"

	"world.local/playground/internal/mkddb/query"
)

func TestSyntaxErrorOffsetNearSnippet(t *testing.T) {
	sql := "SELECT 1\nFROM t WHERE x = = 1"
	_, err := query.Parse(sql)
	if err == nil {
		t.Fatalf("expected parse error")
	}
	code, state, msg := wireErrorDetails(err, "compat", sql)
	if code != 1064 || state != "42000" {
		t.Fatalf("code=%d state=%s want 1064/42000 (msg=%s)", code, state, msg)
	}
	if !strings.Contains(msg, "at line 2") || !strings.Contains(msg, "near '= 1'") {
		t.Fatalf("syntax message=%q", msg)
	}
}
