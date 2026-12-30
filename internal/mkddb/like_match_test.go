package mkddb

import (
	"strings"
	"testing"
)

func TestLikeMatchSQLFastPaths(t *testing.T) {
	cases := []struct {
		pattern string
		s       string
		escape  rune
		ci      bool
		want    bool
	}{
		{"%meet%", "let's meet at noon", '\\', true, true},
		{"%meet%", "METER", '\\', true, false},
		{"%meet%", "MEET", '\\', false, false},
		{"meet%", "Meeting", '\\', true, true},
		{"meet%", "unmeet", '\\', true, false},
		{"%meet", "to Meet", '\\', true, true},
		{"%meet", "meeting", '\\', true, false},
		{"meet", "MEET", '\\', true, true},
		{"meet", "meeting", '\\', true, false},
		{"%", "", '\\', true, true},
		{"%%", "anything", '\\', true, true},
		{"", "", '\\', true, true},
		{"", "x", '\\', true, false},
		{"a_c", "abc", '\\', true, true},
		{"a_c", "ac", '\\', true, false},
		{"%a%b%", "zaxby", '\\', true, true},
		{"%a%b%", "zb", '\\', true, false},
		{`a\%b`, "a%b", '\\', true, true},
		{`a\%b`, "axb", '\\', true, false},
		{"%café%", "CAFÉ au lait", '\\', true, true},
		{"%café%", "CAFE", '\\', true, false},
	}
	for _, tc := range cases {
		if got := likeMatchSQL(tc.pattern, tc.s, tc.escape, tc.ci); got != tc.want {
			t.Errorf("likeMatchSQL(%q, %q, escape=%q, ci=%v)=%v want %v", tc.pattern, tc.s, tc.escape, tc.ci, got, tc.want)
		}
	}
}

func TestLikeMatchSQLMatchesDP(t *testing.T) {
	patterns := []string{"%meet%", "meet%", "%meet", "meet", "%", "%%", "a_c", "%a%b%", `a\%b`, "%-_%", "", "%café%"}
	values := []string{"", "meet", "MEET", "Meeting", "xmeetx", "a%b", "axb", "abc", "a_c", "zaxby", "zaby", "zb", "CAFÉ", "  ", "x"}
	for _, ci := range []bool{false, true} {
		for _, pat := range patterns {
			for _, s := range values {
				got := likeMatchSQL(pat, s, '\\', ci)
				p, v := pat, s
				if ci {
					p = strings.ToLower(p)
					v = strings.ToLower(v)
				}
				want := likeMatchDP(p, v, '\\')
				if got != want {
					t.Fatalf("ci=%v pattern=%q s=%q fast=%v dp=%v", ci, pat, s, got, want)
				}
			}
		}
	}
}

func TestExprVMLikeConstPatternPrecompiled(t *testing.T) {
	db := testDB(t)
	testExec(t, db, `CREATE TABLE liket (id BIGINT PRIMARY KEY, body VARCHAR(64), pat VARCHAR(64))`)
	schema, err := db.TableSchema("liket")
	if err != nil {
		t.Fatal(err)
	}

	// Literal pattern compiles once into a precomputed likePattern.
	e := parseSelectExpr(t, `body LIKE '%meet%'`)
	vm, ok := compileExprVM(e, schema, nil)
	if !ok {
		t.Fatal("compileExprVM failed for LIKE literal")
	}
	foundConst := false
	for _, ins := range vm.code {
		if ins.op == vmLikeConst {
			foundConst = true
		}
	}
	if !foundConst || len(vm.likeConsts) != 1 {
		t.Fatalf("expected vmLikeConst, code=%+v likeConsts=%d", vm.code, len(vm.likeConsts))
	}
	raw, err := EncodeRow(schema, map[string]any{"id": int64(1), "body": "Let's MEET today", "pat": "x"}, StatusLive)
	if err != nil {
		t.Fatal(err)
	}
	got, err := vm.Eval(raw)
	if err != nil || got != true {
		t.Fatalf("vm eval=%v err=%v", got, err)
	}

	// Bound placeholder pattern is also constant at compile time.
	pe := parseSelectExpr(t, `body LIKE ?`)
	vmParam, ok := compileExprVM(pe, schema, []any{"%meet%"})
	if !ok || len(vmParam.likeConsts) != 1 {
		t.Fatalf("placeholder pattern not precompiled: ok=%v likeConsts=%d", ok, len(vmParam.likeConsts))
	}
	if len(vmParam.code) == 0 || vmParam.code[0].op != vmPushCol {
		t.Fatalf("unexpected placeholder VM code=%+v", vmParam.code)
	}

	// Column pattern keeps the generic vmLike opcode (pattern varies per row).
	ce := parseSelectExpr(t, `body LIKE pat`)
	vmCol, ok := compileExprVM(ce, schema, nil)
	if !ok {
		t.Fatal("compileExprVM failed for column LIKE")
	}
	hasGeneric := false
	for _, ins := range vmCol.code {
		if ins.op == vmLike {
			hasGeneric = true
		}
		if ins.op == vmLikeConst {
			t.Fatalf("column pattern unexpectedly used vmLikeConst: %+v", vmCol.code)
		}
	}
	if !hasGeneric {
		t.Fatalf("column pattern missing vmLike: %+v", vmCol.code)
	}

	// End-to-end query execution uses the precompiled VM path and matches
	// case-insensitively.
	testExec(t, db, `INSERT INTO liket VALUES (1, 'Let''s meet at noon', '')`)
	testExec(t, db, `INSERT INTO liket VALUES (2, 'METER reading', '')`)
	testExec(t, db, `INSERT INTO liket VALUES (3, 'MEETING tomorrow', '')`)
	testExec(t, db, `INSERT INTO liket VALUES (4, 'nothing here', '')`)
	before := ExprVMEvalCount()
	rs := testQuery(t, db, `SELECT id FROM liket WHERE body LIKE '%meet%' ORDER BY id`)
	if len(rs.Rows) != 2 || asI64(t, cell(t, rs, 0, 0)) != 1 || asI64(t, cell(t, rs, 1, 0)) != 3 {
		t.Fatalf("LIKE query rows=%v", rs.Rows)
	}
	if ExprVMEvalCount() <= before {
		t.Fatal("LIKE query did not use expression VM")
	}
	rs = testQuery(t, db, `SELECT id FROM liket WHERE body LIKE ? ORDER BY id`, "%meet%")
	if len(rs.Rows) != 2 {
		t.Fatalf("prepared LIKE rows=%v", rs.Rows)
	}
}
