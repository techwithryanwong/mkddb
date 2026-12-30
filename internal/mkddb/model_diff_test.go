package mkddb

import (
	"fmt"
	"math/rand"
	"testing"
)

type modelRow struct {
	a int64
	v string
}

func TestRandomizedDMLAgainstModel(t *testing.T) {
	db := testDB(t)
	mustExec(t, db, `CREATE TABLE mdl (id BIGINT PRIMARY KEY, a INT NOT NULL, v VARCHAR(16) NOT NULL)`)
	rng := rand.New(rand.NewSource(0x5eed1234))
	model := map[int64]modelRow{}

	checkAll := func(step int) {
		rs := testQuery(t, db, `SELECT id, a, v FROM mdl ORDER BY id`)
		if len(rs.Rows) != len(model) {
			t.Fatalf("step %d row count got=%d want=%d", step, len(rs.Rows), len(model))
		}
		idx := 0
		for id := int64(1); id <= 40; id++ {
			want, ok := model[id]
			if !ok {
				continue
			}
			if idx >= len(rs.Rows) {
				t.Fatalf("step %d missing rows", step)
			}
			row := rs.Rows[idx]
			idx++
			if asI64(t, row[0]) != id || asI64(t, row[1]) != want.a || row[2] != want.v {
				t.Fatalf("step %d id=%d got=%v want=(%d,%q)", step, id, row, want.a, want.v)
			}
		}
		var wantSum int64
		for _, r := range model {
			wantSum += r.a
		}
		got := testQuery(t, db, `SELECT COUNT(*), COALESCE(SUM(a),0) FROM mdl`)
		if asI64(t, got.Rows[0][0]) != int64(len(model)) || asI64(t, got.Rows[0][1]) != wantSum {
			t.Fatalf("step %d aggregate got=%v want count=%d sum=%d", step, got.Rows, len(model), wantSum)
		}
		// Query cache should never return stale aggregates after writes.
		got2 := testQuery(t, db, `SELECT COUNT(*), COALESCE(SUM(a),0) FROM mdl`)
		if asI64(t, got2.Rows[0][0]) != int64(len(model)) || asI64(t, got2.Rows[0][1]) != wantSum {
			t.Fatalf("step %d cached aggregate stale got=%v", step, got2.Rows)
		}
	}

	checkAll(0)
	for step := 1; step <= 180; step++ {
		op := rng.Intn(10)
		id := int64(1 + rng.Intn(40))
		switch {
		case op < 4:
			if _, exists := model[id]; exists {
				continue
			}
			a := int64(rng.Intn(100) - 20)
			v := fmt.Sprintf("p%d", rng.Intn(5))
			mustExec(t, db, `INSERT INTO mdl VALUES (?, ?, ?)`, id, a, v)
			model[id] = modelRow{a: a, v: v}
		case op < 7:
			if _, exists := model[id]; !exists {
				continue
			}
			a := int64(rng.Intn(50))
			mustExec(t, db, `UPDATE mdl SET a = a + ? WHERE id = ?`, a, id)
			r := model[id]
			r.a += a
			model[id] = r
		default:
			if _, exists := model[id]; !exists {
				continue
			}
			mustExec(t, db, `DELETE FROM mdl WHERE id = ?`, id)
			delete(model, id)
		}
		if step%15 == 0 {
			checkAll(step)
		}
	}

	// Transactional rollback leaves both table and model unchanged.
	mustExec(t, db, `START TRANSACTION`)
	insertID := int64(0)
	for id := int64(1); id <= 40; id++ {
		if _, ok := model[id]; !ok {
			insertID = id
			break
		}
	}
	if insertID != 0 {
		mustExec(t, db, `INSERT INTO mdl VALUES (?, 7, 'tx')`, insertID)
	}
	mustExec(t, db, `UPDATE mdl SET a = 999 WHERE id = 1`)
	mustExec(t, db, `ROLLBACK`)
	checkAll(181)
	if insertID != 0 {
		rs := testQuery(t, db, `SELECT id FROM mdl WHERE id = ?`, insertID)
		if len(rs.Rows) != 0 {
			t.Fatalf("rollback left row behind: %v", rs.Rows)
		}
	}
	// Committed transaction is visible and matches model.
	commitID := int64(0)
	for id := int64(1); id <= 40; id++ {
		if _, ok := model[id]; !ok {
			commitID = id
			break
		}
	}
	if commitID != 0 {
		mustExec(t, db, `START TRANSACTION`)
		mustExec(t, db, `INSERT INTO mdl VALUES (?, 12, 'ok')`, commitID)
		mustExec(t, db, `COMMIT`)
		model[commitID] = modelRow{a: 12, v: "ok"}
		checkAll(182)
	}
}
