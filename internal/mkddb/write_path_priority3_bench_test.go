package mkddb

import (
	"fmt"
	"testing"
	"time"
)

func setupWriteBench(b *testing.B, schema string, seedSQL string, rows int) *DB {
	b.Helper()
	db, err := Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	db.SetAsyncWAL(time.Hour)
	db.SetAutoAnalyzeThreshold(0)
	if _, err := db.Exec(schema); err != nil {
		b.Fatal(err)
	}
	if seedSQL != "" {
		if _, err := db.Exec(seedSQL); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	b.Cleanup(func() { _ = db.Close() })
	return db
}

func ycsbSeed(rows int) string {
	s := "INSERT INTO ycsb (id,f0,f1,f2,f3,f4,f5,f6,f7,f8,f9) VALUES "
	v := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for id := 1; id <= rows; id++ {
		if id > 1 {
			s += ","
		}
		s += fmt.Sprintf("(%d,'%s','%s','%s','%s','%s','%s','%s','%s','%s','%s')", id, v, v, v, v, v, v, v, v, v, v)
	}
	return s
}

func BenchmarkWritePathYCSBUpdate(b *testing.B) {
	db := setupWriteBench(b,
		`CREATE TABLE ycsb (id BIGINT PRIMARY KEY, f0 VARCHAR(100), f1 VARCHAR(100), f2 VARCHAR(100), f3 VARCHAR(100), f4 VARCHAR(100), f5 VARCHAR(100), f6 VARCHAR(100), f7 VARCHAR(100), f8 VARCHAR(100), f9 VARCHAR(100))`,
		ycsbSeed(1000), 1000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := (i % 1000) + 1
		if _, err := db.Exec(fmt.Sprintf("UPDATE ycsb SET f%d = 'value%d' WHERE id = %d", i%10, i, id)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWritePathSbtestUpdateIndex(b *testing.B) {
	s := "INSERT INTO sbtest (id,k,c,pad) VALUES "
	c := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	p := "pppppppppppppppppppppppppppppppppppppppppppppppppppppppppppp"
	for id := 1; id <= 1000; id++ {
		if id > 1 {
			s += ","
		}
		s += fmt.Sprintf("(%d,%d,'%s','%s')", id, id%100, c, p)
	}
	db := setupWriteBench(b,
		`CREATE TABLE sbtest (id BIGINT PRIMARY KEY, k BIGINT, c VARCHAR(120), pad VARCHAR(60))`,
		"", 1000)
	if _, err := db.Exec("CREATE INDEX idx_sbtest_k ON sbtest(k)"); err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec(s); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := (i % 1000) + 1
		if _, err := db.Exec(fmt.Sprintf("UPDATE sbtest SET k = k + 1 WHERE id = %d", id)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWritePathSbtestInsert(b *testing.B) {
	c := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	p := "pppppppppppppppppppppppppppppppppppppppppppppppppppppppppppp"
	db := setupWriteBench(b,
		`CREATE TABLE sbtest (id BIGINT PRIMARY KEY, k BIGINT, c VARCHAR(120), pad VARCHAR(60))`,
		"", 0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := i + 1
		if _, err := db.Exec(fmt.Sprintf("INSERT INTO sbtest (id,k,c,pad) VALUES (%d,%d,'%s','%s')", id, i%100, c, p)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkWritePathSbtestInsertExplicitTx(b *testing.B) {
	c := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	p := "pppppppppppppppppppppppppppppppppppppppppppppppppppppppppppp"
	db := setupWriteBench(b,
		`CREATE TABLE sbtest (id BIGINT PRIMARY KEY, k BIGINT, c VARCHAR(120), pad VARCHAR(60))`,
		"", 0)
	// Use one session to avoid per-statement session allocation.
	sess := db.NewSession()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := i + 1
		if _, err := sess.Exec("BEGIN"); err != nil {
			b.Fatal(err)
		}
		if _, err := sess.Exec(fmt.Sprintf("INSERT INTO sbtest (id,k,c,pad) VALUES (%d,%d,'%s','%s')", id, i%100, c, p)); err != nil {
			b.Fatal(err)
		}
		if _, err := sess.Exec("COMMIT"); err != nil {
			b.Fatal(err)
		}
	}
}
