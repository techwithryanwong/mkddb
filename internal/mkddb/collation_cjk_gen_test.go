package mkddb

import (
	"bytes"
	"compress/gzip"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
)

var cjkCollationPairs = []struct {
	charset string
	ci      string
	bin     string
}{
	{"big5", "big5_chinese_ci", "big5_bin"},
	{"cp932", "cp932_japanese_ci", "cp932_bin"},
	{"eucjpms", "eucjpms_japanese_ci", "eucjpms_bin"},
	{"euckr", "euckr_korean_ci", "euckr_bin"},
	{"gb18030", "gb18030_chinese_ci", "gb18030_bin"},
	{"gb2312", "gb2312_chinese_ci", "gb2312_bin"},
	{"gbk", "gbk_chinese_ci", "gbk_bin"},
	{"sjis", "sjis_japanese_ci", "sjis_bin"},
	{"ujis", "ujis_japanese_ci", "ujis_bin"},
}

// TestGenCJCollationWeights regenerates collation_cjk_tables.go from a live
// MySQL 8.4.13 oracle. It is skipped unless MKDD_GEN_CJK=1.
func TestGenCJCollationWeights(t *testing.T) {
	if os.Getenv("MKDD_GEN_CJK") != "1" {
		t.Skip("set MKDD_GEN_CJK=1 and run against a MySQL 8.4 oracle to regenerate CJK weight tables")
	}
	initCharsetCJKTables()
	if os.Getenv("MKDD_CJK_COUNT") != "" {
		for _, pair := range cjkCollationPairs {
			t.Logf("%s decode entries=%d encode=%d", pair.charset, len(charsetCJKDecode[pair.charset]), len(charsetCJKEncode[pair.charset]))
		}
		return
	}
	addr := os.Getenv("MKDD_ORACLE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:33062"
	}
	user := os.Getenv("MKDD_ORACLE_USER")
	if user == "" {
		user = "root"
	}
	pass := os.Getenv("MKDD_ORACLE_PASSWORD")
	if pass == "" {
		pass = "mkddb"
	}
	dsn := fmt.Sprintf("%s:%s@tcp(%s)/compat?timeout=10s&readTimeout=60s", user, pass, addr)
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		t.Fatal(err)
	}

	type table struct {
		name    string
		entries map[string][]byte
	}
	var tables []table
	for _, pair := range cjkCollationPairs {
		seqs := map[string]bool{}
		for b := 0; b < 0x80; b++ {
			seqs[string([]byte{byte(b)})] = true
		}
		for seq := range charsetCJKDecode[pair.charset] {
			seqs[seq] = true
		}
		keys := make([]string, 0, len(seqs))
		for s := range seqs {
			keys = append(keys, s)
		}
		sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
		t.Logf("%s (%s): %d sequences", pair.charset, pair.ci, len(keys))
		weights := make(map[string][]byte, len(keys))
		const batch = 500
		for start := 0; start < len(keys); start += batch {
			end := start + batch
			if end > len(keys) {
				end = len(keys)
			}
			var q strings.Builder
			for i := start; i < end; i++ {
				if i > start {
					q.WriteString(" UNION ALL ")
				}
				fmt.Fprintf(&q, "SELECT %d AS i, HEX(WEIGHT_STRING(CONVERT(UNHEX('%s') USING %s) COLLATE %s)) AS w",
					i-start, hex.EncodeToString([]byte(keys[i])), pair.charset, pair.ci)
			}
			rows, err := db.Query(q.String())
			if err != nil {
				t.Fatalf("%s batch %d: %v", pair.ci, start, err)
			}
			for rows.Next() {
				var idx int
				var wsql sql.NullString
				if err := rows.Scan(&idx, &wsql); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				if !wsql.Valid {
					continue
				}
				wb, err := hex.DecodeString(wsql.String)
				if err != nil {
					rows.Close()
					t.Fatal(err)
				}
				weights[keys[start+idx]] = wb
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			rows.Close()
		}
		tables = append(tables, table{name: pair.ci, entries: weights})
		t.Logf("%s: %d weights", pair.ci, len(weights))
	}

	// Encode CJW1 blob.
	var raw bytes.Buffer
	raw.WriteString("CJW1")
	writeUV := func(v uint64) {
		var b [10]byte
		n := binary.PutUvarint(b[:], v)
		raw.Write(b[:n])
	}
	writeUV(uint64(len(tables)))
	for _, tb := range tables {
		writeUV(uint64(len(tb.name)))
		raw.WriteString(tb.name)
		keys := make([]string, 0, len(tb.entries))
		for k := range tb.entries {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		writeUV(uint64(len(keys)))
		for _, k := range keys {
			w := tb.entries[k]
			writeUV(uint64(len(k)))
			raw.WriteString(k)
			writeUV(uint64(len(w)))
			raw.Write(w)
		}
	}
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	if _, err := zw.Write(raw.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	b64 := base64.StdEncoding.EncodeToString(gz.Bytes())
	out := "package mkddb\n\n// Code generated from MySQL 8.4.13 CJK WEIGHT_STRING tables; DO NOT EDIT.\n\nconst collationCJKWeightBlobB64 = \"" + b64 + "\"\n"
	if err := os.WriteFile("collation_cjk_tables.go", []byte(out), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote collation_cjk_tables.go: raw=%d gz=%d b64=%d at %s", raw.Len(), gz.Len(), len(b64), time.Now().Format(time.RFC3339))
}
