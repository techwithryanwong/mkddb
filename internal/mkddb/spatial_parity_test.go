package mkddb

import (
	"strings"
	"testing"
)

func TestGeometryConstructorParity(t *testing.T) {
	db := testDB(t)

	cases := []struct {
		sql  string
		want string
	}{
		{`SELECT ST_AsText(ST_GeomCollFromText('MULTILINESTRING((10 10, 11 11), (9 9, 10 10))'))`, "MULTILINESTRING((10 10,11 11),(9 9,10 10))"},
		{`SELECT ST_AsText(ST_GeomCollFromText('MULTILINESTRING((10 10, 11 11), (9 9, 10 10))', 4326))`, "MULTILINESTRING((10 10,11 11),(9 9,10 10))"},
		{`SELECT ST_AsText(ST_GeomCollFromText('MULTILINESTRING((10 10, 11 11), (9 9, 10 10))', 4326, 'axis-order=lat-long'))`, "MULTILINESTRING((10 10,11 11),(9 9,10 10))"},
		{`SELECT ST_AsText(ST_GeomCollFromText('MULTIPOINT((1 1),(2 2))'))`, "MULTIPOINT((1 1),(2 2))"},
		{`SELECT ST_AsText(ST_GeomCollFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 0)))'))`, "MULTIPOLYGON(((0 0,1 0,1 1,0 0)))"},
		{`SELECT ST_AsText(ST_GeomCollFromText('GEOMETRYCOLLECTION(POINT(1 2))'))`, "GEOMETRYCOLLECTION(POINT(1 2))"},
		{`SELECT ST_AsText(ST_MultiLineStringFromText('MULTILINESTRING((1 1,2 2))'))`, "MULTILINESTRING((1 1,2 2))"},
		{`SELECT ST_AsText(ST_MultilinestringFromWKB(0x01050000000200000001020000000200000000000000000024400000000000002440000000000000264000000000000026400102000000020000000000000000002240000000000000224000000000000024400000000000002440, 4326, 'axis-order=lat-long'))`, "MULTILINESTRING((10 10,11 11),(9 9,10 10))"},
		{`SELECT ST_AsText(ST_GeomCollFromWKB(0x01050000000200000001020000000200000000000000000024400000000000002440000000000000264000000000000026400102000000020000000000000000002240000000000000224000000000000024400000000000002440))`, "MULTILINESTRING((10 10,11 11),(9 9,10 10))"},
	}
	for _, c := range cases {
		v, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got := asText(v.Rows[0][0]); got != c.want {
			t.Fatalf("%s = %q want %q", c.sql, got, c.want)
		}
	}

	errCases := []struct {
		sql     string
		code    int
		state   string
		message string
	}{
		{`SELECT ST_GeomCollFromWKB(0x010100000000000000000022400000000000002240)`, 3516, "22S01", "WKB value is a geometry of unexpected type POINT in st_geomcollfromwkb."},
		{`SELECT ST_AsText(ST_MultiLineStringFromWKB(0x010100000000000000000022400000000000002240))`, 3516, "22S01", "WKB value is a geometry of unexpected type POINT in st_multilinestringfromwkb."},
		{`SELECT ST_GeomCollFromText('POINT(1 2)')`, 3516, "22S01", "WKT value is a geometry of unexpected type POINT in st_geomcollfromtext."},
		{`SELECT ST_GeomCollFromText('LINESTRING(0 0,1 1)')`, 3516, "22S01", "WKT value is a geometry of unexpected type LINESTRING in st_geomcollfromtext."},
		{`SELECT ST_GeomCollFromText('garbage')`, 3037, "22023", "Invalid GIS data provided to function st_geomcollfromtext."},
		{`SELECT ST_GeomFromWKB(0x01010000)`, 3037, "22023", "Invalid GIS data provided to function st_geomfromwkb."},
	}
	for _, c := range errCases {
		_, err := db.Query(c.sql)
		if err == nil {
			t.Fatalf("%s: expected error %d", c.sql, c.code)
		}
		code, state := ErrorCode(err)
		if code != c.code || state != c.state || !strings.Contains(err.Error(), c.message) {
			t.Fatalf("%s: got code=%d state=%q err=%q want code=%d state=%q msg=%q", c.sql, code, state, err.Error(), c.code, c.state, c.message)
		}
	}
}

func TestHexLiteralParity(t *testing.T) {
	db := testDB(t)
	cases := []struct {
		sql  string
		want int64
	}{
		{`SELECT 0x41+0`, 65},
		{`SELECT 0x123+0`, 291},
		{`SELECT 0x4142+0`, 16706},
		{`SELECT X'4142'+0`, 16706},
		{`SELECT CAST(X'4142' AS UNSIGNED)`, 16706},
		{`SELECT 0x1+0`, 1},
	}
	for _, c := range cases {
		v, err := db.Query(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got := asI64(t, v.Rows[0][0]); got != c.want {
			t.Fatalf("%s = %d want %d", c.sql, got, c.want)
		}
	}
	v, err := db.Query(`SELECT 0x41`)
	if err != nil {
		t.Fatal(err)
	}
	if got := asText(v.Rows[0][0]); got != "A" {
		t.Fatalf("0x41 = %q want A", got)
	}
	v, err = db.Query(`SELECT HEX(0x4142)`)
	if err != nil {
		t.Fatal(err)
	}
	if got := asText(v.Rows[0][0]); got != "4142" {
		t.Fatalf("HEX(0x4142) = %q want 4142", got)
	}
}
