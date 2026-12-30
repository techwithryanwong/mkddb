package main

import (
	"testing"
	"time"

	"world.local/playground/internal/mkddb"
)

func TestFormatResultValueTemporalMetadata(t *testing.T) {
	dt := mkddb.ColumnMeta{Name: "m", HasType: true, Type: mkddb.ColumnType{Kind: mkddb.TypeDateTime}}
	date := mkddb.ColumnMeta{Name: "d", HasType: true, Type: mkddb.ColumnType{Kind: mkddb.TypeDate}}
	wantDT := time.Date(2026, 12, 19, 5, 0, 0, 0, time.UTC)
	if got := formatResultValue(wantDT.UnixMicro(), &dt); got != "2026-12-19 05:00:00" {
		t.Fatalf("datetime format=%q", got)
	}
	wantD := time.Date(2024, 10, 4, 0, 0, 0, 0, time.UTC)
	if got := formatResultValue(wantD.Unix()/86400, &date); got != "2024-10-04" {
		t.Fatalf("date format=%q", got)
	}
}
