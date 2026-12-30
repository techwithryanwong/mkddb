package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"text/tabwriter"

	"world.local/playground/internal/mkddb"
)

type vacuumTableReport struct {
	Table            string `json:"table"`
	ReclaimedSlots   int64  `json:"reclaimed_slots"`
	Slots            uint64 `json:"slots"`
	Live             int64  `json:"live"`
	DeletedBefore    int64  `json:"deleted_before"`
	DeletedAfter     int64  `json:"deleted_after"`
	EmptyBefore      int64  `json:"empty_before"`
	EmptyAfter       int64  `json:"empty_after"`
	RowWidth         int    `json:"row_width"`
	FDBSizeBefore    int64  `json:"fdb_size_before"`
	FDBSizeAfter     int64  `json:"fdb_size_after"`
	FDBSizeUnchanged bool   `json:"fdb_size_unchanged"`
}

type vacuumReport struct {
	Dir               string              `json:"dir"`
	Tables            []vacuumTableReport `json:"tables"`
	ReclaimedSlots    int64               `json:"reclaimed_slots"`
	FDBSizesUnchanged bool                `json:"fdb_sizes_unchanged"`
}

func vacuumDataBytes(dir string, sch *mkddb.Schema) int64 {
	if sch == nil {
		return 0
	}
	dataPath, _, _ := mkddb.TableFilePaths(dir, sch)
	if st, err := os.Stat(dataPath); err == nil {
		return st.Size()
	}
	return 0
}

func vacuumOneTable(db *mkddb.DB, dir, name string) (vacuumTableReport, error) {
	var rep vacuumTableReport
	sch, err := db.TableSchema(name)
	if err != nil {
		return rep, err
	}
	before, err := db.TableSlotStats(name)
	if err != nil {
		return rep, err
	}
	rep.Table = before.Table
	rep.Slots = before.Slots
	rep.Live = before.Live
	rep.DeletedBefore = before.Deleted
	rep.EmptyBefore = before.Empty
	rep.RowWidth = before.RowWidth
	rep.FDBSizeBefore = vacuumDataBytes(dir, sch)
	reclaimed, err := db.VacuumTombstones(name)
	if err != nil {
		return rep, err
	}
	rep.ReclaimedSlots = reclaimed
	after, err := db.TableSlotStats(name)
	if err != nil {
		return rep, err
	}
	rep.Slots = after.Slots
	rep.Live = after.Live
	rep.DeletedAfter = after.Deleted
	rep.EmptyAfter = after.Empty
	rep.FDBSizeAfter = vacuumDataBytes(dir, sch)
	rep.FDBSizeUnchanged = rep.FDBSizeBefore == rep.FDBSizeAfter
	return rep, nil
}

func collectVacuumReport(db *mkddb.DB, dir, table string) (vacuumReport, error) {
	rep := vacuumReport{Dir: dir, Tables: []vacuumTableReport{}, FDBSizesUnchanged: true}
	names := db.TableNames()
	sort.Strings(names)
	var targets []string
	if strings.TrimSpace(table) != "" {
		resolved, err := normalizeOptimizeTable(names, table)
		if err != nil {
			return rep, err
		}
		targets = []string{resolved}
	} else {
		targets = append(targets, names...)
	}
	for _, name := range targets {
		tr, err := vacuumOneTable(db, dir, name)
		if err != nil {
			return rep, err
		}
		rep.Tables = append(rep.Tables, tr)
		rep.ReclaimedSlots += tr.ReclaimedSlots
		if !tr.FDBSizeUnchanged {
			rep.FDBSizesUnchanged = false
		}
	}
	return rep, nil
}

func runVacuum(db *mkddb.DB, dir, table string, jsonOut bool, out io.Writer) error {
	if out == nil {
		out = os.Stdout
	}
	rep, err := collectVacuumReport(db, dir, table)
	if err != nil {
		return err
	}
	if jsonOut {
		b, merr := json.MarshalIndent(rep, "", "  ")
		if merr != nil {
			return merr
		}
		_, werr := fmt.Fprintf(out, "%s\n", b)
		return werr
	}
	return writeVacuumReport(out, rep)
}

func writeVacuumReport(out io.Writer, rep vacuumReport) error {
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "mkddb vacuum: %s\n", rep.Dir)
	fmt.Fprintf(tw, "table\tslots\tlive\tdeleted\tempty\trow_width\treclaimed\t.fdb bytes\n")
	for _, t := range rep.Tables {
		size := fmt.Sprintf("%d -> %d (unchanged)", t.FDBSizeBefore, t.FDBSizeAfter)
		if !t.FDBSizeUnchanged {
			size = fmt.Sprintf("%d -> %d", t.FDBSizeBefore, t.FDBSizeAfter)
		}
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d -> %d\t%d -> %d\t%d\t%d\t%s\n",
			t.Table, t.Slots, t.Live, t.DeletedBefore, t.DeletedAfter,
			t.EmptyBefore, t.EmptyAfter, t.RowWidth, t.ReclaimedSlots, size)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	if len(rep.Tables) == 0 {
		fmt.Fprintln(out, "no tables to vacuum")
		return nil
	}
	for _, t := range rep.Tables {
		fmt.Fprintf(out, "vacuumed table %s: %d tombstone slot(s) reclaimed; .fdb size %d bytes (unchanged)\n",
			t.Table, t.ReclaimedSlots, t.FDBSizeAfter)
	}
	fmt.Fprintf(out, "reclaimed %d tombstone slot(s) across %d table(s); .fdb sizes unchanged\n",
		rep.ReclaimedSlots, len(rep.Tables))
	return nil
}

// vacuumTombstonesSQL handles the CLI/REPL SQL form
// `VACUUM TOMBSTONES [TABLE t]` without going through the MySQL wire parser.
func vacuumTombstonesSQL(db *mkddb.DB, sql string) (bool, string, error) {
	rest := strings.TrimSpace(sql)
	rest = strings.TrimSpace(strings.TrimSuffix(rest, ";"))
	fields := strings.Fields(rest)
	if len(fields) < 2 || !strings.EqualFold(fields[0], "VACUUM") || !strings.EqualFold(fields[1], "TOMBSTONES") {
		return false, "", nil
	}
	args := fields[2:]
	if len(args) > 0 && strings.EqualFold(args[0], "TABLE") {
		args = args[1:]
	}
	if len(args) > 1 {
		return true, "", fmt.Errorf("invalid VACUUM TOMBSTONES statement")
	}
	table := ""
	if len(args) == 1 {
		table = strings.Trim(args[0], "()'\"`")
		table = strings.TrimSpace(table)
	}
	rep, err := collectVacuumReport(db, db.Dir(), table)
	if err != nil {
		return true, "", err
	}
	if len(rep.Tables) == 1 {
		t := rep.Tables[0]
		return true, fmt.Sprintf("vacuumed %d tombstone slot(s) from table %s; .fdb size %d bytes (unchanged: %v)",
			t.ReclaimedSlots, t.Table, t.FDBSizeAfter, t.FDBSizeUnchanged), nil
	}
	return true, fmt.Sprintf("vacuumed %d tombstone slot(s) across %d table(s); .fdb sizes unchanged: %v",
		rep.ReclaimedSlots, len(rep.Tables), rep.FDBSizesUnchanged), nil
}
