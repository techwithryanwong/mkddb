package main

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"

	"world.local/playground/internal/mkddb"
)

func runTruncateRow(db *mkddb.DB, dir, table string, jsonOut bool, in io.Reader, out io.Writer, interactive bool) error {
	names := db.TableNames()
	sort.Strings(names)
	resolved, err := normalizeOptimizeTable(names, table)
	if err != nil {
		return err
	}
	if resolved == "" {
		if len(names) == 0 {
			return fmt.Errorf("database has no tables")
		}
		if jsonOut {
			return fmt.Errorf("truncaterow --json requires --table TABLE (available: %s)", strings.Join(names, ", "))
		}
		if !interactive {
			return fmt.Errorf("truncaterow requires --table TABLE (available: %s)", strings.Join(names, ", "))
		}
		resolved, err = chooseOptimizeTable(names, in, out)
		if err != nil {
			return err
		}
	}
	report, err := db.TruncateRow(resolved)
	if err != nil {
		return err
	}
	if jsonOut {
		b, merr := json.MarshalIndent(report, "", "  ")
		if merr != nil {
			return merr
		}
		_, werr := fmt.Fprintf(out, "%s\n", b)
		return werr
	}
	return writeTruncateRowReport(out, report)
}

func writeTruncateRowReport(out io.Writer, report *mkddb.TableCompactReport) error {
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "table\t%s\t%d live rows\trow_width=%d\n", report.Table, report.LiveRows, report.RowWidth)
	fmt.Fprintf(tw, "slots\t%d -> %d\tdeleted=%d\tempty=%d\treclaimed=%d\n",
		report.SlotsBefore, report.SlotsAfter, report.DeletedSlots, report.EmptySlots, report.ReclaimedSlots)
	fmt.Fprintf(tw, "rowid ids remapped\t%d\n", report.IDsRemapped)
	if report.ForeignKeyRowsUpdated > 0 {
		fmt.Fprintf(tw, "foreign key rows updated\t%d\n", report.ForeignKeyRowsUpdated)
	}
	fmt.Fprintf(tw, ".fdb bytes\t%d -> %d\tfreed=%d\n", report.DataBytesBefore, report.DataBytesAfter, report.BytesFreed)
	if err := tw.Flush(); err != nil {
		return err
	}
	if !report.Changed {
		fmt.Fprintf(out, "table %s is already compact\n", report.Table)
		return nil
	}
	fmt.Fprintf(out, "compacted table %s: %d slot(s) reclaimed, %d rowid(s) remapped, .fdb freed %d bytes\n",
		report.Table, report.ReclaimedSlots, report.IDsRemapped, report.BytesFreed)
	return nil
}
