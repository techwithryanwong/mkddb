package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"

	"world.local/playground/internal/mkddb"
)

func stdinIsTerminal() bool {
	info, err := os.Stdin.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

func chooseOptimizeTable(names []string, r io.Reader, w io.Writer) (string, error) {
	if len(names) == 0 {
		return "", fmt.Errorf("database has no tables")
	}
	fmt.Fprintln(w, "Available tables:")
	for i, name := range names {
		fmt.Fprintf(w, "  %d) %s\n", i+1, name)
	}
	fmt.Fprint(w, "Select table: ")
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			fmt.Fprint(w, "Select table: ")
			continue
		}
		if n, err := strconv.Atoi(line); err == nil && n >= 1 && n <= len(names) {
			return names[n-1], nil
		}
		for _, name := range names {
			if strings.EqualFold(name, line) {
				return name, nil
			}
		}
		fmt.Fprintf(w, "Invalid selection %q; enter 1-%d or a table name: ", line, len(names))
	}
	if err := scanner.Err(); err != nil {
		return "", err
	}
	return "", fmt.Errorf("no table selected")
}

func normalizeOptimizeTable(names []string, requested string) (string, error) {
	requested = strings.TrimSpace(requested)
	if requested == "" {
		return "", nil
	}
	for _, name := range names {
		if strings.EqualFold(name, requested) {
			return name, nil
		}
	}
	if len(names) == 0 {
		return "", fmt.Errorf("table %q does not exist (database has no tables)", requested)
	}
	return "", fmt.Errorf("table %q does not exist (available: %s)", requested, strings.Join(names, ", "))
}

func runOptimize(db *mkddb.DB, dir, table string, apply bool, slack int, jsonOut bool, in io.Reader, out io.Writer, interactive bool) error {
	if slack < 0 {
		return fmt.Errorf("--slack must be a non-negative integer")
	}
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
			return fmt.Errorf("optimize --json requires --table TABLE (available: %s)", strings.Join(names, ", "))
		}
		if !interactive {
			return fmt.Errorf("optimize requires --table TABLE (available: %s)", strings.Join(names, ", "))
		}
		resolved, err = chooseOptimizeTable(names, in, out)
		if err != nil {
			return err
		}
	}
	report, err := db.OptimizeTableWidths(resolved, mkddb.OptimizeWidthOptions{Apply: apply, Slack: slack})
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
	return writeOptimizeReport(out, report, slack)
}

func writeOptimizeReport(out io.Writer, report *mkddb.TableWidthReport, slack int) error {
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "table\t%s\t%d live rows\t%d slots\n", report.Table, report.Rows, report.Slots)
	fmt.Fprintf(tw, "column\tcurrent\tobserved\tproposed\twidth\tsaved\taction\n")
	for _, c := range report.Columns {
		observed := "-"
		switch {
		case c.ObservedMin != "" || c.ObservedMax != "":
			observed = fmt.Sprintf("min=%s max=%s", c.ObservedMin, c.ObservedMax)
		case c.ObservedMaxBytes > 0:
			observed = fmt.Sprintf("max=%d bytes", c.ObservedMaxBytes)
		case c.LiveValues == 0 && c.NullValues > 0:
			observed = "all NULL"
		}
		width := fmt.Sprintf("%d", c.OldWidth)
		saved := "0"
		proposed := c.NewType
		action := c.Action
		if c.Action == "shrink" {
			width = fmt.Sprintf("%d -> %d", c.OldWidth, c.NewWidth)
			saved = fmt.Sprintf("-%d", c.BytesSavedPerRow)
		} else {
			proposed = c.OldType
			if c.Action == "skip" {
				action = "skip"
			}
			if c.Reason != "" {
				action += " (" + c.Reason + ")"
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n", c.Column, c.OldType, observed, proposed, width, saved, action)
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(out, "\nrow width %d -> %d bytes (saved %d bytes/row, ~%d bytes over %d live rows)\n",
		report.OldRowWidth, report.NewRowWidth, report.BytesSavedPerRow, report.EstimatedBytesSaved, report.Rows)
	if report.DataBytesBefore > 0 && report.EstimatedDataBytesAfter > 0 {
		fmt.Fprintf(out, "estimated data file: %d -> %d bytes (freed ~%d bytes, %d live rows at %d bytes/row)\n",
			report.DataBytesBefore, report.EstimatedDataBytesAfter, report.EstimatedFileBytesSaved, report.Rows, report.NewRowWidth)
	}
	if report.Applied {
		if report.DataBytesBefore > 0 || report.DataBytesAfter > 0 {
			fmt.Fprintf(out, "rebuilt table %s: data file %d -> %d bytes (freed %d bytes)\n",
				report.Table, report.DataBytesBefore, report.DataBytesAfter, report.DataBytesBefore-report.DataBytesAfter)
		} else {
			fmt.Fprintf(out, "rebuilt table %s\n", report.Table)
		}
		return nil
	}
	if !report.Changed {
		fmt.Fprintf(out, "no changes needed for table %s\n", report.Table)
		return nil
	}
	fmt.Fprintf(out, "dry run — pass --apply to rebuild table %s\n", report.Table)
	if slack == 0 {
		fmt.Fprintln(out, "note: exact-fit widths reject future larger values in strict mode; use --slack N to reserve headroom")
	}
	return nil
}
