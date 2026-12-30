package mkddb

import (
	"fmt"
	"math"
	"os"
)

// OptimizeWidthOptions configures fixed-width column width optimization.
type OptimizeWidthOptions struct {
	// Apply rebuilds the table with the shrunk schema when true. When false
	// (the default) OptimizeTableWidths only analyzes and reports a plan.
	Apply bool
	// Slack reserves extra bytes for length-bearing columns beyond the
	// largest observed/default value. Ignored for integer columns.
	Slack int
}

// ColumnWidthPlan describes the analysis and proposed width change for one column.
type ColumnWidthPlan struct {
	Column           string `json:"column"`
	OldType          string `json:"old_type"`
	NewType          string `json:"new_type"`
	OldWidth         int    `json:"old_width"`
	NewWidth         int    `json:"new_width"`
	Action           string `json:"action"` // "shrink" | "keep" | "skip"
	Reason           string `json:"reason,omitempty"`
	LiveValues       int64  `json:"live_values"`
	NullValues       int64  `json:"null_values"`
	ObservedMaxBytes int    `json:"observed_max_bytes,omitempty"`
	ObservedMin      string `json:"observed_min,omitempty"`
	ObservedMax      string `json:"observed_max,omitempty"`
	BytesSavedPerRow int    `json:"bytes_saved_per_row"`
}

// TableWidthReport is the result of analyzing or optimizing one table.
type TableWidthReport struct {
	Table                   string            `json:"table"`
	Rows                    int64             `json:"rows"`
	Slots                   uint64            `json:"slots"`
	Columns                 []ColumnWidthPlan `json:"columns"`
	OldRowWidth             int               `json:"old_row_width"`
	NewRowWidth             int               `json:"new_row_width"`
	BytesSavedPerRow        int               `json:"bytes_saved_per_row"`
	EstimatedBytesSaved     int64             `json:"estimated_bytes_saved"`
	Changed                 bool              `json:"changed"`
	Applied                 bool              `json:"applied"`
	DataBytesBefore         int64             `json:"data_bytes_before,omitempty"`
	DataBytesAfter          int64             `json:"data_bytes_after,omitempty"`
	EstimatedDataBytesAfter int64             `json:"estimated_data_bytes_after,omitempty"`
	EstimatedFileBytesSaved int64             `json:"estimated_file_bytes_saved,omitempty"`
}

type widthColumnStats struct {
	liveValues int64
	nullValues int64
	maxBytes   int
	hasInt     bool
	minInt     int64
	maxInt     int64
	hasUint    bool
	maxUint    uint64
}

func trimTrailingZeroLen(b []byte) int {
	end := len(b)
	for end > 0 && b[end-1] == 0 {
		end--
	}
	return end
}

func trimTrailingZeroBytes(b []byte) []byte {
	end := trimTrailingZeroLen(b)
	out := make([]byte, end)
	copy(out, b[:end])
	return out
}

func widthLengthKind(k TypeKind) bool {
	switch k {
	case TypeChar, TypeVarchar, TypeBinary, TypeVarBinary,
		TypeText, TypeBlob, TypeJSON, TypeGeometry:
		return true
	}
	return false
}

func widthIntegerKind(k TypeKind) bool {
	switch k {
	case TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeBigInt:
		return true
	}
	return false
}

func widthSkipReason(k TypeKind) string {
	switch k {
	case TypeEnum, TypeSet:
		return "width is derived from declared members and is not separately stored"
	case TypeBool:
		return "fixed 1-byte type"
	case TypeYear:
		return "YEAR is fixed at 2 bytes"
	case TypeDate, TypeFloat:
		return "fixed 4-byte type"
	case TypeDouble, TypeDecimal, TypeDateTime, TypeTime:
		return "fixed 8-byte type"
	default:
		return "type has no shrinkable width"
	}
}

func widthObservedLength(col *Column, v any) (int, error) {
	var n int
	switch x := v.(type) {
	case string:
		n = len(x)
	case []byte:
		n = len(x)
		if col.Type.Kind == TypeBinary || col.Type.Kind == TypeVarBinary {
			n = trimTrailingZeroLen(x)
		}
	default:
		if col.Type.IsBinary() {
			n = trimTrailingZeroLen(byteSQL(v))
		} else {
			n = len(stringSQL(v))
		}
	}
	return n, nil
}

func widthDefaultLength(col *Column, v any) (int, error) {
	switch col.Type.Kind {
	case TypeChar, TypeVarchar:
		return len(stringSQL(v)), nil
	case TypeBinary, TypeVarBinary:
		return len(byteSQL(v)), nil
	case TypeText, TypeBlob, TypeJSON, TypeGeometry:
		data, err := varValueBytes(col.Type, v)
		if err != nil {
			return 0, err
		}
		return len(data), nil
	default:
		return 0, fmt.Errorf("type %s is not a length-bearing column", col.Type.String())
	}
}

func widthUnsignedValue(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint64:
		return x, true
	case int64:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case int:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case uint:
		return uint64(x), true
	case int32:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case uint32:
		return uint64(x), true
	case int16:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case int8:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case uint8:
		return uint64(x), true
	}
	u, err := uint64FromAny(v)
	return u, err == nil
}

func widthSignedValue(v any) (int64, bool) {
	n, err := toInt64(v)
	return n, err == nil
}

func chooseWidthIntegerKind(col *Column, st widthColumnStats, hasDefault bool, defSigned int64, defUnsigned uint64) (TypeKind, bool) {
	candidates := []TypeKind{TypeTinyInt, TypeSmallInt, TypeInt, TypeBigInt}
	if col.Unsigned {
		maxVal := uint64(0)
		if st.hasUint {
			maxVal = st.maxUint
		}
		if hasDefault && defUnsigned > maxVal {
			maxVal = defUnsigned
		}
		for _, kind := range candidates {
			limit, ok := unsignedKindMax(kind)
			if !ok {
				continue
			}
			if maxVal <= limit {
				return kind, true
			}
		}
		return TypeBigInt, false
	}
	minVal, maxVal := int64(0), int64(0)
	if st.hasInt {
		minVal, maxVal = st.minInt, st.maxInt
	}
	if hasDefault {
		if defSigned < minVal {
			minVal = defSigned
		}
		if defSigned > maxVal {
			maxVal = defSigned
		}
	}
	for _, kind := range candidates {
		lo, hi, ok := signedRangeForKind(kind)
		if !ok {
			continue
		}
		if minVal >= lo && maxVal <= hi {
			return kind, true
		}
	}
	return TypeBigInt, false
}

// OptimizeTableWidths analyzes a table's live rows and computes the smallest
// fixed widths/ranges that still hold the data actually stored. With
// opts.Apply=true it rebuilds the table using the shrunk schema via the normal
// fixed-width table rebuild path, preserving rows and metadata.
func (db *DB) OptimizeTableWidths(table string, opts OptimizeWidthOptions) (*TableWidthReport, error) {
	if db == nil {
		return nil, fmt.Errorf("nil database")
	}
	if opts.Slack < 0 {
		return nil, fmt.Errorf("slack must be >= 0 (got %d)", opts.Slack)
	}
	if opts.Slack > fixedTextMaxWidth {
		return nil, fmt.Errorf("slack %d exceeds maximum supported column width %d", opts.Slack, fixedTextMaxWidth)
	}
	name := cleanTableToken(table)
	if name == "" {
		return nil, fmt.Errorf("table name is required")
	}
	db.sessionMu.Lock()
	defer db.sessionMu.Unlock()
	db.catMu.Lock()
	defer db.catMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.isTempTable(name) {
		return nil, fmt.Errorf("cannot optimize temporary table %q", name)
	}
	if db.txActive || db.activeTxCount() > 0 {
		return nil, fmt.Errorf("cannot optimize table widths while a transaction is active")
	}
	if opts.Apply && db.readOnly {
		return nil, fmt.Errorf("database is read-only")
	}
	oldSchema, err := db.tableSchemaLocked(name)
	if err != nil {
		return nil, err
	}
	t, ok := db.tables[oldSchema.Name]
	if !ok || t == nil {
		return nil, fmt.Errorf("table %q does not exist", name)
	}

	report := &TableWidthReport{
		Table:       oldSchema.Name,
		Slots:       t.SlotCount(),
		OldRowWidth: oldSchema.RowWidth,
		NewRowWidth: oldSchema.RowWidth,
		Columns:     make([]ColumnWidthPlan, len(oldSchema.Columns)),
	}
	dataPath, _, _ := TableFilePaths(db.dir, oldSchema)
	if st, serr := os.Stat(dataPath); serr == nil {
		report.DataBytesBefore = st.Size()
	}

	stats := make([]widthColumnStats, len(oldSchema.Columns))
	var rows []map[string]any
	err = t.Scan(func(slot uint64, raw []byte) error {
		if len(raw) == 0 || raw[0] != StatusLive {
			return nil
		}
		m, derr := DecodeRow(oldSchema, raw)
		if derr != nil {
			return derr
		}
		report.Rows++
		for i := range oldSchema.Columns {
			col := &oldSchema.Columns[i]
			v := m[col.Name]
			if v == nil {
				stats[i].nullValues++
				continue
			}
			stats[i].liveValues++
			switch {
			case widthLengthKind(col.Type.Kind):
				n, lerr := widthObservedLength(col, v)
				if lerr != nil {
					return lerr
				}
				if n > stats[i].maxBytes {
					stats[i].maxBytes = n
				}
			case widthIntegerKind(col.Type.Kind):
				if col.Unsigned {
					u, ok := widthUnsignedValue(v)
					if !ok {
						return fmt.Errorf("column %s: unexpected unsigned integer value %v", col.Name, v)
					}
					if !stats[i].hasUint || u > stats[i].maxUint {
						stats[i].maxUint = u
						stats[i].hasUint = true
					}
				} else {
					n, ok := widthSignedValue(v)
					if !ok {
						return fmt.Errorf("column %s: unexpected integer value %v", col.Name, v)
					}
					if !stats[i].hasInt {
						stats[i].minInt = n
						stats[i].maxInt = n
						stats[i].hasInt = true
					} else {
						if n < stats[i].minInt {
							stats[i].minInt = n
						}
						if n > stats[i].maxInt {
							stats[i].maxInt = n
						}
					}
				}
			}
		}
		if opts.Apply {
			rows = append(rows, m)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	newTypes := make([]ColumnType, len(oldSchema.Columns))
	for i := range oldSchema.Columns {
		newTypes[i] = oldSchema.Columns[i].Type
	}
	for i := range oldSchema.Columns {
		col := &oldSchema.Columns[i]
		st := stats[i]
		plan := ColumnWidthPlan{
			Column:     col.Name,
			OldType:    col.Type.String(),
			NewType:    col.Type.String(),
			OldWidth:   col.Width,
			NewWidth:   col.Width,
			Action:     "keep",
			LiveValues: st.liveValues,
			NullValues: st.nullValues,
		}
		if widthIntegerKind(col.Type.Kind) {
			if st.hasInt && !col.Unsigned {
				plan.ObservedMin = fmt.Sprintf("%d", st.minInt)
				plan.ObservedMax = fmt.Sprintf("%d", st.maxInt)
			} else if st.hasUint && col.Unsigned {
				plan.ObservedMin = "0"
				plan.ObservedMax = fmt.Sprintf("%d", st.maxUint)
			}
		} else if widthLengthKind(col.Type.Kind) {
			plan.ObservedMaxBytes = st.maxBytes
		}

		if report.Rows == 0 {
			plan.Action = "skip"
			plan.Reason = "table has no live rows"
			report.Columns[i] = plan
			continue
		}
		if col.GeneratedSQL != "" {
			plan.Action = "skip"
			plan.Reason = "generated column may produce different future values"
			report.Columns[i] = plan
			continue
		}
		if col.OnUpdateSQL != "" {
			plan.Action = "skip"
			plan.Reason = "on-update expression may produce different future values"
			report.Columns[i] = plan
			continue
		}
		if col.AutoIncrement {
			plan.Action = "skip"
			plan.Reason = "auto_increment values grow over time"
			report.Columns[i] = plan
			continue
		}
		if !widthLengthKind(col.Type.Kind) && !widthIntegerKind(col.Type.Kind) {
			plan.Action = "skip"
			plan.Reason = widthSkipReason(col.Type.Kind)
			report.Columns[i] = plan
			continue
		}

		hasDefault := false
		var defLen int
		var defSigned int64
		var defUnsigned uint64
		if col.HasDefault {
			dv, derr := evalSQLExpr(newEvalCtx(db, nil, nil), col.DefaultSQL)
			if derr != nil {
				plan.Action = "skip"
				plan.Reason = fmt.Sprintf("default expression cannot be evaluated safely: %v", derr)
				report.Columns[i] = plan
				continue
			}
			if dv != nil {
				hasDefault = true
				if widthLengthKind(col.Type.Kind) {
					defLen, derr = widthDefaultLength(col, dv)
					if derr != nil {
						plan.Action = "skip"
						plan.Reason = fmt.Sprintf("default value cannot be sized safely: %v", derr)
						report.Columns[i] = plan
						continue
					}
				} else if col.Unsigned {
					u, ok := widthUnsignedValue(dv)
					if !ok {
						plan.Action = "skip"
						plan.Reason = fmt.Sprintf("default value %v is not a valid unsigned integer", dv)
						report.Columns[i] = plan
						continue
					}
					defUnsigned = u
				} else {
					n, ok := widthSignedValue(dv)
					if !ok {
						plan.Action = "skip"
						plan.Reason = fmt.Sprintf("default value %v is not a valid integer", dv)
						report.Columns[i] = plan
						continue
					}
					defSigned = n
				}
			}
		}

		if widthLengthKind(col.Type.Kind) {
			base := st.maxBytes
			if hasDefault && defLen > base {
				base = defLen
			}
			req := base
			if opts.Slack > 0 {
				if base > math.MaxInt-opts.Slack {
					return nil, fmt.Errorf("column %s: required width overflows int", col.Name)
				}
				req += opts.Slack
			}
			if req < 1 {
				req = 1
			}
			if req < col.Width {
				nt := col.Type
				nt.Length = req
				newTypes[i] = nt
				plan.NewType = nt.String()
				plan.NewWidth = req
				plan.Action = "shrink"
				plan.BytesSavedPerRow = col.Width - req
			} else if col.Width <= 1 {
				plan.Reason = "already at minimum 1-byte width"
			} else {
				plan.Reason = fmt.Sprintf("required width %d is not smaller than current %d", req, col.Width)
			}
		} else {
			chosen, fits := chooseWidthIntegerKind(col, st, hasDefault, defSigned, defUnsigned)
			chosenWidth := ColumnType{Kind: chosen}.Width()
			if fits && chosenWidth < col.Width {
				nt := ColumnType{Kind: chosen}
				newTypes[i] = nt
				plan.NewType = nt.String()
				plan.NewWidth = chosenWidth
				plan.Action = "shrink"
				plan.BytesSavedPerRow = col.Width - chosenWidth
			} else {
				plan.Reason = "no narrower integer type fits the observed/default range"
			}
		}
		report.Columns[i] = plan
	}

	newSchema := cloneSchema(oldSchema)
	for i := range newSchema.Columns {
		newSchema.Columns[i].Type = newTypes[i]
	}
	if err := recomputeSchema(newSchema); err != nil {
		return nil, err
	}
	report.NewRowWidth = newSchema.RowWidth
	report.BytesSavedPerRow = report.OldRowWidth - report.NewRowWidth
	if report.BytesSavedPerRow < 0 {
		report.BytesSavedPerRow = 0
	}
	report.Changed = report.BytesSavedPerRow > 0
	if report.Rows > 0 && report.BytesSavedPerRow > 0 {
		report.EstimatedBytesSaved = report.Rows * int64(report.BytesSavedPerRow)
	}
	report.EstimatedDataBytesAfter = int64(HeaderSize) + report.Rows*int64(report.NewRowWidth)
	if report.DataBytesBefore > report.EstimatedDataBytesAfter {
		report.EstimatedFileBytesSaved = report.DataBytesBefore - report.EstimatedDataBytesAfter
	}

	if opts.Apply && report.Changed {
		for i := range report.Columns {
			if report.Columns[i].Action != "shrink" {
				continue
			}
			col := oldSchema.Columns[i]
			if col.Type.Kind != TypeBinary && col.Type.Kind != TypeVarBinary {
				continue
			}
			for _, row := range rows {
				if b, ok := row[col.Name].([]byte); ok {
					row[col.Name] = trimTrailingZeroBytes(b)
				}
			}
		}
		if err := db.rebuildTableWithSchemaLocked(oldSchema.Name, newSchema, rows); err != nil {
			return report, err
		}
		if db.core != nil {
			db.core.schemaGen++
		}
		report.Applied = true
		if len(db.pendingTriggers) > 0 {
			if err := db.firePendingTriggersLocked(); err != nil {
				return report, err
			}
		}
		newDataPath, _, _ := TableFilePaths(db.dir, newSchema)
		if st, serr := os.Stat(newDataPath); serr == nil {
			report.DataBytesAfter = st.Size()
		}
	}
	return report, nil
}
