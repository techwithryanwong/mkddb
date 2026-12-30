package mkddb

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// Column is one fixed-width column in a table schema.
type Column struct {
	Name            string     `json:"name"`
	Type            ColumnType `json:"type"`
	Width           int        `json:"width"`
	Offset          int        `json:"offset"` // absolute offset within the fixed row
	Nullable        bool       `json:"nullable"`
	Primary         bool       `json:"primary,omitempty"`
	Unique          bool       `json:"unique,omitempty"`
	AutoIncrement   bool       `json:"auto_increment,omitempty"`
	HasDefault      bool       `json:"has_default,omitempty"`
	DefaultSQL      string     `json:"default_sql,omitempty"`
	OnUpdateSQL     string     `json:"on_update_sql,omitempty"`
	GeneratedSQL    string     `json:"generated_sql,omitempty"`
	GeneratedStored bool       `json:"generated_stored,omitempty"`
	Collation       string     `json:"collation,omitempty"`
	Charset         string     `json:"charset,omitempty"`
	Unsigned        bool       `json:"unsigned,omitempty"`
	Zerofill        bool       `json:"zerofill,omitempty"`
	SRID            *int64     `json:"srid,omitempty"`

	schema *Schema `json:"-"`
}

// IndexMeta stores index metadata alongside the schema.
type IndexMeta struct {
	Name        string   `json:"name"`
	Columns     []string `json:"columns"`
	Expressions []string `json:"expressions,omitempty"`
	PrefixLen   []int    `json:"prefix_lens,omitempty"`
	Unique      bool     `json:"unique,omitempty"`
	Fulltext    bool     `json:"fulltext,omitempty"`
	Spatial     bool     `json:"spatial,omitempty"`
	Invisible   bool     `json:"invisible,omitempty"`
}

// ForeignKey is table-level referential metadata stored with a schema.
type ForeignKey struct {
	Name       string   `json:"name,omitempty"`
	Columns    []string `json:"columns"`
	RefTable   string   `json:"ref_table"`
	RefColumns []string `json:"ref_columns"`
	OnDelete   string   `json:"on_delete,omitempty"`
	OnUpdate   string   `json:"on_update,omitempty"`
}

// Schema is the immutable schema of one fixed-width table.
type Schema struct {
	Name            string         `json:"name"`
	Columns         []Column       `json:"columns"`
	PrimaryKey      string         `json:"primary_key,omitempty"`
	PKMode          string         `json:"pk_mode"` // "rowid", "index", "none", "composite"
	NullBitmapBytes int            `json:"null_bitmap_bytes"`
	RowWidth        int            `json:"row_width"`
	SchemaHash      string         `json:"schema_hash,omitempty"`
	PrimaryColumns  []string       `json:"primary_columns,omitempty"`
	UniqueGroups    [][]string     `json:"unique_groups,omitempty"`
	CheckSQL        []string       `json:"checks,omitempty"`
	CheckNames      []string       `json:"check_names,omitempty"`
	ForeignKeys     []ForeignKey   `json:"foreign_keys,omitempty"`
	Indexes         []IndexMeta    `json:"indexes,omitempty"`
	Partition       *PartitionMeta `json:"partition,omitempty"`
	Charset         string         `json:"charset,omitempty"`
	Collation       string         `json:"collation,omitempty"`
	Engine          string         `json:"engine,omitempty"`
	RowFormat       string         `json:"row_format,omitempty"`
	Tablespace      string         `json:"tablespace,omitempty"`
	Compression     string         `json:"compression,omitempty"`
	Encryption      string         `json:"encryption,omitempty"`
	Comment         string         `json:"comment,omitempty"`
	BackfillRow     *bool          `json:"backfill_row,omitempty"`
	DataDirectory   string         `json:"data_directory,omitempty"`
	IndexDirectory  string         `json:"index_directory,omitempty"`
}

// parseBackfillRowSetting parses a BACKFILL_ROW table option value. An empty
// value or DEFAULT clears the per-table override (nil = inherit global).
func parseBackfillRowSetting(raw string) (*bool, error) {
	v := strings.ToUpper(strings.TrimSpace(strings.Trim(raw, "'\"`")))
	switch v {
	case "", "DEFAULT", "INHERIT", "NULL":
		return nil, nil
	case "1", "ON", "TRUE", "YES":
		b := true
		return &b, nil
	case "0", "OFF", "FALSE", "NO":
		b := false
		return &b, nil
	}
	return nil, &mysqlDiagnosticError{code: 1231, state: "42000", message: fmt.Sprintf("Incorrect value '%s' for BACKFILL_ROW", raw)}
}

func cloneBoolPtr(p *bool) *bool {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func boolPtrEqual(a, b *bool) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// ColumnIndex returns the position of a column, case-insensitive, or -1.
func (s *Schema) ColumnIndex(name string) int {
	for i := range s.Columns {
		if s.Columns[i].Name == name {
			return i
		}
	}
	for i := range s.Columns {
		if strings.EqualFold(s.Columns[i].Name, name) {
			return i
		}
	}
	return -1
}

// ColumnByName returns a column pointer or nil.
func (s *Schema) ColumnByName(name string) *Column {
	i := s.ColumnIndex(name)
	if i < 0 {
		return nil
	}
	return &s.Columns[i]
}

// RowWidth calculation invariant: 1 status byte + ceil(ncols/8) null bitmap + sum widths.
func computeRowWidth(cols []Column) int {
	nullBytes := (len(cols) + 7) / 8
	w := 1 + nullBytes
	for _, c := range cols {
		w += c.Width
	}
	return w
}

// BuildSchema validates columns and computes widths, offsets, PK mode, and hash.
func BuildSchema(name string, cols []Column, pkName string, pkDeclared bool) (*Schema, error) {
	name = strings.ToLower(strings.TrimSpace(name))
	if !validIdent(name) {
		return nil, fmt.Errorf("invalid table name %q", name)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("table %s requires at least one column", name)
	}
	seen := map[string]bool{}
	pkCount := 0
	var pkCol *Column
	for i := range cols {
		c := &cols[i]
		c.Name = strings.ToLower(strings.TrimSpace(c.Name))
		if !validIdent(c.Name) {
			return nil, fmt.Errorf("invalid column name %q", c.Name)
		}
		if seen[c.Name] {
			return nil, fmt.Errorf("duplicate column %q", c.Name)
		}
		seen[c.Name] = true
		c.Width = c.Type.Width()
		if c.Width <= 0 {
			return nil, fmt.Errorf("column %s has invalid width", c.Name)
		}
		if c.Type.Kind == TypeVarchar || c.Type.Kind == TypeChar || c.Type.Kind == TypeBinary || c.Type.Kind == TypeVarBinary {
			if c.Type.Length <= 0 {
				return nil, fmt.Errorf("column %s requires positive length", c.Name)
			}
		}
		if (c.Type.Kind == TypeEnum || c.Type.Kind == TypeSet) && len(c.Type.Values) == 0 {
			return nil, fmt.Errorf("column %s requires at least one member", c.Name)
		}
		if c.Primary {
			pkCount++
			pkCol = c
		}
	}
	if pkDeclared {
		pkName = strings.ToLower(strings.TrimSpace(pkName))
		idx := -1
		for i := range cols {
			if cols[i].Name == pkName {
				idx = i
				break
			}
		}
		if idx < 0 {
			return nil, fmt.Errorf("PRIMARY KEY column %q not found", pkName)
		}
		cols[idx].Primary = true
		pkCount++
		pkCol = &cols[idx]
	}
	_ = pkCol
	// Multi-column PRIMARY KEYs are allowed (composite PK mode).
	var pkCols []string
	for i := range cols {
		c := &cols[i]
		if c.Primary {
			c.Nullable = false
			pkCols = append(pkCols, c.Name)
		}
		if c.AutoIncrement {
			if !c.Type.IsInteger() || c.Type.Kind == TypeBool {
				return nil, fmt.Errorf("AUTO_INCREMENT requires an integer column")
			}
		}
	}
	if pkDeclared && len(pkCols) == 0 {
		return nil, fmt.Errorf("PRIMARY KEY column %q not found", pkName)
	}
	nullBytes := (len(cols) + 7) / 8
	offset := 1 + nullBytes
	for i := range cols {
		cols[i].Offset = offset
		offset += cols[i].Width
	}
	s := &Schema{
		Name:            name,
		Columns:         cols,
		NullBitmapBytes: nullBytes,
		RowWidth:        offset,
		PKMode:          "none",
	}
	for i := range s.Columns {
		s.Columns[i].schema = s
	}
	if len(pkCols) == 1 {
		pkCol := s.ColumnByName(pkCols[0])
		s.PrimaryKey = pkCol.Name
		if pkCol.Type.IsInteger() {
			s.PKMode = "rowid"
		} else {
			s.PKMode = "index"
		}
	} else if len(pkCols) > 1 {
		s.PKMode = "composite"
		s.PrimaryColumns = pkCols
	}
	// Validate unique/PK columns single column only; composite unsupported.
	hash, err := s.computeHash()
	if err != nil {
		return nil, err
	}
	s.SchemaHash = hash
	return s, nil
}

func (s *Schema) computeHash() (string, error) {
	type hashCol struct {
		Name            string `json:"name"`
		Type            string `json:"type"`
		Width           int    `json:"width"`
		Offset          int    `json:"offset"`
		Nullable        bool   `json:"nullable"`
		Primary         bool   `json:"primary,omitempty"`
		Unique          bool   `json:"unique,omitempty"`
		AutoIncrement   bool   `json:"auto_increment,omitempty"`
		HasDefault      bool   `json:"has_default,omitempty"`
		DefaultSQL      string `json:"default_sql,omitempty"`
		OnUpdateSQL     string `json:"on_update_sql,omitempty"`
		GeneratedSQL    string `json:"generated_sql,omitempty"`
		GeneratedStored bool   `json:"generated_stored,omitempty"`
		Collation       string `json:"collation,omitempty"`
		Unsigned        bool   `json:"unsigned,omitempty"`
	}
	hcols := make([]hashCol, len(s.Columns))
	for i, c := range s.Columns {
		hcols[i] = hashCol{c.Name, c.Type.String(), c.Width, c.Offset, c.Nullable, c.Primary, c.Unique, c.AutoIncrement, c.HasDefault, c.DefaultSQL, c.OnUpdateSQL, c.GeneratedSQL, c.GeneratedStored, c.Collation, c.Unsigned}
	}
	payload := struct {
		SchemaVersion   string         `json:"schema_version"`
		Name            string         `json:"name"`
		Columns         []hashCol      `json:"columns"`
		PrimaryKey      string         `json:"primary_key,omitempty"`
		PKMode          string         `json:"pk_mode"`
		NullBitmapBytes int            `json:"null_bitmap_bytes"`
		RowWidth        int            `json:"row_width"`
		Partition       *PartitionMeta `json:"partition,omitempty"`
		PrimaryColumns  []string       `json:"primary_columns,omitempty"`
		UniqueGroups    [][]string     `json:"unique_groups,omitempty"`
		CheckSQL        []string       `json:"checks,omitempty"`
		CheckNames      []string       `json:"check_names,omitempty"`
		ForeignKeys     []ForeignKey   `json:"foreign_keys,omitempty"`
		Indexes         []IndexMeta    `json:"indexes,omitempty"`
		Charset         string         `json:"charset,omitempty"`
		Collation       string         `json:"collation,omitempty"`
	}{
		SchemaVersion:   "mkddb-schema-v1",
		Name:            s.Name,
		Columns:         hcols,
		PrimaryKey:      s.PrimaryKey,
		PKMode:          s.PKMode,
		NullBitmapBytes: s.NullBitmapBytes,
		RowWidth:        s.RowWidth,
		Partition:       s.Partition,
		PrimaryColumns:  s.PrimaryColumns,
		UniqueGroups:    s.UniqueGroups,
		CheckSQL:        s.CheckSQL,
		CheckNames:      s.CheckNames,
		ForeignKeys:     s.ForeignKeys,
		Indexes:         s.Indexes,
		Charset:         s.Charset,
		Collation:       s.Collation,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// Validate recomputes invariants after loading from catalog.
func (s *Schema) Validate() error {
	nullBytes := (len(s.Columns) + 7) / 8
	if s.NullBitmapBytes != nullBytes {
		return fmt.Errorf("schema %s: null bitmap bytes %d != %d", s.Name, s.NullBitmapBytes, nullBytes)
	}
	offset := 1 + nullBytes
	for i := range s.Columns {
		s.Columns[i].schema = s
	}
	for i, c := range s.Columns {
		if c.Width != c.Type.Width() {
			return fmt.Errorf("schema %s column %s: width %d != type width %d", s.Name, c.Name, c.Width, c.Type.Width())
		}
		if c.Unsigned && !c.Type.IsNumeric() {
			return fmt.Errorf("schema %s column %s: UNSIGNED is only valid on numeric types", s.Name, c.Name)
		}
		if c.Collation != "" {
			if _, err := normalizeCollation(c.Collation); err != nil {
				return fmt.Errorf("schema %s column %s: %w", s.Name, c.Name, err)
			}
		}
		if c.Charset != "" {
			if _, err := normalizeCharset(c.Charset); err != nil {
				return fmt.Errorf("schema %s column %s: %w", s.Name, c.Name, err)
			}
		}
		if c.Offset != offset {
			return fmt.Errorf("schema %s column %s: offset %d != %d", s.Name, c.Name, c.Offset, offset)
		}
		offset += c.Width
		if c.Primary && !c.Nullable {
			// ok
		}
		_ = i
	}
	if s.RowWidth != offset {
		return fmt.Errorf("schema %s: row width %d != computed %d", s.Name, s.RowWidth, offset)
	}
	if s.Charset != "" {
		if _, err := normalizeCharset(s.Charset); err != nil {
			return fmt.Errorf("schema %s: %w", s.Name, err)
		}
	}
	if s.Collation != "" {
		if _, err := normalizeCollation(s.Collation); err != nil {
			return fmt.Errorf("schema %s: %w", s.Name, err)
		}
	}
	h, err := s.computeHash()
	if err != nil {
		return err
	}
	if s.SchemaHash != "" && s.SchemaHash != h {
		return fmt.Errorf("schema %s: hash mismatch have %s want %s", s.Name, s.SchemaHash, h)
	}
	s.SchemaHash = h
	return nil
}

func validIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] == 0 {
			return false
		}
	}
	return true
}

// fileBase maps a table/column identifier to a safe path component. Safe ASCII
// [a-z0-9_] identifiers keep their historical filenames; other quoted MySQL
// identifiers are hex-encoded with a "~" prefix.
func fileBase(name string) string {
	safe := name != ""
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' {
			continue
		}
		safe = false
		break
	}
	if safe {
		return name
	}
	return "~" + hex.EncodeToString([]byte(name))
}

// FormatOffsetFormula renders the simple math for diagnostics/EXPLAIN.
func FormatOffsetFormula(slot uint64, rowWidth int) string {
	return fmt.Sprintf("offset = %d + %d * %d = %d", HeaderSize, slot, rowWidth, int64(HeaderSize)+int64(slot)*int64(rowWidth))
}
