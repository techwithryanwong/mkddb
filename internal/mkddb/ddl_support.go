package mkddb

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"world.local/playground/internal/mkddb/query"
)

var exprSQLCache sync.Map // string -> query.Expr

func parseExprSQL(s string) (query.Expr, error) {
	if v, ok := exprSQLCache.Load(s); ok {
		return v.(query.Expr), nil
	}
	st, err := query.Parse("SELECT " + s)
	if err != nil {
		return nil, err
	}
	if st.Kind != "select" || st.Select == nil || len(st.Select.Items) == 0 || st.Select.Items[0].Expr == nil {
		return nil, fmt.Errorf("expression did not parse: %q", s)
	}
	e := st.Select.Items[0].Expr
	exprSQLCache.Store(s, e)
	return e, nil
}

func evalSQLExpr(ctx *evalCtx, s string) (any, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	e, err := parseExprSQL(s)
	if err != nil {
		return nil, err
	}
	return evalE(ctx, e)
}

func schemaRowRelation(s *Schema, vals map[string]any) *relation {
	cols := make([]relColumn, len(s.Columns))
	row := make([]any, len(s.Columns))
	for i, c := range s.Columns {
		cols[i] = relColumnFromSchemaCol(c, s.Name, s.Name)
		row[i] = vals[c.Name]
	}
	return &relation{cols: cols, rows: [][]any{row}}
}

func emptySchemaRelation(s *Schema) *relation {
	cols := make([]relColumn, len(s.Columns))
	for i, c := range s.Columns {
		cols[i] = relColumnFromSchemaCol(c, s.Name, s.Name)
	}
	return &relation{cols: cols}
}

// encodeKeyPart encodes one logical value for key/unique comparisons using the
// column's fixed-width slot encoding.
func encodeKeyPart(col *Column, v any) ([]byte, error) {
	return EncodeColumnValue(col, v)
}

// uniqueKeyGroups returns all uniqueness constraints as column-name groups.
// Single-column PK/unique are included (hash index or rowid handles those separately,
// but enforcement via the same helper keeps composite semantics consistent).
func (s *Schema) uniqueKeyGroups() [][]string {
	var groups [][]string
	if s.PKMode == "composite" && len(s.PrimaryColumns) > 0 {
		groups = append(groups, append([]string(nil), s.PrimaryColumns...))
	}
	for i := range s.Columns {
		c := &s.Columns[i]
		if c.Unique {
			groups = append(groups, []string{c.Name})
		}
	}
	for _, g := range s.UniqueGroups {
		if len(g) > 1 {
			groups = append(groups, append([]string(nil), g...))
		}
	}
	return groups
}

func (s *Schema) hasCompositeConstraints() bool {
	return s.PKMode == "composite" || len(s.UniqueGroups) > 0
}

func keyValuesForGroup(s *Schema, group []string, values map[string]any) ([]byte, error) {
	parts := make([][]byte, len(group))
	for i, name := range group {
		col := s.ColumnByName(name)
		if col == nil {
			return nil, fmt.Errorf("constraint column %q not found", name)
		}
		v := values[col.Name]
		if v == nil {
			return nil, nil
		}
		b, err := encodeKeyPart(col, v)
		if err != nil {
			return nil, err
		}
		parts[i] = b
	}
	var out []byte
	for i, p := range parts {
		if i > 0 {
			out = append(out, 0xff)
		}
		out = append(out, p...)
	}
	return out, nil
}

func (db *DB) checkInsertRequiredDefaults(schema *Schema, values map[string]any, rowNum int) error {
	if schema == nil {
		return nil
	}
	for i := range schema.Columns {
		c := &schema.Columns[i]
		if c.GeneratedSQL != "" || c.AutoIncrement || c.HasDefault || c.Nullable {
			continue
		}
		if _, present := values[c.Name]; present {
			continue
		}
		msg := fmt.Sprintf("Field '%s' doesn't have a default value", c.Name)
		if db != nil && db.strictMode() {
			return &mysqlDiagnosticError{code: 1364, state: "HY000", message: msg}
		}
		if db != nil {
			db.addWarning("Warning", 1364, msg)
		}
		values[c.Name] = implicitColumnDefault(c)
	}
	return nil
}

func implicitColumnDefault(c *Column) any {
	switch c.Type.Kind {
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeBigInt, TypeYear, TypeTime, TypeDate, TypeDateTime:
		return int64(0)
	case TypeFloat, TypeDouble, TypeDecimal:
		return float64(0)
	case TypeBinary, TypeVarBinary, TypeBlob:
		return []byte{}
	default:
		return ""
	}
}

// applyRowDefaults computes defaults for missing columns.
func applyRowDefaults(s *Schema, values map[string]any) error {
	ctx := newEvalCtx(nil, nil, nil)
	for i := range s.Columns {
		c := &s.Columns[i]
		if _, ok := values[c.Name]; ok {
			continue
		}
		if c.GeneratedSQL != "" {
			continue
		}
		if c.AutoIncrement {
			continue
		}
		if c.HasDefault {
			v, err := evalSQLExpr(ctx, c.DefaultSQL)
			if err != nil {
				return fmt.Errorf("default for column %s: %w", c.Name, err)
			}
			values[c.Name] = v
			continue
		}
		if c.Nullable {
			values[c.Name] = nil
		}
	}
	return nil
}

// applyRowGenerationChecks computes generated columns, evaluates CHECK
// constraints, and verifies NOT NULL. It does not perform unique checks.
func applyRowGenerationChecks(s *Schema, values map[string]any) error {
	for _, c := range s.Columns {
		if c.GeneratedSQL == "" {
			continue
		}
		rel := schemaRowRelation(s, values)
		ctx := newEvalCtx(nil, nil, nil)
		env := ctx.withRow(&rowCtx{rel: rel, vals: rel.rows[0]})
		v, err := evalSQLExpr(env, c.GeneratedSQL)
		if err != nil {
			return fmt.Errorf("generated column %s: %w", c.Name, err)
		}
		values[c.Name] = v
	}
	for _, c := range s.Columns {
		if values[c.Name] == nil && !c.Nullable && !(c.AutoIncrement && c.Primary) {
			return &mysqlDiagnosticError{code: 1048, message: fmt.Sprintf("Column '%s' cannot be null", c.Name)}
		}
		if c.Primary && values[c.Name] == nil {
			return &mysqlDiagnosticError{code: 1048, message: fmt.Sprintf("Column '%s' cannot be null", c.Name)}
		}
	}
	if len(s.CheckSQL) > 0 {
		rel := schemaRowRelation(s, values)
		ctx := newEvalCtx(nil, nil, nil)
		env := ctx.withRow(&rowCtx{rel: rel, vals: rel.rows[0]})
		for i, chk := range s.CheckSQL {
			v, err := evalSQLExpr(env, chk)
			if err != nil {
				return fmt.Errorf("CHECK constraint: %w", err)
			}
			ok, known, err := truthinessSQL(v)
			if err != nil {
				return fmt.Errorf("CHECK constraint: %w", err)
			}
			if known && !ok {
				return checkConstraintError(s, i)
			}
		}
	}
	return nil
}

func applyOnUpdateColumns(s *Schema, values map[string]any, changed map[string]bool) error {
	rel := schemaRowRelation(s, values)
	ctx := newEvalCtx(nil, nil, nil)
	env := ctx.withRow(&rowCtx{rel: rel, vals: rel.rows[0]})
	for _, c := range s.Columns {
		if c.OnUpdateSQL == "" || changed[c.Name] {
			continue
		}
		v, err := evalSQLExpr(env, c.OnUpdateSQL)
		if err != nil {
			return fmt.Errorf("ON UPDATE %s: %w", c.Name, err)
		}
		values[c.Name] = v
	}
	return nil
}

func inferFixedWidthSchema(name string, rel *relation) (*Schema, error) {
	cols := make([]Column, len(rel.cols))
	for i, rc := range rel.cols {
		var typ ColumnType
		nullable := true
		allInt, allFloat := true, true
		hasFloat, hasStr, hasBytes := false, false, false
		maxStr, maxBytes := 0, 0
		for _, row := range rel.rows {
			if i >= len(row) || row[i] == nil {
				continue
			}
			switch x := row[i].(type) {
			case int64, int, int32:
				allInt = false
				if _, ok := x.(int64); ok {
					allInt, allFloat = true, false
				}
				_ = x
			case float64, float32:
				hasFloat = true
				allInt = false
			case string:
				hasStr = true
				allInt, allFloat = false, false
				if len(x) > maxStr {
					maxStr = len(x)
				}
			case []byte:
				hasBytes = true
				allInt, allFloat = false, false
				if len(x) > maxBytes {
					maxBytes = len(x)
				}
			default:
				allInt, allFloat = false, false
			}
		}
		switch {
		case hasBytes && !hasStr && !hasFloat:
			if maxBytes < 1 {
				maxBytes = 1
			}
			typ = ColumnType{Kind: TypeVarBinary, Length: maxBytes}
		case hasStr || hasBytes:
			if maxStr < 1 {
				maxStr = 1
			}
			typ = ColumnType{Kind: TypeVarchar, Length: maxStr}
		case hasFloat:
			typ = ColumnType{Kind: TypeDouble}
		case allInt && !allFloat:
			typ = ColumnType{Kind: TypeBigInt}
		default:
			typ = ColumnType{Kind: TypeBigInt}
		}
		if hasBytes && !hasStr {
			nullable = true
		}
		cols[i] = Column{Name: strings.ToLower(rc.Name), Type: typ, Nullable: nullable}
	}
	return BuildSchema(name, cols, "", false)
}

// columnFromDef converts one parsed column definition to the fixed-width Column model.
type columnDefaults struct {
	Charset     string
	Collation   string
	RealAsFloat bool
}

func columnFromDef(cd query.ColumnDef) (Column, []string, error) {
	return columnFromDefDefaults(cd, columnDefaults{})
}

func columnFromDefDefaults(cd query.ColumnDef, def columnDefaults) (Column, []string, error) {
	typeName := strings.TrimSpace(cd.Type.Name)
	var ct ColumnType
	var err error
	isSerial := strings.EqualFold(typeName, "SERIAL")
	if isSerial {
		ct = ColumnType{Kind: TypeBigInt}
	} else if strings.EqualFold(typeName, "REAL") && def.RealAsFloat {
		ct = ColumnType{Kind: TypeFloat}
	} else {
		ct, err = ParseColumnTypeSpec(typeName, cd.Type.Args, cd.Type.StrArgs)
		if err != nil {
			return Column{}, nil, fmt.Errorf("column %s: %w", cd.Name, err)
		}
	}
	col := Column{
		Name:          strings.ToLower(cd.Name),
		Type:          ct,
		Nullable:      cd.Nullable,
		Primary:       cd.Primary,
		Unique:        cd.Unique,
		AutoIncrement: cd.AutoIncrement || cd.SerialDefault || isSerial,
		Unsigned:      cd.Unsigned,
		Zerofill:      cd.Zerofill,
	}
	if cd.Unsigned && !ct.IsNumeric() {
		return Column{}, nil, fmt.Errorf("column %s: UNSIGNED is only valid on numeric types", cd.Name)
	}
	if ct.Kind == TypeBinary || ct.Kind == TypeVarBinary || ct.Kind == TypeBlob {
		col.Collation = "binary"
		col.Charset = "binary"
		if cd.Collate != "" {
			coll, err := normalizeCollation(cd.Collate)
			if err != nil {
				return Column{}, nil, fmt.Errorf("column %s: %w", cd.Name, err)
			}
			return Column{}, nil, &mysqlDiagnosticError{code: 1253, state: "42000", message: fmt.Sprintf("COLLATION '%s' is not valid for CHARACTER SET 'binary'", coll)}
		}
	} else if ct.Kind == TypeGeometry {
		if cd.Charset != "" || cd.Collate != "" {
			return Column{}, nil, &mysqlDiagnosticError{code: 1253, state: "42000", message: "COLLATION is not valid for GEOMETRY column"}
		}
		if cd.SRID != nil {
			if !isValidSRID(*cd.SRID) {
				return Column{}, nil, spatialReferenceUnknownErr(*cd.SRID)
			}
			col.SRID = cd.SRID
		}
	} else if ct.Kind == TypeJSON {
		// JSON uses the binary utf8mb4 collation internally; MySQL exposes no
		// charset/collation metadata for JSON columns.
		if cd.Collate != "" {
			if _, err := normalizeCollation(cd.Collate); err != nil {
				return Column{}, nil, fmt.Errorf("column %s: %w", cd.Name, err)
			}
		}
	} else if ct.IsCharacter() {
		var cs string
		if raw := strings.TrimSpace(cd.Charset); raw != "" {
			norm, err := normalizeCharset(raw)
			if err != nil {
				return Column{}, nil, fmt.Errorf("column %s: %w", cd.Name, err)
			}
			cs = norm
		}
		var coll string
		switch {
		case cd.Collate != "":
			c, err := normalizeCollation(cd.Collate)
			if err != nil {
				return Column{}, nil, fmt.Errorf("column %s: %w", cd.Name, err)
			}
			coll = c
			collCS := charsetOfCollation(coll)
			if cs != "" && collCS != cs {
				return Column{}, nil, &mysqlDiagnosticError{code: 1253, state: "42000", message: fmt.Sprintf("COLLATION '%s' is not valid for CHARACTER SET '%s'", coll, cs)}
			}
			if cs == "" {
				cs = collCS
			}
		case cd.BinaryAttr:
			if cs == "" {
				if def.Charset != "" {
					cs = def.Charset
				} else {
					cs = "utf8mb4"
				}
			}
			switch cs {
			case "latin1":
				coll = "latin1_bin"
			case "ascii":
				coll = "ascii_bin"
			case "binary":
				coll = "binary"
			default:
				coll = defaultCollationForCharset(cs)
				if strings.HasPrefix(coll, "utf8mb4_") {
					coll = "utf8mb4_bin"
				} else if strings.HasPrefix(coll, "utf8mb3_") {
					coll = "utf8mb3_bin"
				}
			}
		default:
			if cs == "" {
				if def.Charset != "" {
					cs = def.Charset
				} else if def.Collation != "" {
					cs = charsetOfCollation(def.Collation)
				} else {
					cs = "utf8mb4"
				}
			}
			if def.Collation != "" && charsetOfCollation(def.Collation) == cs {
				coll = def.Collation
			} else {
				coll = defaultCollationForCharset(cs)
			}
		}
		if coll == "" {
			coll = defaultCollationForCharset(cs)
		}
		if cs == "" {
			cs = charsetOfCollation(coll)
		}
		col.Collation = coll
		col.Charset = cs
	} else {
		if cd.Charset != "" {
			if _, err := normalizeCharset(cd.Charset); err != nil {
				return Column{}, nil, fmt.Errorf("column %s: %w", cd.Name, err)
			}
		}
		if cd.Collate != "" {
			if _, err := normalizeCollation(cd.Collate); err != nil {
				return Column{}, nil, fmt.Errorf("column %s: %w", cd.Name, err)
			}
		}
	}
	if isSerial || cd.SerialDefault {
		col.Nullable = false
		if !col.Primary {
			col.Unique = true
		}
	}
	if cd.HasDefault {
		str, err := exprSQL(cd.DefaultExpr)
		if err != nil {
			return Column{}, nil, fmt.Errorf("column %s DEFAULT: %w", cd.Name, err)
		}
		col.HasDefault = true
		col.DefaultSQL = str
	}
	if cd.OnUpdateExpr != nil {
		str, err := exprSQL(cd.OnUpdateExpr)
		if err != nil {
			return Column{}, nil, fmt.Errorf("column %s ON UPDATE: %w", cd.Name, err)
		}
		col.OnUpdateSQL = str
	}
	if cd.HasGenerated && cd.GeneratedExpr != nil {
		str, err := exprSQL(cd.GeneratedExpr)
		if err != nil {
			return Column{}, nil, fmt.Errorf("column %s generated: %w", cd.Name, err)
		}
		col.GeneratedSQL = str
		col.GeneratedStored = true
	}
	var checks []string
	for _, chk := range cd.CheckExprs {
		str, err := exprSQL(chk)
		if err != nil {
			return Column{}, nil, fmt.Errorf("column %s CHECK: %w", cd.Name, err)
		}
		checks = append(checks, str)
	}
	return col, checks, nil
}

// recomputeSchema recalculates widths, offsets, PK mode, hash, and validates.
func recomputeSchema(s *Schema) error {
	if len(s.Columns) == 0 {
		return fmt.Errorf("table %s requires at least one column", s.Name)
	}
	seen := map[string]bool{}
	for i := range s.Columns {
		c := &s.Columns[i]
		c.Name = strings.ToLower(strings.TrimSpace(c.Name))
		if !validIdent(c.Name) {
			return fmt.Errorf("invalid column name %q", c.Name)
		}
		if seen[c.Name] {
			return fmt.Errorf("duplicate column %q", c.Name)
		}
		seen[c.Name] = true
		c.Width = c.Type.Width()
		if c.Width <= 0 {
			return fmt.Errorf("column %s has invalid width", c.Name)
		}
		if (c.Type.Kind == TypeEnum || c.Type.Kind == TypeSet) && len(c.Type.Values) == 0 {
			return fmt.Errorf("column %s requires at least one member", c.Name)
		}
		if c.Primary {
			c.Nullable = false
		}
		if c.AutoIncrement && (!c.Type.IsInteger() || c.Type.Kind == TypeBool) {
			return fmt.Errorf("AUTO_INCREMENT column %s must be an integer column", c.Name)
		}
	}
	for i := range s.Columns {
		s.Columns[i].schema = s
	}
	nullBytes := (len(s.Columns) + 7) / 8
	off := 1 + nullBytes
	for i := range s.Columns {
		s.Columns[i].Offset = off
		off += s.Columns[i].Width
	}
	s.NullBitmapBytes = nullBytes
	s.RowWidth = off
	var pkCols []string
	for _, c := range s.Columns {
		if c.Primary {
			pkCols = append(pkCols, c.Name)
		}
	}
	s.PrimaryKey = ""
	s.PrimaryColumns = nil
	switch len(pkCols) {
	case 0:
		s.PKMode = "none"
	case 1:
		col := s.ColumnByName(pkCols[0])
		s.PrimaryKey = pkCols[0]
		if col.Type.IsInteger() {
			s.PKMode = "rowid"
		} else {
			s.PKMode = "index"
		}
	default:
		s.PKMode = "composite"
		s.PrimaryColumns = pkCols
	}
	for _, g := range s.UniqueGroups {
		for _, cn := range g {
			if s.ColumnIndex(cn) < 0 {
				return fmt.Errorf("UNIQUE column %q not found", cn)
			}
		}
	}
	for _, fk := range s.ForeignKeys {
		for _, cn := range fk.Columns {
			if s.ColumnIndex(cn) < 0 {
				return fmt.Errorf("FOREIGN KEY column %q not found", cn)
			}
		}
	}
	h, err := s.computeHash()
	if err != nil {
		return err
	}
	s.SchemaHash = h
	return s.Validate()
}

func coerceAlterValue(t ColumnType, v any) any {
	if v == nil {
		return nil
	}
	switch t.Kind {
	case TypeChar, TypeVarchar, TypeText, TypeJSON, TypeEnum, TypeSet, TypeGeometry:
		return stringSQL(v)
	case TypeBinary, TypeVarBinary, TypeBlob:
		return byteSQL(v)
	case TypeBool, TypeTinyInt, TypeSmallInt, TypeMediumInt, TypeInt, TypeBigInt, TypeYear:
		if n, ok := intSQL(v); ok {
			return n
		}
		return v
	case TypeFloat, TypeDouble, TypeDecimal:
		if f, ok := floatSQL(v); ok {
			return f
		}
		return v
	case TypeDate:
		if str, ok := v.(string); ok {
			if tm, ok2 := parseTimeSQL(str); ok2 {
				return tm.UTC().Unix() / 86400
			}
		}
		return v
	case TypeDateTime:
		if str, ok := v.(string); ok {
			if tm, ok2 := parseTimeSQL(str); ok2 {
				return tm.UTC().UnixMicro()
			}
		}
		return v
	case TypeTime:
		if str, ok := v.(string); ok {
			if us, err := parseTimeOfDayMicros(str); err == nil {
				return us
			}
		}
		return v
	}
	return v
}

// buildSchemaFromCreate converts parsed CREATE TABLE into a fixed-width Schema.
func buildSchemaFromCreate(c *query.CreateTable) (*Schema, error) {
	return buildSchemaFromCreateMode(c, false)
}

func (db *DB) schemaFromCreate(c *query.CreateTable) (*Schema, error) {
	s, err := buildSchemaFromCreateMode(c, db.realAsFloat())
	if err != nil {
		return nil, err
	}
	if err := db.applyCreateTableOptions(s, c); err != nil {
		return nil, err
	}
	if err := db.validateSchemaDefaults(s); err != nil {
		return nil, err
	}
	return s, nil
}

func buildSchemaFromCreateMode(c *query.CreateTable, realAsFloat bool) (*Schema, error) {
	if c.Unsupported != "" {
		// Expression index/PK/UNIQUE are still rejected; other parser markers are
		// handled feature-by-feature below.
		low := strings.ToLower(c.Unsupported)
		if strings.Contains(low, "expression primary") || strings.Contains(low, "expression unique") {
			return nil, fmt.Errorf("unsupported CREATE TABLE: %s", c.Unsupported)
		}
	}
	if len(c.Columns) == 0 {
		return nil, fmt.Errorf("CREATE TABLE requires column definitions")
	}
	def := columnDefaults{RealAsFloat: realAsFloat}
	if c.Charset != "" {
		cs, err := normalizeCharset(c.Charset)
		if err != nil {
			return nil, err
		}
		def.Charset = cs
	}
	if c.Collation != "" {
		coll, err := normalizeCollation(c.Collation)
		if err != nil {
			return nil, err
		}
		cs := charsetOfCollation(coll)
		if def.Charset != "" && def.Charset != cs {
			return nil, &mysqlDiagnosticError{code: 1253, state: "42000", message: fmt.Sprintf("COLLATION '%s' is not valid for CHARACTER SET '%s'", coll, def.Charset)}
		}
		def.Charset = cs
		def.Collation = coll
	}
	if def.Charset == "" {
		def.Charset = "utf8mb4"
	}
	if def.Collation == "" {
		def.Collation = defaultCollationForCharset(def.Charset)
	}
	cols := make([]Column, 0, len(c.Columns))
	var checks []string
	var checkNames []string
	for _, cd := range c.Columns {
		col, colChecks, err := columnFromDefDefaults(cd, def)
		if err != nil {
			return nil, err
		}
		for range colChecks {
			checkNames = append(checkNames, "")
		}
		checks = append(checks, colChecks...)
		cols = append(cols, col)
	}
	// Apply table-level key definitions.
	markPrimary := func(name string) error {
		lname := strings.ToLower(name)
		for i := range cols {
			if cols[i].Name == lname {
				cols[i].Primary = true
				cols[i].Nullable = false
				return nil
			}
		}
		return fmt.Errorf("PRIMARY KEY column %q not found", name)
	}
	if len(c.PrimaryColumns) > 0 {
		for _, name := range c.PrimaryColumns {
			if err := markPrimary(name); err != nil {
				return nil, err
			}
		}
	} else if c.PrimaryDecl && c.PrimaryKey != "" {
		if err := markPrimary(c.PrimaryKey); err != nil {
			return nil, err
		}
	}
	for _, u := range c.UniqueCols {
		l := strings.ToLower(u)
		found := false
		for i := range cols {
			if cols[i].Name == l {
				cols[i].Unique = true
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("UNIQUE column %q not found", u)
		}
	}
	var uniqueGroups [][]string
	for _, grp := range c.UniqueGroups {
		g := make([]string, len(grp))
		for i, name := range grp {
			g[i] = strings.ToLower(name)
			found := false
			for _, col := range cols {
				if col.Name == g[i] {
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("UNIQUE column %q not found", name)
			}
		}
		if len(g) == 1 {
			for i := range cols {
				if cols[i].Name == g[0] {
					cols[i].Unique = true
				}
			}
		} else if len(g) > 1 {
			uniqueGroups = append(uniqueGroups, g)
		}
	}
	for _, cd := range c.Checks {
		s, err := exprSQL(cd.Expr)
		if err != nil {
			return nil, fmt.Errorf("CHECK constraint: %w", err)
		}
		checks = append(checks, s)
		checkNames = append(checkNames, cd.Name)
	}
	// SERIAL without explicit primary becomes unique non-primary; AUTO_INCREMENT
	// requires PK in our slot model, so promote single SERIAL columns.
	serialOnly := true
	for i := range cols {
		if cols[i].Primary {
			serialOnly = false
			break
		}
	}
	if serialOnly {
		for i := range cols {
			if cols[i].AutoIncrement {
				cols[i].Primary = true
				cols[i].Nullable = false
				break
			}
		}
	}
	s, err := BuildSchema(c.Name, cols, "", false)
	if err != nil {
		return nil, err
	}
	s.UniqueGroups = uniqueGroups
	s.CheckSQL = checks
	s.CheckNames = checkNames
	if c.PartitionSQL != "" {
		if pm := parsePartitionSQL(c.PartitionSQL); pm != nil {
			if err := validatePartitionMeta(s, pm); err != nil {
				return nil, err
			}
			s.Partition = pm
		}
	}
	for _, idx := range c.Indexes {
		n := len(idx.Columns)
		if len(idx.Expressions) > n {
			n = len(idx.Expressions)
		}
		cols := make([]string, n)
		exprs := make([]string, n)
		prefixes := make([]int, n)
		for i := 0; i < n; i++ {
			if i < len(idx.Columns) && idx.Columns[i] != "" {
				cn := strings.ToLower(idx.Columns[i])
				if s.ColumnIndex(cn) < 0 {
					return nil, fmt.Errorf("index %s column %q not found", idx.Name, idx.Columns[i])
				}
				cols[i] = cn
			}
			if i < len(idx.Expressions) {
				exprs[i] = strings.TrimSpace(idx.Expressions[i])
			}
			if i < len(idx.PrefixLen) {
				prefixes[i] = idx.PrefixLen[i]
			}
		}
		nm := strings.ToLower(idx.Name)
		if nm == "" && len(cols) > 0 && cols[0] != "" {
			nm = cols[0]
		}
		if nm == "" {
			nm = "functional_index"
		}
		s.Indexes = append(s.Indexes, IndexMeta{Name: nm, Columns: cols, Expressions: exprs, PrefixLen: prefixes, Unique: idx.Unique, Fulltext: idx.Fulltext, Spatial: idx.Spatial})
	}
	for _, fk := range c.ForeignKeys {
		colsLower := make([]string, len(fk.Columns))
		for i, cn := range fk.Columns {
			colsLower[i] = strings.ToLower(cn)
			if s.ColumnIndex(colsLower[i]) < 0 {
				return nil, fmt.Errorf("FOREIGN KEY column %q not found", cn)
			}
		}
		refCols := make([]string, len(fk.RefColumns))
		for i, cn := range fk.RefColumns {
			refCols[i] = strings.ToLower(cn)
		}
		s.ForeignKeys = append(s.ForeignKeys, ForeignKey{
			Name:       fk.Name,
			Columns:    colsLower,
			RefTable:   strings.ToLower(fk.RefTable),
			RefColumns: refCols,
			OnDelete:   normalizeFKAction(fk.OnDelete),
			OnUpdate:   normalizeFKAction(fk.OnUpdate),
		})
	}
	s.Charset = def.Charset
	s.Collation = def.Collation
	hash, err := s.computeHash()
	if err != nil {
		return nil, err
	}
	s.SchemaHash = hash
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return s, nil
}

// encodeSchemaRowJSON is a small helper for diagnostics; not used on hot paths.
func encodeSchemaJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func cloneSchema(s *Schema) *Schema {
	if s == nil {
		return nil
	}
	cp := *s
	cp.Columns = append([]Column(nil), s.Columns...)
	for i := range cp.Columns {
		cp.Columns[i].schema = &cp
	}
	cp.PrimaryColumns = append([]string(nil), s.PrimaryColumns...)
	cp.CheckSQL = append([]string(nil), s.CheckSQL...)
	cp.CheckNames = append([]string(nil), s.CheckNames...)
	cp.ForeignKeys = append([]ForeignKey(nil), s.ForeignKeys...)
	cp.BackfillRow = cloneBoolPtr(s.BackfillRow)
	if s.Indexes != nil {
		cp.Indexes = make([]IndexMeta, len(s.Indexes))
		for i, idx := range s.Indexes {
			cp.Indexes[i] = idx
			cp.Indexes[i].Columns = append([]string(nil), idx.Columns...)
		}
	}
	if s.Partition != nil {
		pm := *s.Partition
		pm.Parts = append([]PartitionEntry(nil), s.Partition.Parts...)
		for i := range pm.Parts {
			pm.Parts[i].Values = append([]string(nil), pm.Parts[i].Values...)
		}
		cp.Partition = &pm
	}
	if s.UniqueGroups != nil {
		cp.UniqueGroups = make([][]string, len(s.UniqueGroups))
		for i, g := range s.UniqueGroups {
			cp.UniqueGroups[i] = append([]string(nil), g...)
		}
	}
	return &cp
}
