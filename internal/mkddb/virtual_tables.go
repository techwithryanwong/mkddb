package mkddb

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

func vcol(name string, kind TypeKind, length int) relColumn {
	t := ColumnType{Kind: kind, Length: length}
	return relColumn{Name: name, HasType: true, Type: t, Collation: "utf8mb4_general_ci"}
}

func vcolInt(name string) relColumn {
	return relColumn{Name: name, HasType: true, Type: ColumnType{Kind: TypeBigInt}}
}

// SetConnectionAttrs records MySQL connection attributes on this session,
// exposing them through performance_schema.session_connect_attrs.
func (db *DB) SetConnectionAttrs(attrs map[string]string) {
	if db == nil {
		return
	}
	cp := make(map[string]string, len(attrs))
	for k, v := range attrs {
		cp[k] = v
	}
	db.connectAttrs = cp
}

func virtualColumnTypeString(c *Column) string {
	return columnTypeDisplay(*c)
}

func (db *DB) virtualSchemaRelation(qualifier, name, alias string) (*relation, bool, error) {
	q := strings.ToLower(qualifier)
	n := strings.ToLower(name)
	dbName := baseDirName(db.dir)
	makeRel := func(cols []relColumn, rows [][]any) *relation {
		rel := &relation{cols: cols, rows: rows}
		for i := range rel.cols {
			rel.cols[i].Table = alias
			rel.cols[i].OrgTable = alias
		}
		return rel
	}
	if q == "mysql_innodb_cluster_metadata" {
		if rel, ok, err := db.innodbClusterMetadataRelation(name, alias); ok || err != nil {
			return rel, ok, err
		}
	}
	if q == "mysql" {
		if rel, ok, err := db.mysqlSchemaRelation(name, alias); ok || err != nil {
			return rel, ok, err
		}
	}
	if q == "sys" {
		if rel, ok, err := db.sysSchemaRelation(name, alias); ok || err != nil {
			return rel, ok, err
		}
	}
	if q == "information_schema" {
		switch n {
		case "resource_groups":
			cols := []relColumn{
				vcol("RESOURCE_GROUP_NAME", TypeVarchar, 64),
				{Name: "RESOURCE_GROUP_TYPE", HasType: true, Type: ColumnType{Kind: TypeEnum, Values: []string{"SYSTEM", "USER"}}},
				vcolInt("RESOURCE_GROUP_ENABLED"),
				vcol("VCPU_IDS", TypeBlob, 0),
				vcolInt("THREAD_PRIORITY"),
			}
			return makeRel(cols, db.resourceGroupRows()), true, nil
		case "schemata":
			cols := []relColumn{
				vcol("CATALOG_NAME", TypeVarchar, 512),
				vcol("SCHEMA_NAME", TypeVarchar, 64),
				vcol("DEFAULT_CHARACTER_SET_NAME", TypeVarchar, 64),
				vcol("DEFAULT_COLLATION_NAME", TypeVarchar, 64),
				vcol("SQL_PATH", TypeVarchar, 512),
			}
			return makeRel(cols, [][]any{{"def", dbName, charsetOfCollation(db.Collation()), db.collationOrDefault(), nil}}), true, nil
		case "tables":
			cols := []relColumn{
				vcol("TABLE_CATALOG", TypeVarchar, 64),
				vcol("TABLE_SCHEMA", TypeVarchar, 64),
				vcol("TABLE_NAME", TypeVarchar, 128),
				vcol("TABLE_TYPE", TypeVarchar, 64),
				vcol("ENGINE", TypeVarchar, 64),
				vcolInt("TABLE_ROWS"),
				vcol("TABLE_COLLATION", TypeVarchar, 64),
				vcol("TABLE_COMMENT", TypeVarchar, 256),
			}
			var rows [][]any
			for _, tn := range db.TableNames() {
				coll := db.collationOrDefault()
				if schema, err := db.tableSchemaLocked(tn); err == nil && schema.Collation != "" {
					coll = schema.Collation
				}
				rows = append(rows, []any{"def", dbName, tn, "BASE TABLE", "mkddb", int64(0), coll, ""})
			}
			vnames := make([]string, 0, len(db.views))
			for vn := range db.views {
				vnames = append(vnames, vn)
			}
			sort.Strings(vnames)
			for _, vn := range vnames {
				rows = append(rows, []any{"def", dbName, vn, "VIEW", nil, int64(0), db.collationOrDefault(), ""})
			}
			return makeRel(cols, rows), true, nil
		case "columns":
			cols := []relColumn{
				vcol("TABLE_CATALOG", TypeVarchar, 64),
				vcol("TABLE_SCHEMA", TypeVarchar, 64),
				vcol("TABLE_NAME", TypeVarchar, 128),
				vcol("COLUMN_NAME", TypeVarchar, 128),
				vcolInt("ORDINAL_POSITION"),
				vcol("COLUMN_DEFAULT", TypeVarchar, 256),
				vcol("IS_NULLABLE", TypeVarchar, 8),
				vcol("DATA_TYPE", TypeVarchar, 64),
				vcol("COLUMN_TYPE", TypeVarchar, 256),
				vcol("COLUMN_KEY", TypeVarchar, 16),
				vcol("CHARACTER_SET_NAME", TypeVarchar, 64),
				vcol("COLLATION_NAME", TypeVarchar, 64),
				vcol("EXTRA", TypeVarchar, 128),
				vcolInt("SRS_ID"),
			}
			var rows [][]any
			for _, tn := range db.TableNames() {
				schema, err := db.tableSchemaLocked(tn)
				if err != nil {
					continue
				}
				for i := range schema.Columns {
					c := &schema.Columns[i]
					nullable := "YES"
					if !c.Nullable {
						nullable = "NO"
					}
					key := ""
					if c.Primary {
						key = "PRI"
					} else if c.Unique {
						key = "UNI"
					}
					var coll any
					if c.Collation != "" {
						coll = c.Collation
					}
					var cs any
					if c.Charset != "" {
						cs = c.Charset
					} else if c.Collation != "" {
						cs = charsetOfCollation(c.Collation)
					}
					extra := ""
					if c.AutoIncrement {
						extra = "auto_increment"
					}
					if c.GeneratedSQL != "" {
						if extra != "" {
							extra += " "
						}
						extra += "GENERATED"
					}
					dataType := strings.ToLower(strings.TrimSpace(strings.Split(strings.ToLower(c.Type.String()), "(")[0]))
					var def any
					if c.HasDefault {
						def = c.DefaultSQL
					}
					var srs any
					if c.SRID != nil {
						srs = *c.SRID
					}
					rows = append(rows, []any{"def", dbName, tn, c.Name, int64(i + 1), def, nullable, dataType, virtualColumnTypeString(c), key, cs, coll, extra, srs})
				}
			}
			return makeRel(cols, rows), true, nil
		case "st_geometry_columns":
			cols := []relColumn{
				vcol("TABLE_CATALOG", TypeVarchar, 64), vcol("TABLE_SCHEMA", TypeVarchar, 64),
				vcol("TABLE_NAME", TypeVarchar, 128), vcol("COLUMN_NAME", TypeVarchar, 128),
				vcol("SRS_NAME", TypeVarchar, 80), vcolInt("SRS_ID"),
				vcol("GEOMETRY_TYPE_NAME", TypeVarchar, 128), vcolInt("COORDINATE_DIMENSION"),
			}
			var rows [][]any
			for _, tn := range db.TableNames() {
				schema, err := db.tableSchemaLocked(tn)
				if err != nil {
					continue
				}
				for i := range schema.Columns {
					c := &schema.Columns[i]
					if c.Type.Kind != TypeGeometry {
						continue
					}
					var srsID, srsName any
					if c.SRID != nil {
						srsID = *c.SRID
						srsName = spatialReferenceName(*c.SRID)
					}
					geomType := strings.ToLower(c.Type.SubType)
					if geomType == "" {
						geomType = "geometry"
					}
					rows = append(rows, []any{"def", dbName, tn, c.Name, srsName, srsID, geomType, int64(2)})
				}
			}
			return makeRel(cols, rows), true, nil
		case "st_spatial_reference_systems":
			cols := []relColumn{
				vcol("SRS_NAME", TypeVarchar, 80), vcolInt("SRS_ID"), vcol("ORGANIZATION", TypeVarchar, 256),
				vcolInt("ORGANIZATION_COORDSYS_ID"), vcol("DEFINITION", TypeVarchar, 4096), vcol("DESCRIPTION", TypeVarchar, 2048),
			}
			rows := [][]any{
				{"WGS 84", int64(4326), "EPSG", int64(4326),
					`GEOGCS["WGS 84",DATUM["World Geodetic System 1984",SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],UNIT["degree",0.017453292519943278],AXIS["Lat",NORTH],AXIS["Lon",EAST],AUTHORITY["EPSG","4326"]]`, nil},
				{"WGS 84 / Pseudo-Mercator", int64(3857), "EPSG", int64(3857),
					`PROJCS["WGS 84 / Pseudo-Mercator",GEOGCS["WGS 84",DATUM["World Geodetic System 1984",SPHEROID["WGS 84",6378137,298.257223563]],PRIMEM["Greenwich",0],UNIT["degree",0.017453292519943278]],PROJECTION["Mercator_1SP"],UNIT["metre",1],AUTHORITY["EPSG","3857"]]`, nil},
			}
			return makeRel(cols, rows), true, nil
		case "statistics":
			cols := []relColumn{
				vcol("TABLE_CATALOG", TypeVarchar, 64),
				vcol("TABLE_SCHEMA", TypeVarchar, 64),
				vcol("TABLE_NAME", TypeVarchar, 128),
				vcolInt("NON_UNIQUE"),
				vcol("INDEX_NAME", TypeVarchar, 128),
				vcolInt("SEQ_IN_INDEX"),
				vcol("COLUMN_NAME", TypeVarchar, 128),
				vcol("INDEX_TYPE", TypeVarchar, 64),
				vcolInt("CARDINALITY"),
				vcolInt("SUB_PART"),
				vcol("NULLABLE", TypeVarchar, 3),
				vcol("INDEX_COMMENT", TypeVarchar, 128),
				vcol("IS_VISIBLE", TypeVarchar, 3),
				vcol("EXPRESSION", TypeVarchar, 256),
			}
			var rows [][]any
			for _, tn := range db.TableNames() {
				schema, err := db.tableSchemaLocked(tn)
				if err != nil {
					continue
				}
				for _, c := range schema.Columns {
					nullable := ""
					if c.Nullable {
						nullable = "YES"
					}
					if c.Primary {
						rows = append(rows, []any{"def", dbName, tn, int64(0), "PRIMARY", int64(1), c.Name, "BTREE", int64(0), nil, nullable, "", "YES", nil})
					} else if c.Unique {
						rows = append(rows, []any{"def", dbName, tn, int64(0), c.Name, int64(1), c.Name, "BTREE", int64(0), nil, nullable, "", "YES", nil})
					}
				}
				for _, idx := range schema.Indexes {
					nn := int64(1)
					if idx.Unique {
						nn = 0
					}
					typ := "BTREE"
					if idx.Fulltext {
						typ = "FULLTEXT"
					} else if idx.Spatial {
						typ = "SPATIAL"
					}
					visible := "YES"
					if idx.Invisible {
						visible = "NO"
					}
					n := len(idx.Columns)
					if len(idx.Expressions) > n {
						n = len(idx.Expressions)
					}
					if len(idx.PrefixLen) > n {
						n = len(idx.PrefixLen)
					}
					for i := 0; i < n; i++ {
						var colName, exprVal, sub any
						nullable := ""
						if i < len(idx.Columns) && idx.Columns[i] != "" {
							colName = idx.Columns[i]
							if c := schema.ColumnByName(idx.Columns[i]); c != nil && c.Nullable {
								nullable = "YES"
							}
						}
						if i < len(idx.PrefixLen) && idx.PrefixLen[i] > 0 {
							sub = int64(idx.PrefixLen[i])
						}
						if i < len(idx.Expressions) && strings.TrimSpace(idx.Expressions[i]) != "" {
							exprVal = idx.Expressions[i]
						}
						if colName == nil && exprVal == nil {
							continue
						}
						rows = append(rows, []any{"def", dbName, tn, nn, idx.Name, int64(i + 1), colName, typ, int64(0), sub, nullable, "", visible, exprVal})
					}
				}
			}
			return makeRel(cols, rows), true, nil
		case "processlist":
			cols := []relColumn{
				vcolInt("ID"),
				vcol("USER", TypeVarchar, 64),
				vcol("HOST", TypeVarchar, 128),
				vcol("DB", TypeVarchar, 64),
				vcol("COMMAND", TypeVarchar, 32),
				vcolInt("TIME"),
				vcol("STATE", TypeVarchar, 64),
				vcol("INFO", TypeVarchar, 1024),
			}
			cmd := db.lastCommand
			if cmd == "" {
				cmd = "Sleep"
			}
			rows := [][]any{{int64(db.ownerID), "root", "localhost", dbName, cmd, int64(0), "", db.lastSQL}}
			return makeRel(cols, rows), true, nil
		case "partitions":
			cols := []relColumn{
				vcol("TABLE_CATALOG", TypeVarchar, 64),
				vcol("TABLE_SCHEMA", TypeVarchar, 64),
				vcol("TABLE_NAME", TypeVarchar, 128),
				vcol("PARTITION_NAME", TypeVarchar, 128),
				vcol("SUBPARTITION_NAME", TypeVarchar, 128),
				vcolInt("PARTITION_ORDINAL_POSITION"),
				vcolInt("SUBPARTITION_ORDINAL_POSITION"),
				vcol("PARTITION_METHOD", TypeVarchar, 32),
				vcol("SUBPARTITION_METHOD", TypeVarchar, 32),
				vcol("PARTITION_EXPRESSION", TypeVarchar, 256),
				vcol("SUBPARTITION_EXPRESSION", TypeVarchar, 256),
				vcol("PARTITION_DESCRIPTION", TypeVarchar, 256),
				vcol("SUBPARTITION_DESCRIPTION", TypeVarchar, 256),
				vcolInt("TABLE_ROWS"),
			}
			var rows [][]any
			for _, tn := range db.TableNames() {
				schema, err := db.tableSchemaLocked(tn)
				if err != nil || schema.Partition == nil {
					continue
				}
				method := schema.Partition.Kind
				expr := schema.Partition.ExprSQL
				if schema.Partition.Column != "" {
					expr = "`" + schema.Partition.Column + "`"
				}
				subMethod := schema.Partition.SubKind
				subExpr := schema.Partition.SubExprSQL
				if schema.Partition.SubColumn != "" {
					subExpr = "`" + schema.Partition.SubColumn + "`"
				}
				for i, pe := range schema.Partition.Parts {
					desc := ""
					switch method {
					case "RANGE":
						desc = pe.LessThan
					case "LIST":
						desc = strings.Join(pe.Values, ",")
					}
					if len(pe.SubParts) == 0 {
						rows = append(rows, []any{"def", dbName, tn, pe.Name, nil, int64(i + 1), nil, method, nil, expr, nil, desc, nil, int64(0)})
						continue
					}
					for j, sp := range pe.SubParts {
						subDesc := ""
						switch subMethod {
						case "RANGE":
							subDesc = sp.LessThan
						case "LIST":
							subDesc = strings.Join(sp.Values, ",")
						}
						rows = append(rows, []any{"def", dbName, tn, pe.Name, sp.Name, int64(i + 1), int64(j + 1), method, subMethod, expr, subExpr, desc, subDesc, int64(0)})
					}
				}
			}
			return makeRel(cols, rows), true, nil
		case "referential_constraints":
			cols := []relColumn{
				vcol("CONSTRAINT_CATALOG", TypeVarchar, 64), vcol("CONSTRAINT_SCHEMA", TypeVarchar, 64),
				vcol("CONSTRAINT_NAME", TypeVarchar, 128), vcol("UNIQUE_CONSTRAINT_CATALOG", TypeVarchar, 64),
				vcol("UNIQUE_CONSTRAINT_SCHEMA", TypeVarchar, 64), vcol("UNIQUE_CONSTRAINT_NAME", TypeVarchar, 128),
				vcol("MATCH_OPTION", TypeVarchar, 8), vcol("UPDATE_RULE", TypeVarchar, 32),
				vcol("DELETE_RULE", TypeVarchar, 32), vcol("TABLE_NAME", TypeVarchar, 128),
				vcol("REFERENCED_TABLE_NAME", TypeVarchar, 128),
			}
			var rows [][]any
			for _, sc := range db.fkCatalogSchemasLocked() {
				for i, fk := range sc.ForeignKeys {
					name := fk.Name
					if name == "" {
						name = fmt.Sprintf("%s_ibfk_%d", sc.Name, i+1)
					}
					upd := normalizeFKAction(fk.OnUpdate)
					if upd == "" {
						upd = "NO ACTION"
					}
					del := normalizeFKAction(fk.OnDelete)
					if del == "" {
						del = "NO ACTION"
					}
					rows = append(rows, []any{"def", dbName, name, "def", dbName,
						func() string {
							if len(fk.RefColumns) > 0 {
								return fk.RefColumns[0]
							}
							return "PRIMARY"
						}(), "NONE", upd, del, sc.Name, fk.RefTable})
				}
			}
			return makeRel(cols, rows), true, nil
		case "table_constraints":
			cols := []relColumn{
				vcol("CONSTRAINT_CATALOG", TypeVarchar, 64), vcol("CONSTRAINT_SCHEMA", TypeVarchar, 64),
				vcol("CONSTRAINT_NAME", TypeVarchar, 128), vcol("TABLE_SCHEMA", TypeVarchar, 64),
				vcol("TABLE_NAME", TypeVarchar, 128), vcol("CONSTRAINT_TYPE", TypeVarchar, 32),
				vcol("ENFORCED", TypeVarchar, 3),
			}
			var rows [][]any
			for _, sc := range db.fkCatalogSchemasLocked() {
				if sc.PrimaryKey != "" {
					rows = append(rows, []any{"def", dbName, "PRIMARY", dbName, sc.Name, "PRIMARY KEY", "YES"})
				} else if len(sc.PrimaryColumns) > 0 {
					rows = append(rows, []any{"def", dbName, "PRIMARY", dbName, sc.Name, "PRIMARY KEY", "YES"})
				}
				for _, c := range sc.Columns {
					if c.Unique && !c.Primary {
						rows = append(rows, []any{"def", dbName, c.Name, dbName, sc.Name, "UNIQUE", "YES"})
					}
				}
				for i, g := range sc.UniqueGroups {
					rows = append(rows, []any{"def", dbName, fmt.Sprintf("%s_unq_%d", sc.Name, i+1), dbName, sc.Name, "UNIQUE", "YES"})
					_ = g
				}
				for _, idx := range sc.Indexes {
					if idx.Unique {
						rows = append(rows, []any{"def", dbName, idx.Name, dbName, sc.Name, "UNIQUE", "YES"})
					}
				}
				for i, fk := range sc.ForeignKeys {
					name := fk.Name
					if name == "" {
						name = fmt.Sprintf("%s_ibfk_%d", sc.Name, i+1)
					}
					rows = append(rows, []any{"def", dbName, name, dbName, sc.Name, "FOREIGN KEY", "YES"})
				}
				for i, chk := range sc.CheckSQL {
					name := ""
					if i < len(sc.CheckNames) {
						name = sc.CheckNames[i]
					}
					if name == "" {
						name = fmt.Sprintf("%s_chk_%d", sc.Name, i+1)
					}
					rows = append(rows, []any{"def", dbName, name, dbName, sc.Name, "CHECK", "YES"})
					_ = chk
				}
			}
			return makeRel(cols, rows), true, nil
		case "key_column_usage":
			cols := []relColumn{
				vcol("CONSTRAINT_CATALOG", TypeVarchar, 64), vcol("CONSTRAINT_SCHEMA", TypeVarchar, 64),
				vcol("CONSTRAINT_NAME", TypeVarchar, 128), vcol("TABLE_CATALOG", TypeVarchar, 64),
				vcol("TABLE_SCHEMA", TypeVarchar, 64), vcol("TABLE_NAME", TypeVarchar, 128),
				vcol("COLUMN_NAME", TypeVarchar, 128), vcolInt("ORDINAL_POSITION"),
				vcolInt("POSITION_IN_UNIQUE_CONSTRAINT"), vcol("REFERENCED_TABLE_SCHEMA", TypeVarchar, 64),
				vcol("REFERENCED_TABLE_NAME", TypeVarchar, 128), vcol("REFERENCED_COLUMN_NAME", TypeVarchar, 128),
			}
			var rows [][]any
			for _, sc := range db.fkCatalogSchemasLocked() {
				if sc.PrimaryKey != "" {
					rows = append(rows, []any{"def", dbName, "PRIMARY", "def", dbName, sc.Name, sc.PrimaryKey, int64(1), nil, nil, nil, nil})
				} else if len(sc.PrimaryColumns) > 0 {
					for i, cn := range sc.PrimaryColumns {
						rows = append(rows, []any{"def", dbName, "PRIMARY", "def", dbName, sc.Name, cn, int64(i + 1), nil, nil, nil, nil})
					}
				}
				for _, c := range sc.Columns {
					if c.Unique && !c.Primary {
						rows = append(rows, []any{"def", dbName, c.Name, "def", dbName, sc.Name, c.Name, int64(1), nil, nil, nil, nil})
					}
				}
				for i, g := range sc.UniqueGroups {
					for j, cn := range g {
						rows = append(rows, []any{"def", dbName, fmt.Sprintf("%s_unq_%d", sc.Name, i+1), "def", dbName, sc.Name, cn, int64(j + 1), nil, nil, nil, nil})
					}
				}
				for _, idx := range sc.Indexes {
					if !idx.Unique {
						continue
					}
					for j, cn := range idx.Columns {
						if cn == "" {
							continue
						}
						rows = append(rows, []any{"def", dbName, idx.Name, "def", dbName, sc.Name, cn, int64(j + 1), nil, nil, nil, nil})
					}
				}
				for i, fk := range sc.ForeignKeys {
					name := fk.Name
					if name == "" {
						name = fmt.Sprintf("%s_ibfk_%d", sc.Name, i+1)
					}
					for j, cn := range fk.Columns {
						var refCol any
						if j < len(fk.RefColumns) {
							refCol = fk.RefColumns[j]
						}
						rows = append(rows, []any{"def", dbName, name, "def", dbName, sc.Name, cn, int64(j + 1), int64(j + 1), dbName, fk.RefTable, refCol})
					}
				}
			}
			return makeRel(cols, rows), true, nil
		case "check_constraints":
			cols := []relColumn{
				vcol("CONSTRAINT_CATALOG", TypeVarchar, 64), vcol("CONSTRAINT_SCHEMA", TypeVarchar, 64),
				vcol("CONSTRAINT_NAME", TypeVarchar, 128), vcol("CHECK_CLAUSE", TypeVarchar, 1024),
			}
			var rows [][]any
			for _, sc := range db.fkCatalogSchemasLocked() {
				for i, chk := range sc.CheckSQL {
					name := ""
					if i < len(sc.CheckNames) {
						name = sc.CheckNames[i]
					}
					if name == "" {
						name = fmt.Sprintf("%s_chk_%d", sc.Name, i+1)
					}
					rows = append(rows, []any{"def", dbName, name, "(" + chk + ")"})
				}
			}
			return makeRel(cols, rows), true, nil
		case "views":
			cols := []relColumn{
				vcol("TABLE_CATALOG", TypeVarchar, 64), vcol("TABLE_SCHEMA", TypeVarchar, 64),
				vcol("TABLE_NAME", TypeVarchar, 128), vcol("VIEW_DEFINITION", TypeVarchar, 2048),
				vcol("CHECK_OPTION", TypeVarchar, 8), vcol("IS_UPDATABLE", TypeVarchar, 3),
				vcol("DEFINER", TypeVarchar, 128), vcol("SECURITY_TYPE", TypeVarchar, 16),
				vcol("CHARACTER_SET_CLIENT", TypeVarchar, 32), vcol("COLLATION_CONNECTION", TypeVarchar, 64),
			}
			names := make([]string, 0, len(db.views))
			for n := range db.views {
				names = append(names, n)
			}
			sort.Strings(names)
			rows := make([][]any, 0, len(names))
			for _, n := range names {
				vd := db.views[n]
				definer := vd.Definer
				if definer == "" {
					definer = "root@localhost"
				}
				sec := vd.Security
				if sec == "" {
					sec = "DEFINER"
				}
				rows = append(rows, []any{"def", dbName, vd.Name, vd.QuerySQL, "NONE", "YES", definer, sec, "utf8mb4", db.Collation()})
			}
			return makeRel(cols, rows), true, nil
		case "routines":
			cols := []relColumn{
				vcol("SPECIFIC_NAME", TypeVarchar, 64), vcol("ROUTINE_CATALOG", TypeVarchar, 64),
				vcol("ROUTINE_SCHEMA", TypeVarchar, 64), vcol("ROUTINE_NAME", TypeVarchar, 64),
				vcol("ROUTINE_TYPE", TypeVarchar, 16), vcol("DATA_TYPE", TypeVarchar, 64),
				vcol("DTD_IDENTIFIER", TypeVarchar, 128),
				vcol("ROUTINE_BODY", TypeVarchar, 8), vcol("ROUTINE_DEFINITION", TypeVarchar, 2048),
				vcol("IS_DETERMINISTIC", TypeVarchar, 3), vcol("SQL_DATA_ACCESS", TypeVarchar, 32),
				vcol("SECURITY_TYPE", TypeVarchar, 16), vcol("CREATED", TypeVarchar, 32),
				vcol("LAST_ALTERED", TypeVarchar, 32), vcol("SQL_MODE", TypeVarchar, 256),
				vcol("ROUTINE_COMMENT", TypeVarchar, 256), vcol("DEFINER", TypeVarchar, 128),
				vcol("CHARACTER_SET_CLIENT", TypeVarchar, 32), vcol("COLLATION_CONNECTION", TypeVarchar, 64),
				vcol("DATABASE_COLLATION", TypeVarchar, 64),
			}
			names := make([]string, 0, len(db.routines))
			for n, rd := range db.routines {
				if rd.Kind == "udf" {
					continue
				}
				names = append(names, n)
			}
			sort.Strings(names)
			now := time.Now().UTC().Format("2006-01-02 15:04:05")
			rows := make([][]any, 0, len(names))
			for _, n := range names {
				rd := db.routines[n]
				rtype := "PROCEDURE"
				if rd.Kind == "function" {
					rtype = "FUNCTION"
				}
				dataAccess := rd.DataAccess
				if dataAccess == "" {
					dataAccess = "CONTAINS SQL"
				}
				security := rd.Security
				if security == "" {
					security = "DEFINER"
				}
				det := "NO"
				if rd.Deterministic {
					det = "YES"
				}
				var dataType, dtd any
				if rtype == "FUNCTION" && rd.ReturnType != "" {
					rt := strings.ToLower(rd.ReturnType)
					dataType = strings.ToLower(strings.SplitN(rt, "(", 2)[0])
					dtd = rt
				}
				rows = append(rows, []any{
					rd.Name, "def", dbName, rd.Name, rtype, dataType, dtd, "SQL",
					rd.BodySQL, det, dataAccess, security, now, now, db.SQLMode(), rd.Comment,
					routineDefinerTextDef(rd.Definer), "utf8mb4", db.Collation(), db.Collation(),
				})
			}
			return makeRel(cols, rows), true, nil
		case "parameters":
			cols := []relColumn{
				vcol("SPECIFIC_CATALOG", TypeVarchar, 64), vcol("SPECIFIC_SCHEMA", TypeVarchar, 64),
				vcol("SPECIFIC_NAME", TypeVarchar, 64), vcolInt("ORDINAL_POSITION"),
				vcol("PARAMETER_MODE", TypeVarchar, 16), vcol("PARAMETER_NAME", TypeVarchar, 64),
				vcol("DATA_TYPE", TypeVarchar, 64), vcol("DTD_IDENTIFIER", TypeVarchar, 128),
				vcol("ROUTINE_TYPE", TypeVarchar, 16),
			}
			names := make([]string, 0, len(db.routines))
			for n, rd := range db.routines {
				if rd.Kind == "udf" {
					continue
				}
				names = append(names, n)
			}
			sort.Strings(names)
			var rows [][]any
			for _, n := range names {
				rd := db.routines[n]
				rtype := "PROCEDURE"
				if rd.Kind == "function" {
					rtype = "FUNCTION"
				}
				if rtype == "FUNCTION" {
					dtype := strings.ToLower(rd.ReturnType)
					if dtype == "" {
						dtype = "int"
					}
					baseType := strings.ToLower(strings.SplitN(dtype, "(", 2)[0])
					rows = append(rows, []any{"def", dbName, rd.Name, int64(0), nil, nil, baseType, dtype, rtype})
				}
				params := splitTopLevelCommaSQL(rd.ParamsSQL)
				ord := int64(1)
				for _, raw := range params {
					ps := strings.TrimSpace(raw)
					if ps == "" {
						continue
					}
					mode := "IN"
					rest := ps
					up := strings.ToUpper(ps)
					for _, m := range []string{"INOUT", "OUT", "IN"} {
						if strings.HasPrefix(up, m+" ") {
							mode = m
							rest = strings.TrimSpace(ps[len(m):])
							break
						}
					}
					fields := strings.Fields(rest)
					name := ""
					dtype := rest
					if len(fields) >= 2 {
						name = strings.Trim(fields[0], "`")
						dtype = strings.Join(fields[1:], " ")
					}
					baseType := strings.ToLower(strings.SplitN(dtype, "(", 2)[0])
					rows = append(rows, []any{"def", dbName, rd.Name, ord, mode, name, baseType, strings.ToLower(dtype), rtype})
					ord++
				}
			}
			return makeRel(cols, rows), true, nil
		case "triggers":
			cols := []relColumn{
				vcol("TRIGGER_CATALOG", TypeVarchar, 64), vcol("TRIGGER_SCHEMA", TypeVarchar, 64),
				vcol("TRIGGER_NAME", TypeVarchar, 128), vcol("EVENT_MANIPULATION", TypeVarchar, 16),
				vcol("EVENT_OBJECT_TABLE", TypeVarchar, 128), vcolInt("ACTION_ORDER"),
				vcol("ACTION_STATEMENT", TypeVarchar, 2048), vcol("ACTION_ORIENTATION", TypeVarchar, 8),
				vcol("ACTION_TIMING", TypeVarchar, 16), vcol("ACTION_REFERENCE_OLD_TABLE", TypeVarchar, 128),
				vcol("ACTION_REFERENCE_NEW_TABLE", TypeVarchar, 128), vcol("CREATED", TypeVarchar, 32),
				vcol("SQL_MODE", TypeVarchar, 256), vcol("DEFINER", TypeVarchar, 128),
				vcol("CHARACTER_SET_CLIENT", TypeVarchar, 32), vcol("COLLATION_CONNECTION", TypeVarchar, 64),
				vcol("DATABASE_COLLATION", TypeVarchar, 64),
			}
			names := make([]string, 0, len(db.triggers))
			for n := range db.triggers {
				names = append(names, n)
			}
			sort.Strings(names)
			now := time.Now().UTC().Format("2006-01-02 15:04:05")
			rows := make([][]any, 0, len(names))
			for _, n := range names {
				td := db.triggers[n]
				rows = append(rows, []any{
					"def", dbName, td.Name, strings.ToUpper(td.Event), td.Table, int64(1), td.BodySQL,
					"ROW", strings.ToUpper(td.Timing), nil, nil, now, db.SQLMode(), "root@localhost",
					"utf8mb4", db.Collation(), db.Collation(),
				})
			}
			return makeRel(cols, rows), true, nil
		case "events":
			cols := []relColumn{
				vcol("EVENT_CATALOG", TypeVarchar, 64), vcol("EVENT_SCHEMA", TypeVarchar, 64),
				vcol("EVENT_NAME", TypeVarchar, 128), vcol("DEFINER", TypeVarchar, 128),
				vcol("TIME_ZONE", TypeVarchar, 64), vcol("EVENT_BODY", TypeVarchar, 8),
				vcol("EVENT_DEFINITION", TypeVarchar, 2048), vcol("EVENT_TYPE", TypeVarchar, 16),
				vcol("EXECUTE_AT", TypeVarchar, 32), vcolInt("INTERVAL_VALUE"),
				vcol("INTERVAL_FIELD", TypeVarchar, 32), vcol("SQL_MODE", TypeVarchar, 256),
				vcol("STARTS", TypeVarchar, 32), vcol("ENDS", TypeVarchar, 32),
				vcol("STATUS", TypeVarchar, 16), vcol("ON_COMPLETION", TypeVarchar, 16),
				vcol("CREATED", TypeVarchar, 32), vcol("LAST_ALTERED", TypeVarchar, 32),
				vcol("LAST_EXECUTED", TypeVarchar, 32), vcol("EVENT_COMMENT", TypeVarchar, 256),
				vcolInt("ORIGINATOR"), vcol("CHARACTER_SET_CLIENT", TypeVarchar, 32),
				vcol("COLLATION_CONNECTION", TypeVarchar, 64), vcol("DATABASE_COLLATION", TypeVarchar, 64),
			}
			names := make([]string, 0, len(db.events))
			for n := range db.events {
				names = append(names, n)
			}
			sort.Strings(names)
			now := time.Now().UTC().Format("2006-01-02 15:04:05")
			rows := make([][]any, 0, len(names))
			for _, n := range names {
				ed := db.events[n]
				evType := "ONE TIME"
				var execAt any
				var intervalVal any
				if ed.EveryMs > 0 {
					evType = "RECURRING"
					intervalVal = ed.IntervalValue
				}
				if ed.AtMs > 0 {
					execAt = time.UnixMilli(ed.AtMs).UTC().Format("2006-01-02 15:04:05")
				}
				status := "DISABLED"
				if ed.Enabled {
					status = "ENABLED"
				}
				completion := "NOT PRESERVE"
				if ed.PreserveCompletion {
					completion = "PRESERVE"
				}
				var starts, ends, lastExec any
				if ed.StartsMs > 0 {
					starts = time.UnixMilli(ed.StartsMs).UTC().Format("2006-01-02 15:04:05")
				}
				if ed.EndsMs > 0 {
					ends = time.UnixMilli(ed.EndsMs).UTC().Format("2006-01-02 15:04:05")
				}
				if ed.LastRunMs > 0 {
					lastExec = time.UnixMilli(ed.LastRunMs).UTC().Format("2006-01-02 15:04:05")
				}
				rows = append(rows, []any{
					"def", dbName, ed.Name, "root@localhost", "SYSTEM", "SQL", ed.BodySQL, evType,
					execAt, intervalVal, strings.ToUpper(ed.IntervalField), db.SQLMode(), starts, ends,
					status, completion, now, now, lastExec, ed.Comment, int64(1), "utf8mb4",
					db.Collation(), db.Collation(),
				})
			}
			return makeRel(cols, rows), true, nil
		case "character_sets":
			cols := []relColumn{
				vcol("CHARACTER_SET_NAME", TypeVarchar, 64),
				vcol("DEFAULT_COLLATE_NAME", TypeVarchar, 64),
				vcol("DESCRIPTION", TypeVarchar, 256),
				vcolInt("MAXLEN"),
			}
			defs := append([]mysqlCharsetDef(nil), mysqlCharsetDefs...)
			sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
			rows := make([][]any, 0, len(defs))
			for _, d := range defs {
				rows = append(rows, []any{d.Name, d.DefaultCollation, d.Description, int64(d.MaxLen)})
			}
			return makeRel(cols, rows), true, nil
		case "collations":
			cols := []relColumn{
				vcol("COLLATION_NAME", TypeVarchar, 64),
				vcol("CHARACTER_SET_NAME", TypeVarchar, 64),
				vcolInt("ID"),
				vcol("IS_DEFAULT", TypeVarchar, 8),
				vcol("IS_COMPILED", TypeVarchar, 8),
				vcolInt("SORTLEN"),
				vcol("PAD_ATTRIBUTE", TypeVarchar, 8),
			}
			defs := append([]mysqlCollationDef(nil), mysqlCollationDefs...)
			sort.Slice(defs, func(i, j int) bool { return defs[i].ID < defs[j].ID })
			rows := make([][]any, 0, len(defs))
			for _, d := range defs {
				def := ""
				if d.Default {
					def = "Yes"
				}
				pad := "PAD SPACE"
				if d.NoPad {
					pad = "NO PAD"
				}
				rows = append(rows, []any{d.Name, d.Charset, int64(d.ID), def, "Yes", int64(1), pad})
			}
			return makeRel(cols, rows), true, nil
		case "collation_character_set_applicability":
			cols := []relColumn{
				vcol("COLLATION_NAME", TypeVarchar, 64),
				vcol("CHARACTER_SET_NAME", TypeVarchar, 64),
			}
			defs := append([]mysqlCollationDef(nil), mysqlCollationDefs...)
			rows := make([][]any, 0, len(defs))
			for _, d := range defs {
				rows = append(rows, []any{d.Name, d.Charset})
			}
			return makeRel(cols, rows), true, nil
		case "engines":
			cols := []relColumn{
				vcol("ENGINE", TypeVarchar, 64),
				vcol("SUPPORT", TypeVarchar, 16),
				vcol("COMMENT", TypeVarchar, 128),
				vcol("TRANSACTIONS", TypeVarchar, 8),
				vcol("XA", TypeVarchar, 8),
				vcol("SAVEPOINTS", TypeVarchar, 8),
			}
			return makeRel(cols, [][]any{{"mkddb", "DEFAULT", "fixed-width SQL engine", "YES", "YES", "YES"}}), true, nil
		case "optimizer_trace":
			return db.optimizerTraceRows(alias), true, nil
		case "tablespaces":
			cols := []relColumn{
				vcol("TABLESPACE_NAME", TypeVarchar, 268), vcol("ENGINE", TypeVarchar, 64),
				vcol("TABLESPACE_TYPE", TypeVarchar, 64), vcol("LOGFILE_GROUP_NAME", TypeVarchar, 64),
				vcol("LOGFILE_GROUP_INSTANCE", TypeVarchar, 64), vcolInt("EXTENT_SIZE"), vcolInt("INITIAL_SIZE"),
				vcolInt("AUTOEXTEND_SIZE"), vcolInt("MAXIMUM_SIZE"), vcolInt("NODEGROUP_ID"), vcol("TABLESPACE_COMMENT", TypeVarchar, 256),
			}
			defs := db.sortedTablespaceDefs()
			rows := make([][]any, 0, len(defs))
			for _, d := range defs {
				eng := d.Engine
				if eng == "" {
					eng = "InnoDB"
				}
				rows = append(rows, []any{d.Name, eng, "SYSTEM", nil, nil, int64(0), d.FileBlockSize, nil, nil, nil, d.Comment})
			}
			return makeRel(cols, rows), true, nil
		case "files":
			cols := []relColumn{
				vcolInt("FILE_ID"), vcol("FILE_NAME", TypeVarchar, 512), vcol("FILE_TYPE", TypeVarchar, 64),
				vcol("TABLESPACE_NAME", TypeVarchar, 268), vcol("TABLE_CATALOG", TypeVarchar, 64),
				vcol("TABLE_SCHEMA", TypeVarchar, 64), vcol("TABLE_NAME", TypeVarchar, 128),
				vcol("LOGFILE_GROUP_NAME", TypeVarchar, 64), vcolInt("LOGFILE_GROUP_NUMBER"), vcol("ENGINE", TypeVarchar, 64),
				vcol("FULLTEXT_KEYS", TypeVarchar, 64), vcolInt("DELETED_ROWS"), vcolInt("UPDATE_COUNT"),
				vcolInt("FREE_EXTENTS"), vcolInt("TOTAL_EXTENTS"), vcolInt("EXTENT_SIZE"), vcolInt("INITIAL_SIZE"),
				vcolInt("MAXIMUM_SIZE"), vcolInt("AUTOEXTEND_SIZE"), vcol("CREATION_TIME", TypeVarchar, 32),
				vcol("LAST_UPDATE_TIME", TypeVarchar, 32), vcol("LAST_ACCESS_TIME", TypeVarchar, 32), vcolInt("RECOVER_TIME"),
				vcolInt("TRANSACTION_COUNTER"), vcol("VERSION", TypeVarchar, 32), vcol("ROW_FORMAT", TypeVarchar, 16),
				vcolInt("TABLE_ROWS"), vcolInt("AVG_ROW_LENGTH"), vcolInt("DATA_LENGTH"), vcolInt("MAX_DATA_LENGTH"),
				vcolInt("INDEX_LENGTH"), vcolInt("DATA_FREE"), vcol("CREATE_TIME", TypeVarchar, 32),
				vcol("UPDATE_TIME", TypeVarchar, 32), vcol("CHECK_TIME", TypeVarchar, 32), vcolInt("CHECKSUM"),
				vcol("STATUS", TypeVarchar, 16), vcol("EXTRA", TypeVarchar, 255),
			}
			defs := db.sortedTablespaceDefs()
			var rows [][]any
			var id int64 = 1
			for _, d := range defs {
				eng := d.Engine
				if eng == "" {
					eng = "InnoDB"
				}
				dataSize := db.tablespaceFileSize(d)
				rows = append(rows, []any{id, db.tablespaceDatafilePath(d), "TABLESPACE", d.Name, nil, nil, nil, nil, nil, eng,
					nil, int64(0), int64(0), int64(0), int64(0), int64(0), d.FileBlockSize, dataSize, dataSize,
					nil, nil, nil, nil, int64(0), "1.0", d.FileBlockSize, int64(0), int64(0), int64(0), int64(0),
					int64(0), int64(0), nil, nil, nil, int64(0), "NORMAL", d.Comment})
				id++
			}
			return makeRel(cols, rows), true, nil
		case "innodb_tablespaces":
			cols := []relColumn{
				vcolInt("SPACE"), vcol("NAME", TypeVarchar, 268), vcolInt("FLAG"), vcol("ROW_FORMAT", TypeVarchar, 16),
				vcolInt("PAGE_SIZE"), vcolInt("ZIP_PAGE_SIZE"), vcol("SPACE_TYPE", TypeVarchar, 32),
				vcolInt("FS_BLOCK_SIZE"), vcolInt("FILE_SIZE"), vcolInt("ALLOCATED_SIZE"), vcolInt("AUTOEXTEND_SIZE"),
				vcol("SERVER_VERSION", TypeVarchar, 32), vcolInt("SPACE_VERSION"), vcol("ENCRYPTION", TypeVarchar, 1),
				vcol("STATE", TypeVarchar, 32),
			}
			defs := db.sortedTablespaceDefs()
			var rows [][]any
			var space int64 = 1
			for _, d := range defs {
				size := db.tablespaceFileSize(d)
				rows = append(rows, []any{space, "mkddb/" + d.Name, int64(0), "FIXED", int64(16384), int64(0), "general",
					int64(0), size, size, int64(0), "8.4.13-mkddb", int64(1), d.Encryption, "normal"})
				space++
			}
			return makeRel(cols, rows), true, nil
		case "innodb_tables":
			cols := []relColumn{
				vcolInt("TABLE_ID"), vcol("NAME", TypeVarchar, 268), vcolInt("FLAG"), vcolInt("N_COLS"), vcolInt("SPACE"),
				vcol("ROW_FORMAT", TypeVarchar, 16), vcolInt("ZIP_PAGE_SIZE"), vcolInt("SPACE_TYPE"), vcolInt("INSTANT_COLS"),
			}
			var rows [][]any
			var id int64 = 100
			for _, tn := range db.TableNames() {
				rows = append(rows, []any{id, dbName + "/" + tn, int64(1), int64(0), int64(1), "Dynamic", int64(0), int64(0), int64(0)})
				id++
			}
			return makeRel(cols, rows), true, nil
		case "innodb_buffer_pool_stats":
			cols := []relColumn{
				vcolInt("POOL_ID"), vcolInt("POOL_SIZE"), vcolInt("FREE_BUFFERS"), vcolInt("DATABASE_PAGES"),
				vcolInt("OLD_DATABASE_PAGES"), vcolInt("MODIFIED_DATABASE_PAGES"), vcolInt("PENDING_DECOMPRESS"),
				vcolInt("PENDING_READS"), vcolInt("PENDING_FLUSH_LRU"), vcolInt("PENDING_FLUSH_LIST"),
				vcolInt("PAGES_MADE_YOUNG"), vcolInt("PAGES_NOT_MADE_YOUNG"), vcolInt("PAGES_MADE_YOUNG_RATE"),
				vcolInt("PAGES_MADE_NOT_YOUNG_RATE"), vcolInt("NUMBER_PAGES_READ"), vcolInt("NUMBER_PAGES_CREATED"),
				vcolInt("NUMBER_PAGES_WRITTEN"), vcolInt("NUMBER_PAGES_FLUSHED"), vcolInt("NUMBER_PAGES_GET"),
				vcolInt("HIT_RATE"), vcolInt("MEMORY_NOT_ALLOCATED"), vcolInt("MEMORY_ALLOCATED"),
			}
			bp := db.bufferPoolCounters()
			rows := [][]any{{
				int64(0), bp.totalPages, bp.freePages, bp.dataPages,
				int64(0), bp.dirtyPages, int64(0),
				int64(0), int64(0), int64(0),
				int64(0), int64(0), int64(0),
				int64(0), bp.reads, bp.writeReqs,
				bp.writeReqs, bp.flushed, bp.readReqs,
				int64(bp.hitRate()), int64(0), bp.bytes,
			}}
			return makeRel(cols, rows), true, nil
		case "plugins":
			cols := []relColumn{
				vcol("PLUGIN_NAME", TypeVarchar, 128), vcol("PLUGIN_STATUS", TypeVarchar, 16),
				vcol("PLUGIN_TYPE", TypeVarchar, 80), vcol("PLUGIN_TYPE_VERSION", TypeVarchar, 32),
				vcol("PLUGIN_LIBRARY", TypeVarchar, 128), vcol("PLUGIN_LIBRARY_VERSION", TypeVarchar, 64),
				vcol("PLUGIN_AUTHOR", TypeVarchar, 64), vcol("PLUGIN_DESCRIPTION", TypeVarchar, 255),
				vcol("PLUGIN_LICENSE", TypeVarchar, 80), vcol("LOAD_OPTION", TypeVarchar, 32),
			}
			rows := [][]any{}
			for _, pl := range db.activePlugins() {
				rows = append(rows, []any{pl.Name, "ACTIVE", pl.Type, "1.0", pl.Library, nil, pl.Author, pl.Description, pl.License, pl.LoadOption})
			}
			return makeRel(cols, rows), true, nil
		case "user_privileges":
			cols := []relColumn{vcol("GRANTEE", TypeVarchar, 128), vcol("TABLE_CATALOG", TypeVarchar, 64), vcol("PRIVILEGE_TYPE", TypeVarchar, 64), vcol("IS_GRANTABLE", TypeVarchar, 3)}
			var rows [][]any
			for _, u := range db.authzUsersWithImplicitRoot() {
				privs := db.effectivePrivileges(u)
				grantee := "'" + u.User + "'@'localhost'"
				for _, p := range dbPrivOrder {
					if hasPrivilegeSet(privs, p) {
						rows = append(rows, []any{grantee, "def", p, "NO"})
					}
				}
			}
			return makeRel(cols, rows), true, nil
		case "schema_privileges":
			cols := []relColumn{vcol("GRANTEE", TypeVarchar, 128), vcol("TABLE_CATALOG", TypeVarchar, 64), vcol("TABLE_SCHEMA", TypeVarchar, 64), vcol("PRIVILEGE_TYPE", TypeVarchar, 64), vcol("IS_GRANTABLE", TypeVarchar, 3)}
			var rows [][]any
			for _, u := range db.authzUsersWithImplicitRoot() {
				grantee := "'" + u.User + "'@'localhost'"
				for _, g := range u.Grants {
					if g.Table != "" && g.Table != "*" {
						continue
					}
					d := g.Database
					if d == "" {
						d = "*"
					}
					for _, p := range g.Privileges {
						rows = append(rows, []any{grantee, "def", d, strings.ToUpper(p), "NO"})
					}
				}
			}
			return makeRel(cols, rows), true, nil
		case "table_privileges":
			cols := []relColumn{vcol("GRANTEE", TypeVarchar, 128), vcol("TABLE_CATALOG", TypeVarchar, 64), vcol("TABLE_SCHEMA", TypeVarchar, 64), vcol("TABLE_NAME", TypeVarchar, 128), vcol("PRIVILEGE_TYPE", TypeVarchar, 64), vcol("IS_GRANTABLE", TypeVarchar, 3)}
			var rows [][]any
			for _, u := range db.authzUsersWithImplicitRoot() {
				grantee := "'" + u.User + "'@'localhost'"
				for _, g := range u.Grants {
					if g.Table == "" || g.Table == "*" {
						continue
					}
					d := g.Database
					if d == "" {
						d = "*"
					}
					for _, p := range g.Privileges {
						rows = append(rows, []any{grantee, "def", d, g.Table, strings.ToUpper(p), "NO"})
					}
				}
			}
			return makeRel(cols, rows), true, nil
		case "column_privileges":
			cols := []relColumn{vcol("GRANTEE", TypeVarchar, 128), vcol("TABLE_CATALOG", TypeVarchar, 64), vcol("TABLE_SCHEMA", TypeVarchar, 64), vcol("TABLE_NAME", TypeVarchar, 128), vcol("COLUMN_NAME", TypeVarchar, 128), vcol("PRIVILEGE_TYPE", TypeVarchar, 64), vcol("IS_GRANTABLE", TypeVarchar, 3)}
			return makeRel(cols, nil), true, nil
		}
		return nil, false, nil
	}
	if q == "performance_schema" {
		switch n {
		case "session_connect_attrs":
			cols := []relColumn{
				vcolInt("PROCESSLIST_ID"),
				vcol("ATTR_NAME", TypeVarchar, 128),
				vcol("ATTR_VALUE", TypeVarchar, 1024),
				vcolInt("ORDINAL_POSITION"),
			}
			keys := make([]string, 0, len(db.connectAttrs))
			for k := range db.connectAttrs {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			rows := make([][]any, 0, len(keys))
			for i, k := range keys {
				rows = append(rows, []any{int64(db.ownerID), k, db.connectAttrs[k], int64(i)})
			}
			return makeRel(cols, rows), true, nil
		case "session_status":
			cols := []relColumn{
				vcol("VARIABLE_NAME", TypeVarchar, 128),
				vcol("VARIABLE_VALUE", TypeVarchar, 256),
			}
			statusRows := db.showStatusRows("")
			rows := make([][]any, 0, len(statusRows))
			for _, r := range statusRows {
				rows = append(rows, []any{fmt.Sprint(r[0]), fmt.Sprint(r[1])})
			}
			return makeRel(cols, rows), true, nil
		}
		if rel, ok, err := db.perfSchemaRelation(n, alias); ok || err != nil {
			return rel, ok, err
		}
		return nil, false, nil
	}
	return nil, false, nil
}

func (db *DB) collationOrDefault() string {
	if db != nil && db.collationConn != "" {
		return db.collationConn
	}
	return "utf8mb4_general_ci"
}
