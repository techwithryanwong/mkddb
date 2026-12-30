package mkddb

// WarmCollationTables eagerly loads the embedded MySQL collation weight tables.
// Server processes call this once at startup so the first query that compares
// or groups strings does not pay the one-time decompression cost.
func (db *DB) WarmCollationTables() {
	collationPlanFor("utf8mb4_general_ci")
}
