package query

// SQL-for-documents frontend (DuckDB-style): lower SQL to the same IR.
// Spec: docs/SQL_FRONTEND.md (grammar subset, JSON path syntax, lowering).
//
// Example syntax:
//
//	SELECT doc->>'name' AS name, doc->'$.age' FROM users
//	WHERE doc->>'age'::int > 30 ORDER BY name LIMIT 10;
//
// TODO(M4, after MQL): parser (hand-rolled recursive descent or a Go SQL parser
// library) supporting SELECT/FROM/WHERE/GROUP BY/ORDER BY/LIMIT/JOIN on
// collections, JSON path operators ->, ->>, casts, and basic functions; then
// lower to LogicalPlan. Optional pgwire/MySQL wire frontend in M12.

// ParseSQL parses SQL text into a logical plan.
func ParseSQL(sql string) (LogicalPlan, error) {
	panic("TODO(M4): SQL frontend -> LogicalPlan")
}
