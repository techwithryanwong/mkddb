package protocol

// SQL wire frontend (pgwire / MySQL-protocol compatible) for the SQL-for-documents
// syntax. Lowest priority (M12+); the internal SQL parser lives in
// internal/query (frontendsql.go) and the wire is just framing/auth/session.
//
// TODO(M12): pick pgwire (Postgres protocol) first: startup message, simple
// query, extended query (parse/bind/execute), auth (SCRAM-SHA-256, cleartext),
// row description/data rows, errors. Map SQLSTATE from core.Error.

// ServeSQLConnection handles one SQL-wire connection.
func ServeSQLConnection(stream Stream) error { panic("TODO(M12): SQL wire frontend") }
