package cli

// Migration tooling for MongoDB dumps (task M2-19, audit G16).
// TODO(M2-19): support documented mongodump archive/BSON subset and
// mongoexport JSON/CSV options, map indexes/options/validators/time-series
// metadata, and test with fixtures generated from MongoDB 7/8.
type MigrateOptions struct {
	Source    string
	TargetDir string
	Format    string // "mongodump" | "mongoexport" | "json" | "csv" | "bson"
	Database  string
	Drop      bool
}

// RunMigrate imports a MongoDB dump/export into a mkdoc data directory.
func RunMigrate(opts MigrateOptions) error {
	panic("TODO(M2-19): migrate MongoDB dump/export")
}
