// Package cli implements the `mkdocument` command-line tool (embedded engine,
// SQLite-shell style + admin).
package cli

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	benchdoc "github.com/techwithryanwong/mkddb/mkdocument/bench/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/backup"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/wal"
)

// Options carries injectable process streams for RunWithOptions.
type Options struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
}

// Run executes the CLI with os.Stdin/Stdout/Stderr and returns the exit code.
func Run(args []string) int {
	return RunWithOptions(args, Options{Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr})
}

// RunWithOptions executes the CLI and returns a shell exit code: 0 success,
// 1 command/runtime failure (including doctor findings), 2 usage error.
func RunWithOptions(args []string, opts Options) int {
	if opts.Stdin == nil {
		opts.Stdin = os.Stdin
	}
	if opts.Stdout == nil {
		opts.Stdout = os.Stdout
	}
	if opts.Stderr == nil {
		opts.Stderr = os.Stderr
	}
	global, rest, err := extractGlobalFlags(args)
	if err != nil {
		fmt.Fprintf(opts.Stderr, "mkdocument: %v\n", err)
		return 2
	}
	format := global.format
	command := ""
	if len(rest) > 0 {
		command = rest[0]
		rest = rest[1:]
	}
	if command == "" || command == "help" || command == "--help" || command == "-h" {
		fmt.Fprint(opts.Stdout, usageText)
		if command == "" {
			return 2
		}
		return 0
	}
	if global.format != "" && command != "import" && command != "export" {
		format = global.format
	}
	cfg, err := resolveCLIConfig(global)
	if err != nil {
		fmt.Fprintf(opts.Stderr, "mkdocument: %v\n", err)
		return 1
	}
	var runErr error
	switch command {
	case "init":
		runErr = runInit(cfg, rest, opts, format)
	case "shell":
		runErr = runShell(cfg, rest, opts, format)
	case "exec":
		runErr = runExec(cfg, rest, opts, format)
	case "import":
		runErr = runImportCommand(cfg, rest, opts)
	case "export":
		runErr = runExportCommand(cfg, rest, opts)
	case "stats":
		runErr = runStats(cfg, rest, opts, format)
	case "doctor":
		runErr = runDoctor(cfg, rest, opts, format)
	case "explain":
		runErr = runExplain(cfg, rest, opts, format)
	case "index":
		runErr = runIndex(cfg, rest, opts, format)
	case "bench":
		runErr = runBench(cfg, rest, opts, format)
	case "backup":
		runErr = runBackup(cfg, rest, opts, format)
	case "restore":
		runErr = runRestore(cfg, rest, opts, format)
	case "pitr":
		runErr = runPITR(cfg, rest, opts, format)
	case "migrate":
		runErr = runMigrateCommand(cfg, rest, opts, format)
	default:
		fmt.Fprintf(opts.Stderr, "mkdocument: unknown subcommand %q\n", command)
		return 2
	}
	if runErr != nil {
		fmt.Fprintf(opts.Stderr, "mkdocument: %v\n", runErr)
		if core.IsKind(runErr, core.KindValidation) {
			return 1
		}
		return 1
	}
	return 0
}

const usageText = `mkdocument — embedded Go NoSQL engine CLI

usage: mkdocument [--data-dir DIR] [--config PATH] [--format table|json|extjson] <command> [flags]

commands:
  init                 create a data directory
  shell                interactive MQL REPL
  exec "<mql>"         one-shot MQL command
  import               import JSON / CSV / BSON (mongoexport/mongodump compatible)
  export               export JSON / CSV / BSON
  explain "<mql>"      show an explain plan
  stats                collection/engine/WAL statistics
  doctor               health/corruption checks + recovery recommendations
  index list|create|drop
  bench                run built-in document workload benchmark
  backup --out DIR [--include-indexes] [--incremental --base DIR]
  restore --from DIR --to DIR [--verify] [--force] [--rebuild-indexes]
  pitr --from BACKUP --to DIR --target <clusterTime>
  migrate --from-mongodump DIR [--to DIR]
`

type globalFlags struct {
	dataDir string
	config  string
	format  string
	uri     string
	quiet   bool
}

func extractGlobalFlags(args []string) (globalFlags, []string, error) {
	var g globalFlags
	var rest []string
	seenCommand := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, val, hasVal := splitFlagArg(a)
		if !seenCommand && !strings.HasPrefix(a, "-") {
			seenCommand = true
		} else if !seenCommand && a == "-" {
			seenCommand = true
		}
		switch name {
		case "data-dir":
			v, ni, err := flagValue(args, i, val, hasVal)
			if err != nil {
				return g, nil, err
			}
			g.dataDir = v
			i = ni
		case "config":
			v, ni, err := flagValue(args, i, val, hasVal)
			if err != nil {
				return g, nil, err
			}
			g.config = v
			i = ni
		case "format":
			if seenCommand {
				rest = append(rest, a)
				continue
			}
			v, ni, err := flagValue(args, i, val, hasVal)
			if err != nil {
				return g, nil, err
			}
			g.format = v
			i = ni
		case "uri":
			v, ni, err := flagValue(args, i, val, hasVal)
			if err != nil {
				return g, nil, err
			}
			g.uri = v
			i = ni
		case "quiet":
			g.quiet = true
		default:
			rest = append(rest, a)
		}
	}
	return g, rest, nil
}

func splitFlagArg(a string) (name, val string, hasVal bool) {
	if !strings.HasPrefix(a, "-") || a == "-" || a == "--" {
		return "", "", false
	}
	s := strings.TrimPrefix(strings.TrimPrefix(a, "-"), "-")
	if eq := strings.IndexByte(s, '='); eq >= 0 {
		return s[:eq], s[eq+1:], true
	}
	return s, "", false
}

func flagValue(args []string, i int, val string, hasVal bool) (string, int, error) {
	if hasVal {
		return val, i, nil
	}
	if i+1 >= len(args) {
		return "", i, core.Newf(core.KindValidation, "flag %s requires a value", args[i])
	}
	return args[i+1], i + 1, nil
}

func resolveCLIConfig(g globalFlags) (core.Config, error) {
	var cfg core.Config
	if g.config != "" {
		loaded, err := core.LoadConfig(g.config)
		if err != nil {
			return cfg, err
		}
		cfg = loaded
	} else {
		cfg = core.DefaultConfig()
		if err := core.ApplyConfigEnv(&cfg, func(k string) string { v, _ := os.LookupEnv(k); return v }); err != nil {
			return cfg, err
		}
	}
	if g.dataDir != "" {
		cfg.DataDir = g.dataDir
	}
	return cfg, nil
}

type flagSet struct {
	values map[string]string
	multi  map[string][]string
	bools  map[string]bool
	pos    []string
}

type flagSpec struct {
	aliases map[string]string
	bools   map[string]bool
}

func parseFlags(args []string, spec flagSpec) (*flagSet, error) {
	fs := &flagSet{values: map[string]string{}, multi: map[string][]string{}, bools: map[string]bool{}}
	isBool := func(name string) bool {
		name = canonicalFlag(name, spec)
		return spec.bools[name]
	}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			fs.pos = append(fs.pos, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(a, "-") || a == "-" {
			fs.pos = append(fs.pos, a)
			continue
		}
		name, val, hasVal := splitFlagArg(a)
		if name == "data-dir" || name == "config" || name == "uri" {
			v, ni, err := flagValue(args, i, val, hasVal)
			if err != nil {
				return nil, err
			}
			fs.values[name] = v
			i = ni
			continue
		}
		if name == "quiet" {
			fs.bools["quiet"] = true
			continue
		}
		canon := canonicalFlag(name, spec)
		if isBool(name) {
			if hasVal {
				fs.bools[canon] = val == "true" || val == "1"
			} else {
				fs.bools[canon] = true
			}
			continue
		}
		v, ni, err := flagValue(args, i, val, hasVal)
		if err != nil {
			return nil, err
		}
		fs.values[canon] = v
		fs.multi[canon] = append(fs.multi[canon], v)
		i = ni
	}
	return fs, nil
}

func canonicalFlag(name string, spec flagSpec) string {
	name = strings.ToLower(name)
	if c, ok := spec.aliases[name]; ok {
		return c
	}
	return name
}

func (f *flagSet) get(name string) string   { return f.values[name] }
func (f *flagSet) has(name string) bool     { return f.bools[name] }
func (f *flagSet) all(name string) []string { return f.multi[name] }

func runInit(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{bools: map[string]bool{"quiet": true}})
	if err != nil {
		return err
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	if strings.TrimSpace(dataDir) == "" {
		return core.Newf(core.KindValidation, "data directory is required")
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return core.Wrap(core.KindIO, err, "create data directory %s", dataDir)
	}
	if cat, cerr := doc.OpenCatalog(dataDir); cerr == nil {
		if derr := cat.CreateDatabase("default"); derr != nil && !core.IsKind(derr, core.KindConflict) {
			return derr
		}
	} else {
		return cerr
	}
	db, err := edge.OpenEmbedded(dataDir)
	if err != nil {
		return err
	}
	if err := db.Close(); err != nil {
		return err
	}
	cfg.DataDir = dataDir
	cfgPath := filepath.Join(dataDir, "mkdocument.json")
	if _, statErr := os.Stat(cfgPath); os.IsNotExist(statErr) {
		if raw, merr := core.MarshalConfig(cfg); merr == nil {
			_ = os.WriteFile(cfgPath, raw, 0o644)
		}
	}
	fmt.Fprintf(opts.Stdout, "initialized data directory %s\n", dataDir)
	return nil
}

func runShell(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"f": "format"},
		bools:   map[string]bool{"quiet": true},
	})
	if err != nil {
		return err
	}
	if v := fs.get("format"); v != "" {
		format = v
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	if fs.get("uri") != "" {
		return core.Newf(core.KindUnsupported, "--uri remote shells are not available in this build")
	}
	if format == "" {
		format = "table"
	}
	return RunREPLWithIO(dataDir, format, opts.Stdin, opts.Stdout, opts.Stderr)
}

func runExec(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"j": "json", "f": "format"},
		bools:   map[string]bool{"json": true, "quiet": true},
	})
	if err != nil {
		return err
	}
	stmt := strings.TrimSpace(strings.Join(fs.pos, " "))
	if stmt == "" {
		return core.Newf(core.KindValidation, "exec requires an MQL statement argument")
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	db, err := edge.OpenEmbedded(dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	if v := fs.get("format"); v != "" {
		format = v
	}
	if fs.has("json") {
		format = "json"
	}
	if format == "" {
		format = "json"
	}
	currentDB := ""
	return ExecuteMQL(context.Background(), db, dataDir, &currentDB, stmt, format, opts.Stdout)
}

func runImportCommand(cfg core.Config, args []string, opts Options) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{
			"c": "collection", "f": "file", "i": "file", "input": "file",
			"t": "type", "format": "type", "db": "db",
		},
		bools: map[string]bool{"drop": true, "quiet": true},
	})
	if err != nil {
		return err
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	if err := requireInitializedDir(dataDir); err != nil {
		return err
	}
	file := fs.get("file")
	collection := fs.get("collection")
	dbName := fs.get("db")
	if file == "" && len(fs.pos) > 0 {
		file = fs.pos[0]
	}
	if collection == "" && len(fs.pos) > 1 {
		collection = fs.pos[1]
	}
	if file == "" {
		return core.Newf(core.KindValidation, "import requires --file FILE")
	}
	if collection == "" {
		base := filepath.Base(file)
		base = strings.TrimSuffix(base, ".gz")
		for _, suffix := range []string{".json", ".csv", ".bson"} {
			if strings.HasSuffix(strings.ToLower(base), suffix) {
				base = base[:len(base)-len(suffix)]
				break
			}
		}
		collection = base
	}
	if strings.Contains(collection, ".") && dbName == "" {
		parts := strings.SplitN(collection, ".", 2)
		dbName, collection = parts[0], parts[1]
	}
	if dbName == "" {
		dbName = "default"
	}
	format := strings.ToLower(strings.TrimSpace(fs.get("type")))
	if format == "" {
		format = "auto"
	}
	migOpts := MigrateOptions{
		Source:     file,
		TargetDir:  dataDir,
		Format:     format,
		Database:   dbName,
		Collection: collection,
		Drop:       fs.has("drop"),
	}
	exists := false
	if cat, cerr := doc.OpenCatalog(dataDir); cerr == nil {
		if _, gerr := cat.GetCollection(dbName, collection); gerr == nil {
			exists = true
		}
	}
	if exists && !fs.has("drop") {
		// Append into an existing collection, preserving document values through
		// the embedded document layer (including indexes attached to the dump).
		items, _, _, lerr := loadMigrationSource(migOpts)
		if lerr != nil {
			return lerr
		}
		db, oerr := edge.OpenEmbedded(dataDir)
		if oerr != nil {
			return oerr
		}
		ctx := context.Background()
		inserted := 0
		createdIdx := 0
		for i := range items {
			targetDB := items[i].db
			if targetDB == "" {
				targetDB = dbName
			}
			targetColl := items[i].name
			if targetColl == "" {
				targetColl = collection
			}
			if len(items) == 1 {
				targetDB, targetColl = dbName, collection
			}
			coll := db.Collection(targetDB + "." + targetColl)
			for _, md := range items[i].docs {
				id, ierr := coll.InsertOne(ctx, md.doc)
				if ierr != nil {
					db.Close()
					return ierr
				}
				_ = id
				inserted++
			}
			for _, spec := range items[i].indexes {
				if isIDIndexSpec(spec) {
					continue
				}
				if ierr := coll.CreateIndex(ctx, spec); ierr != nil {
					if core.IsKind(ierr, core.KindDuplicateKey) {
						continue
					}
					db.Close()
					return ierr
				}
				createdIdx++
			}
		}
		if cerr := db.Close(); cerr != nil {
			return cerr
		}
		_ = createdIdx
		fmt.Fprintf(opts.Stdout, "imported %d document(s) into %s.%s\n", inserted, dbName, collection)
		return nil
	}
	report, err := RunMigrateWithReport(migOpts)
	if err != nil {
		return err
	}
	fmt.Fprintf(opts.Stdout, "imported %d document(s) into %s.%s\n", report.Documents, dbName, collection)
	return nil
}

func isIDIndexSpec(spec index.IndexSpec) bool {
	if len(spec.Keys) == 1 && spec.Keys[0].Path == "_id" {
		return true
	}
	// Migrate helpers may synthesize the implicit _id index; skip it here.
	return spec.Name == "_id_"
}

func runExportCommand(cfg core.Config, args []string, opts Options) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{
			"c": "collection", "f": "file", "o": "file", "out": "file", "output": "file",
			"t": "type", "format": "type",
		},
		bools: map[string]bool{"quiet": true},
	})
	if err != nil {
		return err
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	if err := requireInitializedDir(dataDir); err != nil {
		return err
	}
	collection := fs.get("collection")
	file := fs.get("file")
	if collection == "" && len(fs.pos) > 0 {
		collection = fs.pos[0]
	}
	if file == "" && len(fs.pos) > 1 {
		file = fs.pos[1]
	}
	if collection == "" {
		return core.Newf(core.KindValidation, "export requires --collection NAME")
	}
	dbName := "default"
	if strings.Contains(collection, ".") {
		parts := strings.SplitN(collection, ".", 2)
		dbName, collection = parts[0], parts[1]
	}
	if err := core.ValidateNamespace(dbName, collection); err != nil {
		return err
	}
	format := strings.ToLower(strings.TrimSpace(fs.get("type")))
	if format == "" || format == "auto" {
		format = formatFromExtension(file)
	}
	if format == "" {
		format = "json"
	}
	db, err := edge.OpenEmbedded(dataDir)
	if err != nil {
		return err
	}
	coll := db.Collection(dbName + "." + collection)
	cursor, err := coll.Find(context.Background(), "{}")
	if err != nil {
		db.Close()
		return err
	}
	var docs []core.Document
	for {
		d, ok, err := cursor.Next(context.Background())
		if err != nil {
			cursor.Close()
			db.Close()
			return err
		}
		if !ok {
			break
		}
		docs = append(docs, d)
	}
	_ = cursor.Close()
	if err := db.Close(); err != nil {
		return err
	}
	var raw []byte
	switch format {
	case "json", "jsonl", "extjson", "mongoexport":
		raw, err = exportJSONBytes(docs)
	case "csv":
		fields := splitCSVFields(fs.get("fields"))
		raw, err = exportCSVBytes(docs, fields)
	case "bson":
		raw, err = exportBSONBytes(docs)
	default:
		err = core.Newf(core.KindUnsupported, "unsupported export format %q", format)
	}
	if err != nil {
		return err
	}
	if file == "" || file == "-" {
		_, err = opts.Stdout.Write(raw)
		return err
	}
	if err := os.WriteFile(file, raw, 0o644); err != nil {
		return core.Wrap(core.KindIO, err, "write export file")
	}
	return nil
}

func splitCSVFields(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func formatFromExtension(file string) string {
	lower := strings.ToLower(file)
	if strings.HasSuffix(lower, ".gz") {
		lower = strings.TrimSuffix(lower, ".gz")
	}
	switch {
	case strings.HasSuffix(lower, ".json"), strings.HasSuffix(lower, ".jsonl"):
		return "json"
	case strings.HasSuffix(lower, ".csv"):
		return "csv"
	case strings.HasSuffix(lower, ".bson"):
		return "bson"
	}
	return ""
}

func exportJSONBytes(docs []core.Document) ([]byte, error) {
	var buf bytes.Buffer
	for _, d := range docs {
		s, err := codec.ToExtendedJSON(d)
		if err != nil {
			return nil, err
		}
		buf.WriteString(s)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

func exportBSONBytes(docs []core.Document) ([]byte, error) {
	var buf bytes.Buffer
	for _, d := range docs {
		b, err := codec.EncodeBSON(d)
		if err != nil {
			return nil, err
		}
		buf.Write(b)
	}
	return buf.Bytes(), nil
}

func csvCellString(v core.Value) string {
	switch v.Kind {
	case core.KindNull:
		return ""
	case core.KindString:
		return v.Str
	case core.KindInt32:
		return strconv.FormatInt(int64(v.Int32), 10)
	case core.KindInt64:
		return strconv.FormatInt(v.Int64, 10)
	case core.KindDouble:
		return strconv.FormatFloat(v.Double, 'g', -1, 64)
	case core.KindBool:
		return strconv.FormatBool(v.Bool)
	default:
		return extJSONValueString(v)
	}
}

func exportCSVBytes(docs []core.Document, fields []string) ([]byte, error) {
	if len(fields) == 0 {
		seen := map[string]bool{}
		for _, d := range docs {
			for _, f := range d {
				if !seen[f.Key] {
					seen[f.Key] = true
					fields = append(fields, f.Key)
				}
			}
		}
	}
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	if err := w.Write(fields); err != nil {
		return nil, err
	}
	for _, d := range docs {
		row := make([]string, len(fields))
		for i, f := range fields {
			if v, ok := codec.Get(d, f); ok {
				row[i] = csvCellString(v)
			}
		}
		if err := w.Write(row); err != nil {
			return nil, err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func requireInitializedDir(dataDir string) error {
	if strings.TrimSpace(dataDir) == "" {
		return core.Newf(core.KindValidation, "data directory is required")
	}
	fi, err := os.Stat(dataDir)
	if err != nil {
		return core.Wrap(core.KindIO, err, "data directory %s", dataDir)
	}
	if !fi.IsDir() {
		return core.Newf(core.KindValidation, "data directory %s is not a directory", dataDir)
	}
	if _, err := os.Stat(filepath.Join(dataDir, "catalog.json")); err != nil {
		return core.Wrap(core.KindIO, err, "data directory %s is not initialized (run mkdocument init)", dataDir)
	}
	return nil
}

type collectionStat struct {
	Name      string   `json:"name"`
	Documents uint64   `json:"documents"`
	Indexes   []string `json:"indexes,omitempty"`
}

func runStats(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"c": "collection", "f": "format"},
		bools:   map[string]bool{"quiet": true},
	})
	if err != nil {
		return err
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	if err := requireInitializedDir(dataDir); err != nil {
		return err
	}
	if v := fs.get("format"); v != "" {
		format = v
	}
	if fs.get("collection") == "" && len(fs.pos) > 0 {
		fs.values["collection"] = fs.pos[0]
	}
	filter := fs.get("collection")
	if filter != "" && !strings.Contains(filter, ".") {
		filter = "default." + filter
	}
	cat, err := doc.OpenCatalog(dataDir)
	if err != nil {
		return err
	}
	db, err := edge.OpenEmbedded(dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	stats := struct {
		DataDir     string           `json:"data_dir"`
		Epoch       uint64           `json:"catalog_epoch"`
		Collections []collectionStat `json:"collections"`
		Documents   uint64           `json:"documents"`
		DiskBytes   int64            `json:"disk_bytes"`
		WALBytes    int64            `json:"wal_bytes"`
	}{DataDir: dataDir, Epoch: cat.GlobalEpoch()}
	ctx := context.Background()
	for _, entry := range cat.Collections() {
		qualified := entry.Database + "." + entry.Name
		if filter != "" && qualified != filter {
			continue
		}
		coll := db.Collection(qualified)
		cursor, err := coll.Find(ctx, "{}")
		if err != nil {
			return err
		}
		var n uint64
		for {
			_, ok, err := cursor.Next(ctx)
			if err != nil {
				cursor.Close()
				return err
			}
			if !ok {
				break
			}
			n++
		}
		cursor.Close()
		cs := collectionStat{Name: qualified, Documents: n}
		if idxs, ierr := coll.ListIndexes(ctx); ierr == nil {
			for _, idx := range idxs {
				cs.Indexes = append(cs.Indexes, idx.Name)
			}
			sort.Strings(cs.Indexes)
		}
		stats.Collections = append(stats.Collections, cs)
		stats.Documents += n
	}
	sort.Slice(stats.Collections, func(i, j int) bool { return stats.Collections[i].Name < stats.Collections[j].Name })
	stats.DiskBytes = dirSizeExcluding(dataDir, func(rel string, isDir bool) bool {
		return isDir && (filepath.Base(rel) == "wal" || filepath.Base(rel) == ".embedded")
	})
	stats.WALBytes = dirSizeIncluding(dataDir, func(rel string, isDir bool) bool {
		if isDir {
			base := filepath.Base(rel)
			return base == "wal" || base == ".embedded"
		}
		return false
	})
	if format == "json" || format == "extjson" {
		enc := json.NewEncoder(opts.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(stats)
	}
	fmt.Fprintf(opts.Stdout, "data_dir: %s\n", stats.DataDir)
	fmt.Fprintf(opts.Stdout, "catalog_epoch: %d\n", stats.Epoch)
	fmt.Fprintf(opts.Stdout, "collections: %d\n", len(stats.Collections))
	fmt.Fprintf(opts.Stdout, "documents: %d\n", stats.Documents)
	fmt.Fprintf(opts.Stdout, "disk_bytes: %d\n", stats.DiskBytes)
	fmt.Fprintf(opts.Stdout, "wal_bytes: %d\n", stats.WALBytes)
	for _, cs := range stats.Collections {
		fmt.Fprintf(opts.Stdout, "collection %s: docs=%d indexes=%s\n", cs.Name, cs.Documents, strings.Join(cs.Indexes, ","))
	}
	return nil
}

func dirSizeExcluding(root string, skipDir func(rel string, isDir bool) bool) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		if d.IsDir() {
			if rel != "." && skipDir(rel, true) {
				return filepath.SkipDir
			}
			return nil
		}
		if fi, err := d.Info(); err == nil {
			total += fi.Size()
		}
		return nil
	})
	return total
}

func dirSizeIncluding(root string, match func(rel string, isDir bool) bool) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		if d.IsDir() {
			if rel != "." && match(rel, true) {
				total += dirSizeNoFilter(path)
				return filepath.SkipDir
			}
			return nil
		}
		return nil
	})
	return total
}

func dirSizeNoFilter(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, err := d.Info(); err == nil {
			total += fi.Size()
		}
		return nil
	})
	return total
}

type doctorIssue struct {
	Check          string `json:"check"`
	Message        string `json:"message"`
	Recommendation string `json:"recommendation"`
}

func runDoctor(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"f": "format"},
		bools:   map[string]bool{"quiet": true},
	})
	if err != nil {
		return err
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	if v := fs.get("format"); v != "" {
		format = v
	}
	var issues []doctorIssue
	add := func(check, rec, msg string, args ...any) {
		issues = append(issues, doctorIssue{
			Check:          check,
			Message:        fmt.Sprintf(msg, args...),
			Recommendation: rec,
		})
	}
	const recRestore = "restore the latest backup and run PITR if newer WAL is available; never ignore corruption"
	const recRebuild = "rebuild indexes from authoritative documents (`mkdocument restore --rebuild-indexes` or reopen after repair)"
	const recWAL = "replay WAL from the last checkpoint; if the WAL was compacted past the corruption, restore the latest backup + PITR"
	if strings.TrimSpace(dataDir) == "" {
		add("data-dir", "pass --data-dir DIR pointing at an initialized mkdocument data directory", "data directory is required")
	} else if fi, err := os.Stat(dataDir); err != nil {
		add("data-dir", "create the directory with `mkdocument init --data-dir DIR` or restore a backup into it", "data directory %s: %v", dataDir, err)
	} else if !fi.IsDir() {
		add("data-dir", "pass --data-dir DIR pointing at an initialized mkdocument data directory", "data directory %s is not a directory", dataDir)
	} else {
		catPath := filepath.Join(dataDir, "catalog.json")
		if raw, err := os.ReadFile(catPath); err != nil {
			add("catalog", recRestore, "catalog.json: %v", err)
		} else if !json.Valid(raw) {
			add("catalog", recRestore, "catalog.json is not valid JSON")
		} else if cat, err := doc.OpenCatalog(dataDir); err != nil {
			add("catalog", recRestore, "catalog is corrupt or unreadable: %v", err)
		} else {
			for _, entry := range cat.Collections() {
				qualified := entry.Database + "." + entry.Name
				collDir := filepath.Join(dataDir, entry.Database, entry.Name)
				manifest, merr := storage.LoadManifest(collDir)
				if merr != nil {
					add("manifest", recRestore, "collection %s: manifest corrupt: %v", qualified, merr)
					continue
				}
				if manifest == nil {
					add("manifest", recRestore, "collection %s: manifest missing", qualified)
					continue
				}
				if manifest.FormatVersion < storage.ManifestPrevFormatVersion || manifest.FormatVersion > storage.ManifestFormatVersion {
					add("manifest", "upgrade or roll back with a reader that understands this format version", "collection %s: unsupported manifest format version %d", qualified, manifest.FormatVersion)
				}
				for _, f := range manifest.Files {
					rel := f.Path
					if rel == "" {
						rel = f.Name
					}
					if rel == "" {
						continue
					}
					p := filepath.Join(collDir, filepath.FromSlash(rel))
					fi, statErr := os.Stat(p)
					if statErr != nil {
						add("manifest", recRestore, "collection %s: missing file %s", qualified, rel)
						continue
					}
					if f.SizeBytes > 0 && fi.Size() != f.SizeBytes {
						add("manifest", recRestore, "collection %s: file %s size %d != manifest %d", qualified, rel, fi.Size(), f.SizeBytes)
					}
					if f.Checksum != 0 {
						raw, rerr := os.ReadFile(p)
						if rerr != nil {
							add("manifest", recRestore, "collection %s: read file %s: %v", qualified, rel, rerr)
						} else if storage.Checksum(raw) != f.Checksum {
							add("checksum", recRestore, "collection %s: file %s checksum mismatch", qualified, rel)
						}
					}
				}
				verifyCollectionFiles(collDir, qualified, add, recRestore)
				verifyCollectionIndexes(collDir, qualified, manifest, add, recRebuild)
			}
		}
		for _, walDir := range []string{
			filepath.Join(dataDir, storage.WALDirName),
			filepath.Join(dataDir, ".embedded", storage.WALDirName),
		} {
			checkWALTail(walDir, add, recWAL)
		}
		// Open the embedded engine only after on-disk checks so doctor does not
		// repair a torn WAL tail or rebuild a corrupt index before reporting it.
		if len(issues) == 0 {
			if db, derr := edge.OpenEmbedded(dataDir); derr != nil {
				add("engine", recRestore, "embedded engine open failed: %v", derr)
			} else {
				ctx := context.Background()
				cat2, cerr := doc.OpenCatalog(dataDir)
				if cerr == nil {
					for _, entry := range cat2.Collections() {
						coll := db.Collection(entry.Database + "." + entry.Name)
						cursor, ferr := coll.Find(ctx, "{}")
						if ferr != nil {
							add("read", recRestore, "collection %s.%s: read failed: %v", entry.Database, entry.Name, ferr)
							continue
						}
						for {
							_, ok, nerr := cursor.Next(ctx)
							if nerr != nil {
								add("read", recRestore, "collection %s.%s: document read failed: %v", entry.Database, entry.Name, nerr)
								break
							}
							if !ok {
								break
							}
						}
						cursor.Close()
					}
				}
				if cerr := db.Close(); cerr != nil {
					add("engine", recRestore, "embedded close failed: %v", cerr)
				}
			}
		}
	}
	recs := uniqueRecommendations(issues)
	plain := make([]string, 0, len(issues))
	for _, issue := range issues {
		plain = append(plain, issue.Message)
	}
	report := struct {
		OK              bool          `json:"ok"`
		DataDir         string        `json:"data_dir"`
		Issues          []string      `json:"issues,omitempty"`
		Findings        []doctorIssue `json:"findings,omitempty"`
		Recommendations []string      `json:"recommendations,omitempty"`
	}{OK: len(issues) == 0, DataDir: dataDir, Issues: plain, Findings: issues, Recommendations: recs}
	if format == "json" || format == "extjson" {
		enc := json.NewEncoder(opts.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else if report.OK {
		fmt.Fprintf(opts.Stdout, "doctor: OK (%s)\n", dataDir)
	} else {
		fmt.Fprintf(opts.Stdout, "doctor: %d issue(s) found in %s\n", len(issues), dataDir)
		for _, issue := range issues {
			fmt.Fprintf(opts.Stdout, "- %s\n", issue.Message)
			if issue.Recommendation != "" {
				fmt.Fprintf(opts.Stdout, "  recommendation: %s\n", issue.Recommendation)
			}
		}
	}
	if !report.OK {
		return core.Newf(core.KindCorrupt, "doctor found %d issue(s)", len(issues))
	}
	return nil
}

func uniqueRecommendations(issues []doctorIssue) []string {
	seen := map[string]bool{}
	var out []string
	for _, issue := range issues {
		if issue.Recommendation == "" || seen[issue.Recommendation] {
			continue
		}
		seen[issue.Recommendation] = true
		out = append(out, issue.Recommendation)
	}
	return out
}

func verifyCollectionFiles(collDir, qualified string, add func(check, rec, msg string, args ...any), recRestore string) {
	entries, err := os.ReadDir(collDir)
	if err != nil {
		if !os.IsNotExist(err) {
			add("files", recRestore, "collection %s: read directory: %v", qualified, err)
		}
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, "hot-") || !strings.HasSuffix(name, ".dat") {
			continue
		}
		datPath := filepath.Join(collDir, name)
		crcPath := strings.TrimSuffix(datPath, ".dat") + ".crc"
		if err := verifyHotCRC(datPath, crcPath); err != nil {
			add("checksum", recRestore, "collection %s: %s: %v", qualified, name, err)
		}
	}
}

func verifyHotCRC(datPath, crcPath string) error {
	dat, err := os.ReadFile(datPath)
	if err != nil {
		return err
	}
	crc, err := os.ReadFile(crcPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	page := storage.PageSize
	if page <= 0 {
		page = 4096
	}
	pages := (len(dat) + page - 1) / page
	if len(crc) < pages*4 {
		return fmt.Errorf("CRC sidecar truncated (%d bytes for %d pages)", len(crc), pages)
	}
	for i := 0; i < pages; i++ {
		start := i * page
		end := start + page
		if end > len(dat) {
			end = len(dat)
		}
		want := binary.LittleEndian.Uint32(crc[i*4 : i*4+4])
		got := storage.Checksum(dat[start:end])
		if want != got {
			return fmt.Errorf("page %d checksum mismatch", i)
		}
	}
	return nil
}

func verifyCollectionIndexes(collDir, qualified string, manifest *storage.Manifest, add func(check, rec, msg string, args ...any), recRebuild string) {
	if manifest == nil {
		return
	}
	var specs []index.IndexSpec
	if len(manifest.IndexSpecs) > 0 {
		if err := json.Unmarshal(manifest.IndexSpecs, &specs); err != nil {
			add("index", recRebuild, "collection %s: index catalog corrupt: %v", qualified, err)
			return
		}
	}
	for _, spec := range specs {
		idxPath := index.IndexFilePath(collDir, spec.Name)
		if _, err := os.Stat(idxPath); err == nil {
			if _, verr := index.VerifyOrRebuild(spec, idxPath, nil); verr != nil {
				add("index", recRebuild, "collection %s: index %s corrupt: %v", qualified, spec.Name, verr)
			}
		}
		h := fnv.New32a()
		_, _ = h.Write([]byte(spec.Name))
		snapPath := filepath.Join(collDir, "index", fmt.Sprintf("%08x.snapshot", h.Sum32()))
		if raw, err := os.ReadFile(snapPath); err == nil {
			if err := verifyIndexSnapshot(raw); err != nil {
				add("index", recRebuild, "collection %s: index %s snapshot corrupt: %v", qualified, spec.Name, err)
			}
		}
	}
	indexDir := filepath.Join(collDir, "index")
	entries, err := os.ReadDir(indexDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		path := filepath.Join(indexDir, name)
		switch {
		case strings.HasSuffix(name, ".idx"):
			if _, err := index.ReadIndexFile(path); err != nil {
				add("index", recRebuild, "collection %s: index file %s corrupt: %v", qualified, name, err)
			}
		case strings.HasSuffix(name, ".snapshot"):
			raw, rerr := os.ReadFile(path)
			if rerr != nil {
				add("index", recRebuild, "collection %s: index snapshot %s unreadable: %v", qualified, name, rerr)
				continue
			}
			if err := verifyIndexSnapshot(raw); err != nil {
				add("index", recRebuild, "collection %s: index snapshot %s corrupt: %v", qualified, name, err)
			}
		}
	}
}

func verifyIndexSnapshot(raw []byte) error {
	var env struct {
		Checksum uint32          `json:"Checksum"`
		Data     json.RawMessage `json:"Data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return err
	}
	if len(env.Data) == 0 {
		return fmt.Errorf("snapshot payload is empty")
	}
	if storage.Checksum(env.Data) != env.Checksum {
		return fmt.Errorf("snapshot checksum mismatch")
	}
	return nil
}

func checkWALTail(walDir string, add func(check, rec, msg string, args ...any), recWAL string) {
	ids, err := wal.ListSegments(walDir)
	if err != nil {
		add("wal", recWAL, "WAL directory %s: %v", walDir, err)
		return
	}
	if len(ids) == 0 {
		return
	}
	for i, id := range ids {
		if i > 0 && id != ids[i-1]+1 {
			add("wal", recWAL, "WAL %s: nonconsecutive segments", walDir)
			return
		}
		path := filepath.Join(walDir, fmt.Sprintf("wal.%06d", id))
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			add("wal", recWAL, "WAL segment %s: %v", path, rerr)
			continue
		}
		if err := scanWALSegmentReadOnly(raw, uint64(id), i == len(ids)-1); err != nil {
			add("wal", recWAL, "WAL %s: %v", path, err)
		}
	}
}

func scanWALSegmentReadOnly(raw []byte, id uint64, last bool) error {
	const headerSize = 32
	if len(raw) < headerSize {
		return fmt.Errorf("truncated WAL segment %d header", id)
	}
	if string(raw[:8]) != "MKDWAL01" {
		return fmt.Errorf("invalid WAL segment %d header", id)
	}
	if binary.LittleEndian.Uint32(raw[8:12]) != 1 || binary.LittleEndian.Uint64(raw[12:20]) != id {
		return fmt.Errorf("invalid WAL segment %d header", id)
	}
	if storage.Checksum(raw[:28]) != binary.LittleEndian.Uint32(raw[28:32]) {
		return fmt.Errorf("WAL segment %d header checksum mismatch", id)
	}
	off := headerSize
	for off < len(raw) {
		rec, err := wal.DecodeFrame(raw[off:])
		if err != nil {
			return err
		}
		if rec == nil {
			if !last {
				return fmt.Errorf("incomplete frame in sealed WAL segment %d", id)
			}
			return fmt.Errorf("torn WAL tail (%d trailing bytes)", len(raw)-off)
		}
		n, nerr := wal.FrameTotalSize(raw[off:])
		if nerr != nil {
			return nerr
		}
		if n <= 0 {
			return fmt.Errorf("torn WAL tail (%d trailing bytes)", len(raw)-off)
		}
		off += n
	}
	return nil
}

type emptyStatsCatalog struct{}

func (emptyStatsCatalog) CollectionStats(string) (query.CollectionStats, bool) {
	return query.CollectionStats{}, false
}

func runExplain(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"f": "format"},
		bools:   map[string]bool{"json": true, "quiet": true},
	})
	if err != nil {
		return err
	}
	if v := fs.get("format"); v != "" {
		format = v
	}
	if fs.has("json") {
		format = "json"
	}
	stmt := strings.TrimSpace(strings.Join(fs.pos, " "))
	if stmt == "" {
		return core.Newf(core.KindValidation, "explain requires an MQL command argument")
	}
	cmdJSON := stmt
	if strings.HasPrefix(stmt, "db.") {
		openParen := strings.Index(stmt, "(")
		closeParen := strings.LastIndex(stmt, ")")
		if openParen < 0 || closeParen < openParen {
			return core.Newf(core.KindValidation, "invalid MQL statement %q", stmt)
		}
		head := strings.TrimSpace(stmt[:openParen])
		lastDot := strings.LastIndex(head, ".")
		if lastDot < len("db.")-1 {
			return core.Newf(core.KindValidation, "invalid MQL statement %q", stmt)
		}
		coll := head[len("db."):lastDot]
		method := strings.ToLower(head[lastDot+1:])
		rawArgs := stmt[openParen+1 : closeParen]
		switch method {
		case "find", "findone":
			filterRaw := "{}"
			if a := splitTopLevelArgs(rawArgs); len(a) >= 1 && strings.TrimSpace(a[0]) != "" {
				filterRaw, err = parseFilterRaw(a[0])
				if err != nil {
					return err
				}
			}
			cmdJSON = fmt.Sprintf(`{"find":%q,"filter":%s}`, coll, filterRaw)
		case "aggregate":
			argsList := splitTopLevelArgs(rawArgs)
			if len(argsList) < 1 {
				return core.Newf(core.KindValidation, "aggregate requires a pipeline")
			}
			pipelineRaw := strings.TrimSpace(argsList[0])
			if alt, ok := looseJSToJSON(pipelineRaw); ok {
				pipelineRaw = alt
			}
			cmdJSON = fmt.Sprintf(`{"aggregate":%q,"pipeline":%s,"cursor":{}}`, coll, pipelineRaw)
		default:
			return core.Newf(core.KindUnsupported, "explain does not support %s", method)
		}
	}
	plan, err := query.ParseFind(cmdJSON)
	if err != nil {
		plan, err = query.ParseAggregate(cmdJSON)
	}
	if err != nil {
		return err
	}
	explain, err := query.BuildExplain(&plan, emptyStatsCatalog{}, nil, nil)
	if err != nil {
		return err
	}
	if format == "json" || format == "extjson" {
		raw, err := explain.JSONIndented()
		if err != nil {
			return err
		}
		_, err = opts.Stdout.Write(append(raw, '\n'))
		return err
	}
	fmt.Fprint(opts.Stdout, explain.Text())
	return nil
}

func runIndex(cfg core.Config, args []string, opts Options, format string) error {
	if len(args) == 0 {
		return core.Newf(core.KindValidation, "index requires a subcommand: list, create, or drop")
	}
	action := args[0]
	fs, err := parseFlags(args[1:], flagSpec{
		aliases: map[string]string{"c": "collection", "f": "field", "n": "name", "d": "drop"},
		bools:   map[string]bool{"unique": true, "sparse": true, "hidden": true},
	})
	if err != nil {
		return err
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	if v := fs.get("drop"); v != "" {
		fs.values["name"] = v
	}
	collection := fs.get("collection")
	if collection == "" && len(fs.pos) > 0 {
		collection = fs.pos[0]
		if len(fs.pos) > 1 && fs.get("name") == "" {
			fs.values["name"] = fs.pos[1]
		}
	}
	if collection == "" {
		return core.Newf(core.KindValidation, "index %s requires --collection", action)
	}
	dbName := "default"
	collName := collection
	if strings.Contains(collection, ".") {
		parts := strings.SplitN(collection, ".", 2)
		dbName, collName = parts[0], parts[1]
	}
	db, err := edge.OpenEmbedded(dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	ctx := context.Background()
	coll := db.Collection(dbName + "." + collName)
	switch action {
	case "list":
		specs, err := coll.ListIndexes(ctx)
		if err != nil {
			return err
		}
		enc := json.NewEncoder(opts.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(specs)
	case "create":
		var fields []index.IndexField
		for _, raw := range fs.all("field") {
			for _, part := range strings.Split(raw, ",") {
				part = strings.TrimSpace(part)
				if part == "" {
					continue
				}
				path := part
				dir := index.Asc
				if i := strings.LastIndexAny(part, ": "); i > 0 {
					suffix := strings.ToLower(strings.TrimSpace(part[i+1:]))
					if suffix == "desc" || suffix == "-1" {
						dir = index.Desc
						path = strings.TrimSpace(part[:i])
					} else if suffix == "asc" || suffix == "1" {
						path = strings.TrimSpace(part[:i])
					}
				}
				fields = append(fields, index.IndexField{Path: path, Dir: dir})
			}
		}
		if len(fields) == 0 && len(fs.pos) > 1 {
			fields = append(fields, index.IndexField{Path: fs.pos[1], Dir: index.Asc})
		}
		if len(fields) == 0 {
			return core.Newf(core.KindValidation, "index create requires --field PATH[:asc|desc]")
		}
		name := fs.get("name")
		if name == "" {
			parts := make([]string, len(fields))
			for i, f := range fields {
				d := "1"
				if f.Dir == index.Desc {
					d = "-1"
				}
				parts[i] = f.Path + "_" + d
			}
			name = strings.Join(parts, "_")
		}
		spec := index.IndexSpec{
			Name:   name,
			Keys:   fields,
			Kind:   index.KindBTree,
			Unique: fs.has("unique"),
			Sparse: fs.has("sparse"),
			Hidden: fs.has("hidden"),
		}
		if ttl := fs.get("ttl"); ttl != "" {
			n, perr := strconv.ParseInt(ttl, 10, 64)
			if perr != nil || n < 0 {
				return core.Newf(core.KindValidation, "invalid ttl %q", ttl)
			}
			spec.ExpireAfterSecs = &n
		}
		if pf := fs.get("partial"); pf != "" {
			filterRaw, perr := parseFilterRaw(pf)
			if perr != nil {
				return perr
			}
			spec.PartialFilter = filterRaw
		}
		if err := coll.CreateIndex(ctx, spec); err != nil {
			return err
		}
		fmt.Fprintf(opts.Stdout, "created index %s on %s.%s\n", spec.Name, dbName, collName)
		return nil
	case "drop":
		name := fs.get("name")
		if name == "" {
			return core.Newf(core.KindValidation, "index drop requires --name NAME")
		}
		if err := coll.DropIndex(ctx, name); err != nil {
			return err
		}
		fmt.Fprintf(opts.Stdout, "dropped index %s on %s.%s\n", name, dbName, collName)
		return nil
	default:
		return core.Newf(core.KindValidation, "unknown index subcommand %q (want list|create|drop)", action)
	}
}

func runBench(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"f": "format", "n": "docs"},
		bools:   map[string]bool{"quiet": true},
	})
	if err != nil {
		return err
	}
	if v := fs.get("format"); v != "" {
		format = v
	}
	o := benchdoc.DefaultOptions()
	if v := fs.get("docs"); v != "" {
		n, perr := strconv.Atoi(v)
		if perr != nil || n <= 0 {
			return core.Newf(core.KindValidation, "invalid --docs %q", v)
		}
		o.N = n
	}
	if v := fs.get("rounds"); v != "" {
		n, perr := strconv.Atoi(v)
		if perr != nil || n <= 0 {
			return core.Newf(core.KindValidation, "invalid --rounds %q", v)
		}
		o.Rounds = n
	}
	if v := fs.get("updates"); v != "" {
		n, perr := strconv.Atoi(v)
		if perr != nil || n <= 0 {
			return core.Newf(core.KindValidation, "invalid --updates %q", v)
		}
		o.Updates = n
	}
	if v := fs.get("seed"); v != "" {
		n, perr := strconv.ParseInt(v, 10, 64)
		if perr != nil {
			return core.Newf(core.KindValidation, "invalid --seed %q", v)
		}
		o.Seed = n
	}
	report, err := benchdoc.RunDocWorkloads(o)
	if err != nil {
		return err
	}
	if format == "json" || format == "extjson" {
		enc := json.NewEncoder(opts.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	for _, res := range report.Results {
		status := "PASS"
		if !res.Passed {
			status = "FAIL"
		}
		fmt.Fprintf(opts.Stdout, "%s %s n=%d\n", res.Name, status, res.N)
		keys := make([]string, 0, len(res.Metrics))
		for k := range res.Metrics {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(opts.Stdout, "  %s=%g\n", k, res.Metrics[k])
		}
		if !res.Passed {
			return core.Newf(core.KindInternal, "benchmark workload %s failed", res.Name)
		}
	}
	return nil
}

func parseBackupKey(fs *flagSet) ([]byte, error) {
	if path := fs.get("key-file"); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, core.Wrap(core.KindIO, err, "read backup key file")
		}
		return bytes.TrimSpace(raw), nil
	}
	raw := strings.TrimSpace(fs.get("key"))
	if raw == "" {
		return nil, nil
	}
	if decoded, err := hex.DecodeString(raw); err == nil && len(decoded) > 0 {
		return decoded, nil
	}
	return []byte(raw), nil
}

func runBackup(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"o": "out", "f": "format"},
		bools:   map[string]bool{"include-indexes": true, "incremental": true, "quiet": true},
	})
	if err != nil {
		return err
	}
	dataDir := cfg.DataDir
	if v := fs.get("data-dir"); v != "" {
		dataDir = v
	}
	if err := requireInitializedDir(dataDir); err != nil {
		return err
	}
	out := fs.get("out")
	if out == "" && len(fs.pos) > 0 {
		out = fs.pos[0]
	}
	if out == "" {
		return core.Newf(core.KindValidation, "backup requires --out DIR")
	}
	key, err := parseBackupKey(fs)
	if err != nil {
		return err
	}
	createOpts := backup.CreateOptions{
		IncludeIndexes: fs.has("include-indexes"),
		Incremental:    fs.has("incremental"),
		BaseBackupDir:  fs.get("base"),
		Key:            key,
	}
	if createOpts.Incremental && createOpts.BaseBackupDir == "" {
		return core.Newf(core.KindValidation, "incremental backup requires --base DIR")
	}
	m, err := backup.CreateWithOptions(dataDir, out, createOpts)
	if err != nil {
		return err
	}
	if err := backup.Verify(out); err != nil {
		return err
	}
	if v := fs.get("format"); v != "" {
		format = v
	}
	if format == "json" || format == "extjson" {
		enc := json.NewEncoder(opts.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(struct {
			BackupID       string `json:"backup_id"`
			ClusterTime    uint64 `json:"cluster_time"`
			CheckpointLSN  uint64 `json:"checkpoint_lsn"`
			Files          int    `json:"files"`
			IncludeIndexes bool   `json:"include_indexes"`
			Out            string `json:"out"`
		}{m.BackupID, m.ClusterTime, uint64(m.CheckpointLSN), len(m.Files), m.IncludeIndexes, out})
	}
	fmt.Fprintf(opts.Stdout, "backup %s written to %s (cluster_time=%d checkpoint_lsn=%d files=%d)\n",
		m.BackupID, out, m.ClusterTime, m.CheckpointLSN, len(m.Files))
	return nil
}

func restoreTargetDir(cfg core.Config, fs *flagSet) string {
	if v := fs.get("to"); v != "" {
		return v
	}
	if v := fs.get("data-dir"); v != "" {
		return v
	}
	return cfg.DataDir
}

func runRestore(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"f": "from"},
		bools:   map[string]bool{"verify": true, "force": true, "rebuild-indexes": true, "quiet": true},
	})
	if err != nil {
		return err
	}
	from := fs.get("from")
	if from == "" && len(fs.pos) > 0 {
		from = fs.pos[0]
	}
	if from == "" {
		return core.Newf(core.KindValidation, "restore requires --from DIR")
	}
	to := restoreTargetDir(cfg, fs)
	if strings.TrimSpace(to) == "" {
		return core.Newf(core.KindValidation, "restore requires --to DIR")
	}
	key, err := parseBackupKey(fs)
	if err != nil {
		return err
	}
	if fs.has("verify") {
		if err := backup.Verify(from); err != nil {
			return err
		}
	}
	err = backup.RestoreWithOptions(from, to, backup.RestoreOptions{
		Force:          fs.has("force"),
		Key:            key,
		RebuildIndexes: fs.has("rebuild-indexes"),
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(opts.Stdout, "restored backup %s into %s\n", from, to)
	return nil
}

func runPITR(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{"f": "from"},
		bools:   map[string]bool{"force": true, "rebuild-indexes": true, "quiet": true},
	})
	if err != nil {
		return err
	}
	from := fs.get("from")
	if from == "" && len(fs.pos) > 0 {
		from = fs.pos[0]
	}
	if from == "" {
		return core.Newf(core.KindValidation, "pitr requires --from BACKUP")
	}
	to := restoreTargetDir(cfg, fs)
	if strings.TrimSpace(to) == "" {
		return core.Newf(core.KindValidation, "pitr requires --to DIR")
	}
	targetRaw := fs.get("target")
	if targetRaw == "" {
		return core.Newf(core.KindValidation, "pitr requires --target <clusterTime>")
	}
	target, err := strconv.ParseUint(targetRaw, 10, 64)
	if err != nil {
		return core.Newf(core.KindValidation, "invalid --target %q", targetRaw)
	}
	key, err := parseBackupKey(fs)
	if err != nil {
		return err
	}
	err = backup.PointInTimeFrom(from, to, target, backup.PointInTimeOptions{
		RestoreOptions: backup.RestoreOptions{
			Force:          fs.has("force"),
			Key:            key,
			RebuildIndexes: fs.has("rebuild-indexes"),
		},
		WALDir:    fs.get("wal"),
		OplogFile: fs.get("oplog"),
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(opts.Stdout, "pitr restored %s into %s at cluster time %d\n", from, to, target)
	return nil
}

func runMigrateCommand(cfg core.Config, args []string, opts Options, format string) error {
	fs, err := parseFlags(args, flagSpec{
		aliases: map[string]string{
			"from-mongodump": "from-mongodump",
			"from":           "from",
			"f":              "from",
			"t":              "type",
		},
		bools: map[string]bool{"drop": true, "quiet": true, "json": true},
	})
	if err != nil {
		return err
	}
	source := fs.get("from-mongodump")
	migFormat := "mongodump"
	if source == "" {
		source = fs.get("from")
		migFormat = strings.ToLower(strings.TrimSpace(fs.get("type")))
	}
	if source == "" && len(fs.pos) > 0 {
		source = fs.pos[0]
	}
	if source == "" {
		return core.Newf(core.KindValidation, "migrate requires --from-mongodump DIR or --from PATH")
	}
	if fs.get("from-mongodump") != "" {
		migFormat = "mongodump"
	}
	target := fs.get("to")
	if target == "" {
		if v := fs.get("data-dir"); v != "" {
			target = v
		} else {
			target = cfg.DataDir
		}
	}
	if strings.TrimSpace(target) == "" {
		return core.Newf(core.KindValidation, "migrate requires --to DIR")
	}
	report, err := RunMigrateWithReport(MigrateOptions{
		Source:     source,
		TargetDir:  target,
		Format:     migFormat,
		Database:   fs.get("db"),
		Collection: fs.get("collection"),
		Drop:       fs.has("drop"),
	})
	if err != nil {
		return err
	}
	if v := fs.get("format"); v != "" {
		format = v
	}
	if fs.has("json") {
		format = "json"
	}
	if format == "json" || format == "extjson" {
		enc := json.NewEncoder(opts.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	fmt.Fprint(opts.Stdout, report.String())
	return nil
}
