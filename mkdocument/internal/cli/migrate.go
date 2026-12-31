package cli

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// Migration tooling for MongoDB dumps (task M2-19, audit G16).
//
// Supported inputs:
//   - mongodump BSON directory output: <dump>/<db>/<collection>.bson (+ optional
//     <collection>.metadata.json with collection options, validator, indexes)
//     including multiple databases/collections and gzip-compressed (.gz) files.
//   - Single .bson stream files with optional sibling .metadata.json.
//   - mongoexport JSON (one document per line or a JSON array) and CSV (header
//     row); canonical/extended JSON preserves BSON value types on round-trip.
//
// Unsupported MongoDB features (the proprietary .archive format, capped
// collections, encrypted fields, non-$jsonSchema validators, unknown index key
// types) return a clear core.KindUnsupported error.

// MigrateOptions configures RunMigrate.
type MigrateOptions struct {
	Source     string
	TargetDir  string
	Format     string // "mongodump" | "mongoexport" | "json" | "csv" | "bson" | auto
	Database   string
	Drop       bool
	Collection string // target collection for single-file exports (default derived from filename)
}

// MigrateReport is the fidelity report produced by RunMigrateWithReport.
type MigrateReport struct {
	Format      string             `json:"format"`
	Source      string             `json:"source"`
	Documents   int                `json:"documents"`
	Indexes     int                `json:"indexes"`
	Collections []CollectionReport `json:"collections"`
	Notes       []string           `json:"notes,omitempty"`
}

// CollectionReport describes one migrated collection.
type CollectionReport struct {
	Database       string                 `json:"database"`
	Collection     string                 `json:"collection"`
	Documents      int                    `json:"documents"`
	TypeCounts     map[string]int         `json:"type_counts,omitempty"`
	Indexes        []index.IndexSpec      `json:"indexes,omitempty"`
	CreatedIndexes []string               `json:"created_indexes,omitempty"`
	SkippedIndexes []string               `json:"skipped_indexes,omitempty"`
	Validator      string                 `json:"validator,omitempty"`
	TimeSeries     *doc.TimeSeriesOptions `json:"timeseries,omitempty"`
	Notes          []string               `json:"notes,omitempty"`
}

// String renders the report as a deterministic human-readable fidelity report.
func (r *MigrateReport) String() string {
	if r == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "migration fidelity report\nformat=%s source=%s documents=%d indexes=%d collections=%d\n",
		r.Format, r.Source, r.Documents, r.Indexes, len(r.Collections))
	for _, n := range r.Notes {
		fmt.Fprintf(&b, "note=%s\n", n)
	}
	for _, c := range r.Collections {
		keys := make([]string, 0, len(c.TypeCounts))
		for k := range c.TypeCounts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s:%d", k, c.TypeCounts[k]))
		}
		fmt.Fprintf(&b, "collection=%s.%s documents=%d types={%s} indexes=%d created=[%s] skipped=[%s] validator=%t timeseries=%t\n",
			c.Database, c.Collection, c.Documents, strings.Join(parts, ","), len(c.Indexes),
			strings.Join(c.CreatedIndexes, ","), strings.Join(c.SkippedIndexes, ","),
			c.Validator != "", c.TimeSeries != nil)
		for _, n := range c.Notes {
			fmt.Fprintf(&b, "  note=%s\n", n)
		}
	}
	return b.String()
}

// WriteJSON writes the report to path as indented JSON.
func (r *MigrateReport) WriteJSON(path string) error {
	if r == nil {
		return core.Newf(core.KindValidation, "nil migration report")
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// RunMigrate imports a MongoDB dump/export into a mkdocument data directory.
func RunMigrate(opts MigrateOptions) error {
	_, err := RunMigrateWithReport(opts)
	return err
}

type migrationDoc struct {
	raw []byte
	doc core.Document
}

type migrationCollection struct {
	db         string
	name       string
	docs       []migrationDoc
	validator  string
	timeseries *doc.TimeSeriesOptions
	indexes    []index.IndexSpec
	notes      []string
}

// RunMigrateWithReport imports a MongoDB dump/export and returns a fidelity
// report of document counts, value type counts, mapped and created indexes,
// validator and time-series options.
func RunMigrateWithReport(opts MigrateOptions) (*MigrateReport, error) {
	if strings.TrimSpace(opts.Source) == "" {
		return nil, core.Newf(core.KindValidation, "migration source is required")
	}
	if strings.TrimSpace(opts.TargetDir) == "" {
		return nil, core.Newf(core.KindValidation, "migration target directory is required")
	}
	ctx := context.Background()
	items, format, notes, err := loadMigrationSource(opts)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, core.Newf(core.KindValidation, "migration source contained no collections")
	}
	report := &MigrateReport{Format: format, Source: opts.Source, Notes: notes}

	cfg := core.DefaultConfig()
	cfg.DataDir = opts.TargetDir
	cfg.ReservedDiskBytes = 0
	cfg.BackgroundMaintenance = false
	cat, err := doc.OpenCatalog(opts.TargetDir)
	if err != nil {
		return nil, err
	}
	engine, err := storage.OpenDiskEngine(cfg)
	if err != nil {
		return nil, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = engine.Close()
		}
	}()
	for i := range items {
		if err := ctx.Err(); err != nil {
			return nil, core.Wrap(core.KindTimeout, err, "migration canceled")
		}
		cr, err := importMigrationCollection(ctx, cat, engine, &items[i], opts.Drop)
		if err != nil {
			return nil, err
		}
		report.Collections = append(report.Collections, *cr)
		report.Documents += cr.Documents
		report.Indexes += len(cr.Indexes)
	}
	if err := engine.Close(); err != nil {
		return nil, err
	}
	closed = true
	return report, nil
}

func loadMigrationSource(opts MigrateOptions) ([]migrationCollection, string, []string, error) {
	format := strings.ToLower(strings.TrimSpace(opts.Format))
	src := opts.Source
	st, err := os.Stat(src)
	if err != nil {
		return nil, "", nil, core.Wrap(core.KindIO, err, "stat migration source %q", src)
	}
	if format == "" || format == "auto" {
		if st.IsDir() {
			format = "mongodump"
		} else {
			lower := strings.ToLower(src)
			baseLower := strings.TrimSuffix(lower, ".gz")
			switch {
			case strings.HasSuffix(baseLower, ".archive"):
				return nil, "", nil, core.Newf(core.KindUnsupported, "mongodump .archive format is not supported; use mongodump --out BSON directory output or mongoexport JSON/CSV")
			case strings.HasSuffix(baseLower, ".bson"):
				format = "bson"
			case strings.HasSuffix(baseLower, ".json"):
				format = "json"
			case strings.HasSuffix(baseLower, ".csv"):
				format = "csv"
			default:
				return nil, "", nil, core.Newf(core.KindValidation, "cannot detect migration format for %q; set Format", src)
			}
		}
	}
	switch format {
	case "mongodump":
		if !st.IsDir() {
			lower := strings.ToLower(src)
			if strings.HasSuffix(strings.TrimSuffix(lower, ".gz"), ".archive") {
				return nil, "", nil, core.Newf(core.KindUnsupported, "mongodump .archive format is not supported; use mongodump --out BSON directory output or mongoexport JSON/CSV")
			}
			items, err := loadSingleBSON(src, opts)
			return items, "mongodump", nil, err
		}
		items, err := loadDumpDirectory(src)
		return items, "mongodump", nil, err
	case "bson":
		if st.IsDir() {
			return nil, "", nil, core.Newf(core.KindValidation, "bson format requires a single .bson file")
		}
		items, err := loadSingleBSON(src, opts)
		return items, "bson", nil, err
	case "json", "mongoexport":
		items, f, err := loadExportJSON(src, opts, format)
		return items, f, nil, err
	case "csv":
		items, err := loadExportCSV(src, opts)
		return items, "csv", nil, err
	default:
		return nil, "", nil, core.Newf(core.KindValidation, "unsupported migration format %q", opts.Format)
	}
}

func readFileMaybeGzip(path string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "read %q", path)
	}
	if len(raw) >= 2 && raw[0] == 0x1f && raw[1] == 0x8b {
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "open gzip %q", path)
		}
		defer zr.Close()
		out, err := io.ReadAll(zr)
		if err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "decompress %q", path)
		}
		return out, nil
	}
	return raw, nil
}

func loadDumpDirectory(root string) ([]migrationCollection, error) {
	dbEntries, err := os.ReadDir(root)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "read dump directory")
	}
	sort.Slice(dbEntries, func(i, j int) bool { return dbEntries[i].Name() < dbEntries[j].Name() })
	var out []migrationCollection
	for _, dbEntry := range dbEntries {
		if !dbEntry.IsDir() || strings.HasPrefix(dbEntry.Name(), ".") {
			continue
		}
		db := dbEntry.Name()
		dbDir := filepath.Join(root, db)
		files, err := os.ReadDir(dbDir)
		if err != nil {
			return nil, core.Wrap(core.KindIO, err, "read dump database directory %q", db)
		}
		sort.Slice(files, func(i, j int) bool { return files[i].Name() < files[j].Name() })
		seen := map[string]bool{}
		for _, f := range files {
			if f.IsDir() || strings.HasPrefix(f.Name(), ".") {
				continue
			}
			name := f.Name()
			lower := strings.ToLower(name)
			var coll string
			switch {
			case strings.HasSuffix(lower, ".bson"):
				coll = name[:len(name)-len(".bson")]
			case strings.HasSuffix(lower, ".bson.gz"):
				coll = name[:len(name)-len(".bson.gz")]
			default:
				continue
			}
			if coll == "" || seen[coll] {
				continue
			}
			seen[coll] = true
			bsonPath := filepath.Join(dbDir, name)
			raw, err := readFileMaybeGzip(bsonPath)
			if err != nil {
				return nil, err
			}
			docs, err := decodeBSONStream(raw)
			if err != nil {
				return nil, core.Wrap(core.KindCorrupt, err, "parse %q", bsonPath)
			}
			item := migrationCollection{db: db, name: coll, docs: docs}
			metaPaths := []string{
				filepath.Join(dbDir, coll+".metadata.json"),
				filepath.Join(dbDir, coll+".metadata.json.gz"),
			}
			for _, mp := range metaPaths {
				if _, statErr := os.Stat(mp); statErr == nil {
					if err := applyMetadataFile(mp, &item); err != nil {
						return nil, err
					}
					break
				}
			}
			out = append(out, item)
		}
	}
	if len(out) == 0 {
		return nil, core.Newf(core.KindValidation, "no BSON collection files found in dump directory %q", root)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].db != out[j].db {
			return out[i].db < out[j].db
		}
		return out[i].name < out[j].name
	})
	return out, nil
}

func loadSingleBSON(path string, opts MigrateOptions) ([]migrationCollection, error) {
	raw, err := readFileMaybeGzip(path)
	if err != nil {
		return nil, err
	}
	docs, err := decodeBSONStream(raw)
	if err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse %q", path)
	}
	coll := strings.TrimSpace(opts.Collection)
	if coll == "" {
		base := filepath.Base(path)
		lower := strings.ToLower(base)
		for _, suffix := range []string{".bson.gz", ".bson", ".gz"} {
			if strings.HasSuffix(lower, suffix) {
				base = base[:len(base)-len(suffix)]
				break
			}
		}
		coll = base
	}
	if coll == "" {
		return nil, core.Newf(core.KindValidation, "cannot derive collection name from %q; set Collection", path)
	}
	db := opts.Database
	if db == "" {
		db = "default"
	}
	item := migrationCollection{db: db, name: coll, docs: docs}
	metaPath := strings.TrimSuffix(path, ".gz")
	if strings.HasSuffix(strings.ToLower(metaPath), ".bson") {
		metaPath = metaPath[:len(metaPath)-len(".bson")] + ".metadata.json"
		if _, statErr := os.Stat(metaPath); statErr == nil {
			if err := applyMetadataFile(metaPath, &item); err != nil {
				return nil, err
			}
		}
	}
	return []migrationCollection{item}, nil
}

func decodeBSONStream(raw []byte) ([]migrationDoc, error) {
	var out []migrationDoc
	off := 0
	for off < len(raw) {
		if len(raw)-off < 4 {
			return nil, core.Newf(core.KindCorrupt, "truncated BSON stream at offset %d", off)
		}
		n := int(int32(binary.LittleEndian.Uint32(raw[off : off+4])))
		if n < 5 || n > len(raw)-off {
			return nil, core.Newf(core.KindCorrupt, "invalid BSON document length %d at offset %d", n, off)
		}
		rawDoc := append([]byte(nil), raw[off:off+n]...)
		d, err := codec.DecodeBSON(rawDoc)
		if err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "decode BSON document at offset %d", off)
		}
		out = append(out, migrationDoc{raw: rawDoc, doc: d})
		off += n
	}
	return out, nil
}

func loadExportJSON(path string, opts MigrateOptions, format string) ([]migrationCollection, string, error) {
	raw, err := readFileMaybeGzip(path)
	if err != nil {
		return nil, "", err
	}
	docs, err := parseExportJSON(raw)
	if err != nil {
		return nil, "", err
	}
	coll, db := exportTarget(path, opts)
	items := []migrationCollection{{db: db, name: coll}}
	for _, d := range docs {
		enc, err := codec.EncodeBSON(d)
		if err != nil {
			return nil, "", err
		}
		items[0].docs = append(items[0].docs, migrationDoc{raw: enc, doc: d})
	}
	if format == "mongoexport" {
		format = "json"
	}
	return items, format, nil
}

func parseExportJSON(raw []byte) ([]core.Document, error) {
	data := bytes.TrimSpace(bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF}))
	if len(data) == 0 {
		return nil, core.Newf(core.KindValidation, "empty mongoexport JSON file")
	}
	if data[0] == '[' {
		wrapped, err := codec.FromJSON(`{"docs":` + string(data) + `}`)
		if err != nil {
			return nil, core.Wrap(core.KindValidation, err, "parse mongoexport JSON array")
		}
		arr, ok := codec.Get(wrapped, "docs")
		if !ok || arr.Kind != core.KindArray {
			return nil, core.Newf(core.KindValidation, "mongoexport JSON array is invalid")
		}
		out := make([]core.Document, 0, len(arr.Array))
		for i, ev := range arr.Array {
			if ev.Kind != core.KindDocument {
				return nil, core.Newf(core.KindValidation, "export JSON element %d is not a document", i)
			}
			out = append(out, ev.Doc)
		}
		return out, nil
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 64*1024), 64<<20)
	var out []core.Document
	line := 0
	for scanner.Scan() {
		line++
		text := strings.TrimSpace(scanner.Text())
		if text == "" || strings.HasPrefix(text, "//") {
			continue
		}
		d, err := codec.FromJSON(text)
		if err != nil {
			return nil, core.Wrap(core.KindValidation, err, "parse mongoexport JSON line %d", line)
		}
		out = append(out, d)
	}
	if err := scanner.Err(); err != nil {
		return nil, core.Wrap(core.KindIO, err, "read mongoexport JSON")
	}
	if len(out) == 0 {
		return nil, core.Newf(core.KindValidation, "mongoexport JSON file contains no documents")
	}
	return out, nil
}

func loadExportCSV(path string, opts MigrateOptions) ([]migrationCollection, error) {
	raw, err := readFileMaybeGzip(path)
	if err != nil {
		return nil, err
	}
	reader := csv.NewReader(bytes.NewReader(raw))
	reader.FieldsPerRecord = -1
	reader.TrimLeadingSpace = false
	records, err := reader.ReadAll()
	if err != nil {
		return nil, core.Wrap(core.KindValidation, err, "parse mongoexport CSV")
	}
	if len(records) == 0 {
		return nil, core.Newf(core.KindValidation, "empty mongoexport CSV file")
	}
	header := records[0]
	if len(header) == 0 {
		return nil, core.Newf(core.KindValidation, "mongoexport CSV header is empty")
	}
	seen := make(map[string]bool, len(header))
	for i, h := range header {
		h = strings.TrimSpace(h)
		header[i] = h
		if h == "" || seen[h] {
			return nil, core.Newf(core.KindValidation, "invalid or duplicate CSV header %q", h)
		}
		seen[h] = true
	}
	coll, db := exportTarget(path, opts)
	item := migrationCollection{db: db, name: coll}
	for i := 1; i < len(records); i++ {
		row := records[i]
		if len(row) == 1 && strings.TrimSpace(row[0]) == "" {
			continue
		}
		doc := make(core.Document, 0, len(header))
		for j, h := range header {
			val := ""
			if j < len(row) {
				val = row[j]
			}
			doc = append(doc, core.Field{Key: h, Value: core.Value{Kind: core.KindString, Str: val}})
		}
		enc, err := codec.EncodeBSON(doc)
		if err != nil {
			return nil, err
		}
		item.docs = append(item.docs, migrationDoc{raw: enc, doc: doc})
	}
	return []migrationCollection{item}, nil
}

func exportTarget(path string, opts MigrateOptions) (coll, db string) {
	coll = strings.TrimSpace(opts.Collection)
	if coll == "" {
		base := filepath.Base(path)
		lower := strings.ToLower(base)
		for _, suffix := range []string{".json.gz", ".json", ".csv.gz", ".csv", ".gz"} {
			if strings.HasSuffix(lower, suffix) {
				base = base[:len(base)-len(suffix)]
				break
			}
		}
		coll = base
	}
	db = opts.Database
	if db == "" {
		db = "default"
	}
	if coll == "" {
		coll = "import"
	}
	return coll, db
}

func applyMetadataFile(path string, item *migrationCollection) error {
	raw, err := readFileMaybeGzip(path)
	if err != nil {
		return err
	}
	meta, err := codec.FromJSON(string(bytes.TrimSpace(bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF}))))
	if err != nil {
		return core.Wrap(core.KindValidation, err, "parse metadata %q", path)
	}
	return applyMetadataDoc(meta, item)
}

func applyMetadataDoc(meta core.Document, item *migrationCollection) error {
	if optsVal, ok := codec.Get(meta, "options"); ok && optsVal.Kind == core.KindDocument {
		if err := parseMongoCollectionOptions(optsVal.Doc, item); err != nil {
			return err
		}
	}
	idxVal, ok := codec.Get(meta, "indexes")
	if !ok {
		return nil
	}
	if idxVal.Kind != core.KindArray {
		return core.Newf(core.KindValidation, "metadata indexes must be an array")
	}
	for i, ev := range idxVal.Array {
		if ev.Kind != core.KindDocument {
			return core.Newf(core.KindValidation, "metadata index %d must be a document", i)
		}
		if isIDIndex(ev.Doc) {
			continue
		}
		spec, err := parseMongoIndex(ev.Doc)
		if err != nil {
			return err
		}
		item.indexes = append(item.indexes, spec)
	}
	return nil
}

func isIDIndex(idx core.Document) bool {
	key, ok := codec.Get(idx, "key")
	if !ok || key.Kind != core.KindDocument || len(key.Doc) != 1 || key.Doc[0].Key != "_id" {
		return false
	}
	name, _ := codec.Get(idx, "name")
	return name.Str == "" || name.Str == "_id_"
}

func parseMongoCollectionOptions(opts core.Document, item *migrationCollection) error {
	var tsOpts doc.TimeSeriesOptions
	hasTS := false
	for _, f := range opts {
		switch f.Key {
		case "validator":
			if f.Value.Kind != core.KindDocument {
				return core.Newf(core.KindValidation, "collection validator must be a document")
			}
			if len(f.Value.Doc) != 1 || f.Value.Doc[0].Key != "$jsonSchema" {
				return core.Newf(core.KindUnsupported, "collection validator %s is not supported; only $jsonSchema validators are supported", f.Key)
			}
			encoded, err := codec.ToExtendedJSON(f.Value.Doc)
			if err != nil {
				return err
			}
			item.validator = encoded
		case "timeseries":
			if f.Value.Kind != core.KindDocument {
				return core.Newf(core.KindValidation, "timeseries option must be a document")
			}
			ts, err := parseTimeSeriesOptions(f.Value.Doc)
			if err != nil {
				return err
			}
			tsOpts = teToOpts(ts)
			hasTS = true
		case "expireAfterSeconds":
			if hasTS {
				if secs, ok := mongoInt64(f.Value); ok {
					v := secs
					tsOpts.ExpireAfterSeconds = &v
				}
			} else {
				item.notes = append(item.notes, "collection expireAfterSeconds option ignored (use TTL index)")
			}
		case "capped":
			if f.Value.Kind == core.KindBool && f.Value.Bool {
				return core.Newf(core.KindUnsupported, "capped collections are not supported")
			}
		case "encryptedFields":
			if f.Value.Kind != core.KindNull && (f.Value.Kind != core.KindDocument || len(f.Value.Doc) > 0) {
				return core.Newf(core.KindUnsupported, "client-side encrypted collections are not supported")
			}
		case "collation":
			if f.Value.Kind == core.KindDocument {
				if raw, err := codec.ToRelaxedJSON(f.Value.Doc); err == nil {
					item.notes = append(item.notes, "collection collation option: "+raw)
				}
			}
		case "autoIndexId", "storageEngine", "indexOptionDefaults", "changeStreamPreAndPostImages",
			"clusteredIndex", "uuid", "version", "language_override", "textSearchVersion",
			"size", "max", "bucketMaxSpanSeconds", "bucketRoundingSeconds":
			// recognized benign / timeseries-managed metadata
			if (f.Key == "bucketMaxSpanSeconds" || f.Key == "bucketRoundingSeconds") && hasTS && f.Key == "bucketMaxSpanSeconds" {
				if n, ok := mongoInt64(f.Value); ok && n > 0 {
					tsOpts.BucketSpanSecs = uint64(n)
				}
			}
		default:
			if strings.HasPrefix(f.Key, "$") {
				item.notes = append(item.notes, "ignored metadata option "+f.Key)
				continue
			}
			item.notes = append(item.notes, "ignored unknown metadata option "+f.Key)
		}
	}
	if hasTS {
		if err := tsOpts.Validate(); err != nil {
			return err
		}
		tsCopy := tsOpts
		item.timeseries = &tsCopy
	}
	return nil
}

type mongoTimeSeries struct {
	TimeField          string
	MetaField          string
	Granularity        string
	BucketSpanSecs     uint64
	ExpireAfterSeconds *int64
}

func teToOpts(ts mongoTimeSeries) doc.TimeSeriesOptions {
	return doc.TimeSeriesOptions{
		TimeField: ts.TimeField, MetaField: ts.MetaField, Granularity: ts.Granularity,
		BucketSpanSecs: ts.BucketSpanSecs, ExpireAfterSeconds: ts.ExpireAfterSeconds,
	}
}

func parseTimeSeriesOptions(docVal core.Document) (mongoTimeSeries, error) {
	ts := mongoTimeSeries{}
	for _, f := range docVal {
		switch f.Key {
		case "timeField":
			if f.Value.Kind != core.KindString || f.Value.Str == "" {
				return ts, core.Newf(core.KindValidation, "timeseries timeField must be a string")
			}
			ts.TimeField = f.Value.Str
		case "metaField":
			if f.Value.Kind == core.KindString {
				ts.MetaField = f.Value.Str
			}
		case "granularity":
			if f.Value.Kind != core.KindString {
				return ts, core.Newf(core.KindValidation, "timeseries granularity must be a string")
			}
			ts.Granularity = f.Value.Str
		case "bucketMaxSpanSeconds", "bucketSpanSeconds":
			if n, ok := mongoInt64(f.Value); ok {
				if n < 0 {
					return ts, core.Newf(core.KindValidation, "timeseries bucket span must be non-negative")
				}
				ts.BucketSpanSecs = uint64(n)
			}
		case "expireAfterSeconds":
			if n, ok := mongoInt64(f.Value); ok {
				if n < 0 {
					return ts, core.Newf(core.KindValidation, "timeseries expireAfterSeconds must be non-negative")
				}
				v := n
				ts.ExpireAfterSeconds = &v
			}
		case "bucketRoundingSeconds":
			// accepted but not derivable separately in mkdocument's bucket options
		default:
			if strings.HasPrefix(f.Key, "$") {
				continue
			}
			return ts, core.Newf(core.KindValidation, "unsupported timeseries option %q", f.Key)
		}
	}
	if ts.TimeField == "" {
		return ts, core.Newf(core.KindValidation, "timeseries requires timeField")
	}
	return ts, nil
}

func parseMongoIndex(idx core.Document) (index.IndexSpec, error) {
	spec := index.IndexSpec{}
	keyVal, ok := codec.Get(idx, "key")
	if !ok || keyVal.Kind != core.KindDocument || len(keyVal.Doc) == 0 {
		return spec, core.Newf(core.KindValidation, "mongo index requires a key document")
	}
	if nameVal, ok := codec.Get(idx, "name"); ok && nameVal.Kind == core.KindString {
		spec.Name = nameVal.Str
	}
	if v, ok := codec.Get(idx, "unique"); ok && v.Kind == core.KindBool {
		spec.Unique = v.Bool
	}
	if v, ok := codec.Get(idx, "sparse"); ok && v.Kind == core.KindBool {
		spec.Sparse = v.Bool
	}
	if v, ok := codec.Get(idx, "hidden"); ok && v.Kind == core.KindBool {
		spec.Hidden = v.Bool
	}
	var isText, isWildcard bool
	var geoKind string
	var hashed int
	var nameParts []string
	for _, f := range keyVal.Doc {
		if f.Key == "$**" {
			isWildcard = true
			spec.Keys = append(spec.Keys, index.IndexField{Path: "$**", Dir: index.Asc})
			nameParts = append(nameParts, "$**_1")
			if f.Value.Kind == core.KindString {
				// "$**": 1 is usual, tolerate string direction markers
			}
			continue
		}
		if err := validateMongoFieldPath(f.Key); err != nil {
			return spec, err
		}
		switch f.Value.Kind {
		case core.KindInt32, core.KindInt64, core.KindDouble:
			n, ok := mongoInt64(f.Value)
			if !ok || (n != 1 && n != -1) {
				return spec, core.Newf(core.KindValidation, "invalid index key direction for %q", f.Key)
			}
			dir := index.Asc
			if n == -1 {
				dir = index.Desc
			}
			spec.Keys = append(spec.Keys, index.IndexField{Path: f.Key, Dir: dir})
			nameParts = append(nameParts, f.Key+"_"+strconv.FormatInt(n, 10))
		case core.KindString:
			kind := strings.ToLower(f.Value.Str)
			switch kind {
			case "text":
				isText = true
				spec.Keys = append(spec.Keys, index.IndexField{Path: f.Key, Dir: index.Asc})
				nameParts = append(nameParts, f.Key+"_text")
			case "hashed":
				hashed++
				spec.Keys = append(spec.Keys, index.IndexField{Path: f.Key, Dir: index.Asc})
				nameParts = append(nameParts, f.Key+"_hashed")
			case "2d", "2dsphere":
				geoKind = kind
				spec.Keys = append(spec.Keys, index.IndexField{Path: f.Key, Dir: index.Asc})
				nameParts = append(nameParts, f.Key+"_"+kind)
			default:
				return spec, core.Newf(core.KindUnsupported, "unsupported mongo index key type %q for %q", f.Value.Str, f.Key)
			}
		default:
			return spec, core.Newf(core.KindValidation, "unsupported index key value for %q", f.Key)
		}
	}
	if spec.Name == "" {
		spec.Name = strings.Join(nameParts, "_")
		if len(spec.Keys) == 1 && spec.Keys[0].Path == "$**" {
			spec.Name = "$**"
		}
	}
	switch {
	case isText:
		spec.Kind = index.KindText
		if geoKind != "" || isWildcard || hashed > 0 {
			return spec, core.Newf(core.KindUnsupported, "mixed text index key types are not supported")
		}
		if wv, ok := codec.Get(idx, "weights"); ok && wv.Kind == core.KindDocument {
			for _, wf := range wv.Doc {
				n, ok := mongoInt64(wf.Value)
				if !ok || n <= 0 || n > math.MaxUint32 {
					return spec, core.Newf(core.KindValidation, "invalid text weight for %q", wf.Key)
				}
				spec.Weights = append(spec.Weights, index.FieldWeight{Path: wf.Key, Weight: uint32(n)})
			}
		}
		if lv, ok := codec.Get(idx, "default_language"); ok && lv.Kind == core.KindString {
			spec.DefaultLanguage = lv.Str
		}
	case isWildcard:
		spec.Kind = index.KindWildcard
		if len(spec.Keys) != 1 {
			return spec, core.Newf(core.KindUnsupported, "wildcard index with additional keys is not supported")
		}
		if pv, ok := codec.Get(idx, "wildcardProjection"); ok && pv.Kind == core.KindDocument {
			for _, pf := range pv.Doc {
				if _, err := codec.ParsePath(pf.Key); err != nil {
					return spec, err
				}
				spec.WildcardProjection = append(spec.WildcardProjection, pf.Key)
			}
		}
	case geoKind != "":
		if geoKind == "2dsphere" {
			spec.Kind = index.KindGeo2dsphere
		} else {
			spec.Kind = index.KindGeo2d
		}
		spec.Geo = &index.GeoParams{Kind: geoKind}
	case hashed > 0:
		if hashed != 1 || len(spec.Keys) != 1 {
			return spec, core.Newf(core.KindUnsupported, "compound hashed indexes are not supported")
		}
		spec.Kind = index.KindHash
	default:
		spec.Kind = index.KindBTree
	}
	if tv, ok := codec.Get(idx, "expireAfterSeconds"); ok {
		n, ok := mongoInt64(tv)
		if !ok || n < 0 {
			return spec, core.Newf(core.KindValidation, "index %q expireAfterSeconds must be a nonnegative integer", spec.Name)
		}
		spec.ExpireAfterSecs = &n
	}
	if pv, ok := codec.Get(idx, "partialFilterExpression"); ok && pv.Kind == core.KindDocument {
		raw, err := codec.ToExtendedJSON(pv.Doc)
		if err != nil {
			return spec, err
		}
		spec.PartialFilter = raw
	}
	if cv, ok := codec.Get(idx, "collation"); ok && cv.Kind == core.KindDocument {
		raw, err := codec.ToRelaxedJSON(cv.Doc)
		if err != nil {
			return spec, err
		}
		spec.Collation = raw
	}
	if err := spec.Validate(); err != nil {
		return spec, core.Wrap(core.KindValidation, err, "mongo index %q", spec.Name)
	}
	return spec, nil
}

func validateMongoFieldPath(p string) error {
	if p == "" {
		return core.Newf(core.KindValidation, "index key field path must not be empty")
	}
	if _, err := codec.ParsePath(p); err != nil {
		return core.Wrap(core.KindValidation, err, "invalid index key field path %q", p)
	}
	return nil
}

func mongoInt64(v core.Value) (int64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		f := v.Double
		if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) || f > 9.0e18 || f < -9.0e18 {
			return 0, false
		}
		return int64(f), true
	}
	return 0, false
}

func managerSupportsMigrationKind(k index.IndexKind) bool {
	switch k {
	case index.KindBTree, index.KindMultikey, index.KindHash, index.KindBitmap:
		return true
	}
	return false
}

func importMigrationCollection(ctx context.Context, cat *doc.Catalog, engine *storage.DiskEngine, item *migrationCollection, drop bool) (*CollectionReport, error) {
	db := item.db
	if db == "" {
		db = "default"
	}
	name := item.name
	if name == "" {
		return nil, core.Newf(core.KindValidation, "migration collection name is required")
	}
	if err := core.ValidateNamespace(db, name); err != nil {
		return nil, err
	}
	qualified := db + "." + name
	if _, err := cat.GetCollection(db, name); err == nil {
		if !drop {
			return nil, core.Newf(core.KindConflict, "collection %s already exists (set Drop to replace)", qualified)
		}
		if derr := engine.DropCollection(qualified); derr != nil && !core.IsKind(derr, core.KindNotFound) {
			return nil, derr
		}
		if derr := cat.DropCollection(db, name); derr != nil && !core.IsKind(derr, core.KindNotFound) {
			return nil, derr
		}
	} else if !core.IsKind(err, core.KindNotFound) {
		return nil, err
	}
	opts := doc.DefaultCollectionOptions(name)
	opts.Name = name
	if item.validator != "" {
		if _, err := doc.CompileValidator(item.validator); err != nil {
			return nil, err
		}
		opts.Validator = item.validator
	}
	if item.timeseries != nil {
		tsCopy := *item.timeseries
		opts.TimeSeries = &tsCopy
	}
	col, err := cat.CreateCollection(db, name, opts)
	if err != nil {
		return nil, err
	}
	if err := engine.AttachCollection(qualified); err != nil {
		return nil, err
	}
	rep := &CollectionReport{
		Database: db, Collection: name, TypeCounts: make(map[string]int),
		Validator: item.validator, Notes: append([]string(nil), item.notes...),
	}
	if item.timeseries != nil {
		tsCopy := *item.timeseries
		rep.TimeSeries = &tsCopy
	}
	var validator *doc.Validator
	if opts.Validator != "" {
		validator, err = doc.CompileValidator(opts.Validator)
		if err != nil {
			return nil, err
		}
	}
	if item.timeseries != nil {
		hooks := doc.Hooks{Validator: validator, Schema: doc.NewSchemaRegistry(opts.SchemaVersion)}
		h := col.NewHandle(engine, hooks)
		for i := range item.docs {
			if err := ctx.Err(); err != nil {
				return nil, core.Wrap(core.KindTimeout, err, "migration canceled")
			}
			if _, err := h.InsertOne(ctx, item.docs[i].doc.Clone()); err != nil {
				return nil, core.Wrap(core.KindValidation, err, "insert %s document %d", qualified, i)
			}
			rep.Documents++
			countMigrationTypes(core.Value{Kind: core.KindDocument, Doc: item.docs[i].doc}, rep.TypeCounts)
		}
	} else {
		for i := range item.docs {
			if err := ctx.Err(); err != nil {
				return nil, core.Wrap(core.KindTimeout, err, "migration canceled")
			}
			if validator != nil {
				if err := validator.Validate(item.docs[i].doc); err != nil {
					return nil, core.Wrap(core.KindValidation, err, "validate %s document %d", qualified, i)
				}
			}
			if _, err := engine.PutDoc(qualified, nil, item.docs[i].raw, uint64(i+1)); err != nil {
				return nil, core.Wrap(core.KindValidation, err, "insert %s document %d", qualified, i)
			}
			rep.Documents++
			countMigrationTypes(core.Value{Kind: core.KindDocument, Doc: item.docs[i].doc}, rep.TypeCounts)
		}
	}
	// Map and materialize indexes after documents so unique/partial indexes see
	// the full collection state deterministically.
	if len(item.indexes) > 0 {
		dir, err := engine.CollectionDir(qualified)
		if err != nil {
			return nil, err
		}
		mgr, err := index.OpenManager(qualified, dir, engine)
		if err != nil {
			return nil, err
		}
		for _, spec := range item.indexes {
			rep.Indexes = append(rep.Indexes, spec)
			if !managerSupportsMigrationKind(spec.Kind) {
				rep.SkippedIndexes = append(rep.SkippedIndexes, spec.Name)
				rep.Notes = append(rep.Notes, fmt.Sprintf("index %s (kind %d) mapped for fidelity but not materialized by the runtime index manager", spec.Name, spec.Kind))
				continue
			}
			existing := false
			for _, have := range mgr.ListIndexes() {
				if have.Name == spec.Name {
					existing = true
					break
				}
			}
			if existing {
				rep.CreatedIndexes = append(rep.CreatedIndexes, spec.Name)
				continue
			}
			if err := mgr.CreateIndex(spec); err != nil {
				if core.IsKind(err, core.KindUnsupported) {
					rep.SkippedIndexes = append(rep.SkippedIndexes, spec.Name)
					rep.Notes = append(rep.Notes, fmt.Sprintf("index %s skipped: %v", spec.Name, err))
					continue
				}
				return nil, err
			}
			rep.CreatedIndexes = append(rep.CreatedIndexes, spec.Name)
		}
		if err := mgr.Checkpoint(); err != nil {
			return nil, err
		}
	}
	return rep, nil
}

func countMigrationTypes(v core.Value, counts map[string]int) {
	counts[v.TypeName()]++
	switch v.Kind {
	case core.KindDocument:
		for _, f := range v.Doc {
			countMigrationTypes(f.Value, counts)
		}
	case core.KindArray:
		for _, e := range v.Array {
			countMigrationTypes(e, counts)
		}
	}
}
