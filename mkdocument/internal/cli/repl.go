package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/query"
)

// RunREPL runs an interactive MQL REPL (minimal mongosh-like experience):
// use, show dbs/collections, db.coll.find/findOne/insertOne/insertMany/
// updateOne/deleteOne/aggregate/countDocuments, multiline brace balancing, exit.
func RunREPL(dataDir string) error {
	return RunREPLWithIO(dataDir, "", os.Stdin, os.Stdout, os.Stderr)
}

// RunREPLWithIO is RunREPL with injectable streams (used by scripts/tests).
func RunREPLWithIO(dataDir, format string, in io.Reader, out, errOut io.Writer) error {
	db, err := edge.OpenEmbedded(dataDir)
	if err != nil {
		return err
	}
	defer db.Close()
	return RunREPLSession(db, dataDir, format, in, out, errOut)
}

// RunREPLSession runs the REPL loop against an open embedded database.
func RunREPLSession(db *edge.EmbeddedDB, dataDir, format string, in io.Reader, out, errOut io.Writer) error {
	if in == nil {
		in = os.Stdin
	}
	if out == nil {
		out = os.Stdout
	}
	if errOut == nil {
		errOut = os.Stderr
	}
	ctx := context.Background()
	currentDB := ""
	reader := bufio.NewReader(in)
	var buf strings.Builder
	for {
		line, rerr := reader.ReadString('\n')
		trimmed := strings.TrimSpace(line)
		if buf.Len() == 0 {
			if trimmed == "" || strings.HasPrefix(trimmed, "//") {
				if rerr == io.EOF {
					return nil
				}
				if rerr != nil {
					return rerr
				}
				continue
			}
			lower := strings.ToLower(trimmed)
			if lower == "exit" || lower == "quit" || lower == "exit;" || lower == "quit;" {
				return nil
			}
		}
		buf.WriteString(line)
		if !isBalancedMQL(buf.String()) {
			if rerr == io.EOF {
				// Execute whatever remains; parser will report imbalance.
			} else if rerr != nil {
				return rerr
			} else {
				continue
			}
		}
		stmt := strings.TrimSpace(buf.String())
		buf.Reset()
		if stmt != "" {
			if lower := strings.ToLower(strings.TrimSuffix(stmt, ";")); lower == "exit" || lower == "quit" {
				return nil
			}
			if err := executeMQL(ctx, db, dataDir, &currentDB, stmt, format, out); err != nil {
				fmt.Fprintf(errOut, "error: %v\n", err)
			}
		}
		if rerr == io.EOF {
			return nil
		}
		if rerr != nil {
			return rerr
		}
	}
}

func isBalancedMQL(s string) bool {
	depthBrace, depthBracket, depthParen := 0, 0, 0
	inDouble, inSingle := false, false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if inDouble {
			if c == '\\' {
				escaped = true
			} else if c == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if c == '\\' {
				escaped = true
			} else if c == '\'' {
				inSingle = false
			}
			continue
		}
		switch c {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '{':
			depthBrace++
		case '}':
			depthBrace--
		case '[':
			depthBracket++
		case ']':
			depthBracket--
		case '(':
			depthParen++
		case ')':
			depthParen--
		}
		if depthBrace < 0 || depthBracket < 0 || depthParen < 0 {
			return true
		}
	}
	return !inDouble && !inSingle && depthBrace == 0 && depthBracket == 0 && depthParen == 0
}

// ExecuteMQL executes one mongosh-style MQL statement (also accepts show/use)
// against an embedded database, writing formatted results to out.
func ExecuteMQL(ctx context.Context, db *edge.EmbeddedDB, dataDir string, currentDB *string, statement, format string, out io.Writer) error {
	return executeMQL(ctx, db, dataDir, currentDB, statement, format, out)
}

func executeMQL(ctx context.Context, db *edge.EmbeddedDB, dataDir string, currentDB *string, statement, format string, out io.Writer) error {
	stmt := strings.TrimSpace(statement)
	stmt = strings.TrimSuffix(stmt, ";")
	stmt = strings.TrimSpace(stmt)
	if stmt == "" {
		return nil
	}
	lower := strings.ToLower(stmt)
	switch {
	case lower == "help":
		fmt.Fprintln(out, "commands: use <db>, show dbs, show collections, db.<collection>.find|findOne|insertOne|insertMany|updateOne|deleteOne|aggregate|countDocuments, exit")
		return nil
	case strings.HasPrefix(lower, "use "):
		name := strings.TrimSpace(stmt[4:])
		name = strings.Trim(name, "\"'")
		if name == "" {
			return core.Newf(core.KindValidation, "use requires a database name")
		}
		if err := core.ValidateDatabaseName(name); err != nil {
			return err
		}
		*currentDB = name
		return nil
	case lower == "show dbs" || lower == "show databases" || lower == "show db":
		var names []string
		if dataDir != "" {
			cat, err := doc.OpenCatalog(dataDir)
			if err != nil {
				return err
			}
			names = cat.ListDatabases()
		}
		if len(names) == 0 {
			names = []string{"default"}
		}
		return writeJSONLines(out, names, format)
	case lower == "show collections" || lower == "show tables":
		dbName := *currentDB
		if dbName == "" {
			dbName = "default"
		}
		var names []string
		if dataDir != "" {
			cat, err := doc.OpenCatalog(dataDir)
			if err != nil {
				return err
			}
			names = cat.ListCollections(dbName)
		}
		return writeJSONLines(out, names, format)
	case strings.HasPrefix(stmt, "db."):
		return executeDBMethod(ctx, db, currentDB, stmt, format, out)
	default:
		return core.Newf(core.KindValidation, "unsupported MQL statement %q", stmt)
	}
}

func writeJSONLines(out io.Writer, values []string, format string) error {
	items := make([]string, len(values))
	for i, v := range values {
		b, _ := json.Marshal(v)
		items[i] = string(b)
	}
	if format == "json" || format == "extjson" {
		fmt.Fprintf(out, "[%s]\n", strings.Join(items, ","))
		return nil
	}
	for _, it := range items {
		fmt.Fprintln(out, it)
	}
	return nil
}

func splitTopLevelArgs(s string) []string {
	var out []string
	depth := 0
	inDouble, inSingle, esc := false, false, false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if esc {
			esc = false
			continue
		}
		if inDouble {
			if c == '\\' {
				esc = true
			} else if c == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if c == '\\' {
				esc = true
			} else if c == '\'' {
				inSingle = false
			}
			continue
		}
		switch c {
		case '"':
			inDouble = true
		case '\'':
			inSingle = true
		case '{', '[', '(':
			depth++
		case '}', ']', ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
	}
	if rest := strings.TrimSpace(s[start:]); rest != "" {
		out = append(out, rest)
	}
	return out
}

func parseJSONDocument(raw string, what string) (core.Document, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return core.Document{}, nil
	}
	// Tolerate single-quoted JSON by converting when needed.
	if !strings.HasPrefix(raw, "{") {
		return core.Document{}, core.Newf(core.KindValidation, "%s must be a JSON object", what)
	}
	doc, err := codec.FromJSON(raw)
	if err != nil {
		if alt, ok := singleQuoteToJSON(raw); ok {
			if doc2, err2 := codec.FromJSON(alt); err2 == nil {
				return doc2, nil
			}
		}
		if alt, ok := looseJSToJSON(raw); ok {
			if doc2, err2 := codec.FromJSON(alt); err2 == nil {
				return doc2, nil
			}
		}
		return core.Document{}, core.Wrap(core.KindValidation, err, "invalid %s", what)
	}
	return doc, nil
}

func singleQuoteToJSON(raw string) (string, bool) {
	var b strings.Builder
	changed := false
	inDouble, inSingle, esc := false, false, false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if esc {
			b.WriteByte(c)
			esc = false
			continue
		}
		if inDouble {
			b.WriteByte(c)
			if c == '\\' {
				esc = true
			} else if c == '"' {
				inDouble = false
			}
			continue
		}
		if inSingle {
			if c == '\\' {
				esc = true
				b.WriteByte(c)
				continue
			}
			if c == '\'' {
				b.WriteByte('"')
				inSingle = false
				changed = true
				continue
			}
			if c == '"' {
				b.WriteString(`\"`)
				continue
			}
			b.WriteByte(c)
			continue
		}
		switch c {
		case '"':
			inDouble = true
			b.WriteByte(c)
		case '\'':
			inSingle = true
			changed = true
			b.WriteByte('"')
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), changed
}

func looseJSToJSON(raw string) (string, bool) {
	var b strings.Builder
	stack := make([]byte, 0, 8)
	keyPos := false
	changed := false
	i := 0
	copyString := func(quote byte) {
		b.WriteByte('"')
		i++
		for i < len(raw) {
			c := raw[i]
			if c == '\\' && i+1 < len(raw) {
				b.WriteByte(raw[i])
				b.WriteByte(raw[i+1])
				i += 2
				continue
			}
			if c == quote {
				i++
				break
			}
			switch c {
			case '"':
				if quote != '"' {
					b.WriteString("\\\"")
					i++
					continue
				}
				b.WriteByte(c)
			case '\n':
				b.WriteString("\\n")
			case '\r':
				b.WriteString("\\r")
			case '\t':
				b.WriteString("\\t")
			default:
				b.WriteByte(c)
			}
			i++
		}
		b.WriteByte('"')
	}
	for i < len(raw) {
		c := raw[i]
		switch c {
		case ' ', '\t', '\r', '\n':
			b.WriteByte(c)
			i++
		case '"':
			copyString('"')
			keyPos = false
		case '\'':
			changed = true
			copyString('\'')
			keyPos = false
		case '{':
			stack = append(stack, '{')
			b.WriteByte(c)
			i++
			keyPos = true
		case '[':
			stack = append(stack, '[')
			b.WriteByte(c)
			i++
			keyPos = false
		case '}', ']':
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			b.WriteByte(c)
			i++
			keyPos = false
		case ',':
			b.WriteByte(c)
			i++
			if len(stack) > 0 && stack[len(stack)-1] == '{' {
				keyPos = true
			}
		case ':':
			b.WriteByte(c)
			i++
			keyPos = false
		default:
			if keyPos && len(stack) > 0 && stack[len(stack)-1] == '{' {
				start := i
				for i < len(raw) && raw[i] != ':' && raw[i] != ' ' && raw[i] != '\t' && raw[i] != '\r' && raw[i] != '\n' {
					i++
				}
				key := raw[start:i]
				if key == "" {
					b.WriteByte(c)
					i++
					keyPos = false
					continue
				}
				changed = true
				b.WriteString(strconv.Quote(key))
				keyPos = false
			} else {
				b.WriteByte(c)
				i++
			}
		}
	}
	return b.String(), changed
}

func parseFilterRaw(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "{}", nil
	}
	doc, err := parseJSONDocument(raw, "filter")
	if err != nil {
		return "", err
	}
	s, err := codec.ToExtendedJSON(doc)
	if err != nil {
		return "", err
	}
	return s, nil
}

func qualifiedCollectionName(currentDB, coll string) string {
	if strings.Contains(coll, ".") {
		return coll
	}
	dbName := currentDB
	if dbName == "" {
		dbName = "default"
	}
	return dbName + "." + coll
}

func executeDBMethod(ctx context.Context, db *edge.EmbeddedDB, currentDB *string, stmt, format string, out io.Writer) error {
	openParen := strings.Index(stmt, "(")
	if openParen < 0 {
		return core.Newf(core.KindValidation, "expected method call syntax db.<collection>.<method>(...)")
	}
	closeParen := strings.LastIndex(stmt, ")")
	if closeParen < openParen {
		return core.Newf(core.KindValidation, "unbalanced parentheses in %q", stmt)
	}
	if tail := strings.TrimSpace(stmt[closeParen+1:]); tail != "" {
		return core.Newf(core.KindValidation, "unexpected trailing text %q", tail)
	}
	head := strings.TrimSpace(stmt[:openParen])
	lastDot := strings.LastIndex(head, ".")
	if lastDot < 0 {
		return core.Newf(core.KindValidation, "missing method name in %q", stmt)
	}
	method := head[lastDot+1:]
	receiver := strings.TrimSpace(head[len("db."):lastDot])
	if receiver == "" {
		return core.Newf(core.KindValidation, "missing collection in %q", stmt)
	}
	// db.getCollection("name").method(...) support
	if receiver == "getCollection" && strings.HasSuffix(strings.ToLower(head[:lastDot]), `("`) {
		// not expected; ignore
	}
	rawArgs := splitTopLevelArgs(stmt[openParen+1 : closeParen])
	collName := qualifiedCollectionName(*currentDB, receiver)
	coll := db.Collection(collName)
	lowerMethod := strings.ToLower(method)
	switch lowerMethod {
	case "find", "findone":
		filterRaw := "{}"
		if len(rawArgs) >= 1 && strings.TrimSpace(rawArgs[0]) != "" {
			var err error
			filterRaw, err = parseFilterRaw(rawArgs[0])
			if err != nil {
				return err
			}
		}
		opts := doc.FindOptions{}
		if len(rawArgs) >= 2 {
			arg := strings.TrimSpace(rawArgs[1])
			if strings.HasPrefix(arg, "{") {
				d, err := parseJSONDocument(arg, "find argument")
				if err != nil {
					return err
				}
				if looksLikeFindOptions(d) {
					if err := applyFindOptions(&opts, d); err != nil {
						return err
					}
				} else {
					s, err := codec.ToExtendedJSON(d)
					if err != nil {
						return err
					}
					opts.Projection = s
				}
			}
		}
		if lowerMethod == "findone" {
			opts.Limit = 1
		}
		cursor, err := coll.Find(ctx, filterRaw, opts)
		if err != nil {
			return err
		}
		defer cursor.Close()
		var docs []core.Document
		for {
			d, ok, err := cursor.Next(ctx)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			docs = append(docs, d)
		}
		return writeDocsResult(out, docs, format)
	case "insertone":
		if len(rawArgs) != 1 {
			return core.Newf(core.KindValidation, "insertOne requires one document argument")
		}
		doc, err := parseJSONDocument(rawArgs[0], "insertOne document")
		if err != nil {
			return err
		}
		id, err := coll.InsertOne(ctx, doc)
		if err != nil {
			return err
		}
		return writeWriteResult(out, "insertedId", id, format)
	case "insertmany":
		if len(rawArgs) != 1 {
			return core.Newf(core.KindValidation, "insertMany requires an array argument")
		}
		val, err := parseJSONValueRaw(rawArgs[0])
		if err != nil {
			return err
		}
		if val.Kind != core.KindArray {
			return core.Newf(core.KindValidation, "insertMany requires an array of documents")
		}
		ids := make([]core.Value, 0, len(val.Array))
		for _, el := range val.Array {
			if el.Kind != core.KindDocument {
				return core.Newf(core.KindValidation, "insertMany elements must be documents")
			}
			id, err := coll.InsertOne(ctx, el.Doc)
			if err != nil {
				return err
			}
			ids = append(ids, id)
		}
		return writeInsertedIDs(out, ids, format)
	case "updateone":
		if len(rawArgs) != 2 {
			return core.Newf(core.KindValidation, "updateOne requires filter and update arguments")
		}
		filterRaw, err := parseFilterRaw(rawArgs[0])
		if err != nil {
			return err
		}
		updateRaw, err := canonicalArgJSON(rawArgs[1], "update")
		if err != nil {
			return err
		}
		res, err := coll.UpdateOne(ctx, filterRaw, updateRaw)
		if err != nil {
			return err
		}
		return writeUpdateResult(out, res, format)
	case "deleteone", "delete", "remove":
		if len(rawArgs) != 1 {
			return core.Newf(core.KindValidation, "%s requires a filter argument", method)
		}
		filterRaw, err := parseFilterRaw(rawArgs[0])
		if err != nil {
			return err
		}
		res, err := coll.DeleteOne(ctx, filterRaw)
		if err != nil {
			return err
		}
		return writeDeleteResult(out, res, format)
	case "countdocuments", "count":
		filterRaw := "{}"
		if len(rawArgs) >= 1 && strings.TrimSpace(rawArgs[0]) != "" {
			var err error
			filterRaw, err = parseFilterRaw(rawArgs[0])
			if err != nil {
				return err
			}
		}
		f, err := doc.ParseFilter(filterRaw)
		if err != nil {
			return err
		}
		cursor, err := coll.Find(ctx, filterRaw)
		if err != nil {
			return err
		}
		defer cursor.Close()
		var n uint64
		for {
			_, ok, err := cursor.Next(ctx)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			n++
		}
		_ = f
		return writeCountResult(out, n, format)
	case "aggregate":
		if len(rawArgs) != 1 {
			return core.Newf(core.KindValidation, "aggregate requires a pipeline array argument")
		}
		rawPipeline := strings.TrimSpace(rawArgs[0])
		if alt, ok := looseJSToJSON(rawPipeline); ok {
			rawPipeline = alt
		}
		stages, err := query.ParsePipelineStagesJSON(rawPipeline)
		if err != nil {
			return err
		}
		cursor, err := coll.Find(ctx, "{}")
		if err != nil {
			return err
		}
		defer cursor.Close()
		var input []core.Document
		for {
			d, ok, err := cursor.Next(ctx)
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			input = append(input, d)
		}
		result, err := query.ExecutePipeline(ctx, stages, input, query.PipelineOptions{NowMS: 1700000000000})
		if err != nil {
			return err
		}
		return writeDocsResult(out, result, format)
	default:
		return core.Newf(core.KindUnsupported, "unsupported MQL method %q", method)
	}
}

func parseJSONValueRaw(raw string) (core.Value, error) {
	raw = strings.TrimSpace(raw)
	doc, err := codec.FromJSON(`{"v":` + raw + `}`)
	if err != nil {
		if alt, ok := singleQuoteToJSON(raw); ok {
			if doc2, err2 := codec.FromJSON(`{"v":` + alt + `}`); err2 == nil {
				if v, ok := codec.Get(doc2, "v"); ok {
					return v, nil
				}
				return core.Value{}, core.Newf(core.KindValidation, "invalid JSON value")
			}
		}
		if alt, ok := looseJSToJSON(raw); ok {
			if doc2, err2 := codec.FromJSON(`{"v":` + alt + `}`); err2 == nil {
				if v, ok := codec.Get(doc2, "v"); ok {
					return v, nil
				}
			}
		}
		return core.Value{}, core.Wrap(core.KindValidation, err, "invalid JSON value")
	}
	v, _ := codec.Get(doc, "v")
	return v, nil
}

func canonicalArgJSON(raw, what string) (string, error) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(raw, "{") {
		return "", core.Newf(core.KindValidation, "%s must be a JSON object", what)
	}
	d, err := parseJSONDocument(raw, what)
	if err != nil {
		return "", err
	}
	return codec.ToExtendedJSON(d)
}

func looksLikeFindOptions(d core.Document) bool {
	for _, f := range d {
		switch strings.ToLower(f.Key) {
		case "sort", "limit", "skip", "projection", "batchsize", "singlebatch", "maxTimems", "allowdiskuse":
			return true
		}
	}
	return false
}

func applyFindOptions(opts *doc.FindOptions, d core.Document) error {
	for _, f := range d {
		switch strings.ToLower(f.Key) {
		case "projection":
			if f.Value.Kind != core.KindDocument {
				return core.Newf(core.KindValidation, "projection must be a document")
			}
			s, err := codec.ToExtendedJSON(f.Value.Doc)
			if err != nil {
				return err
			}
			opts.Projection = s
		case "sort":
			if f.Value.Kind != core.KindDocument {
				return core.Newf(core.KindValidation, "sort must be a document")
			}
			s, err := codec.ToExtendedJSON(f.Value.Doc)
			if err != nil {
				return err
			}
			opts.Sort = s
		case "limit":
			n, ok := numericCLI(f.Value)
			if !ok || n < 0 {
				return core.Newf(core.KindValidation, "limit must be a non-negative number")
			}
			opts.Limit = uint64(n)
		case "skip":
			n, ok := numericCLI(f.Value)
			if !ok || n < 0 {
				return core.Newf(core.KindValidation, "skip must be a non-negative number")
			}
			opts.Skip = uint64(n)
		case "batchsize":
			n, ok := numericCLI(f.Value)
			if !ok || n < 0 {
				return core.Newf(core.KindValidation, "batchSize must be a non-negative number")
			}
			opts.BatchSize = uint32(n)
		case "singlebatch":
			if f.Value.Kind == core.KindBool {
				opts.SingleBatch = f.Value.Bool
			}
		case "allowdiskuse":
			if f.Value.Kind == core.KindBool {
				opts.AllowDiskUse = f.Value.Bool
			}
		case "maxtimems":
			if n, ok := numericCLI(f.Value); ok && n >= 0 {
				opts.MaxTimeMS = uint64(n)
			}
		}
	}
	return nil
}

func numericCLI(v core.Value) (int64, bool) {
	switch v.Kind {
	case core.KindInt32:
		return int64(v.Int32), true
	case core.KindInt64:
		return v.Int64, true
	case core.KindDouble:
		return int64(v.Double), true
	default:
		return 0, false
	}
}

func extJSONDocString(doc core.Document) string {
	s, err := codec.ToExtendedJSON(doc)
	if err != nil {
		b, _ := json.Marshal(doc)
		return string(b)
	}
	return s
}

func extJSONValueString(v core.Value) string {
	raw := extJSONDocString(core.Document{{Key: "v", Value: v}})
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		b, _ := json.Marshal(v)
		return string(b)
	}
	if b, ok := m["v"]; ok {
		return string(b)
	}
	return "null"
}

func writeDocsResult(out io.Writer, docs []core.Document, format string) error {
	if format == "json" || format == "extjson" {
		parts := make([]string, len(docs))
		for i, d := range docs {
			parts[i] = extJSONDocString(d)
		}
		fmt.Fprintf(out, "[%s]\n", strings.Join(parts, ","))
		return nil
	}
	for _, d := range docs {
		fmt.Fprintln(out, extJSONDocString(d))
	}
	return nil
}

func writeWriteResult(out io.Writer, key string, value core.Value, format string) error {
	fmt.Fprintf(out, `{"acknowledged":true,%q:%s}`+"\n", key, extJSONValueString(value))
	return nil
}

func writeInsertedIDs(out io.Writer, ids []core.Value, format string) error {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = extJSONValueString(id)
	}
	fmt.Fprintf(out, `{"acknowledged":true,"insertedIds":[%s]}`+"\n", strings.Join(parts, ","))
	return nil
}

func writeUpdateResult(out io.Writer, res doc.WriteResult, format string) error {
	fmt.Fprintf(out, `{"acknowledged":true,"matchedCount":%d,"modifiedCount":%d}`+"\n", res.MatchedCount, res.ModifiedCount)
	return nil
}

func writeDeleteResult(out io.Writer, res doc.WriteResult, format string) error {
	fmt.Fprintf(out, `{"acknowledged":true,"deletedCount":%d}`+"\n", res.DeletedCount)
	return nil
}

func writeCountResult(out io.Writer, n uint64, format string) error {
	if format == "table" || format == "" {
		fmt.Fprintln(out, n)
		return nil
	}
	fmt.Fprintf(out, `{"count":%d}`+"\n", n)
	return nil
}
