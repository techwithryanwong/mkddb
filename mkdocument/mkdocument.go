// Package mkdocument opens a document database for use directly from Go.
package mkdocument

import (
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/edge"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/index"
)

type DB = edge.EmbeddedDB
type Collection = edge.EmbeddedCollection
type Cursor = edge.EmbeddedCursor
type Document = core.Document
type Field = core.Field
type Value = core.Value
type ValueKind = core.ValueKind
type ObjectID = core.ObjectID
type FindOptions = doc.FindOptions
type WriteResult = doc.WriteResult
type IndexSpec = index.IndexSpec
type IndexField = index.IndexField

func SimpleIndexSpec(name, path string) IndexSpec { return index.SimpleIndexSpec(name, path) }

const (
	KindNull     = core.KindNull
	KindBool     = core.KindBool
	KindInt32    = core.KindInt32
	KindInt64    = core.KindInt64
	KindDouble   = core.KindDouble
	KindString   = core.KindString
	KindDocument = core.KindDocument
	KindArray    = core.KindArray
	KindBinary   = core.KindBinary
	KindObjectID = core.KindObjectIDValue
	KindDateTime = core.KindDateTime
)

func Open(path string) (*DB, error) { return edge.OpenEmbedded(path) }
func OpenInMemory() (*DB, error)    { return edge.OpenInMemory() }
