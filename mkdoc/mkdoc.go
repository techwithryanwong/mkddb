// Package mkdoc opens a document database for use directly from Go.
package mkdoc

import (
	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/doc"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/edge"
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
