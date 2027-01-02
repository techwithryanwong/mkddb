package doc

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

// Cursor streams query results. Next returns (doc, true, nil) for each
// matching document and (nil, false, nil) after exhaustion. A cursor closes
// itself on exhaustion or on the first error.
type Cursor interface {
	Next(context.Context) (core.Document, bool, error)
	Close() error
}

type findCursor struct {
	policyEpoch           uint64
	handle                *CollectionHandle
	read                  func() (storage.DocRecord, error)
	filter                *Filter
	projection            *Projection
	deadline              time.Time
	skip, limit, returned uint64
	sorted                []core.Document
	selectFields          map[string]bool
	reuseDoc              bool
	docBuf                core.Document
	closed                bool
}

var _ Cursor = (*findCursor)(nil)

func (c *findCursor) match(ctx context.Context) (core.Document, bool, error) {
	for {
		if err := contextError(ctx); err != nil {
			return nil, false, err
		}
		if !c.deadline.IsZero() && time.Now().After(c.deadline) {
			return nil, false, core.Newf(core.KindTimeout, "find deadline exceeded")
		}
		if c.read == nil {
			if len(c.sorted) == 0 {
				return nil, false, nil
			}
			d := c.sorted[0]
			c.sorted[0] = nil
			c.sorted = c.sorted[1:]
			return d, true, nil
		}
		r, err := c.read()
		if errors.Is(err, io.EOF) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		if r.Deleted {
			continue
		}
		var d core.Document
		if c.reuseDoc {
			d, err = c.handle.decodeRecordSelectInto(r, c.selectFields, c.docBuf)
			c.docBuf = d
		} else {
			d, err = c.handle.decodeRecordSelect(r, c.selectFields)
		}
		if err != nil {
			return nil, false, err
		}
		ok, err := c.filter.Match(d)
		if err != nil || ok {
			return d, ok, err
		}
	}
}

func (c *findCursor) Next(ctx context.Context) (core.Document, bool, error) {
	if c.closed {
		return nil, false, nil
	}
	if c.policyEpoch != c.handle.PolicyEpoch() {
		_ = c.Close()
		return nil, false, core.Newf(core.KindConflict, "authorization changed during cursor")
	}
	if c.limit != 0 && c.returned == c.limit {
		_ = c.Close()
		return nil, false, nil
	}
	for {
		d, ok, err := c.match(ctx)
		if err != nil || !ok {
			_ = c.Close()
			return nil, false, err
		}
		if c.skip != 0 {
			c.skip--
			continue
		}
		if c.projection != nil {
			d, err = c.projection.Apply(d)
			if err != nil {
				_ = c.Close()
				return nil, false, err
			}
		}
		c.returned++
		return d, true, nil
	}
}

func (c *findCursor) Close() error {
	c.closed = true
	c.read = nil
	c.sorted = nil
	return nil
}

func eofRecordReader() func() (storage.DocRecord, error) {
	return func() (storage.DocRecord, error) { return storage.DocRecord{}, io.EOF }
}

func sliceRecordReader(recs []storage.DocRecord) func() (storage.DocRecord, error) {
	i := 0
	return func() (storage.DocRecord, error) {
		if i >= len(recs) {
			return storage.DocRecord{}, io.EOF
		}
		rec := recs[i]
		i++
		return rec, nil
	}
}

func singleRecordReader(rec storage.DocRecord) func() (storage.DocRecord, error) {
	done := false
	return func() (storage.DocRecord, error) {
		if done {
			return storage.DocRecord{}, io.EOF
		}
		done = true
		return rec, nil
	}
}

// decodeRecord is shared by cursors and point lookups.
func (h *CollectionHandle) decodeRecord(rec storage.DocRecord) (core.Document, error) {
	return h.decodeRecordSelect(rec, nil)
}

func (h *CollectionHandle) decodeRecordSelectInto(rec storage.DocRecord, fields map[string]bool, buf core.Document) (core.Document, error) {
	var (
		d   core.Document
		err error
	)
	if len(fields) == 0 {
		d, err = codec.DecodeBSON(rec.Bytes)
	} else {
		d, err = codec.DecodeBSONProjectionInto(rec.Bytes, fields, buf)
	}
	if err != nil {
		return nil, err
	}
	return h.upcast(d)
}

func (h *CollectionHandle) decodeRecordSelect(rec storage.DocRecord, fields map[string]bool) (core.Document, error) {
	var (
		d   core.Document
		err error
	)
	if len(fields) == 0 {
		d, err = codec.DecodeBSON(rec.Bytes)
	} else {
		d, err = codec.DecodeBSONProjection(rec.Bytes, fields)
	}
	if err != nil {
		return nil, err
	}
	return h.upcast(d)
}
