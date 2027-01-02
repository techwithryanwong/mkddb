package protocol

import (
	"encoding/binary"
	"fmt"
	"math"
	"strconv"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// encodeGetMoreRawReply builds a getMore wire reply directly from the cursor's
// already-encoded BSON documents. The generic dispatcher path decodes each
// returned document into core.Document and re-encodes the whole reply; for
// large ranges (10k-document metric queries) that double conversion dominates.
func encodeGetMoreRawReply(ns string, cursorID int64, docs [][]byte) (WireDoc, error) {
	// nextBatch array document (keys "0", "1", ... with embedded documents).
	arr := make([]byte, 4, 5+len(docs)*32)
	for i, raw := range docs {
		if len(raw) < 5 || int(int32(binary.LittleEndian.Uint32(raw[:4]))) != len(raw) {
			return nil, core.Newf(core.KindCorrupt, "cursor document %d is not valid BSON", i)
		}
		arr = append(arr, 0x03)
		arr = strconv.AppendInt(arr, int64(i), 10)
		arr = append(arr, 0)
		arr = append(arr, raw...)
	}
	arr = append(arr, 0)
	binary.LittleEndian.PutUint32(arr[:4], uint32(len(arr)))

	// cursor subdocument: {id: int64, ns: string, nextBatch: [...]}
	cur := make([]byte, 4, 64+len(ns)+len(arr))
	cur = append(cur, 0x12)
	cur = append(cur, "id"...)
	cur = append(cur, 0)
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], uint64(cursorID))
	cur = append(cur, tmp[:]...)
	cur = append(cur, 0x02)
	cur = append(cur, "ns"...)
	cur = append(cur, 0)
	binary.LittleEndian.PutUint32(tmp[:4], uint32(len(ns)+1))
	cur = append(cur, tmp[:4]...)
	cur = append(cur, ns...)
	cur = append(cur, 0)
	cur = append(cur, 0x04)
	cur = append(cur, "nextBatch"...)
	cur = append(cur, 0)
	cur = append(cur, arr...)
	cur = append(cur, 0)
	binary.LittleEndian.PutUint32(cur[:4], uint32(len(cur)))

	// outer reply: {cursor: {...}, ok: 1.0}
	out := make([]byte, 4, 32+len(cur))
	out = append(out, 0x03)
	out = append(out, "cursor"...)
	out = append(out, 0)
	out = append(out, cur...)
	out = append(out, 0x01)
	out = append(out, "ok"...)
	out = append(out, 0)
	binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(1))
	out = append(out, tmp[:]...)
	out = append(out, 0)
	binary.LittleEndian.PutUint32(out[:4], uint32(len(out)))
	return WireDoc(out), nil
}

// tryFastGetMore serves getMore directly from the shared cursor table with a
// single BSON encode of the reply. It returns handled=false for parse errors or
// non-getMore commands so the normal dispatcher error path is preserved.
func (c *mongoConn) tryFastGetMore(db string, doc core.Document) (WireDoc, bool, error) {
	if c.dispatcher == nil || c.dispatcher.Cursors == nil {
		return nil, false, nil
	}
	req, err := c.dispatcher.Parse(db, doc)
	if err != nil || req.GetMore == nil || docIsTransactional(doc) {
		return nil, false, nil
	}
	cursors := c.dispatcher.Cursors
	var batchSize uint32
	if req.GetMore.BatchSize != nil {
		batchSize = uint32(*req.GetMore.BatchSize)
	}
	docs, gerr := cursors.GetMoreContext(c.ctx, CursorID(req.GetMore.CursorID), batchSize)
	if gerr != nil {
		if core.IsKind(gerr, core.KindNotFound) || core.IsKind(gerr, core.KindTimeout) {
			return nil, true, NewCodeError(CodeCursorNotFound, fmt.Sprintf("cursor id %d not found", req.GetMore.CursorID))
		}
		return nil, true, gerr
	}
	var reportID int64
	if cursors.Contains(CursorID(req.GetMore.CursorID)) {
		reportID = req.GetMore.CursorID
	}
	reply, err := encodeGetMoreRawReply(db+"."+req.GetMore.Collection, reportID, docs)
	if err != nil {
		return nil, true, err
	}
	return reply, true, nil
}
