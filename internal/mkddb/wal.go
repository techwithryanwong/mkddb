package mkddb

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	walMagic          = "FWAL"
	walFormatVersion  = byte(1)
	walFrameHeaderLen = 32

	walBegin          = byte(1)
	walRow            = byte(2)
	walCommit         = byte(3)
	walAbort          = byte(4)
	walTxBegin        = byte(5)
	walTxCommitLegacy = byte(6)
	walTxCommit       = byte(9)
	walUndo           = byte(7)
	walRowCompressed  = byte(8)
	// walUndoEmpty marks a committed row whose pre-image was the all-zero empty
	// slot (a fresh insert). Recovery expands it to a zero row without carrying
	// a full row_width payload in the WAL.
	walUndoEmpty = byte(10)
	// walSingleRow combines begin + optional undo + row + commit for a simple
	// autocommit single-row statement. Header byte 6 carries walSingleFlag*.
	walSingleRow        = byte(11)
	walSingleFlagHasOld = byte(1)
	walSingleFlagEmpty  = byte(2)
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type walFrame struct {
	Type    byte
	Flags   byte
	LSN     uint64
	Slot    uint64
	Payload []byte
}

func encodeWalFrame(typ byte, lsn, slot uint64, payload []byte) []byte {
	return encodeWalFrameInto(nil, typ, lsn, slot, payload)
}

func encodeWalFrameInto(dst []byte, typ byte, lsn, slot uint64, payload []byte) []byte {
	n := walFrameHeaderLen + len(payload)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	copy(dst[0:4], walMagic)
	dst[4] = walFormatVersion
	dst[5] = typ
	dst[6] = 0
	dst[7] = 0
	binary.LittleEndian.PutUint64(dst[8:16], lsn)
	binary.LittleEndian.PutUint64(dst[16:24], slot)
	binary.LittleEndian.PutUint32(dst[24:28], uint32(len(payload)))
	copy(dst[walFrameHeaderLen:], payload)
	crc := crc32.Checksum(dst[:28], crcTable)
	crc = crc32.Update(crc, crcTable, payload)
	binary.LittleEndian.PutUint32(dst[28:32], crc)
	return dst
}

// encodeSingleRowFrameInto encodes a combined autocommit single-row frame.
// flags is stored in reserved header byte 6; the payload is the optional
// old-row pre-image (when HasOld) followed by the new row.
func encodeSingleRowFrameInto(dst []byte, lsn, slot uint64, flags byte, oldRow, newRow []byte) []byte {
	oldLen := 0
	if flags&walSingleFlagHasOld != 0 {
		oldLen = len(oldRow)
	}
	plen := oldLen + len(newRow)
	n := walFrameHeaderLen + plen
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	copy(dst[0:4], walMagic)
	dst[4] = walFormatVersion
	dst[5] = walSingleRow
	dst[6] = flags
	dst[7] = 0
	binary.LittleEndian.PutUint64(dst[8:16], lsn)
	binary.LittleEndian.PutUint64(dst[16:24], slot)
	binary.LittleEndian.PutUint32(dst[24:28], uint32(plen))
	payload := dst[walFrameHeaderLen:]
	if oldLen > 0 {
		copy(payload[:oldLen], oldRow)
	}
	copy(payload[oldLen:], newRow)
	crc := crc32.Checksum(dst[:28], crcTable)
	crc = crc32.Update(crc, crcTable, payload)
	binary.LittleEndian.PutUint32(dst[28:32], crc)
	return dst
}

// decodeWalFrame decodes a frame at data[off:], returning the next offset.
func decodeWalFrame(data []byte, off int) (walFrame, int, error) {
	if off+walFrameHeaderLen > len(data) {
		return walFrame{}, off, io.ErrUnexpectedEOF
	}
	h := data[off : off+walFrameHeaderLen]
	if string(h[0:4]) != walMagic {
		return walFrame{}, off, errors.New("bad WAL magic")
	}
	if h[4] != walFormatVersion {
		return walFrame{}, off, fmt.Errorf("unsupported WAL version %d", h[4])
	}
	typ := h[5]
	flags := h[6]
	lsn := binary.LittleEndian.Uint64(h[8:16])
	slot := binary.LittleEndian.Uint64(h[16:24])
	plen := int(binary.LittleEndian.Uint32(h[24:28]))
	if plen < 0 || off+walFrameHeaderLen+plen > len(data) {
		return walFrame{}, off, io.ErrUnexpectedEOF
	}
	payload := data[off+walFrameHeaderLen : off+walFrameHeaderLen+plen]
	wantCRC := binary.LittleEndian.Uint32(h[28:32])
	crc := crc32.Checksum(h[:28], crcTable)
	crc = crc32.Update(crc, crcTable, payload)
	if crc != wantCRC {
		return walFrame{}, off, errors.New("WAL frame CRC mismatch")
	}
	return walFrame{Type: typ, Flags: flags, LSN: lsn, Slot: slot, Payload: payload}, off + walFrameHeaderLen + plen, nil
}

// compressRowPayload compresses a fixed-width row with zlib. It returns the
// compressed bytes and whether compression reduced the payload size.
func compressRowPayload(row []byte) ([]byte, bool) {
	var buf bytes.Buffer
	zw := zlib.NewWriter(&buf)
	if _, err := zw.Write(row); err != nil {
		return nil, false
	}
	if err := zw.Close(); err != nil {
		return nil, false
	}
	out := buf.Bytes()
	if len(out) >= len(row) {
		return nil, false
	}
	return out, true
}

func decompressRowPayload(payload []byte) ([]byte, error) {
	zr, err := zlib.NewReader(bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return io.ReadAll(zr)
}

// commitLogPath returns the directory-level transaction commit-decision log.
func commitLogPath(dir string) string { return filepath.Join(dir, "txcommit.log") }

// readCommitLog returns the set of transaction IDs that have a durable commit
// decision. A torn trailing line without a newline is ignored.
func readCommitLog(dir string) map[string]bool {
	out := map[string]bool{}
	data, err := os.ReadFile(commitLogPath(dir))
	if err != nil {
		return out
	}
	for len(data) > 0 {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			break
		}
		id := string(bytes.TrimSpace(data[:i]))
		if id != "" {
			out[id] = true
		}
		data = data[i+1:]
	}
	return out
}

func appendCommitDecision(dir, txID string) error {
	if txID == "" {
		return nil
	}
	f, err := os.OpenFile(commitLogPath(dir), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write([]byte(txID + "\n")); err != nil {
		return err
	}
	return f.Sync()
}

func clearCommitLog(dir string) {
	_ = os.Truncate(commitLogPath(dir), 0)
}

// walRecoveryGroup is one statement's frames (legacy autocommit or belonging to
// an explicit transaction ID).
type walRecoveryGroup struct {
	txID   string
	legacy bool
	rows   []walFrame
	undos  []walFrame
}

// recoverWAL replays committed row after-images from walPath into dataPath,
// dropping incomplete/corrupt tails and uncommitted transactions, then truncates WAL.
func recoverWAL(dataPath, walPath string, rowWidth int) error {
	return recoverWALWithCommits(dataPath, walPath, rowWidth, nil)
}

// walApplyCallback receives each committed row replay with its pre-image
// (from a walUndo frame when present, otherwise the current on-disk row) and
// the post-image. txID is empty for legacy autocommit statements; groupIdx is
// the statement group's chronological index in the WAL.
type walApplyCallback func(slot uint64, oldRow, newRow []byte, txID string, groupIdx int)

// recoverWALWithCommits also resolves explicit multi-statement transaction
// groups: committed txIDs have their row after-images applied, while
// uncommitted txIDs are reverted to their first pre-image (UNDO frame).
func recoverWALWithCommits(dataPath, walPath string, rowWidth int, committed map[string]bool) error {
	return recoverWALWithCommitsHook(dataPath, walPath, rowWidth, committed, nil)
}

func recoverWALWithCommitsHook(dataPath, walPath string, rowWidth int, committed map[string]bool, onApply walApplyCallback) error {
	walData, err := os.ReadFile(walPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read WAL: %w", err)
	}
	if len(walData) == 0 {
		return nil
	}
	df, err := os.OpenFile(dataPath, os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open data for WAL recovery: %w", err)
	}
	defer df.Close()

	decided := map[string]bool{}
	for id, ok := range committed {
		if ok && id != "" {
			decided[id] = true
		}
	}
	var groups []walRecoveryGroup
	var txnRows []walFrame
	var txnUndos []walFrame
	var zeroRow []byte
	inStmt := false
	currentTx := ""
	off := 0
	for off < len(walData) {
		fr, next, err := decodeWalFrame(walData, off)
		if err != nil {
			// Corrupt or incomplete tail: stop; only fully committed work before it survives.
			break
		}
		switch fr.Type {
		case walTxBegin:
			currentTx = string(fr.Payload)
		case walBegin:
			txnRows = txnRows[:0]
			txnUndos = txnUndos[:0]
			inStmt = true
		case walRow, walRowCompressed:
			if !inStmt {
				off = len(walData)
				continue
			}
			payload := fr.Payload
			if fr.Type == walRowCompressed {
				dec, derr := decompressRowPayload(payload)
				if derr != nil {
					return fmt.Errorf("WAL decompress slot %d: %w", fr.Slot, derr)
				}
				payload = dec
			}
			if len(payload) != rowWidth {
				return fmt.Errorf("WAL row payload length %d != row_width %d", len(payload), rowWidth)
			}
			txnRows = append(txnRows, walFrame{Type: walRow, LSN: fr.LSN, Slot: fr.Slot, Payload: payload})
		case walUndo:
			if !inStmt {
				off = len(walData)
				continue
			}
			if len(fr.Payload) != rowWidth {
				return fmt.Errorf("WAL undo payload length %d != row_width %d", len(fr.Payload), rowWidth)
			}
			txnUndos = append(txnUndos, fr)
		case walUndoEmpty:
			if !inStmt {
				off = len(walData)
				continue
			}
			if zeroRow == nil {
				zeroRow = make([]byte, rowWidth)
			}
			txnUndos = append(txnUndos, walFrame{Type: walUndo, LSN: fr.LSN, Slot: fr.Slot, Payload: zeroRow})
		case walSingleRow:
			flags := fr.Flags
			oldLen := 0
			if flags&walSingleFlagHasOld != 0 {
				oldLen = rowWidth
			}
			if len(fr.Payload) != oldLen+rowWidth {
				return fmt.Errorf("WAL single-row payload length %d != expected %d", len(fr.Payload), oldLen+rowWidth)
			}
			rows := []walFrame{{Type: walRow, LSN: fr.LSN, Slot: fr.Slot, Payload: fr.Payload[oldLen:]}}
			var undos []walFrame
			if oldLen > 0 {
				undos = []walFrame{{Type: walUndo, LSN: fr.LSN, Slot: fr.Slot, Payload: fr.Payload[:oldLen]}}
			} else if flags&walSingleFlagEmpty != 0 {
				if zeroRow == nil {
					zeroRow = make([]byte, rowWidth)
				}
				undos = []walFrame{{Type: walUndo, LSN: fr.LSN, Slot: fr.Slot, Payload: zeroRow}}
			}
			groups = append(groups, walRecoveryGroup{txID: "", legacy: true, rows: rows, undos: undos})
		case walCommit:
			if inStmt {
				rows := append([]walFrame(nil), txnRows...)
				undos := append([]walFrame(nil), txnUndos...)
				groups = append(groups, walRecoveryGroup{txID: currentTx, legacy: currentTx == "", rows: rows, undos: undos})
			}
			inStmt = false
			txnRows = txnRows[:0]
			txnUndos = txnUndos[:0]
			currentTx = ""
		case walTxCommit:
			// Durable commit decision embedded in the per-table WAL. Unlike
			// rollback/abort markers this does not discard in-flight statement
			// frames; the decision applies to the named txID across ALL WALs.
			if id := string(fr.Payload); id != "" {
				decided[id] = true
			}
		case walTxCommitLegacy, walAbort:
			inStmt = false
			txnRows = txnRows[:0]
			txnUndos = txnUndos[:0]
			currentTx = ""
		default:
			off = len(walData)
			continue
		}
		off = next
	}

	// Precompute the first (earliest) undo image per slot for each transaction
	// and the index of each transaction's last group. Uncommitted transactions
	// are reverted once, at their last group's chronological position.
	firstUndo := map[string]map[uint64][]byte{}
	lastGroup := map[string]int{}
	for gi, g := range groups {
		if g.legacy {
			continue
		}
		if firstUndo[g.txID] == nil {
			firstUndo[g.txID] = map[uint64][]byte{}
		}
		for _, u := range g.undos {
			if _, exists := firstUndo[g.txID][u.Slot]; !exists {
				cp := make([]byte, len(u.Payload))
				copy(cp, u.Payload)
				firstUndo[g.txID][u.Slot] = cp
			}
		}
		lastGroup[g.txID] = gi
	}

	committedAny := false
	writeRowRaw := func(slot uint64, payload []byte) error {
		o := int64(HeaderSize) + int64(slot)*int64(rowWidth)
		if _, err := df.WriteAt(payload, o); err != nil {
			return fmt.Errorf("WAL replay slot %d: %w", slot, err)
		}
		committedAny = true
		return nil
	}
	applyGroupRows := func(gi int, g walRecoveryGroup) error {
		undoQ := map[uint64][][]byte{}
		for _, u := range g.undos {
			undoQ[u.Slot] = append(undoQ[u.Slot], u.Payload)
		}
		unitTx := ""
		if !g.legacy {
			unitTx = "tx:" + g.txID
		} else {
			unitTx = "stmt:" + fmt.Sprint(gi)
		}
		for _, r := range g.rows {
			var oldRow []byte
			if onApply != nil {
				if q := undoQ[r.Slot]; len(q) > 0 {
					oldRow = append([]byte(nil), q[0]...)
					undoQ[r.Slot] = q[1:]
				} else {
					fallback := make([]byte, rowWidth)
					o := int64(HeaderSize) + int64(r.Slot)*int64(rowWidth)
					if _, rerr := df.ReadAt(fallback, o); rerr != nil && !errors.Is(rerr, io.EOF) {
						return fmt.Errorf("WAL replay read old slot %d: %w", r.Slot, rerr)
					}
					oldRow = fallback
				}
			}
			if err := writeRowRaw(r.Slot, r.Payload); err != nil {
				return err
			}
			if onApply != nil {
				onApply(r.Slot, oldRow, append([]byte(nil), r.Payload...), unitTx, gi)
			}
		}
		return nil
	}
	for gi, g := range groups {
		if g.legacy {
			if err := applyGroupRows(gi, g); err != nil {
				return err
			}
			continue
		}
		if g.txID != "" && decided[g.txID] {
			if err := applyGroupRows(gi, g); err != nil {
				return err
			}
			continue
		}
		// Explicit tx with no durable commit decision: revert once at its last
		// group's chronological position.
		if lastGroup[g.txID] == gi {
			for slot, old := range firstUndo[g.txID] {
				if err := writeRowRaw(slot, old); err != nil {
					return err
				}
			}
		}
	}
	if committedAny {
		if err := df.Sync(); err != nil {
			return fmt.Errorf("sync data after WAL recovery: %w", err)
		}
	}
	// All committed frames are durably applied; reset WAL.
	if err := os.Truncate(walPath, 0); err != nil {
		return fmt.Errorf("truncate recovered WAL: %w", err)
	}
	return nil
}
