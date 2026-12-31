package wal

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
	"github.com/techwithryanwong/mkddb/mkdoc/internal/storage"
)

// RecoveryReport summarizes a recovery pass.
type RecoveryReport struct {
	ReplayedRecords    uint64
	ReplayedTxns       uint64
	TruncatedTailBytes int64
	FirstLSN           core.LSN
	LastLSN            core.LSN
}

// Recover scans WAL segments from sinceLSN, decodes frames, reconstructs
// committed transactions, and calls apply for committed records (and records
// without an owning transaction) in LSN order.
func Recover(walDir string, sinceLSN core.LSN, apply func(*Record) error) (RecoveryReport, error) {
	report := RecoveryReport{}
	vfs := storage.DefaultVFS
	if err := vfs.MkdirAll(walDir, 0700); err != nil {
		// allow nonexistent
	}

	ids, err := listSegments(vfs, walDir)
	if err != nil {
		return report, err
	}
	// If no segments found, also scan files named wal.* directly.
	if len(ids) == 0 {
		entries, _ := os.ReadDir(walDir)
		for _, e := range entries {
			if e.IsDir() || !strings.HasPrefix(e.Name(), "wal.") {
				continue
			}
			id, perr := strconv.ParseUint(strings.TrimPrefix(e.Name(), "wal."), 10, 64)
			if perr == nil {
				ids = append(ids, SegmentID(id))
			}
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	}

	openTxns := map[core.TxnID][]*Record{}
	var committed []*Record
	var standalone []*Record
	truncated := false

	for _, id := range ids {
		path := segmentPath(walDir, id)
		file, err := vfs.Open(path, os.O_RDWR, 0600)
		if err != nil {
			return report, core.Wrap(core.KindIO, err, "opening WAL segment")
		}
		fi, err := file.Stat()
		if err != nil {
			file.Close()
			return report, storage.MapStorageError(err)
		}
		end := fi.Size()
		// read header
		var header [segmentHeaderSize]byte
		off := int64(0)
		if end >= segmentHeaderSize {
			if _, err := file.ReadAt(header[:], 0); err != nil {
				file.Close()
				return report, core.Wrap(core.KindIO, err, "reading WAL header")
			}
			if string(header[:8]) == segmentMagic {
				off = segmentHeaderSize
			}
		}
		if off == 0 {
			// no valid header; treat entire file? skip
			file.Close()
			continue
		}
		// validate base LSN from header
		baseLSN := core.LSN(binary.LittleEndian.Uint64(header[20:]))
		_ = baseLSN

		consumed := off
		for consumed < end {
			rec, n, rerr := readSegmentFrame(file, consumed, end)
			if rerr != nil {
				file.Close()
				return report, rerr
			}
			if rec == nil && n == 0 {
				// torn tail
				if !truncated {
					if terr := file.Truncate(consumed); terr == nil {
						_ = file.Sync()
					}
					report.TruncatedTailBytes += end - consumed
					truncated = true
				}
				break
			}
			if rec == nil {
				// incomplete
				if !truncated {
					_ = file.Truncate(consumed)
					_ = file.Sync()
					report.TruncatedTailBytes += end - consumed
					truncated = true
				}
				break
			}
			// process
			if uint64(rec.LSN) <= uint64(sinceLSN) {
				consumed += n
				continue
			}
			if report.FirstLSN == 0 || uint64(rec.LSN) < uint64(report.FirstLSN) {
				report.FirstLSN = rec.LSN
			}
			if uint64(rec.LSN) > uint64(report.LastLSN) {
				report.LastLSN = rec.LSN
			}

			if !rec.HasTxn {
				standalone = append(standalone, rec)
			} else {
				switch rec.Type {
				case RecTxBegin:
					openTxns[rec.TxnID] = append(openTxns[rec.TxnID], rec)
				case RecTxCommit:
					buf := openTxns[rec.TxnID]
					committed = append(committed, buf...)
					delete(openTxns, rec.TxnID)
					report.ReplayedTxns++
				case RecTxAbort:
					delete(openTxns, rec.TxnID)
				default:
					openTxns[rec.TxnID] = append(openTxns[rec.TxnID], rec)
				}
			}
			consumed += n
		}
		file.Close()
	}

	all := append([]*Record{}, standalone...)
	all = append(all, committed...)
	sort.Slice(all, func(i, j int) bool { return all[i].LSN < all[j].LSN })

	if apply != nil {
		for _, rec := range all {
			if err := apply(rec); err != nil {
				return report, err
			}
			report.ReplayedRecords++
		}
	} else {
		report.ReplayedRecords = uint64(len(all))
	}
	return report, nil
}

// DecodeAll reads all committed/standalone records without applying.
func DecodeAll(walDir string, sinceLSN core.LSN) ([]*Record, RecoveryReport, error) {
	var out []*Record
	report, err := Recover(walDir, sinceLSN, func(r *Record) error {
		out = append(out, r)
		return nil
	})
	return out, report, err
}

// RecoverParallel runs Recover over multiple WAL dirs concurrently.
func RecoverParallel(dirs []string, sinceLSN core.LSN, apply func(*Record) error) ([]RecoveryReport, error) {
	reports := make([]RecoveryReport, len(dirs))
	errs := make([]error, len(dirs))
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i, d := range dirs {
		i, d := i, d
		wg.Add(1)
		go func() {
			defer wg.Done()
			wrapped := apply
			if apply != nil {
				wrapped = func(r *Record) error {
					mu.Lock()
					defer mu.Unlock()
					return apply(r)
				}
			}
			rep, err := Recover(d, sinceLSN, wrapped)
			reports[i] = rep
			errs[i] = err
		}()
	}
	wg.Wait()
	for _, e := range errs {
		if e != nil {
			return reports, e
		}
	}
	return reports, nil
}

var _ = fmt.Sprintf
var _ = os.ReadFile
var _ = filepath.Join
var _ = strings.HasPrefix
