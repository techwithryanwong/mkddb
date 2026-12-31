package query

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/storage"
)

type SpillConfig struct {
	Dir               string
	MaxBytesPerQuery  int64
	MaxBytesTotal     int64
	Encrypt           func([]byte) ([]byte, error)
	Decrypt           func([]byte) ([]byte, error)
	RequireEncryption bool
	SpaceGuard        *storage.SpaceGuard
}

func SpillConfigFromCore(cfg core.Config) SpillConfig {
	dir := cfg.SpillDir
	if dir == "" {
		dir = filepath.Join(cfg.DataDir, "tmp")
	}
	return SpillConfig{Dir: dir, MaxBytesPerQuery: cfg.SpillMaxBytesPerQuery, MaxBytesTotal: cfg.SpillMaxBytesTotal}
}

type SpillMetrics struct {
	Bytes                           int64
	Files                           int
	Created, Rejected, RemovedStale uint64
}

type SpillManager struct {
	Config     SpillConfig
	config     SpillConfig
	dir        string
	mu         sync.Mutex
	closed     bool
	queryBytes map[string]int64
	files      map[*SpillFile]bool
	metrics    SpillMetrics
}

type SpillFile struct {
	manager         *SpillManager
	file            *os.File
	path, query     string
	ctx             context.Context
	stop            func() bool
	mu              sync.Mutex
	written         int64
	closed, removed bool
}

const spillDirPrefix = "mkdocument-spill-"
const maxSpillChunk = 16 << 20

func NewSpillManager(cfg SpillConfig) (*SpillManager, error) {
	if cfg.MaxBytesPerQuery < 0 || cfg.MaxBytesTotal < 0 || (cfg.RequireEncryption && cfg.Encrypt == nil) {
		return nil, core.Newf(core.KindValidation, "invalid spill quotas or encryption configuration")
	}
	defaults := core.DefaultConfig()
	if cfg.Dir == "" {
		cfg.Dir = filepath.Join(defaults.DataDir, "tmp")
	}
	dir, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, err
	}
	cfg.Dir = dir
	if cfg.MaxBytesPerQuery == 0 {
		cfg.MaxBytesPerQuery = defaults.SpillMaxBytesPerQuery
	}
	if cfg.MaxBytesTotal == 0 {
		cfg.MaxBytesTotal = defaults.SpillMaxBytesTotal
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, storage.MapStorageError(err)
	}
	m := &SpillManager{Config: cfg, config: cfg, queryBytes: make(map[string]int64), files: make(map[*SpillFile]bool)}
	if _, err = m.GC(); err != nil {
		return nil, err
	}
	m.dir, err = os.MkdirTemp(dir, spillDirPrefix+strconv.Itoa(os.Getpid())+"-")
	if err != nil {
		return nil, storage.MapStorageError(err)
	}
	return m, nil
}

// Create accepts an optional allowDiskUse flag. An omitted flag preserves
// the existing callers' default of allowing disk use.
func (m *SpillManager) Create(ctx context.Context, queryID string, allowDiskUse ...bool) (*SpillFile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, os.ErrClosed
	}
	if len(allowDiskUse) > 1 || (len(allowDiskUse) == 1 && !allowDiskUse[0]) || queryID == "" {
		m.metrics.Rejected++
		return nil, core.Newf(core.KindValidation, "disk spill disabled or invalid query ID")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := os.CreateTemp(m.dir, "query-*.spill")
	if err != nil {
		return nil, storage.MapStorageError(err)
	}
	spill := &SpillFile{manager: m, file: file, path: file.Name(), query: queryID, ctx: ctx}
	m.files[spill] = true
	m.metrics.Created++
	m.metrics.Files++
	spill.mu.Lock()
	spill.stop = context.AfterFunc(ctx, func() { _ = spill.Close() })
	spill.mu.Unlock()
	return spill, nil
}

// GC removes only our spill directories whose owner process is gone. A
// directory whose owner cannot be checked is kept for a later sweep.
func (m *SpillManager) GC() (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entries, err := os.ReadDir(m.config.Dir)
	if err != nil {
		return 0, storage.MapStorageError(err)
	}
	removed := 0
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), spillDirPrefix) {
			continue
		}
		suffix := strings.TrimPrefix(entry.Name(), spillDirPrefix)
		pidText, nonce, ok := strings.Cut(suffix, "-")
		pid, e := strconv.Atoi(pidText)
		if !ok || nonce == "" || e != nil || pid <= 0 || pid == os.Getpid() {
			continue
		}
		process, e := os.FindProcess(pid)
		if e == nil {
			e = process.Signal(syscall.Signal(0))
			_ = process.Release()
		}
		if !errors.Is(e, os.ErrProcessDone) && !errors.Is(e, syscall.ESRCH) {
			continue
		}
		path := filepath.Join(m.config.Dir, entry.Name())
		children, e := os.ReadDir(path)
		if errors.Is(e, os.ErrNotExist) {
			continue
		}
		if e != nil {
			return removed, storage.MapStorageError(e)
		}
		if e = os.RemoveAll(path); e != nil {
			return removed, storage.MapStorageError(e)
		}
		removed += len(children)
		m.metrics.RemovedStale += uint64(len(children))
	}
	return removed, nil
}

func (m *SpillManager) Metrics() SpillMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.metrics
}

func (m *SpillManager) reserve(query string, n int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return os.ErrClosed
	}
	if n > m.config.MaxBytesTotal-m.metrics.Bytes || n > m.config.MaxBytesPerQuery-m.queryBytes[query] {
		m.metrics.Rejected++
		return core.Newf(core.KindStorageFull, "query spill quota exceeded")
	}
	if guard := m.config.SpaceGuard; guard != nil {
		if err := guard.Reserve(n); err != nil {
			m.metrics.Rejected++
			return err
		}
	}
	m.metrics.Bytes += n
	m.queryBytes[query] += n
	return nil
}

func (m *SpillManager) release(query string, n int64) {
	m.metrics.Bytes -= n
	m.queryBytes[query] -= n
	if m.queryBytes[query] == 0 {
		delete(m.queryBytes, query)
	}
}

func (f *SpillFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	total := 0
	for len(p) > 0 {
		size := min(len(p), maxSpillChunk)
		n, err := f.writeChunk(p[:size])
		total += n
		if err != nil {
			// An errored spill cannot be consumed as input. Remove partial bytes.
			return total, errors.Join(err, f.closeLocked())
		}
		p = p[size:]
	}
	return total, nil
}

func (f *SpillFile) writeChunk(plain []byte) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	m := f.manager
	b := plain
	if encrypt := m.config.Encrypt; encrypt != nil {
		ciphertext, err := encrypt(bytes.Clone(plain))
		if err != nil {
			return 0, err
		}
		if len(ciphertext) == 0 || len(ciphertext) > 2*maxSpillChunk {
			return 0, core.Newf(core.KindValidation, "invalid encrypted spill chunk size")
		}
		b = binary.LittleEndian.AppendUint32(make([]byte, 0, 4+len(ciphertext)), uint32(len(ciphertext)))
		b = append(b, ciphertext...)
	}
	size := int64(len(b))
	if err := m.reserve(f.query, size); err != nil {
		return 0, err
	}
	n, err := f.file.Write(b)
	if g := m.config.SpaceGuard; g != nil {
		g.Release(size)
	}
	f.written += int64(n)
	m.mu.Lock()
	m.release(f.query, size-int64(n))
	m.mu.Unlock()
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	if err != nil {
		if m.config.Encrypt != nil {
			return 0, storage.MapStorageError(err)
		}
		return n, storage.MapStorageError(err)
	}
	return len(plain), nil
}

// WriteTo copies the spill contents to dst, decrypting framed chunks when
// required. Call it while the spill is still open.
func (f *SpillFile) WriteTo(dst io.Writer) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	r := io.NewSectionReader(f.file, 0, f.written)
	if f.manager.config.Encrypt == nil {
		return io.Copy(dst, spillContextReader{f.ctx, r})
	}
	decrypt := f.manager.config.Decrypt
	if decrypt == nil {
		return 0, core.Newf(core.KindUnsupported, "spill decryption hook missing")
	}
	reader := bufio.NewReader(spillContextReader{f.ctx, r})
	var total int64
	for {
		var header [4]byte
		_, err := io.ReadFull(reader, header[:])
		if err == io.EOF {
			return total, nil
		}
		if err != nil {
			return total, err
		}
		size := binary.LittleEndian.Uint32(header[:])
		if size == 0 || size > 2*maxSpillChunk {
			return total, core.Newf(core.KindCorrupt, "invalid encrypted spill frame")
		}
		b := make([]byte, size)
		if _, err = io.ReadFull(reader, b); err != nil {
			return total, err
		}
		b, err = decrypt(b)
		if err != nil {
			return total, err
		}
		if len(b) > maxSpillChunk {
			return total, core.Newf(core.KindCorrupt, "decoded spill chunk too large")
		}
		n, err := dst.Write(b)
		total += int64(n)
		if err != nil {
			return total, err
		}
		if n != len(b) {
			return total, io.ErrShortWrite
		}
	}
}

type spillContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r spillContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func (f *SpillFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closeLocked()
}

func (f *SpillFile) closeLocked() error {
	if f.removed {
		return nil
	}
	var closeErr error
	if !f.closed {
		f.closed = true
		if f.stop != nil {
			f.stop()
		}
		closeErr = f.file.Close()
	}
	if err := os.Remove(f.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return errors.Join(closeErr, storage.MapStorageError(err))
	}
	f.removed = true
	m := f.manager
	m.mu.Lock()
	m.release(f.query, f.written)
	m.metrics.Files--
	delete(m.files, f)
	m.mu.Unlock()
	return closeErr
}

func (m *SpillManager) Close() error {
	m.mu.Lock()
	m.closed = true
	files := make([]*SpillFile, 0, len(m.files))
	for file := range m.files {
		files = append(files, file)
	}
	m.mu.Unlock()
	var err error
	for _, file := range files {
		err = errors.Join(err, file.Close())
	}
	if err != nil {
		return err
	}
	if e := os.Remove(m.dir); e != nil && !errors.Is(e, os.ErrNotExist) {
		return e
	}
	return nil
}
