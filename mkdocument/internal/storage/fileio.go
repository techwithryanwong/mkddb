package storage

import (
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// PagedFile is the pread/pwrite file abstraction used by hot tiers, manifests,
// history logs, and index files (task M1-05). All I/O goes through storage.VFS
// so the same code runs on OS, in-memory, and WASM/browser adapters.
//
// ReadAt/WriteAt loop over short reads/writes so a VM/unusual File
// implementation returning partial progress cannot corrupt a page. Page
// checksums live in a sidecar `<path>.crc` (one little-endian CRC32C per 4 KiB
// page, matching slot.go's page conventions).
type PagedFile struct {
	vfs  VFS
	path string

	mu     sync.RWMutex
	file   File
	closed bool

	// Optional at-rest encryption (M12-02b).
	enc             *EncryptionOptions
	encHeaderLoaded bool
	encPlainSize    int64
}

// OpenPagedFile opens (creating if needed) a read/write paged file on vfs.
func OpenPagedFile(vfs VFS, path string) (*PagedFile, error) {
	return openPagedFile(vfs, path, os.O_RDWR|os.O_CREATE, 0o644)
}

// OpenPagedFileExisting opens an existing file (no create).
func OpenPagedFileExisting(vfs VFS, path string) (*PagedFile, error) {
	return openPagedFile(vfs, path, os.O_RDWR, 0o644)
}

// OpenPagedFileOS opens a paged file using the default OS VFS.
func OpenPagedFileOS(path string) (*PagedFile, error) {
	return OpenPagedFile(DefaultVFS, path)
}

func openPagedFile(vfs VFS, path string, flag int, perm os.FileMode) (*PagedFile, error) {
	if vfs == nil {
		vfs = DefaultVFS
	}
	if path == "" {
		return nil, core.Newf(core.KindValidation, "paged file path must not be empty")
	}
	f, err := vfs.Open(path, flag, perm)
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "open paged file %q", path)
	}
	return &PagedFile{vfs: vfs, path: path, file: f}, nil
}

// NewPagedFile returns an unopened handle; call Open before I/O.
func NewPagedFile(vfs VFS, path string) *PagedFile {
	if vfs == nil {
		vfs = DefaultVFS
	}
	return &PagedFile{vfs: vfs, path: path}
}

// Open opens or creates the underlying file.
func (f *PagedFile) Open() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.file != nil && !f.closed {
		return nil
	}
	if f.vfs == nil {
		f.vfs = DefaultVFS
	}
	if f.path == "" {
		return core.Newf(core.KindValidation, "paged file path must not be empty")
	}
	file, err := f.vfs.Open(f.path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return core.Wrap(core.KindIO, err, "open paged file %q", f.path)
	}
	f.file = file
	f.closed = false
	f.encHeaderLoaded = false
	f.encPlainSize = 0
	return nil
}

// Path returns the file path.
func (f *PagedFile) Path() string { return f.path }

// VFS returns the backing VFS.
func (f *PagedFile) VFS() VFS { return f.vfs }

func (f *PagedFile) getFile() (File, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.closed || f.file == nil {
		return nil, core.Newf(core.KindIO, "paged file %q is closed", f.path)
	}
	return f.file, nil
}

// ReadAt reads exactly len(p) bytes unless EOF or an error interrupts it.
func (f *PagedFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, core.Newf(core.KindValidation, "negative read offset %d", off)
	}
	if f.enc != nil && f.enc.Enabled {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.closed || f.file == nil {
			return 0, core.Newf(core.KindIO, "paged file %q is closed", f.path)
		}
		if len(p) == 0 {
			return 0, nil
		}
		return f.readAtEncryptedLocked(p, off)
	}
	file, err := f.getFile()
	if err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	total := 0
	for total < len(p) {
		n, rerr := file.ReadAt(p[total:], off+int64(total))
		if n < 0 || n > len(p)-total {
			return total, core.Newf(core.KindIO, "invalid read count %d from paged file %q", n, f.path)
		}
		total += n
		if rerr != nil {
			if rerr == io.EOF {
				if total == len(p) {
					return total, nil
				}
				return total, io.EOF
			}
			return total, core.Wrap(core.KindIO, rerr, "read paged file %q at offset %d", f.path, off)
		}
		if n == 0 {
			return total, core.Newf(core.KindIO, "short read with no progress from paged file %q at offset %d", f.path, off+int64(total))
		}
	}
	return total, nil
}

// ReadFull reads exactly len(p) bytes or returns an error (io.EOF/io.ErrUnexpectedEOF
// wrapped as core errors when truncated).
func (f *PagedFile) ReadFull(p []byte, off int64) error {
	n, err := f.ReadAt(p, off)
	if err != nil {
		if err == io.EOF && n < len(p) {
			return core.Newf(core.KindIO, "unexpected EOF reading paged file %q at offset %d: got %d of %d bytes", f.path, off, n, len(p))
		}
		return err
	}
	if n != len(p) {
		return core.Newf(core.KindIO, "short read from paged file %q at offset %d: got %d of %d bytes", f.path, off, n, len(p))
	}
	return nil
}

// WriteAt writes all of p, looping over short writes.
func (f *PagedFile) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, core.Newf(core.KindValidation, "negative write offset %d", off)
	}
	if f.enc != nil && f.enc.Enabled {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.closed || f.file == nil {
			return 0, core.Newf(core.KindIO, "paged file %q is closed", f.path)
		}
		if len(p) == 0 {
			return 0, nil
		}
		return f.writeAtEncryptedLocked(p, off)
	}
	file, err := f.getFile()
	if err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	total := 0
	for total < len(p) {
		n, werr := file.WriteAt(p[total:], off+int64(total))
		if n < 0 || n > len(p)-total {
			return total, core.Newf(core.KindIO, "invalid write count %d to paged file %q", n, f.path)
		}
		total += n
		if werr != nil {
			return total, MapStorageError(core.Wrap(core.KindIO, werr, "write paged file %q at offset %d", f.path, off))
		}
		if n == 0 {
			return total, MapStorageError(core.Wrap(core.KindIO, io.ErrShortWrite, "short write with no progress to paged file %q at offset %d", f.path, off+int64(total)))
		}
	}
	return total, nil
}

// WriteFull writes all of p, mapping short writes to an error.
func (f *PagedFile) WriteFull(p []byte, off int64) error {
	n, err := f.WriteAt(p, off)
	if err != nil {
		return err
	}
	if n != len(p) {
		return MapStorageError(core.Wrap(core.KindIO, io.ErrShortWrite, "short write to paged file %q at offset %d: wrote %d of %d bytes", f.path, off, n, len(p)))
	}
	return nil
}

// Sync flushes file data and metadata to stable storage.
func (f *PagedFile) Sync() error {
	file, err := f.getFile()
	if err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "sync paged file %q", f.path))
	}
	return nil
}

// Close closes the underlying file. It is idempotent.
func (f *PagedFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || f.file == nil {
		f.closed = true
		return nil
	}
	err := f.file.Close()
	f.closed = true
	f.file = nil
	if err != nil {
		return core.Wrap(core.KindIO, err, "close paged file %q", f.path)
	}
	return nil
}

// Size returns the current file length in bytes.
func (f *PagedFile) Size() (int64, error) {
	if f.enc != nil && f.enc.Enabled {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.closed || f.file == nil {
			return 0, core.Newf(core.KindIO, "paged file %q is closed", f.path)
		}
		return f.sizeEncryptedLocked()
	}
	file, err := f.getFile()
	if err != nil {
		return 0, err
	}
	fi, err := file.Stat()
	if err != nil {
		return 0, core.Wrap(core.KindIO, err, "stat paged file %q", f.path)
	}
	return fi.Size(), nil
}

// Truncate resizes the file to size bytes.
func (f *PagedFile) Truncate(size int64) error {
	if size < 0 {
		return core.Newf(core.KindValidation, "negative truncate size %d", size)
	}
	if f.enc != nil && f.enc.Enabled {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.closed || f.file == nil {
			return core.Newf(core.KindIO, "paged file %q is closed", f.path)
		}
		return f.truncateEncryptedLocked(size)
	}
	file, err := f.getFile()
	if err != nil {
		return err
	}
	if err := file.Truncate(size); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "truncate paged file %q to %d", f.path, size))
	}
	return nil
}

// SidecarPath returns the `<path>.crc` sidecar path.
func (f *PagedFile) SidecarPath() string { return f.path + ".crc" }

// ReadSidecar returns the raw sidecar bytes (one u32 LE CRC32C per 4 KiB page).
func (f *PagedFile) ReadSidecar() ([]byte, error) {
	vfs := f.vfs
	if vfs == nil {
		vfs = DefaultVFS
	}
	scPath := f.SidecarPath()
	sf, err := vfs.Open(scPath, os.O_RDONLY, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, core.Wrap(core.KindIO, err, "open sidecar %q", scPath)
	}
	defer sf.Close()
	fi, err := sf.Stat()
	if err != nil {
		return nil, core.Wrap(core.KindIO, err, "stat sidecar %q", scPath)
	}
	size := fi.Size()
	if size < 0 || size > 1<<30 {
		return nil, core.Newf(core.KindCorrupt, "sidecar %q has invalid size %d", scPath, size)
	}
	buf := make([]byte, size)
	if size == 0 {
		return buf, nil
	}
	n, err := sf.ReadAt(buf, 0)
	if err != nil && !(err == io.EOF && n == int(size)) {
		return nil, core.Wrap(core.KindIO, err, "read sidecar %q", scPath)
	}
	return buf[:n], nil
}

// WriteSidecar writes the sidecar bytes atomically (tmp + sync + rename + dir sync).
func (f *PagedFile) WriteSidecar(sidecar []byte) error {
	vfs := f.vfs
	if vfs == nil {
		vfs = DefaultVFS
	}
	scPath := f.SidecarPath()
	dir := filepath.Dir(scPath)
	if dir != "" && dir != "." {
		if err := vfs.MkdirAll(dir, 0o755); err != nil {
			return core.Wrap(core.KindIO, err, "create sidecar dir")
		}
	}
	tmpPath := scPath + ".tmp"
	tf, err := vfs.Open(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return core.Wrap(core.KindIO, err, "create sidecar temp %q", tmpPath)
	}
	fail := func(e error) error {
		_ = tf.Close()
		_ = vfs.Remove(tmpPath)
		return e
	}
	if len(sidecar) > 0 {
		if _, err := tf.WriteAt(sidecar, 0); err != nil {
			return fail(MapStorageError(core.Wrap(core.KindIO, err, "write sidecar temp %q", tmpPath)))
		}
	}
	if err := tf.Sync(); err != nil {
		return fail(MapStorageError(core.Wrap(core.KindIO, err, "sync sidecar temp %q", tmpPath)))
	}
	if err := tf.Close(); err != nil {
		_ = vfs.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "close sidecar temp %q", tmpPath)
	}
	if err := vfs.Rename(tmpPath, scPath); err != nil {
		_ = vfs.Remove(tmpPath)
		return core.Wrap(core.KindIO, err, "rename sidecar %q", scPath)
	}
	if dir != "" && dir != "." {
		if err := vfs.SyncDir(dir); err != nil {
			return core.Wrap(core.KindIO, err, "sync sidecar dir %q", dir)
		}
	}
	return nil
}

// SealSidecar recomputes all page checksums for the current file contents and
// writes the sidecar atomically.
func (f *PagedFile) SealSidecar() error {
	size, err := f.Size()
	if err != nil {
		return err
	}
	pages := PageCount(size)
	sidecar := make([]byte, pages*PageCRCSize)
	buf := make([]byte, PageSize)
	for p := int64(0); p < pages; p++ {
		n := int64(PageSize)
		if rem := size - p*PageSize; rem < n {
			n = rem
		}
		if err := f.ReadFull(buf[:n], p*PageSize); err != nil {
			return err
		}
		binary.LittleEndian.PutUint32(sidecar[p*PageCRCSize:], Checksum(buf[:n]))
	}
	return f.WriteSidecar(sidecar)
}

// VerifySidecar verifies every page in the file against its sidecar entry.
func (f *PagedFile) VerifySidecar() error {
	size, err := f.Size()
	if err != nil {
		return err
	}
	sidecar, err := f.ReadSidecar()
	if err != nil {
		return err
	}
	if sidecar == nil {
		return core.Newf(core.KindCorrupt, "sidecar CRC file %q is missing", f.SidecarPath())
	}
	pages := PageCount(size)
	if int64(len(sidecar)) < pages*PageCRCSize {
		return core.Newf(core.KindCorrupt, "sidecar %q is too short: %d < %d", f.SidecarPath(), len(sidecar), pages*PageCRCSize)
	}
	buf := make([]byte, PageSize)
	for p := int64(0); p < pages; p++ {
		n := int64(PageSize)
		if rem := size - p*PageSize; rem < n {
			n = rem
		}
		if err := f.ReadFull(buf[:n], p*PageSize); err != nil {
			return err
		}
		want := binary.LittleEndian.Uint32(sidecar[p*PageCRCSize:])
		got := Checksum(buf[:n])
		if got != want {
			return &core.Error{
				Kind: core.KindCorrupt,
				Msg:  "page checksum mismatch",
				Details: map[string]string{
					"path":     f.path,
					"page":     itoa64(p),
					"expected": utoa32(want),
					"actual":   utoa32(got),
				},
			}
		}
	}
	return nil
}

// VerifySidecarRange verifies the pages covering [offset, offset+length).
func (f *PagedFile) VerifySidecarRange(offset, length int64) error {
	if offset < 0 || length < 0 {
		return core.Newf(core.KindValidation, "invalid range offset=%d length=%d", offset, length)
	}
	if length == 0 {
		return nil
	}
	sidecar, err := f.ReadSidecar()
	if err != nil {
		return err
	}
	if sidecar == nil {
		return core.Newf(core.KindCorrupt, "sidecar CRC file %q is missing", f.SidecarPath())
	}
	size, err := f.Size()
	if err != nil {
		return err
	}
	first, last := PageCRCIndex(offset, length)
	buf := make([]byte, PageSize)
	for p := first; p <= last; p++ {
		off := p * PageSize
		if off >= size {
			break
		}
		if (p+1)*PageCRCSize > int64(len(sidecar)) {
			return core.Newf(core.KindCorrupt, "sidecar %q missing entry for page %d", f.SidecarPath(), p)
		}
		n := int64(PageSize)
		if rem := size - off; rem < n {
			n = rem
		}
		if err := f.ReadFull(buf[:n], off); err != nil {
			return err
		}
		want := binary.LittleEndian.Uint32(sidecar[p*PageCRCSize:])
		got := Checksum(buf[:n])
		if got != want {
			return core.Newf(core.KindCorrupt, "page checksum mismatch at page %d", p)
		}
	}
	return nil
}

// RebuildSidecar is an alias for SealSidecar.
func (f *PagedFile) RebuildSidecar() error { return f.SealSidecar() }
