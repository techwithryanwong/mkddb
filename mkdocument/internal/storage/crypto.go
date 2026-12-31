package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// BlockCipher is the at-rest encryption provider hook. Implementations encrypt
// and authenticate a block/page (AES-256-GCM in internal/security's
// KeyManager) and include a key-id header in the ciphertext so rotated keys
// remain readable.
type BlockCipher interface {
	EncryptBlock(plaintext []byte) ([]byte, error)
	DecryptBlock(ciphertext []byte) ([]byte, error)
}

// EncryptionOptions configures at-rest encryption for storage files, warm
// blocks and WAL frames. Key is typically a *security.KeyManager.
//
// Encrypted PagedFile layout:
//
//	header: "MKDENC01" (8) + plainSize u64 (8)
//	slot p: blobLen u32 LE + ciphertext blob + zero padding to encryptedPageStride
//
// Each logical 4 KiB page is encrypted independently; the plaintext page CRC
// (sidecar) is verified separately from the ciphertext AEAD auth tag. A page's
// ciphertext includes the key-id header (via BlockCipher), so wrong keys fail
// authentication and rotation/re-encryption is detectable.
type EncryptionOptions struct {
	Enabled    bool
	Key        BlockCipher
	EncryptWAL bool
}

func (e *EncryptionOptions) enabled() bool {
	return e != nil && e.Enabled
}

func (e *EncryptionOptions) validate() error {
	if e == nil || !e.Enabled {
		return nil
	}
	if e.Key == nil {
		return core.Newf(core.KindValidation, "encryption enabled without a key provider")
	}
	return nil
}

func encryptBytes(enc *EncryptionOptions, plaintext []byte) ([]byte, error) {
	if !enc.enabled() {
		return append([]byte(nil), plaintext...), nil
	}
	if enc.Key == nil {
		return nil, core.Newf(core.KindValidation, "encryption key provider missing")
	}
	ct, err := enc.Key.EncryptBlock(plaintext)
	if err != nil {
		return nil, err
	}
	return ct, nil
}

func decryptBytes(enc *EncryptionOptions, ciphertext []byte) ([]byte, error) {
	if !enc.enabled() {
		return append([]byte(nil), ciphertext...), nil
	}
	if enc.Key == nil {
		return nil, core.Newf(core.KindValidation, "encryption key provider missing")
	}
	pt, err := enc.Key.DecryptBlock(ciphertext)
	if err != nil {
		return nil, err
	}
	return pt, nil
}

// EncryptWALRecord encrypts a WAL frame payload when encryption is enabled
// (storage-side helper used by the node WAL writer). Frames are prefixed with
// a length-checked envelope so torn/corrupt tails are rejected.
func EncryptWALRecord(enc *EncryptionOptions, plain []byte) ([]byte, error) {
	if !enc.enabled() {
		return append([]byte(nil), plain...), nil
	}
	ct, err := encryptBytes(enc, plain)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 4+len(ct))
	binary.LittleEndian.PutUint32(out[:4], uint32(len(ct)))
	copy(out[4:], ct)
	return out, nil
}

// DecryptWALRecord reverses EncryptWALRecord.
func DecryptWALRecord(enc *EncryptionOptions, record []byte) ([]byte, error) {
	if !enc.enabled() {
		return append([]byte(nil), record...), nil
	}
	if len(record) < 5 {
		return nil, core.Newf(core.KindCorrupt, "encrypted WAL record too short")
	}
	n := int(binary.LittleEndian.Uint32(record[:4]))
	if n <= 0 || 4+n != len(record) {
		return nil, core.Newf(core.KindCorrupt, "encrypted WAL record length mismatch")
	}
	return decryptBytes(enc, record[4:4+n])
}

// WALFrameEncryptedChecksum returns the SHA-256 of the encrypted WAL envelope
// (ciphertext integrity anchor independent of the plaintext frame CRC).
func WALFrameEncryptedChecksum(record []byte) [32]byte { return sha256.Sum256(record) }

// --- Encrypted PagedFile support ---

const (
	encryptedFileMagic    = "MKDENC01"
	encryptedFileHeaderSz = 16
	// encryptedPageStride is the fixed physical slot per 4 KiB plaintext page:
	// 4-byte blob length + ciphertext (<= PageSize + 256 bytes overhead) + pad.
	encryptedPageStride = PageSize + 4 + 256
)

func (f *PagedFile) ensureEncryptedLocked() error {
	if f.encHeaderLoaded {
		return nil
	}
	fi, err := f.file.Stat()
	if err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "stat encrypted paged file %q", f.path))
	}
	size := fi.Size()
	if size == 0 {
		f.encPlainSize = 0
		f.encHeaderLoaded = true
		return nil
	}
	if size < encryptedFileHeaderSz {
		return core.Newf(core.KindCorrupt, "encrypted paged file %q has truncated header", f.path)
	}
	var hdr [encryptedFileHeaderSz]byte
	if _, err := readFullAt(f.file, hdr[:], 0); err != nil {
		return core.Wrap(core.KindIO, err, "read encrypted paged file header %q", f.path)
	}
	if string(hdr[:8]) != encryptedFileMagic {
		return core.Newf(core.KindCorrupt, "paged file %q is not encrypted (bad magic)", f.path)
	}
	plainSize := binary.LittleEndian.Uint64(hdr[8:])
	if plainSize > uint64(core.MaxDocumentBytes)*(1<<20) {
		return core.Newf(core.KindCorrupt, "encrypted paged file %q has implausible plain size", f.path)
	}
	body := size - encryptedFileHeaderSz
	if body%encryptedPageStride != 0 {
		return core.Newf(core.KindCorrupt, "encrypted paged file %q has torn page slot", f.path)
	}
	slots := uint64(body / encryptedPageStride)
	needPages := (plainSize + PageSize - 1) / PageSize
	if slots < needPages {
		return core.Newf(core.KindCorrupt, "encrypted paged file %q missing page slots", f.path)
	}
	f.encPlainSize = int64(plainSize)
	f.encHeaderLoaded = true
	return nil
}

func (f *PagedFile) encryptedPageLocked(pageIdx int64, writeBack []byte) ([]byte, error) {
	page := make([]byte, PageSize)
	if writeBack != nil {
		copy(page, writeBack)
	}
	slotOff := encryptedFileHeaderSz + pageIdx*encryptedPageStride
	buf := make([]byte, encryptedPageStride)
	n, rerr := f.file.ReadAt(buf, slotOff)
	if rerr != nil && rerr != io.EOF {
		return nil, MapStorageError(core.Wrap(core.KindIO, rerr, "read encrypted page %d from %q", pageIdx, f.path))
	}
	if n == 0 {
		// Unwritten hole (e.g. after truncate-grow): zero page.
		return page, nil
	}
	if n != encryptedPageStride {
		return nil, core.Newf(core.KindCorrupt, "encrypted paged file %q truncated page slot %d", f.path, pageIdx)
	}
	blobLen := int(binary.LittleEndian.Uint32(buf[:4]))
	if blobLen == 0 {
		return page, nil
	}
	if blobLen < 0 || blobLen > encryptedPageStride-4 {
		return nil, core.Newf(core.KindCorrupt, "encrypted paged file %q invalid page length %d", f.path, blobLen)
	}
	plain, err := decryptBytes(f.enc, buf[4:4+blobLen])
	if err != nil {
		return nil, err
	}
	if len(plain) > PageSize {
		return nil, core.Newf(core.KindCorrupt, "encrypted page plaintext exceeds page size")
	}
	copy(page, plain)
	return page, nil
}

// ReadAtEncrypted is the encrypted implementation of ReadAt; caller holds f.mu.
func (f *PagedFile) readAtEncryptedLocked(p []byte, off int64) (int, error) {
	if err := f.ensureEncryptedLocked(); err != nil {
		return 0, err
	}
	if off >= f.encPlainSize {
		if len(p) == 0 {
			return 0, nil
		}
		return 0, io.EOF
	}
	limit := len(p)
	if avail := f.encPlainSize - off; int64(limit) > avail {
		limit = int(avail)
	}
	total := 0
	for total < limit {
		cur := off + int64(total)
		pageIdx := cur / PageSize
		inPage := int(cur % PageSize)
		page, err := f.encryptedPageLocked(pageIdx, nil)
		if err != nil {
			return total, err
		}
		n := copy(p[total:limit], page[inPage:])
		total += n
	}
	if total < len(p) {
		return total, io.EOF
	}
	return total, nil
}

func (f *PagedFile) writeAtEncryptedLocked(p []byte, off int64) (int, error) {
	if err := f.ensureEncryptedLocked(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	oldSize := f.encPlainSize
	newSize := off + int64(len(p))
	if newSize > oldSize {
		if err := f.updateEncPlainSizeLocked(newSize); err != nil {
			return 0, err
		}
	}
	total := 0
	for total < len(p) {
		cur := off + int64(total)
		pageIdx := cur / PageSize
		inPage := int(cur % PageSize)
		var existing []byte
		if cur < oldSize {
			page, err := f.encryptedPageLocked(pageIdx, nil)
			if err != nil {
				return total, err
			}
			existing = page
		}
		page := make([]byte, PageSize)
		if existing != nil {
			copy(page, existing)
		}
		n := copy(page[inPage:], p[total:])
		if err := f.writeEncryptedPageLocked(pageIdx, page); err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (f *PagedFile) writeEncryptedPageLocked(pageIdx int64, plainPage []byte) error {
	ct, err := encryptBytes(f.enc, plainPage)
	if err != nil {
		return err
	}
	if len(ct) > encryptedPageStride-4 {
		return core.Newf(core.KindValidation, "encrypted page length %d exceeds slot stride %d", len(ct), encryptedPageStride-4)
	}
	slot := make([]byte, encryptedPageStride)
	binary.LittleEndian.PutUint32(slot[:4], uint32(len(ct)))
	copy(slot[4:], ct)
	slotOff := encryptedFileHeaderSz + pageIdx*encryptedPageStride
	if err := writeFullAt(f.file, slot, slotOff); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "write encrypted page %d to %q", pageIdx, f.path))
	}
	return nil
}

func (f *PagedFile) updateEncPlainSizeLocked(size int64) error {
	var hdr [encryptedFileHeaderSz]byte
	copy(hdr[:8], encryptedFileMagic)
	binary.LittleEndian.PutUint64(hdr[8:], uint64(size))
	if err := writeFullAt(f.file, hdr[:], 0); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "write encrypted header for %q", f.path))
	}
	f.encPlainSize = size
	return nil
}

func (f *PagedFile) sizeEncryptedLocked() (int64, error) {
	if err := f.ensureEncryptedLocked(); err != nil {
		return 0, err
	}
	return f.encPlainSize, nil
}

func (f *PagedFile) truncateEncryptedLocked(size int64) error {
	if err := f.ensureEncryptedLocked(); err != nil {
		return err
	}
	if size == 0 {
		if err := f.file.Truncate(0); err != nil {
			return MapStorageError(core.Wrap(core.KindIO, err, "truncate encrypted paged file %q", f.path))
		}
		f.encPlainSize = 0
		return nil
	}
	if err := f.updateEncPlainSizeLocked(size); err != nil {
		return err
	}
	slots := (size + PageSize - 1) / PageSize
	phys := encryptedFileHeaderSz + slots*encryptedPageStride
	if err := f.file.Truncate(phys); err != nil {
		return MapStorageError(core.Wrap(core.KindIO, err, "truncate encrypted paged file %q", f.path))
	}
	return nil
}

// SetEncryption configures at-rest encryption for the paged file. Must be
// called before the file is used; the options are preserved across Close/Open.
func (f *PagedFile) SetEncryption(enc EncryptionOptions) error {
	if err := enc.validate(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.encHeaderLoaded {
		return core.Newf(core.KindValidation, "cannot change encryption after paged file is opened")
	}
	cp := enc
	f.enc = &cp
	return nil
}

// OpenPagedFileEncrypted opens (creating if needed) an encrypted paged file.
func OpenPagedFileEncrypted(vfs VFS, path string, enc EncryptionOptions) (*PagedFile, error) {
	if err := enc.validate(); err != nil {
		return nil, err
	}
	f, err := openPagedFile(vfs, path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	cp := enc
	f.enc = &cp
	return f, nil
}

// OpenPagedFileExistingEncrypted opens an existing encrypted paged file.
func OpenPagedFileExistingEncrypted(vfs VFS, path string, enc EncryptionOptions) (*PagedFile, error) {
	if err := enc.validate(); err != nil {
		return nil, err
	}
	f, err := openPagedFile(vfs, path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	cp := enc
	f.enc = &cp
	return f, nil
}

// NewPagedFileEncrypted returns an unopened encrypted paged file handle.
func NewPagedFileEncrypted(vfs VFS, path string, enc EncryptionOptions) (*PagedFile, error) {
	if err := enc.validate(); err != nil {
		return nil, err
	}
	if vfs == nil {
		vfs = DefaultVFS
	}
	cp := enc
	return &PagedFile{vfs: vfs, path: path, enc: &cp}, nil
}

// ReencryptPagedFile re-encrypts an entire paged file with newEnc (typically
// after key rotation), writing a temporary file and atomically swapping it in.
// The file must already be encrypted (or encrypted options enabled).
func ReencryptPagedFile(vfs VFS, path string, oldEnc, newEnc EncryptionOptions) error {
	if vfs == nil {
		vfs = DefaultVFS
	}
	if err := oldEnc.validate(); err != nil {
		return err
	}
	if err := newEnc.validate(); err != nil {
		return err
	}
	oldFile, err := OpenPagedFileEncrypted(vfs, path, oldEnc)
	if err != nil {
		return err
	}
	size, err := oldFile.Size()
	if err != nil {
		_ = oldFile.Close()
		return err
	}
	data := make([]byte, size)
	if size > 0 {
		if _, err := oldFile.ReadAt(data, 0); err != nil && err != io.EOF {
			_ = oldFile.Close()
			return err
		}
	}
	if err := oldFile.Close(); err != nil {
		return err
	}
	tmp := path + ".reencrypt.tmp"
	_ = vfs.Remove(tmp)
	newFile, err := OpenPagedFileEncrypted(vfs, tmp, newEnc)
	if err != nil {
		return err
	}
	if len(data) > 0 {
		if _, err := newFile.WriteAt(data, 0); err != nil {
			_ = newFile.Close()
			_ = vfs.Remove(tmp)
			return err
		}
	}
	if err := newFile.Sync(); err != nil {
		_ = newFile.Close()
		_ = vfs.Remove(tmp)
		return err
	}
	if err := newFile.Close(); err != nil {
		_ = vfs.Remove(tmp)
		return err
	}
	if err := vfs.Rename(tmp, path); err != nil {
		_ = vfs.Remove(tmp)
		return MapStorageError(err)
	}
	return MapStorageError(vfs.SyncDir(filepath.Dir(path)))
}
