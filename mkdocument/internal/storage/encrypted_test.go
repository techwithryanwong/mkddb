package storage

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/codec"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func testKeyManager(t *testing.T, seed byte) *security.KeyManager {
	t.Helper()
	var master [32]byte
	for i := range master {
		master[i] = seed + byte(i*7)
	}
	km, err := security.NewKeyManager(&security.LocalKMS{MasterKey: master})
	if err != nil {
		t.Fatal(err)
	}
	return km
}

func readMemFile(t *testing.T, vfs VFS, path string) []byte {
	t.Helper()
	f, err := vfs.Open(path, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, fi.Size())
	if fi.Size() > 0 {
		if _, err := f.ReadAt(buf, 0); err != nil && err != io.EOF {
			t.Fatal(err)
		}
	}
	return buf
}

func TestPagedFileEncryptionRoundTripWrongKeyAndChecksums(t *testing.T) {
	vfs := NewMemVFS()
	if err := vfs.MkdirAll("/data", 0o755); err != nil {
		t.Fatal(err)
	}
	km := testKeyManager(t, 1)
	enc := EncryptionOptions{Enabled: true, Key: km}
	path := "/data/encrypted.dat"
	// Nil key with enabled is rejected.
	if _, err := OpenPagedFileEncrypted(vfs, path, EncryptionOptions{Enabled: true}); err == nil || !core.IsKind(err, core.KindValidation) {
		t.Fatalf("nil key err=%v", err)
	}
	f, err := OpenPagedFileEncrypted(vfs, path, enc)
	if err != nil {
		t.Fatal(err)
	}
	const marker = "SECRET-MARKER-PAGED-0123456789"
	model := make([]byte, 12000)
	for i := range model {
		model[i] = byte('a' + i%26)
	}
	copy(model[100:], marker)
	copy(model[4500:], []byte("UNIQUE-SECOND-PAGE-PAYLOAD-XYZ"))
	if n, err := f.WriteAt(model, 0); err != nil || n != len(model) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	if size, err := f.Size(); err != nil || size != int64(len(model)) {
		t.Fatalf("size=%d err=%v", size, err)
	}
	got := make([]byte, len(model))
	if n, err := f.ReadAt(got, 0); err != nil || n != len(got) {
		t.Fatalf("read: n=%d err=%v", n, err)
	}
	if !bytes.Equal(got, model) {
		t.Fatal("round-trip payload mismatch")
	}
	// Unaligned partial overwrite across a page boundary (read-modify-write).
	patch := []byte("PATCH-ACROSS-BOUNDARY")
	if _, err := f.WriteAt(patch, 4090); err != nil {
		t.Fatal(err)
	}
	copy(model[4090:], patch)
	got2 := make([]byte, len(model))
	if _, err := f.ReadAt(got2, 0); err != nil && err != io.EOF {
		t.Fatalf("read after patch: %v", err)
	}
	if !bytes.Equal(got2, model) {
		t.Fatal("partial overwrite mismatch")
	}
	// Partial read in the middle.
	part := make([]byte, 32)
	if err := f.ReadFull(part, 4085); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(part, model[4085:4117]) {
		t.Fatal("partial read mismatch")
	}
	// Read past EOF returns io.EOF with short count.
	tail := make([]byte, len(model)+100)
	n, err := f.ReadAt(tail, 0)
	if n != len(model) || err != io.EOF {
		t.Fatalf("past-eof read n=%d err=%v", n, err)
	}
	// Seal and verify plaintext sidecar checksums over encrypted pages.
	if err := f.SealSidecar(); err != nil {
		t.Fatalf("seal sidecar: %v", err)
	}
	if err := f.VerifySidecar(); err != nil {
		t.Fatalf("verify sidecar: %v", err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	// At-rest bytes do not contain plaintext and carry the encryption magic.
	raw := readMemFile(t, vfs, path)
	if !bytes.HasPrefix(raw, []byte(encryptedFileMagic)) {
		t.Fatalf("encrypted file missing magic header: %q", raw[:min(len(raw), 8)])
	}
	if bytes.Contains(raw, []byte(marker)) || bytes.Contains(raw, []byte("UNIQUE-SECOND-PAGE-PAYLOAD-XYZ")) {
		t.Fatal("plaintext found in encrypted file at rest")
	}
	if len(raw) <= len(model) {
		t.Logf("encrypted physical size=%d logical=%d", len(raw), len(model))
	}

	// Wrong key fails decryption with an error.
	kmWrong := testKeyManager(t, 99)
	fWrong, err := OpenPagedFileExistingEncrypted(vfs, path, EncryptionOptions{Enabled: true, Key: kmWrong})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fWrong.ReadAt(make([]byte, 64), 0); err == nil {
		t.Fatal("wrong key read succeeded")
	} else if !core.IsKind(err, core.KindCorrupt) && !core.IsKind(err, core.KindValidation) {
		t.Fatalf("wrong key err kind=%v", err)
	}
	_ = fWrong.Close()

	// Tampering with ciphertext fails AEAD authentication.
	bad := append([]byte(nil), raw...)
	bad[encryptedFileHeaderSz+4+100] ^= 0xff
	// Write tampered bytes back.
	tf, err := vfs.Open(path, os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tf.WriteAt(bad, 0); err != nil {
		t.Fatal(err)
	}
	_ = tf.Close()
	fTamper, err := OpenPagedFileExistingEncrypted(vfs, path, enc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fTamper.ReadAt(make([]byte, 16), 0); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("tampered page read err=%v want KindCorrupt", err)
	}
	_ = fTamper.Close()

	// Unencrypted file read with encryption enabled -> corrupt magic.
	plainPath := "/data/plain.dat"
	pf, err := OpenPagedFile(vfs, plainPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pf.WriteAt([]byte("plaintext data here"), 0); err != nil {
		t.Fatal(err)
	}
	_ = pf.Close()
	fEncPlain, err := OpenPagedFileExistingEncrypted(vfs, plainPath, enc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fEncPlain.ReadAt(make([]byte, 4), 0); err == nil || !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("encrypted open of plaintext file err=%v", err)
	}
	_ = fEncPlain.Close()

	// Truncate on encrypted file.
	fTrunc, err := OpenPagedFileEncrypted(vfs, "/data/trunc.dat", enc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fTrunc.WriteAt(bytes.Repeat([]byte("Z"), 9000), 0); err != nil {
		t.Fatal(err)
	}
	if err := fTrunc.Truncate(100); err != nil {
		t.Fatal(err)
	}
	if size, _ := fTrunc.Size(); size != 100 {
		t.Fatalf("truncated size=%d", size)
	}
	r100 := make([]byte, 100)
	if _, err := fTrunc.ReadAt(r100, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(r100, bytes.Repeat([]byte("Z"), 100)) {
		t.Fatal("truncated content mismatch")
	}
	if err := fTrunc.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if size, _ := fTrunc.Size(); size != 0 {
		t.Fatalf("size after truncate 0 = %d", size)
	}
	_ = fTrunc.Close()
}

func TestPagedFileReencryptAfterKeyRotation(t *testing.T) {
	vfs := NewMemVFS()
	if err := vfs.MkdirAll("/data", 0o755); err != nil {
		t.Fatal(err)
	}
	km := testKeyManager(t, 7)
	enc := EncryptionOptions{Enabled: true, Key: km}
	path := "/data/rot.dat"
	f, err := OpenPagedFileEncrypted(vfs, path, enc)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("rotate-payload-"), 500)
	if _, err := f.WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	before := readMemFile(t, vfs, path)
	// First slot key id must be the initial active key (1).
	blobLen := int(before[encryptedFileHeaderSz]) | int(before[encryptedFileHeaderSz+1])<<8 | int(before[encryptedFileHeaderSz+2])<<16 | int(before[encryptedFileHeaderSz+3])<<24
	blob := before[encryptedFileHeaderSz+4 : encryptedFileHeaderSz+4+blobLen]
	if kid, ok := security.KeyIDFromBlock(blob); !ok || kid != 1 {
		t.Fatalf("initial key id=%d ok=%v", kid, ok)
	}
	newID, err := km.RotateKey()
	if err != nil {
		t.Fatal(err)
	}
	if newID != 2 {
		t.Fatalf("rotated key id=%d", newID)
	}
	if err := ReencryptPagedFile(vfs, path, enc, enc); err != nil {
		t.Fatal(err)
	}
	after := readMemFile(t, vfs, path)
	if bytes.Equal(before, after) {
		t.Fatal("re-encryption did not change ciphertext")
	}
	if bytes.Contains(after, []byte("rotate-payload-")) {
		t.Fatal("plaintext found after re-encryption")
	}
	blobLenAfter := int(after[encryptedFileHeaderSz]) | int(after[encryptedFileHeaderSz+1])<<8 | int(after[encryptedFileHeaderSz+2])<<16 | int(after[encryptedFileHeaderSz+3])<<24
	blobAfter := after[encryptedFileHeaderSz+4 : encryptedFileHeaderSz+4+blobLenAfter]
	if kid, ok := security.KeyIDFromBlock(blobAfter); !ok || kid != newID {
		t.Fatalf("re-encrypted key id=%d want %d", kid, newID)
	}
	// Reopen and read plaintext back.
	f2, err := OpenPagedFileExistingEncrypted(vfs, path, enc)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(payload))
	if _, err := f2.ReadAt(got, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("re-encrypted payload mismatch")
	}
	_ = f2.Close()
}

func areUint64LE(b []byte) uint64 {
	var v uint64
	for i := 0; i < 8 && i < len(b); i++ {
		v |= uint64(b[i]) << (8 * i)
	}
	return v
}

func TestDiskEngineEncryptionAtRestReopenWrongKeyAndParity(t *testing.T) {
	marker := "TOP-SECRET-MARKER-9f3a2b7c"
	smallDoc := func() []byte {
		b, err := codec.EncodeBSON(core.Document{
			{Key: "_id", Value: intValue(1)},
			{Key: "secret", Value: strValue(marker)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}()
	bigDoc := func() []byte {
		parts := strings.Repeat(marker+"-padding;", 40)
		b, err := codec.EncodeBSON(core.Document{
			{Key: "_id", Value: intValue(2)},
			{Key: "secret", Value: strValue(marker + "-big")},
			{Key: "blob", Value: strValue(parts)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}()

	dirEnc := t.TempDir()
	dirPlain := t.TempDir()
	km := testKeyManager(t, 3)
	enc := EncryptionOptions{Enabled: true, Key: km}
	cfgEnc := core.DefaultConfig()
	cfgEnc.DataDir = dirEnc
	cfgEnc.ReservedDiskBytes = 0
	engEnc, err := OpenDiskEngineWithOptions(cfgEnc, DiskEngineOptions{Encryption: &enc})
	if err != nil {
		t.Fatalf("open encrypted engine: %v", err)
	}
	collOpts := DefaultCollectionOptions("enc")
	collOpts.HotMaxBytes = 256
	collOpts.DocMaxBytes = 1 << 20
	collOpts.AllowWarmTier = true
	if err := engEnc.CreateCollection(collOpts); err != nil {
		t.Fatal(err)
	}
	id1, err := engEnc.PutDoc("enc", nil, smallDoc, 1)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := engEnc.PutDoc("enc", nil, bigDoc, 2)
	if err != nil {
		t.Fatal(err)
	}
	loc1, _, _ := engEnc.DocLocator("enc", id1)
	loc2, _, _ := engEnc.DocLocator("enc", id2)
	if loc1.Tier != TierHot || loc2.Tier != TierWarm {
		t.Fatalf("expected hot/warm placement, got %d/%d", loc1.Tier, loc2.Tier)
	}
	r1, ok, err := engEnc.GetDoc("enc", id1, SnapshotTS(1<<62))
	if err != nil || !ok || !bytes.Equal(r1.Bytes, smallDoc) {
		t.Fatalf("get small doc: ok=%v err=%v", ok, err)
	}
	r2, ok, err := engEnc.GetDoc("enc", id2, SnapshotTS(1<<62))
	if err != nil || !ok || !bytes.Equal(r2.Bytes, bigDoc) {
		t.Fatalf("get big warm doc: ok=%v err=%v", ok, err)
	}
	var count int
	if err := engEnc.ScanDocs("enc", SnapshotTS(1<<62), func(DocRecord) error { count++; return nil }); err != nil || count != 2 {
		t.Fatalf("scan count=%d err=%v", count, err)
	}
	if err := engEnc.Close(); err != nil {
		t.Fatal(err)
	}

	// At-rest scan: no plaintext marker in any file under the encrypted dir.
	var filesScanned int
	err = filepath.WalkDir(dirEnc, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		raw, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		filesScanned++
		if bytes.Contains(raw, []byte(marker)) || bytes.Contains(raw, []byte("padding;")) {
			return core.Newf(core.KindInternal, "plaintext leaked in %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("at-rest scan: %v (scanned %d files)", err, filesScanned)
	}
	if filesScanned == 0 {
		t.Fatal("no files scanned")
	}

	// Reopen with the same key: documents readable again.
	engReopen, err := OpenDiskEngineWithOptions(cfgEnc, DiskEngineOptions{Encryption: &enc})
	if err != nil {
		t.Fatalf("reopen encrypted engine: %v", err)
	}
	r1, ok, err = engReopen.GetDoc("enc", id1, SnapshotTS(1<<62))
	if err != nil || !ok || !bytes.Equal(r1.Bytes, smallDoc) {
		t.Fatalf("reopened small doc: ok=%v err=%v", ok, err)
	}
	r2, ok, err = engReopen.GetDoc("enc", id2, SnapshotTS(1<<62))
	if err != nil || !ok || !bytes.Equal(r2.Bytes, bigDoc) {
		t.Fatalf("reopened warm doc: ok=%v err=%v", ok, err)
	}
	if err := engReopen.Close(); err != nil {
		t.Fatal(err)
	}

	// Wrong key fails to open/read.
	kmWrong := testKeyManager(t, 200)
	encWrong := EncryptionOptions{Enabled: true, Key: kmWrong}
	if engWrong, err := OpenDiskEngineWithOptions(cfgEnc, DiskEngineOptions{Encryption: &encWrong}); err == nil {
		// If open succeeded lazily, a read must fail.
		_, _, rerr := engWrong.GetDoc("enc", id1, SnapshotTS(1<<62))
		_ = engWrong.Close()
		if rerr == nil {
			t.Fatal("wrong key opened and read encrypted engine")
		}
	}

	// Parity with a plaintext engine: same doc IDs, tiers, and bytes.
	cfgPlain := cfgEnc
	cfgPlain.DataDir = dirPlain
	engPlain, err := OpenDiskEngine(cfgPlain)
	if err != nil {
		t.Fatal(err)
	}
	defer engPlain.Close()
	if err := engPlain.CreateCollection(collOpts); err != nil {
		t.Fatal(err)
	}
	pid1, err := engPlain.PutDoc("enc", nil, smallDoc, 1)
	if err != nil {
		t.Fatal(err)
	}
	pid2, err := engPlain.PutDoc("enc", nil, bigDoc, 2)
	if err != nil {
		t.Fatal(err)
	}
	if pid1 != id1 || pid2 != id2 {
		t.Fatalf("doc id parity: plain %d/%d enc %d/%d", pid1, pid2, id1, id2)
	}
	ploc1, _, _ := engPlain.DocLocator("enc", pid1)
	ploc2, _, _ := engPlain.DocLocator("enc", pid2)
	if ploc1.Tier != loc1.Tier || ploc2.Tier != loc2.Tier {
		t.Fatalf("tier parity mismatch")
	}
	pr1, _, _ := engPlain.GetDoc("enc", pid1, SnapshotTS(1<<62))
	pr2, _, _ := engPlain.GetDoc("enc", pid2, SnapshotTS(1<<62))
	if !bytes.Equal(pr1.Bytes, smallDoc) || !bytes.Equal(pr2.Bytes, bigDoc) {
		t.Fatal("plaintext engine results mismatch")
	}

	// WAL record encryption helper.
	plainRecord := []byte("wal-frame-" + marker)
	encFrame, err := EncryptWALRecord(&enc, plainRecord)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(encFrame, []byte(marker)) {
		t.Fatal("WAL plaintext leaked into encrypted frame")
	}
	decFrame, err := DecryptWALRecord(&enc, encFrame)
	if err != nil || !bytes.Equal(decFrame, plainRecord) {
		t.Fatalf("WAL decrypt: err=%v", err)
	}
	tampered := append([]byte(nil), encFrame...)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := DecryptWALRecord(&enc, tampered); err == nil {
		t.Fatal("tampered WAL record decrypted")
	}
	// Disabled encryption is pass-through.
	dis := EncryptionOptions{}
	if out, err := EncryptWALRecord(&dis, plainRecord); err != nil || !bytes.Equal(out, plainRecord) {
		t.Fatal("disabled WAL encryption not pass-through")
	}
	if len(WALFrameEncryptedChecksum(encFrame)) != 32 {
		t.Fatal("WAL checksum helper")
	}
}

func TestEncryptionPerformanceSmoke(t *testing.T) {
	vfs := NewMemVFS()
	if err := vfs.MkdirAll("/perf", 0o755); err != nil {
		t.Fatal(err)
	}
	km := testKeyManager(t, 5)
	enc := EncryptionOptions{Enabled: true, Key: km}
	f, err := OpenPagedFileEncrypted(vfs, "/perf/p.dat", enc)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	page := bytes.Repeat([]byte("performance-smoke-"), 100) // ~1800 bytes
	start := time.Now()
	for i := int64(0); i < 150; i++ {
		if _, err := f.WriteAt(page, i*int64(len(page))); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, len(page))
	for i := int64(0); i < 150; i++ {
		if _, err := f.ReadAt(buf, i*int64(len(page))); err != nil && err != io.EOF {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start)
	t.Logf("encrypted PagedFile 150 write+read ops in %v", elapsed)
	if elapsed > 10*time.Second {
		t.Fatalf("encryption smoke too slow: %v", elapsed)
	}
	// DiskEngine encrypted put/get smoke.
	dir := t.TempDir()
	cfg := core.DefaultConfig()
	cfg.DataDir = dir
	cfg.ReservedDiskBytes = 0
	eng, err := OpenDiskEngineWithOptions(cfg, DiskEngineOptions{Encryption: &enc})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	opts := DefaultCollectionOptions("perf")
	opts.HotMaxBytes = 4096
	if err := eng.CreateCollection(opts); err != nil {
		t.Fatal(err)
	}
	docBytes, _ := codec.EncodeBSON(core.Document{{Key: "_id", Value: intValue(1)}, {Key: "v", Value: strValue("perf")}})
	start = time.Now()
	id, err := eng.PutDoc("perf", nil, docBytes, 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		if _, ok, err := eng.GetDoc("perf", id, SnapshotTS(1<<62)); err != nil || !ok {
			t.Fatalf("get %d: ok=%v err=%v", i, ok, err)
		}
	}
	t.Logf("encrypted DiskEngine 500 gets in %v", time.Since(start))
}

func intValue(v int32) core.Value  { return core.Value{Kind: core.KindInt32, Int32: v} }
func strValue(s string) core.Value { return core.Value{Kind: core.KindString, Str: s} }

var _ = areUint64LE
