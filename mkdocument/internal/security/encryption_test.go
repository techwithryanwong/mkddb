package security

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestLocalKMSWrapUnwrapAndWrongKey(t *testing.T) {
	master, err := GenerateMasterKey()
	if err != nil {
		t.Fatal(err)
	}
	kms := &LocalKMS{MasterKey: master}
	var dek [32]byte
	for i := range dek {
		dek[i] = byte(i + 1)
	}
	w1, err := kms.Wrap(dek)
	if err != nil {
		t.Fatal(err)
	}
	if len(w1) != NonceSize+DEKSize+GCMTagSize {
		t.Fatalf("wrapped length = %d", len(w1))
	}
	un, err := kms.Unwrap(w1)
	if err != nil || un != dek {
		t.Fatalf("unwrap mismatch: err=%v equal=%v", err, un == dek)
	}
	// Nonce uniqueness across wraps.
	w2, err := kms.Wrap(dek)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(w1[:NonceSize], w2[:NonceSize]) {
		t.Fatal("KMS reused wrapper nonce")
	}
	if un2, _ := kms.Unwrap(w2); un2 != dek {
		t.Fatal("second unwrap failed")
	}
	// Wrong master key must fail.
	wrong, _ := GenerateMasterKey()
	if _, err := (&LocalKMS{MasterKey: wrong}).Unwrap(w1); err == nil {
		t.Fatal("wrong master key unwrapped DEK")
	}
	// Tampered wrapped key fails.
	tampered := append([]byte(nil), w1...)
	tampered[len(tampered)-1] ^= 1
	if _, err := kms.Unwrap(tampered); err == nil {
		t.Fatal("tampered wrapped DEK accepted")
	}
	if _, err := kms.Unwrap([]byte("short")); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("short wrapped err=%v", err)
	}
}

func TestKeyManagerEncryptDecryptTamperAndNonceUniqueness(t *testing.T) {
	master, _ := GenerateMasterKey()
	kms := &LocalKMS{MasterKey: master}
	km, err := NewKeyManager(kms)
	if err != nil {
		t.Fatal(err)
	}
	if km.ActiveKeyID() == 0 {
		t.Fatal("no active key")
	}
	sizes := []int{0, 1, 15, 4096}
	for _, n := range sizes {
		pt := make([]byte, n)
		for i := range pt {
			pt[i] = byte(i * 7)
		}
		ct, err := km.EncryptBlock(pt)
		if err != nil {
			t.Fatal(err)
		}
		if id, ok := KeyIDFromBlock(ct); !ok || id != km.ActiveKeyID() {
			t.Fatalf("header key id = %d ok=%v want %d", id, ok, km.ActiveKeyID())
		}
		got, err := km.DecryptBlock(ct)
		if err != nil || !bytes.Equal(got, pt) {
			t.Fatalf("roundtrip size %d failed: err=%v equal=%v", n, err, bytes.Equal(got, pt))
		}
		// Tamper header, nonce, ciphertext and tag.
		for _, pos := range []int{0, 4, 8, len(ct) - 1} {
			bad := append([]byte(nil), ct...)
			bad[pos] ^= 0x80
			if _, err := km.DecryptBlock(bad); err == nil {
				t.Fatalf("tamper at pos %d (size %d) not detected", pos, n)
			}
		}
	}
	// Page limit enforcement.
	if _, err := km.EncryptPage(make([]byte, EncryptionPageSize)); err != nil {
		t.Fatalf("exact page rejected: %v", err)
	}
	if _, err := km.EncryptPage(make([]byte, EncryptionPageSize+1)); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("oversize page err=%v", err)
	}
	// Nonce uniqueness across many encryptions.
	seen := make(map[string]bool)
	for i := 0; i < 200; i++ {
		ct, err := km.EncryptBlock([]byte("same plaintext"))
		if err != nil {
			t.Fatal(err)
		}
		nonce, ok := NonceFromBlock(ct)
		if !ok {
			t.Fatal("missing nonce")
		}
		if seen[string(nonce)] {
			t.Fatal("nonce reused")
		}
		seen[string(nonce)] = true
	}
	// WAL/backup helpers use same scheme.
	ct, err := km.EncryptWAL([]byte("wal-record"))
	if err != nil {
		t.Fatal(err)
	}
	if pt, err := km.DecryptWALRecord(ct); err != nil || string(pt) != "wal-record" {
		t.Fatalf("WAL roundtrip: %q %v", pt, err)
	}
	bct, err := km.EncryptBackup([]byte("backup"))
	if err != nil {
		t.Fatal(err)
	}
	if pt, err := km.DecryptBackup(bct); err != nil || string(pt) != "backup" {
		t.Fatalf("backup roundtrip: %q %v", pt, err)
	}
	if _, err := km.DecryptBlock([]byte("x")); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("short block err=%v", err)
	}
}

func TestKeyManagerRotationInFlightReadsAndPersistence(t *testing.T) {
	master, _ := GenerateMasterKey()
	kms := &LocalKMS{MasterKey: master}
	dir := t.TempDir()
	statePath := filepath.Join(dir, "keys.json")
	km, err := OpenKeyManager(kms, statePath)
	if err != nil {
		t.Fatal(err)
	}
	oldID := km.ActiveKeyID()
	oldCT, err := km.EncryptBlock([]byte("old-secret"))
	if err != nil {
		t.Fatal(err)
	}
	// Concurrent in-flight reads while rotating multiple times.
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				pt, err := km.DecryptBlock(oldCT)
				if err != nil {
					errCh <- err
					return
				}
				if string(pt) != "old-secret" {
					errCh <- core.Newf(core.KindInternal, "plaintext mismatch")
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			if _, err := km.RotateKey(); err != nil {
				errCh <- err
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("in-flight read/rotation error: %v", err)
	}
	newID := km.ActiveKeyID()
	if newID == oldID {
		t.Fatal("rotation did not change active key")
	}
	newCT, err := km.EncryptBlock([]byte("new-secret"))
	if err != nil {
		t.Fatal(err)
	}
	if id, _ := KeyIDFromBlock(newCT); id != newID {
		t.Fatalf("new block key id %d want %d", id, newID)
	}
	// Old blocks remain readable; reencrypt migrates to active.
	if pt, err := km.DecryptBlock(oldCT); err != nil || string(pt) != "old-secret" {
		t.Fatalf("old block after rotation: %q %v", pt, err)
	}
	migrated, err := km.ReencryptBlock(oldCT)
	if err != nil {
		t.Fatal(err)
	}
	if id, _ := KeyIDFromBlock(migrated); id != newID {
		t.Fatalf("migrated key id = %d want %d", id, newID)
	}
	if pt, err := km.DecryptBlock(migrated); err != nil || string(pt) != "old-secret" {
		t.Fatalf("migrated decrypt: %q %v", pt, err)
	}
	// Restart: persistence reloads keyring, old and new blocks decrypt.
	fi, err := os.Stat(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("key state mode = %o", fi.Mode().Perm())
	}
	km2, err := OpenKeyManager(kms, statePath)
	if err != nil {
		t.Fatal(err)
	}
	if km2.ActiveKeyID() != newID {
		t.Fatalf("reloaded active=%d want %d", km2.ActiveKeyID(), newID)
	}
	if pt, err := km2.DecryptBlock(oldCT); err != nil || string(pt) != "old-secret" {
		t.Fatalf("old block after restart: %q %v", pt, err)
	}
	if pt, err := km2.DecryptBlock(newCT); err != nil || string(pt) != "new-secret" {
		t.Fatalf("new block after restart: %q %v", pt, err)
	}
	// Wrong master on reload fails.
	wrong, _ := GenerateMasterKey()
	if _, err := OpenKeyManager(&LocalKMS{MasterKey: wrong}, statePath); err == nil {
		t.Fatal("reopened state with wrong master key")
	}
	// Master-key rotation: rewrap DEKs with new KMS; old ciphertext still decrypts.
	newMaster, _ := GenerateMasterKey()
	newKMS := &LocalKMS{MasterKey: newMaster}
	if err := km2.RewrapAll(newKMS); err != nil {
		t.Fatal(err)
	}
	if pt, err := km2.DecryptBlock(oldCT); err != nil || string(pt) != "old-secret" {
		t.Fatalf("old block after rewrap: %q %v", pt, err)
	}
	km3, err := OpenKeyManager(newKMS, statePath)
	if err != nil {
		t.Fatalf("reopen after rewrap: %v", err)
	}
	if pt, err := km3.DecryptBlock(newCT); err != nil || string(pt) != "new-secret" {
		t.Fatalf("decrypt after rewrap reopen: %q %v", pt, err)
	}
	if _, err := OpenKeyManager(kms, statePath); err == nil {
		t.Fatal("old master key still opens rewrapped state")
	}
	// Destroy old key removes it only after explicit call.
	ids := km3.KeyIDs()
	if len(ids) < 2 {
		t.Fatalf("expected multiple keys, got %v", ids)
	}
	if err := km3.DestroyKey(km3.ActiveKeyID()); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("destroy active err=%v", err)
	}
	if err := km3.DestroyKey(ids[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := km3.DecryptBlock(oldCT); err == nil {
		t.Fatal("destroyed key still decrypts block")
	}
	// Zeroize helpers.
	b := []byte("secret")
	Zeroize(b)
	if string(b) != "\x00\x00\x00\x00\x00\x00" {
		t.Fatal("Zeroize failed")
	}
	var zk [32]byte
	for i := range zk {
		zk[i] = 1
	}
	ZeroizeKey(&zk)
	if zk != ([32]byte{}) {
		t.Fatal("ZeroizeKey failed")
	}
}
