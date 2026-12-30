package mkddb

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func copyFileSync(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmp := dst + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, dst)
}

// BackupManifest describes a completed backup directory.
type BackupManifest struct {
	FormatVersion int               `json:"format_version"`
	CreatedAt     string            `json:"created_at"`
	DBVersion     uint64            `json:"db_version"`
	Tables        []string          `json:"tables"`
	Files         []string          `json:"files"`
	SHA256        map[string]string `json:"sha256,omitempty"`
}

const backupFormatVersion = 1

// BackupTo writes a consistent, checkpointed copy of the database (catalog,
// fixed-row table files, persisted MVCC history, version counter, Rw authz and
// routines/triggers/events) into dst. In-flight explicit transactions are
// rejected. The source DB remains open and usable.
func (db *DB) BackupTo(dst string) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.txActive {
		return fmt.Errorf("cannot backup while a transaction is active on this connection")
	}
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	// Checkpoint every table so .fdb holds all committed rows and WAL is empty.
	for _, t := range db.tables {
		if err := t.Checkpoint(); err != nil {
			return fmt.Errorf("backup checkpoint %s: %w", t.Schema.Name, err)
		}
	}
	// Make sure catalog reflects current routines/views/tables.
	if err := writeCatalog(db.dir, db.cat); err != nil {
		return err
	}
	if db.core != nil && db.core.versionFile != nil {
		db.persistVersionLocked()
	}
	var files []string
	var tables []string
	hashes := map[string]string{}
	copyOne := func(name string) error {
		src := filepath.Join(db.dir, name)
		if _, err := os.Stat(src); err != nil {
			return nil
		}
		dstPath := filepath.Join(dst, name)
		if err := copyFileSync(src, dstPath); err != nil {
			return err
		}
		if sum, err := fileSHA256(dstPath); err == nil {
			hashes[name] = sum
		}
		files = append(files, name)
		return nil
	}
	if err := copyOne("catalog.json"); err != nil {
		return err
	}
	for _, f := range []string{"version", "authz.json"} {
		if err := copyOne(f); err != nil {
			return err
		}
	}
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		switch {
		case strings.HasSuffix(name, ".fdb"), strings.HasSuffix(name, ".hist"), strings.HasSuffix(name, ".btree"), strings.HasSuffix(name, ".used"), strings.HasSuffix(name, ".stats"):
			if err := copyOne(name); err != nil {
				return err
			}
		}
	}
	for name := range db.tables {
		tables = append(tables, name)
	}
	sort.Strings(tables)
	manifest := BackupManifest{
		FormatVersion: backupFormatVersion,
		CreatedAt:     time.Now().UTC().Format(time.RFC3339),
		DBVersion:     db.core.version,
		Tables:        tables,
		Files:         files,
		SHA256:        hashes,
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	if err := atomicWriteFile(filepath.Join(dst, "backup.json"), data); err != nil {
		return err
	}
	return nil
}

// VerifyBackup checks a backup directory's manifest, listed files and checksums.
func VerifyBackup(dir string) error {
	manifestData, err := os.ReadFile(filepath.Join(dir, "backup.json"))
	if err != nil {
		return fmt.Errorf("read backup manifest: %w", err)
	}
	var manifest BackupManifest
	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		return fmt.Errorf("parse backup manifest: %w", err)
	}
	if manifest.FormatVersion != backupFormatVersion {
		return fmt.Errorf("unsupported backup format version %d", manifest.FormatVersion)
	}
	checked := 0
	for _, name := range manifest.Files {
		if name == "backup.json" {
			continue
		}
		p := filepath.Join(dir, name)
		st, err := os.Stat(p)
		if err != nil {
			return fmt.Errorf("missing backup file %s: %w", name, err)
		}
		if st.IsDir() {
			return fmt.Errorf("backup entry %s is a directory", name)
		}
		if manifest.SHA256 != nil {
			if want, ok := manifest.SHA256[name]; ok {
				got, err := fileSHA256(p)
				if err != nil {
					return fmt.Errorf("hash %s: %w", name, err)
				}
				if got != want {
					return fmt.Errorf("checksum mismatch for %s", name)
				}
			}
		}
		checked++
	}
	if checked == 0 {
		return fmt.Errorf("backup manifest lists no files")
	}
	return nil
}

// RestoreBackup copies a backup directory produced by BackupTo into a fresh
// database directory (which must not contain an existing catalog).
func RestoreBackup(srcDir, dstDir string) error {
	manifestData, err := os.ReadFile(filepath.Join(srcDir, "backup.json"))
	if err != nil {
		return fmt.Errorf("read backup manifest: %w", err)
	}
	var manifest BackupManifest
	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		return fmt.Errorf("parse backup manifest: %w", err)
	}
	if manifest.FormatVersion != backupFormatVersion {
		return fmt.Errorf("unsupported backup format version %d", manifest.FormatVersion)
	}
	if _, err := os.Stat(filepath.Join(dstDir, "catalog.json")); err == nil {
		return fmt.Errorf("restore target %s already contains a database catalog", dstDir)
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	for _, name := range manifest.Files {
		if name == "backup.json" {
			continue
		}
		if err := copyFileSync(filepath.Join(srcDir, name), filepath.Join(dstDir, name)); err != nil {
			return err
		}
	}
	return nil
}
