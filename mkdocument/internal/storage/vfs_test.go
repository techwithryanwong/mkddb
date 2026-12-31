package storage

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestVFSConformance(t *testing.T) {
	t.Run("os", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "root")
		runVFSConformance(t, NewOSVFS(), base)
	})
	t.Run("mem", func(t *testing.T) {
		runVFSConformance(t, NewMemVFS(), "/memroot")
	})
}

func runVFSConformance(t *testing.T, vfs VFS, base string) {
	t.Helper()
	if err := vfs.MkdirAll(base, 0o755); err != nil {
		t.Fatalf("MkdirAll(base): %v", err)
	}
	file := func(name string) string { return filepath.Join(base, name) }

	t.Run("open missing", func(t *testing.T) {
		if _, err := vfs.Open(file("missing"), os.O_RDONLY, 0); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("open missing err = %v, want ErrNotExist", err)
		}
	})

	t.Run("create write read pread", func(t *testing.T) {
		p := file("f1.dat")
		f, err := vfs.Open(p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer f.Close()

		// Sparse write: gap must read as zero bytes.
		if _, err := f.WriteAt([]byte("hello"), 4); err != nil {
			t.Fatalf("WriteAt: %v", err)
		}
		buf := make([]byte, 9)
		if n, err := f.ReadAt(buf, 0); err != nil || n != 9 {
			t.Fatalf("ReadAt = %d, %v", n, err)
		}
		if !bytes.Equal(buf, []byte("\x00\x00\x00\x00hello")) {
			t.Fatalf("sparse data = %q", buf)
		}
		// Pre-read partial returns data and io.EOF.
		part := make([]byte, 20)
		n, err := f.ReadAt(part, 4)
		if n != 5 || !errors.Is(err, io.EOF) {
			t.Fatalf("partial ReadAt = %d, %v; want 5, EOF", n, err)
		}
		if string(part[:n]) != "hello" {
			t.Fatalf("partial data = %q", part[:n])
		}
		// Beyond EOF returns io.EOF.
		if n, err := f.ReadAt(make([]byte, 3), 100); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("beyond ReadAt = %d, %v", n, err)
		}
		// Overwrite in the middle (in-place pwrite).
		if n, err := f.WriteAt([]byte("XY"), 5); err != nil || n != 2 {
			t.Fatalf("overwrite WriteAt = %d, %v", n, err)
		}
		body := make([]byte, 9)
		if _, err := f.ReadAt(body, 0); err != nil {
			t.Fatal(err)
		}
		if string(body) != "\x00\x00\x00\x00hXYlo" {
			t.Fatalf("after overwrite = %q", body)
		}
		if err := f.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		st, err := f.Stat()
		if err != nil || st.Size() != 9 || st.IsDir() {
			t.Fatalf("Stat = %+v, %v", st, err)
		}
		if st.Name() != "f1.dat" {
			t.Fatalf("Stat name = %q", st.Name())
		}
		if err := f.Truncate(6); err != nil {
			t.Fatalf("Truncate shrink: %v", err)
		}
		if st, _ := f.Stat(); st.Size() != 6 {
			t.Fatalf("size after shrink = %d", st.Size())
		}
		if err := f.Truncate(8); err != nil {
			t.Fatalf("Truncate grow: %v", err)
		}
		grown := make([]byte, 8)
		if _, err := f.ReadAt(grown, 0); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(grown[6:], []byte{0, 0}) {
			t.Fatalf("grown tail = %v", grown)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, err := f.ReadAt(make([]byte, 1), 0); err == nil {
			t.Fatal("ReadAt after Close should fail")
		}
	})

	t.Run("create helper and flags", func(t *testing.T) {
		p := file("flags.dat")
		f, err := vfs.Create(p)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := f.WriteAt([]byte("abc"), 0); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := vfs.Open(p, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600); !errors.Is(err, os.ErrExist) {
			t.Fatalf("O_EXCL existing err = %v, want ErrExist", err)
		}
		// O_TRUNC empties an existing file.
		f2, err := vfs.Open(p, os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if st, _ := f2.Stat(); st.Size() != 0 {
			t.Fatalf("O_TRUNC size = %d", st.Size())
		}
		f2.Close()
		if _, err := vfs.Open(file("no-such-dir/x"), os.O_CREATE|os.O_RDWR, 0o600); err == nil {
			t.Fatal("create in missing dir should fail")
		}
	})

	t.Run("shared handles and rename", func(t *testing.T) {
		p1, p2 := file("shared.dat"), file("renamed.dat")
		w, err := vfs.Open(p1, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		r, err := vfs.Open(p1, os.O_RDONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.WriteAt([]byte("data"), 0); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 4)
		if _, err := r.ReadAt(buf, 0); err != nil || string(buf) != "data" {
			t.Fatalf("second handle read = %q, %v", buf, err)
		}
		if err := vfs.Rename(p1, p2); err != nil {
			t.Fatalf("Rename: %v", err)
		}
		if _, err := vfs.Stat(p1); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("old path still exists: %v", err)
		}
		st, err := vfs.Stat(p2)
		if err != nil || st.Size() != 4 {
			t.Fatalf("renamed Stat = %+v, %v", st, err)
		}
		// Existing handle remains usable after rename.
		if _, err := w.WriteAt([]byte("XY"), 0); err != nil {
			t.Fatal(err)
		}
		r.Close()
		w.Close()

		// SyncDir on base succeeds; missing dir fails.
		if err := vfs.SyncDir(base); err != nil {
			t.Fatalf("SyncDir(base): %v", err)
		}
		if err := vfs.SyncDir(file("no-dir")); err == nil {
			t.Fatal("SyncDir missing should fail")
		}
		if err := vfs.Rename(file("missing"), file("x")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("Rename missing err = %v", err)
		}
	})

	t.Run("mkdir readdir remove stat", func(t *testing.T) {
		dir := file("dir")
		nested := filepath.Join(dir, "a", "b")
		if err := vfs.MkdirAll(nested, 0o755); err != nil {
			t.Fatalf("MkdirAll nested: %v", err)
		}
		st, err := vfs.Stat(nested)
		if err != nil || !st.IsDir() || !st.Mode().IsDir() {
			t.Fatalf("Stat dir = %+v, %v", st, err)
		}
		for _, name := range []string{"z.txt", "a.txt"} {
			f, err := vfs.Open(filepath.Join(dir, name), os.O_CREATE|os.O_RDWR, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			f.Close()
		}
		entries, err := vfs.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
			if e.Name() == "a" && !e.IsDir() {
				t.Fatal("a should be a dir entry")
			}
			if _, err := e.Info(); err != nil {
				t.Fatalf("DirEntry.Info(%s): %v", e.Name(), err)
			}
		}
		want := []string{"a", "a.txt", "z.txt"}
		if len(names) != len(want) {
			t.Fatalf("ReadDir names = %v, want %v", names, want)
		}
		for i := range want {
			if names[i] != want[i] {
				t.Fatalf("ReadDir names = %v, want %v", names, want)
			}
		}
		if err := vfs.Remove(dir); err == nil {
			t.Fatal("Remove non-empty dir should fail")
		}
		if err := vfs.Remove(filepath.Join(dir, "a.txt")); err != nil {
			t.Fatalf("Remove file: %v", err)
		}
		if err := vfs.Remove(filepath.Join(dir, "z.txt")); err != nil {
			t.Fatalf("Remove file: %v", err)
		}
		if err := vfs.Remove(filepath.Join(dir, "a", "b")); err != nil {
			t.Fatalf("Remove empty dir: %v", err)
		}
		if err := vfs.Remove(filepath.Join(dir, "a")); err != nil {
			t.Fatalf("Remove empty parent dir: %v", err)
		}
		if err := vfs.Remove(dir); err != nil {
			t.Fatalf("Remove now-empty dir: %v", err)
		}
		if _, err := vfs.ReadDir(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("ReadDir removed err = %v", err)
		}
	})

	t.Run("lock", func(t *testing.T) {
		lockPath := file("vfs.lock")
		unlock1, err := vfs.Lock(lockPath)
		if err != nil {
			if core.KindOf(err) == core.KindUnsupported {
				t.Skipf("locking unsupported on this platform: %v", err)
			}
			t.Fatalf("Lock: %v", err)
		}
		acquired := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			unlock2, err := vfs.Lock(lockPath)
			if err != nil {
				t.Errorf("second Lock: %v", err)
				return
			}
			close(acquired)
			_ = unlock2()
		}()
		select {
		case <-acquired:
			t.Fatal("second lock acquired while first held")
		case <-time.After(50 * time.Millisecond):
		}
		if err := unlock1(); err != nil {
			t.Fatalf("unlock1: %v", err)
		}
		// Unlock is idempotent.
		if err := unlock1(); err != nil {
			t.Fatalf("second unlock1: %v", err)
		}
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("second lock did not wake after unlock")
		}
	})
}

func TestMemVFSDirectoryRename(t *testing.T) {
	vfs := NewMemVFS()
	if err := vfs.MkdirAll("/a/b", 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := vfs.Create("/a/b/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := vfs.Rename("/a", "/c"); err != nil {
		t.Fatalf("rename dir: %v", err)
	}
	if _, err := vfs.Stat("/c/b/file.txt"); err != nil {
		t.Fatalf("stat moved file: %v", err)
	}
	if _, err := vfs.Stat("/a/b/file.txt"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old file still reachable: %v", err)
	}
	entries, err := vfs.ReadDir("/c")
	if err != nil || len(entries) != 1 || entries[0].Name() != "b" {
		t.Fatalf("ReadDir /c = %v, %v", entries, err)
	}
}

func TestBrowserVFSHookUnsupported(t *testing.T) {
	old := BrowserVFSFactory
	defer func() { BrowserVFSFactory = old }()
	BrowserVFSFactory = nil
	if _, err := NewBrowserVFS(); core.KindOf(err) != core.KindUnsupported {
		t.Fatalf("NewBrowserVFS without hook err = %v", err)
	}
	vfs := NewMemVFS()
	BrowserVFSFactory = func() (VFS, error) { return vfs, nil }
	got, err := NewBrowserVFS()
	if err != nil || got != vfs {
		t.Fatalf("NewBrowserVFS with hook = %v, %v", got, err)
	}
}

func BenchmarkOSVFSReadAt(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.dat")
	vfs := NewOSVFS()
	f, err := vfs.Open(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	buf := make([]byte, 64)
	if _, err := f.WriteAt(buf, 0); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.ReadAt(buf, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkMemVFSReadAt(b *testing.B) {
	path := "/bench/bench.dat"
	vfs := NewMemVFS()
	if err := vfs.MkdirAll("/bench", 0o755); err != nil {
		b.Fatal(err)
	}
	f, err := vfs.Open(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	buf := make([]byte, 64)
	if _, err := f.WriteAt(buf, 0); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := f.ReadAt(buf, 0); err != nil {
			b.Fatal(err)
		}
	}
}
