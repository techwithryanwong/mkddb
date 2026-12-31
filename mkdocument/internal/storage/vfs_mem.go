package storage

import (
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
	"time"
)

// MemVFS is an in-memory VFS with POSIX-like file semantics for tests and the
// WASM/embedded target. All handles to the same path share one node; rename and
// remove affect the directory entry while already-open handles remain valid,
// matching Unix behavior.
type MemVFS struct {
	mu    sync.Mutex
	files map[string]*memNode
	dirs  map[string]bool
	locks map[string]*memLockEntry
}

type memNode struct {
	mu      sync.Mutex
	data    []byte
	mode    os.FileMode
	modTime time.Time
}

type memFile struct {
	vfs      *MemVFS
	name     string
	node     *memNode
	readable bool
	writable bool
	append   bool

	mu     sync.Mutex
	closed bool
}

type memLockEntry struct {
	mu   sync.Mutex
	refs int
}

// NewMemVFS creates an empty in-memory VFS.
func NewMemVFS() *MemVFS {
	m := &MemVFS{}
	m.mu.Lock()
	m.initLocked()
	m.mu.Unlock()
	return m
}

func (m *MemVFS) initLocked() {
	if m.files == nil {
		m.files = make(map[string]*memNode)
	}
	if m.dirs == nil {
		m.dirs = map[string]bool{".": true, string(filepath.Separator): true}
	}
	if m.locks == nil {
		m.locks = make(map[string]*memLockEntry)
	}
}

var _ VFS = (*MemVFS)(nil)

func cleanMemPath(name string) string {
	if name == "" {
		return "."
	}
	return filepath.Clean(name)
}

func memPathError(op, name string, err error) error {
	return &os.PathError{Op: op, Path: name, Err: err}
}

func (m *MemVFS) Open(name string, flag int, perm os.FileMode) (File, error) {
	p := cleanMemPath(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()

	if m.dirs[p] {
		return nil, memPathError("open", name, syscall.EISDIR)
	}
	node, exists := m.files[p]
	if exists {
		if flag&os.O_CREATE != 0 && flag&os.O_EXCL != 0 {
			return nil, memPathError("open", name, os.ErrExist)
		}
	} else {
		if flag&os.O_CREATE == 0 {
			return nil, memPathError("open", name, syscall.ENOENT)
		}
		parent := filepath.Dir(p)
		if _, isFile := m.files[parent]; isFile {
			return nil, memPathError("open", name, syscall.ENOTDIR)
		}
		if !m.dirs[parent] {
			return nil, memPathError("open", name, syscall.ENOENT)
		}
		mode := perm & os.ModePerm
		if perm == 0 {
			// Match os.Create's default when callers omit permissions.
			mode = 0o666
		}
		node = &memNode{data: []byte{}, mode: mode, modTime: time.Now()}
		m.files[p] = node
	}

	access := flag & (os.O_RDONLY | os.O_WRONLY | os.O_RDWR)
	readable, writable := true, false
	switch access {
	case os.O_WRONLY:
		readable, writable = false, true
	case os.O_RDWR:
		readable, writable = true, true
	}
	if flag&os.O_TRUNC != 0 && writable {
		node.mu.Lock()
		node.data = node.data[:0]
		node.modTime = time.Now()
		node.mu.Unlock()
	}
	return &memFile{
		vfs:      m,
		name:     name,
		node:     node,
		readable: readable,
		writable: writable,
		append:   flag&os.O_APPEND != 0,
	}, nil
}

func (m *MemVFS) Create(name string) (File, error) {
	return m.Open(name, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
}

func (m *MemVFS) Rename(oldPath, newPath string) error {
	oldP, newP := cleanMemPath(oldPath), cleanMemPath(newPath)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()

	if _, ok := m.files[oldP]; ok {
		if m.dirs[newP] {
			return memPathError("rename", newPath, syscall.EISDIR)
		}
		parent := filepath.Dir(newP)
		if !m.dirs[parent] {
			if _, isFile := m.files[parent]; isFile {
				return memPathError("rename", newPath, syscall.ENOTDIR)
			}
			return memPathError("rename", newPath, syscall.ENOENT)
		}
		node := m.files[oldP]
		delete(m.files, oldP)
		m.files[newP] = node
		node.mu.Lock()
		node.modTime = time.Now()
		node.mu.Unlock()
		return nil
	}
	if m.dirs[oldP] {
		if oldP == "." || oldP == string(filepath.Separator) {
			return memPathError("rename", oldPath, syscall.EINVAL)
		}
		parent := filepath.Dir(newP)
		if !m.dirs[parent] && !m.dirs[newP] {
			if _, isFile := m.files[parent]; isFile {
				return memPathError("rename", newPath, syscall.ENOTDIR)
			}
			return memPathError("rename", newPath, syscall.ENOENT)
		}
		if stringsHasPrefixPath(newP, oldP) {
			return memPathError("rename", newPath, syscall.EINVAL)
		}
		// Collect destinations first to avoid mutating during range.
		type move struct {
			old, new string
			node     *memNode
		}
		var files []move
		for p, n := range m.files {
			if p == oldP || hasPathPrefix(p, oldP) {
				files = append(files, move{p, newP + p[len(oldP):], n})
			}
		}
		for _, mv := range files {
			delete(m.files, mv.old)
		}
		for _, mv := range files {
			m.files[mv.new] = mv.node
		}
		var dirs []string
		for d := range m.dirs {
			if d == oldP || hasPathPrefix(d, oldP) {
				dirs = append(dirs, d)
			}
		}
		for _, d := range dirs {
			delete(m.dirs, d)
		}
		for _, d := range dirs {
			nd := newP + d[len(oldP):]
			m.dirs[nd] = true
		}
		return nil
	}
	return memPathError("rename", oldPath, syscall.ENOENT)
}

func (m *MemVFS) Remove(name string) error {
	p := cleanMemPath(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()

	if _, ok := m.files[p]; ok {
		delete(m.files, p)
		return nil
	}
	if m.dirs[p] {
		if p == "." || p == string(filepath.Separator) {
			return memPathError("remove", name, syscall.EINVAL)
		}
		for f := range m.files {
			if hasPathPrefix(f, p) {
				return memPathError("remove", name, syscall.ENOTEMPTY)
			}
		}
		for d := range m.dirs {
			if d != p && hasPathPrefix(d, p) {
				return memPathError("remove", name, syscall.ENOTEMPTY)
			}
		}
		delete(m.dirs, p)
		return nil
	}
	return memPathError("remove", name, syscall.ENOENT)
}

func (m *MemVFS) MkdirAll(path string, perm os.FileMode) error {
	p := cleanMemPath(path)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()

	for {
		if _, isFile := m.files[p]; isFile {
			return memPathError("mkdir", path, syscall.ENOTDIR)
		}
		if m.dirs[p] {
			break
		}
		m.dirs[p] = true
		parent := filepath.Dir(p)
		if parent == p {
			break
		}
		p = parent
	}
	return nil
}

func (m *MemVFS) ReadDir(name string) ([]os.DirEntry, error) {
	p := cleanMemPath(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()

	if _, isFile := m.files[p]; isFile {
		return nil, memPathError("readdir", name, syscall.ENOTDIR)
	}
	if !m.dirs[p] {
		return nil, memPathError("readdir", name, syscall.ENOENT)
	}
	var entries []os.DirEntry
	for f := range m.files {
		if f != p && filepath.Dir(f) == p {
			entries = append(entries, memDirEntry{name: filepath.Base(f), path: f, isDir: false, vfs: m})
		}
	}
	for d := range m.dirs {
		if d != p && filepath.Dir(d) == p {
			entries = append(entries, memDirEntry{name: filepath.Base(d), path: d, isDir: true, vfs: m})
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	return entries, nil
}

func (m *MemVFS) Stat(name string) (os.FileInfo, error) {
	p := cleanMemPath(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()

	if node, ok := m.files[p]; ok {
		node.mu.Lock()
		size := int64(len(node.data))
		mode := node.mode
		mod := node.modTime
		node.mu.Unlock()
		return memFileInfo{name: filepath.Base(p), size: size, mode: mode, modTime: mod}, nil
	}
	if m.dirs[p] {
		return memFileInfo{name: filepath.Base(p), mode: os.ModeDir | 0o755, modTime: time.Time{}}, nil
	}
	return nil, memPathError("stat", name, syscall.ENOENT)
}

func (m *MemVFS) SyncDir(name string) error {
	p := cleanMemPath(name)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	if _, isFile := m.files[p]; isFile {
		return memPathError("syncdir", name, syscall.ENOTDIR)
	}
	if !m.dirs[p] {
		return memPathError("syncdir", name, syscall.ENOENT)
	}
	return nil
}

func (m *MemVFS) Lock(name string) (func() error, error) {
	key := cleanMemPath(name)
	m.mu.Lock()
	m.initLocked()
	entry := m.locks[key]
	if entry == nil {
		entry = &memLockEntry{}
		m.locks[key] = entry
	}
	entry.refs++
	m.mu.Unlock()

	entry.mu.Lock()
	var once sync.Once
	return func() error {
		once.Do(func() {
			entry.mu.Unlock()
			m.mu.Lock()
			entry.refs--
			if entry.refs == 0 {
				delete(m.locks, key)
			}
			m.mu.Unlock()
		})
		return nil
	}, nil
}

// --- memory file handle ---

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, memPathError("read", f.name, os.ErrClosed)
	}
	if !f.readable {
		return 0, memPathError("read", f.name, os.ErrPermission)
	}
	if off < 0 {
		return 0, memPathError("read", f.name, syscall.EINVAL)
	}
	f.node.mu.Lock()
	defer f.node.mu.Unlock()
	if len(p) == 0 {
		return 0, nil
	}
	if off >= int64(len(f.node.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.node.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, memPathError("write", f.name, os.ErrClosed)
	}
	if !f.writable {
		return 0, memPathError("write", f.name, os.ErrPermission)
	}
	if off < 0 {
		return 0, memPathError("write", f.name, syscall.EINVAL)
	}
	if f.append {
		return 0, memPathError("write", f.name, os.ErrInvalid)
	}
	f.node.mu.Lock()
	defer f.node.mu.Unlock()
	end := off + int64(len(p))
	if end > int64(len(f.node.data)) {
		grown := make([]byte, end)
		copy(grown, f.node.data)
		f.node.data = grown
	}
	copy(f.node.data[off:], p)
	f.node.modTime = time.Now()
	return len(p), nil
}

func (f *memFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return memPathError("sync", f.name, os.ErrClosed)
	}
	return nil
}

func (f *memFile) Truncate(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return memPathError("truncate", f.name, os.ErrClosed)
	}
	if !f.writable {
		return memPathError("truncate", f.name, os.ErrPermission)
	}
	if size < 0 {
		return memPathError("truncate", f.name, syscall.EINVAL)
	}
	f.node.mu.Lock()
	defer f.node.mu.Unlock()
	if size <= int64(len(f.node.data)) {
		f.node.data = f.node.data[:size]
	} else {
		grown := make([]byte, size)
		copy(grown, f.node.data)
		f.node.data = grown
	}
	f.node.modTime = time.Now()
	return nil
}

func (f *memFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return memPathError("close", f.name, os.ErrClosed)
	}
	f.closed = true
	return nil
}

func (f *memFile) Stat() (os.FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, memPathError("stat", f.name, os.ErrClosed)
	}
	f.node.mu.Lock()
	defer f.node.mu.Unlock()
	return memFileInfo{
		name:    filepath.Base(f.name),
		size:    int64(len(f.node.data)),
		mode:    f.node.mode,
		modTime: f.node.modTime,
	}, nil
}

// --- os.FileInfo / os.DirEntry helpers ---

type memFileInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
}

func (i memFileInfo) Name() string       { return i.name }
func (i memFileInfo) Size() int64        { return i.size }
func (i memFileInfo) Mode() os.FileMode  { return i.mode }
func (i memFileInfo) ModTime() time.Time { return i.modTime }
func (i memFileInfo) IsDir() bool        { return i.mode.IsDir() }
func (i memFileInfo) Sys() any           { return nil }

type memDirEntry struct {
	name  string
	path  string
	isDir bool
	vfs   *MemVFS
}

func (e memDirEntry) Name() string { return e.name }
func (e memDirEntry) IsDir() bool  { return e.isDir }
func (e memDirEntry) Type() os.FileMode {
	if e.isDir {
		return os.ModeDir
	}
	return 0
}
func (e memDirEntry) Info() (os.FileInfo, error) { return e.vfs.Stat(e.path) }

func hasPathPrefix(child, parent string) bool {
	if parent == string(filepath.Separator) {
		return len(child) > 1 && child[0] == filepath.Separator
	}
	return len(child) > len(parent) &&
		child[:len(parent)] == parent &&
		child[len(parent)] == filepath.Separator
}

func stringsHasPrefixPath(child, parent string) bool {
	return child == parent || hasPathPrefix(child, parent)
}
