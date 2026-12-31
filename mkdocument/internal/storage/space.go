package storage

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// SpaceGuard enforces disk-space headroom and maps ENOSPC/EDQUOT/short writes
// to core.KindStorageFull (task M1-26, audit G5; ARCHITECTURE.md failure model).
//
// Interface used by WAL writers, DiskEngine writes, spill managers, and
// compaction:
//
//	Reserve(n) error       // pre-write check/accounting; KindStorageFull on low space
//	Release(n)             // return a reservation (write finished/truncated)
//	Stats() (SpaceStats,error)
//	Paused() bool          // background maintenance should pause when true
//	MapStorageError(err)   // maps ENOSPC/EDQUOT/short-write errors (package helper)
//
// Headroom is kept free for WAL appends and checkpoint/recovery work. When free
// space minus headroom minus outstanding reservations is insufficient, Reserve
// fails with KindStorageFull without touching data, and background maintenance
// is paused until space is freed (reads and checkpointing remain allowed).

// DefaultReservedHeadroomBytes is the default disk headroom kept free.
const DefaultReservedHeadroomBytes int64 = 128 * 1024 * 1024

// FreeSpaceProbe returns available bytes on the filesystem containing path.
// It is a variable so tests/fake bounded filesystems can inject behaviour; the
// default implementation shells out to POSIX `df -kP` (portable across Unix and
// compiles for js/wasm where it simply returns an error).
var FreeSpaceProbe = defaultFreeSpaceProbe

// SpaceStats reports disk-space accounting for a data directory.
type SpaceStats struct {
	FreeBytes        uint64
	ReservedHeadroom uint64
	ReservedForWAL   uint64
	BackgroundPaused bool
	ReservedBytes    uint64 // outstanding pre-write reservations
}

// SpaceGuard checks and accounts for disk space before writes.
type SpaceGuard struct {
	mu               sync.Mutex
	dataDir          string
	reservedHeadroom int64
	walReserve       int64
	reserved         int64
	paused           bool
	probe            func() (freeBytes int64, err error)

	reserveCalls uint64
	reserveFails uint64
	releaseCalls uint64
}

// ValidateSpaceGuardConfig validates constructor inputs.
func ValidateSpaceGuardConfig(dataDir string, reservedHeadroom int64) error {
	if strings.TrimSpace(dataDir) == "" {
		return core.Newf(core.KindValidation, "space guard data dir must not be empty")
	}
	if reservedHeadroom < 0 {
		return core.Newf(core.KindValidation, "reserved headroom must be >= 0, got %d", reservedHeadroom)
	}
	return nil
}

// NewSpaceGuard creates a guard for dataDir with reservedHeadroom bytes kept
// free for WAL/checkpoint recovery.
func NewSpaceGuard(dataDir string, reservedHeadroom int64) (*SpaceGuard, error) {
	probe := FreeSpaceProbe
	if probe == nil {
		probe = defaultFreeSpaceProbe
	}
	return NewSpaceGuardWithProbe(dataDir, reservedHeadroom, func() (int64, error) {
		return probe(dataDir)
	})
}

// NewSpaceGuardWithProbe creates a guard with an explicit free-space probe
// (used by tests and bounded-filesystem fault injection).
func NewSpaceGuardWithProbe(dataDir string, reservedHeadroom int64, probe func() (int64, error)) (*SpaceGuard, error) {
	if err := ValidateSpaceGuardConfig(dataDir, reservedHeadroom); err != nil {
		return nil, err
	}
	if probe == nil {
		return nil, core.Newf(core.KindValidation, "space guard probe must not be nil")
	}
	if fi, err := os.Stat(dataDir); err != nil {
		return nil, core.Wrap(core.KindIO, err, "stat data dir %q", dataDir)
	} else if !fi.IsDir() {
		return nil, core.Newf(core.KindValidation, "data dir %q is not a directory", dataDir)
	}
	// Note: the probe is intentionally not called at construction; startup must
	// succeed even when the filesystem is currently full or the probe is failing
	// so recovery/checkpoint paths can still run.
	g := &SpaceGuard{
		dataDir:          dataDir,
		reservedHeadroom: reservedHeadroom,
		walReserve:       reservedHeadroom,
		probe:            probe,
	}
	return g, nil
}

// SetWALReserve changes the portion of the headroom reported as reserved for WAL.
func (g *SpaceGuard) SetWALReserve(n int64) error {
	if n < 0 {
		return core.Newf(core.KindValidation, "WAL reserve must be >= 0, got %d", n)
	}
	g.mu.Lock()
	g.walReserve = n
	g.mu.Unlock()
	return nil
}

func (g *SpaceGuard) refreshPausedLocked(free int64) {
	// Pause background maintenance whenever free space is at/below headroom,
	// or while an outstanding reservation leaves no usable free space.
	usable := free - g.reservedHeadroom - g.reserved
	if free <= g.reservedHeadroom || usable < 0 {
		g.paused = true
	} else {
		g.paused = false
	}
}

// Reserve checks and accounts for n bytes before a write; it returns
// core.KindStorageFull when free space minus headroom/reservations would be
// exceeded. On success the caller should Release(n) after the write completes
// (or when the allocated bytes are later truncated).
func (g *SpaceGuard) Reserve(n int64) error {
	if g == nil {
		return core.Newf(core.KindInternal, "nil space guard")
	}
	if n < 0 {
		return core.Newf(core.KindValidation, "reserve bytes must be >= 0, got %d", n)
	}
	if n == 0 {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	free, err := g.probe()
	if err != nil {
		g.paused = true
		return core.Wrap(core.KindIO, err, "probe free space for %q", g.dataDir)
	}
	if free < 0 {
		free = 0
	}
	g.refreshPausedLocked(free)
	g.reserveCalls++
	usable := free - g.reservedHeadroom - g.reserved
	if usable < n {
		g.paused = true
		g.reserveFails++
		return &core.Error{
			Kind: core.KindStorageFull,
			Msg:  "insufficient disk space",
			Details: map[string]string{
				"requested":   strconv.FormatInt(n, 10),
				"free":        strconv.FormatInt(free, 10),
				"headroom":    strconv.FormatInt(g.reservedHeadroom, 10),
				"outstanding": strconv.FormatInt(g.reserved, 10),
			},
		}
	}
	g.reserved += n
	return nil
}

// Release returns previously reserved bytes (e.g. after a write completes or a
// WAL segment is truncated).
func (g *SpaceGuard) Release(n int64) {
	if g == nil || n <= 0 {
		return
	}
	g.mu.Lock()
	if n > g.reserved {
		g.reserved = 0
	} else {
		g.reserved -= n
	}
	g.releaseCalls++
	g.mu.Unlock()
}

// Paused reports whether background maintenance should pause.
func (g *SpaceGuard) Paused() bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.paused
}

// BackgroundPaused is an alias for Paused.
func (g *SpaceGuard) BackgroundPaused() bool { return g.Paused() }

// Stats returns current free/reserved/pause state.
func (g *SpaceGuard) Stats() (SpaceStats, error) {
	if g == nil {
		return SpaceStats{}, core.Newf(core.KindInternal, "nil space guard")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	free, err := g.probe()
	if err != nil {
		g.paused = true
		return SpaceStats{}, core.Wrap(core.KindIO, err, "probe free space for %q", g.dataDir)
	}
	if free < 0 {
		free = 0
	}
	g.refreshPausedLocked(free)
	return SpaceStats{
		FreeBytes:        uint64(free),
		ReservedHeadroom: uint64(max64(g.reservedHeadroom, 0)),
		ReservedForWAL:   uint64(max64(g.walReserve, 0)),
		BackgroundPaused: g.paused,
		ReservedBytes:    uint64(max64(g.reserved, 0)),
	}, nil
}

// GuardMetrics reports call counters for observability/tests.
type GuardMetrics struct {
	ReserveCalls uint64
	ReserveFails uint64
	ReleaseCalls uint64
	Reserved     uint64
	Paused       bool
}

// Metrics returns SpaceGuard counters.
func (g *SpaceGuard) Metrics() GuardMetrics {
	if g == nil {
		return GuardMetrics{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return GuardMetrics{
		ReserveCalls: g.reserveCalls,
		ReserveFails: g.reserveFails,
		ReleaseCalls: g.releaseCalls,
		Reserved:     uint64(max64(g.reserved, 0)),
		Paused:       g.paused,
	}
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// defaultFreeSpaceProbe shells out to `df -kP <path>` and parses the Available
// column (1 KiB blocks). Works on Linux/macOS/BSD; returns an error elsewhere.
func defaultFreeSpaceProbe(path string) (int64, error) {
	cmd := exec.Command("df", "-kP", path)
	out, err := cmd.Output()
	if err != nil {
		return 0, core.Wrap(core.KindIO, err, "df -kP %q failed", path)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) < 2 {
		return 0, core.Newf(core.KindIO, "df output for %q was malformed", path)
	}
	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 4 {
		return 0, core.Newf(core.KindIO, "df output for %q has too few fields", path)
	}
	kb, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || kb < 0 {
		return 0, core.Newf(core.KindIO, "df available field %q is invalid", fields[3])
	}
	if kb > (1<<63-1)/1024 {
		return 1<<63 - 1, nil
	}
	return kb * 1024, nil
}

// MapStorageError maps ENOSPC / EDQUOT / short-write errors to
// core.KindStorageFull, preserving already-typed core errors.
func MapStorageError(err error) error {
	if err == nil {
		return nil
	}
	if ce, ok := core.AsError(err); ok {
		if ce.Kind == core.KindStorageFull {
			return err
		}
		// Keep a wrapped storage-full cause mapped too.
		if ce.Cause != nil && isStorageFullCause(ce.Cause) {
			cp := *ce
			cp.Kind = core.KindStorageFull
			return &cp
		}
		return err
	}
	if !isStorageFullCause(err) {
		return err
	}
	if errors.Is(err, io.ErrShortWrite) {
		return core.Wrap(core.KindStorageFull, err, "short write (disk full)")
	}
	return core.Wrap(core.KindStorageFull, err, "storage full")
}

func isStorageFullCause(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.ErrShortWrite) {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"no space left on device",
		"disk quota exceeded",
		"not enough space",
		"enospc",
		"edquot",
		"file too large",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	// Unwrap nested causes (errors.Join/multi-wrap chains).
	type unwrapper interface{ Unwrap() []error }
	if u, ok := err.(unwrapper); ok {
		for _, sub := range u.Unwrap() {
			if isStorageFullCause(sub) {
				return true
			}
		}
	}
	return false
}

// IsStorageFull reports whether err is or wraps a core.KindStorageFull error.
func IsStorageFull(err error) bool {
	if err == nil {
		return false
	}
	if core.KindOf(err) == core.KindStorageFull {
		return true
	}
	return isStorageFullCause(err)
}
