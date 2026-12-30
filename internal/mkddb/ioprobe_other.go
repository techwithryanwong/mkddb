//go:build !linux && !darwin

package mkddb

func ioUringProbe() bool { return false }

func directIOProbe(dir string) bool { return false }

func msyncSpan(b []byte) error { return errMsyncUnsupported }

func msyncSpanAsync(b []byte) error { return nil }

func madviseRandom(b []byte) {}

func madviseSequential(b []byte) {}

func madviseWillNeed(b []byte) {}

var errMsyncUnsupported = &unsupportedError{"msync unsupported"}

type unsupportedError struct{ s string }

func (e *unsupportedError) Error() string { return e.s }
