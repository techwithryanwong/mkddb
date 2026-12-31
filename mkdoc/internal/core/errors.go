package core

import (
	"errors"
	"fmt"
)

// Kind classifies an engine error. TODO(M5): map kinds to Mongo wire error
// codes/labels and SQLSTATE in internal/protocol.
type Kind int

const (
	KindIO Kind = iota
	KindCorrupt
	KindNotFound
	KindDuplicateKey
	KindValidation
	KindConflict
	KindDeadlock
	KindLockTimeout
	KindTimeout
	KindStorageFull
	KindOverloaded
	KindUnsupported
	KindInternal
)

func (k Kind) String() string {
	switch k {
	case KindIO:
		return "io"
	case KindCorrupt:
		return "corrupt"
	case KindNotFound:
		return "not_found"
	case KindDuplicateKey:
		return "duplicate_key"
	case KindValidation:
		return "validation"
	case KindConflict:
		return "conflict"
	case KindDeadlock:
		return "deadlock"
	case KindLockTimeout:
		return "lock_timeout"
	case KindTimeout:
		return "timeout"
	case KindStorageFull:
		return "storage_full"
	case KindOverloaded:
		return "overloaded"
	case KindUnsupported:
		return "unsupported"
	case KindInternal:
		return "internal"
	default:
		return "unknown"
	}
}

// Error is the unified engine error type.
// TODO: carry structured details (collection, key, conflicting timestamp) so
// protocol layers can render rich error replies without string parsing.
type Error struct {
	Kind Kind
	Msg  string
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Kind, e.Msg) }

// Newf builds a typed error.
func Newf(kind Kind, format string, args ...any) *Error {
	return &Error{Kind: kind, Msg: fmt.Sprintf(format, args...)}
}

// KindOf returns the Kind of err (KindInternal if it is not a *core.Error).
func KindOf(err error) Kind {
	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}
	return KindInternal
}

// ErrNotImplemented is returned by skeleton stubs that must not panic.
var ErrNotImplemented = &Error{Kind: KindUnsupported, Msg: "not implemented yet (see mkdoc/docs/IMPLEMENTATION_PLAN.md)"}
