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

// Error is the unified engine error type. It carries structured details
// (collection/key/extra fields/cause) so protocol layers can render rich error
// replies without string parsing.
type Error struct {
	Kind       Kind
	Msg        string
	Collection string
	Key        string
	Details    map[string]string
	Cause      error
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s: %s", e.Kind, e.Msg)
}

// Unwrap exposes the wrapped cause for errors.Is/errors.As.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Newf builds a typed error.
func Newf(kind Kind, format string, args ...any) *Error {
	return &Error{Kind: kind, Msg: fmt.Sprintf(format, args...)}
}

// Wrap builds a typed error that wraps cause.
func Wrap(kind Kind, cause error, format string, args ...any) *Error {
	return &Error{Kind: kind, Msg: fmt.Sprintf(format, args...), Cause: cause}
}

// WithCollection returns a copy of e with Collection set.
func (e *Error) WithCollection(collection string) *Error {
	if e == nil {
		return nil
	}
	cp := *e
	if e.Details != nil {
		cp.Details = make(map[string]string, len(e.Details))
		for k, v := range e.Details {
			cp.Details[k] = v
		}
	}
	cp.Collection = collection
	return &cp
}

// WithKey returns a copy of e with Key set.
func (e *Error) WithKey(key string) *Error {
	if e == nil {
		return nil
	}
	cp := *e
	if e.Details != nil {
		cp.Details = make(map[string]string, len(e.Details))
		for k, v := range e.Details {
			cp.Details[k] = v
		}
	}
	cp.Key = key
	return &cp
}

// WithDetail returns a copy of e with one structured detail added.
func (e *Error) WithDetail(key, value string) *Error {
	if e == nil {
		return nil
	}
	cp := *e
	cp.Details = make(map[string]string, len(e.Details)+1)
	for k, v := range e.Details {
		cp.Details[k] = v
	}
	cp.Details[key] = value
	return &cp
}

// AsError extracts a *Error from err (including wrapped errors).
func AsError(err error) (*Error, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e, true
	}
	return nil, false
}

// IsKind reports whether err is (or wraps) a *Error of the given kind.
func IsKind(err error, kind Kind) bool {
	if err == nil {
		return false
	}
	return KindOf(err) == kind
}

// ErrorsIs is a convenience alias for errors.Is so callers already importing
// core need not also import errors for cause checks.
func ErrorsIs(err, target error) bool { return errors.Is(err, target) }

// KindOf returns the Kind of err (KindInternal if it is not a *core.Error).
func KindOf(err error) Kind {
	if err == nil {
		return KindInternal
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}
	return KindInternal
}

// ErrNotImplemented is returned by skeleton stubs that must not panic.
var ErrNotImplemented = &Error{Kind: KindUnsupported, Msg: "not implemented yet (see mkdocument/docs/IMPLEMENTATION_PLAN.md)"}
