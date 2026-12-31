package protocol

import (
	"errors"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// Mapping internal core errors to Mongo error codes / labels (and later SQLSTATE
// for the SQL frontend).
//
// TODO(M5): expand to the full catalog: 11000 DuplicateKey, 121
// DocumentValidationFailure, 13 Unauthorized, 26 NamespaceNotFound, 48
// NamespaceExists, 112 WriteConflict, 50 MaxTimeMSExpired, 6 HostUnreachable,
// 89 NetworkTimeout, 91 ShutdownInProgress, 2 BadValue, 9 FailedToParse, 14
// TypeMismatch, 22 IllegalOperation, 251 NoSuchTransaction, 117/118 transaction
// errors, 211 KeyNotFound, 259 NoSuchSession, 244 TransactionTooOld, plus labels
// TransientTransactionError, UnknownTransactionCommitResult, RetryableWriteError.

// MapError returns (code, codeName, labels) for an internal error.
func MapError(err error) (int, string, []string) {
	if err == nil {
		return 0, "OK", nil
	}
	var e *core.Error
	if !errors.As(err, &e) {
		return 1105, "Location1105", nil
	}
	switch e.Kind {
	case core.KindDuplicateKey:
		return 11000, "DuplicateKey", nil
	case core.KindValidation:
		return 121, "DocumentValidationFailure", nil
	case core.KindNotFound:
		return 26, "NamespaceNotFound", nil
	case core.KindConflict:
		return 112, "WriteConflict", []string{"TransientTransactionError"}
	case core.KindTimeout:
		return 50, "MaxTimeMSExpired", nil
	case core.KindDeadlock:
		return 112, "WriteConflict", []string{"TransientTransactionError"}
	case core.KindUnsupported:
		// Unsupported/unknown command or feature: Mongo uses 59 CommandNotFound
		// for unknown commands (and 115 UnsupportedOpQueryCommand for legacy ops).
		return 59, "CommandNotFound", nil
	default:
		return 1105, "Location1105", nil
	}
}
