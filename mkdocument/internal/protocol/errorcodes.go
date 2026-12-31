package protocol

import (
	"errors"
	"strconv"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Mapping internal core errors to Mongo error codes / labels (and later SQLSTATE
// for the SQL frontend).

// Mongo error code catalog used by this package.
const (
	CodeOK                        = 0
	CodeBadValue                  = 2
	CodeHostUnreachable           = 6
	CodeFailedToParse             = 9
	CodeUnauthorized              = 13
	CodeTypeMismatch              = 14
	CodeIllegalOperation          = 22
	CodeNamespaceNotFound         = 26
	CodeIndexNotFound             = 27
	CodeCursorNotFound            = 43
	CodeNamespaceExists           = 48
	CodeMaxTimeMSExpired          = 50
	CodeCommandNotFound           = 59
	CodeNetworkTimeout            = 89
	CodeShutdownInProgress        = 91
	CodeWriteConflict             = 112
	CodeUnsupportedOpQueryCommand = 115
	CodeConflictingOperation      = 117
	CodeNamespaceNotSharded       = 118
	CodeLocation1105              = 1105
	CodeDocumentValidationFailure = 121
	CodeTransactionTooOld         = 244
	CodeNoSuchTransaction         = 251
	CodeNoSuchSession             = 259
	CodeKeyNotFound               = 211
	CodeDuplicateKey              = 11000
)

const (
	LabelTransientTransactionError      = "TransientTransactionError"
	LabelUnknownTransactionCommitResult = "UnknownTransactionCommitResult"
	LabelRetryableWriteError            = "RetryableWriteError"
)

var codeNames = map[int]string{
	CodeOK:                        "OK",
	CodeBadValue:                  "BadValue",
	CodeHostUnreachable:           "HostUnreachable",
	CodeFailedToParse:             "FailedToParse",
	CodeUnauthorized:              "Unauthorized",
	CodeTypeMismatch:              "TypeMismatch",
	CodeIllegalOperation:          "IllegalOperation",
	CodeNamespaceNotFound:         "NamespaceNotFound",
	CodeIndexNotFound:             "IndexNotFound",
	CodeCursorNotFound:            "CursorNotFound",
	CodeNamespaceExists:           "NamespaceExists",
	CodeMaxTimeMSExpired:          "MaxTimeMSExpired",
	CodeCommandNotFound:           "CommandNotFound",
	CodeNetworkTimeout:            "NetworkTimeout",
	CodeShutdownInProgress:        "ShutdownInProgress",
	CodeWriteConflict:             "WriteConflict",
	CodeUnsupportedOpQueryCommand: "UnsupportedOpQueryCommand",
	CodeConflictingOperation:      "ConflictingOperationInProgress",
	CodeNamespaceNotSharded:       "NamespaceNotSharded",
	CodeLocation1105:              "Location1105",
	CodeDocumentValidationFailure: "DocumentValidationFailure",
	CodeTransactionTooOld:         "TransactionTooOld",
	CodeNoSuchTransaction:         "NoSuchTransaction",
	CodeNoSuchSession:             "NoSuchSession",
	CodeKeyNotFound:               "KeyNotFound",
	CodeDuplicateKey:              "DuplicateKey",
}

// ErrorCodeName returns the Mongo codeName for code, or Location<code> for
// unknown codes.
func ErrorCodeName(code int) string {
	if name, ok := codeNames[code]; ok {
		return name
	}
	return "Location" + strconv.Itoa(code)
}

func labelsForCode(code int) []string {
	switch code {
	case CodeWriteConflict, CodeNoSuchTransaction, CodeTransactionTooOld:
		return []string{LabelTransientTransactionError}
	case CodeHostUnreachable, CodeNetworkTimeout, CodeShutdownInProgress:
		return []string{LabelRetryableWriteError, LabelUnknownTransactionCommitResult}
	default:
		return nil
	}
}

// detailCode extracts an explicit Mongo code from structured error details.
// Producers can set Details["mongo_code"] (or Details["code"] with an optional
// Details["code_scope"]=="mongo") to select a specific catalog entry while
// keeping core.Kind for coarse classification.
func detailCode(e *core.Error) (int, bool) {
	if e == nil {
		return 0, false
	}
	keys := []string{"mongo_code", "mongo_error_code"}
	if e.Details != nil {
		if e.Details["code_scope"] == "mongo" {
			keys = append(keys, "code")
		}
		for _, k := range keys {
			if v, ok := e.Details[k]; ok && v != "" {
				if n, err := strconv.Atoi(v); err == nil && n >= 0 {
					return n, true
				}
			}
		}
	}
	return 0, false
}

// NewCodeError builds a core validation error carrying an explicit Mongo wire
// code, for callers (auth/DDL) that need a specific code such as 13
// Unauthorized or 48 NamespaceExists.
func NewCodeError(code int, msg string) *core.Error {
	return &core.Error{Kind: core.KindValidation, Msg: msg, Details: map[string]string{
		"mongo_code": strconv.Itoa(code),
	}}
}

// MapError returns (code, codeName, labels) for an internal error.
func MapError(err error) (int, string, []string) {
	if err == nil {
		return CodeOK, "OK", nil
	}
	var e *core.Error
	if !errors.As(err, &e) {
		return CodeLocation1105, ErrorCodeName(CodeLocation1105), nil
	}
	if code, ok := detailCode(e); ok {
		return code, ErrorCodeName(code), labelsForCode(code)
	}
	switch e.Kind {
	case core.KindDuplicateKey:
		return CodeDuplicateKey, "DuplicateKey", nil
	case core.KindValidation:
		if e.Details != nil {
			switch e.Details["reason"] {
			case "parse":
				return CodeFailedToParse, "FailedToParse", nil
			case "type":
				return CodeTypeMismatch, "TypeMismatch", nil
			case "bad_value":
				return CodeBadValue, "BadValue", nil
			case "illegal_operation":
				return CodeIllegalOperation, "IllegalOperation", nil
			case "unauthorized":
				return CodeUnauthorized, "Unauthorized", nil
			}
		}
		return CodeDocumentValidationFailure, "DocumentValidationFailure", nil
	case core.KindNotFound:
		if e.Details != nil {
			switch e.Details["resource"] {
			case "index":
				return CodeIndexNotFound, "IndexNotFound", nil
			case "document", "key":
				return CodeKeyNotFound, "KeyNotFound", nil
			case "session":
				return CodeNoSuchSession, "NoSuchSession", nil
			case "transaction":
				return CodeNoSuchTransaction, "NoSuchTransaction", []string{LabelTransientTransactionError}
			}
		}
		return CodeNamespaceNotFound, "NamespaceNotFound", nil
	case core.KindConflict:
		return CodeWriteConflict, "WriteConflict", []string{LabelTransientTransactionError}
	case core.KindDeadlock:
		return CodeWriteConflict, "WriteConflict", []string{LabelTransientTransactionError}
	case core.KindLockTimeout:
		return CodeWriteConflict, "WriteConflict", []string{LabelTransientTransactionError, LabelRetryableWriteError}
	case core.KindTimeout:
		if e.Details != nil && e.Details["reason"] == "network" {
			return CodeNetworkTimeout, "NetworkTimeout", labelsForCode(CodeNetworkTimeout)
		}
		return CodeMaxTimeMSExpired, "MaxTimeMSExpired", nil
	case core.KindUnsupported:
		if e.Details != nil && e.Details["legacy_op"] == "true" {
			return CodeUnsupportedOpQueryCommand, "UnsupportedOpQueryCommand", nil
		}
		return CodeCommandNotFound, "CommandNotFound", nil
	case core.KindIO:
		if e.Details != nil {
			switch e.Details["reason"] {
			case "network":
				return CodeHostUnreachable, "HostUnreachable", labelsForCode(CodeHostUnreachable)
			case "timeout":
				return CodeNetworkTimeout, "NetworkTimeout", labelsForCode(CodeNetworkTimeout)
			case "shutdown":
				return CodeShutdownInProgress, "ShutdownInProgress", labelsForCode(CodeShutdownInProgress)
			case "key":
				return CodeKeyNotFound, "KeyNotFound", nil
			}
		}
		return CodeLocation1105, "Location1105", nil
	case core.KindCorrupt:
		return CodeLocation1105, "Location1105", nil
	case core.KindStorageFull, core.KindOverloaded, core.KindInternal:
		return CodeLocation1105, "Location1105", nil
	default:
		return CodeLocation1105, "Location1105", nil
	}
}

// HasLabel reports whether labels contains label.
func HasLabel(labels []string, label string) bool {
	for _, l := range labels {
		if l == label {
			return true
		}
	}
	return false
}

// AddLabel returns a copy of labels with label appended if absent.
func AddLabel(labels []string, label string) []string {
	if HasLabel(labels, label) {
		return append([]string(nil), labels...)
	}
	out := make([]string, 0, len(labels)+1)
	out = append(out, labels...)
	out = append(out, label)
	return out
}

// ErrorReply is the typed Mongo error reply builder. Document order is ok,
// errmsg, code, codeName, then errorLabels when non-empty.
type ErrorReply struct {
	OK          int      `json:"ok"`
	Errmsg      string   `json:"errmsg"`
	Code        int      `json:"code"`
	CodeName    string   `json:"codeName"`
	ErrorLabels []string `json:"errorLabels,omitempty"`
}

// NewErrorReply builds an ErrorReply from an internal error. If errmsg is
// supplied non-empty it overrides the core error message.
func NewErrorReply(err error, errmsg ...string) *ErrorReply {
	code, name, labels := MapError(err)
	msg := ""
	if len(errmsg) > 0 && errmsg[0] != "" {
		msg = errmsg[0]
	} else if err != nil {
		var e *core.Error
		if errors.As(err, &e) && e.Msg != "" {
			msg = e.Msg
		} else {
			msg = err.Error()
		}
	} else {
		msg = "unknown error"
	}
	return &ErrorReply{OK: 0, Errmsg: msg, Code: code, CodeName: name, ErrorLabels: labels}
}

// BuildErrorReply is an alias for NewErrorReply.
func BuildErrorReply(err error) *ErrorReply { return NewErrorReply(err) }

// WithLabel returns a copy of r with an extra error label.
func (r *ErrorReply) WithLabel(label string) *ErrorReply {
	cp := *r
	cp.ErrorLabels = AddLabel(r.ErrorLabels, label)
	return &cp
}

// Document renders the reply as a BSON-compatible ordered document.
func (r *ErrorReply) Document() core.Document {
	if r == nil {
		return core.Document{}
	}
	doc := core.Document{
		{Key: "ok", Value: core.Value{Kind: core.KindDouble, Double: float64(r.OK)}},
		{Key: "errmsg", Value: core.Value{Kind: core.KindString, Str: r.Errmsg}},
		{Key: "code", Value: core.Value{Kind: core.KindInt32, Int32: int32(r.Code)}},
		{Key: "codeName", Value: core.Value{Kind: core.KindString, Str: r.CodeName}},
	}
	if len(r.ErrorLabels) > 0 {
		vals := make([]core.Value, len(r.ErrorLabels))
		for i, l := range r.ErrorLabels {
			vals[i] = core.Value{Kind: core.KindString, Str: l}
		}
		doc = append(doc, core.Field{Key: "errorLabels", Value: core.Value{Kind: core.KindArray, Array: vals}})
	}
	return doc
}

// SQLState maps an error to a PostgreSQL-style SQLSTATE code for the future SQL
// frontend (M12). It is deterministic and stable for tests.
func SQLState(err error) string {
	code, _, _ := MapError(err)
	switch code {
	case CodeDuplicateKey:
		return "23505"
	case CodeDocumentValidationFailure, CodeBadValue, CodeFailedToParse, CodeTypeMismatch:
		return "22023"
	case CodeUnauthorized:
		return "28000"
	case CodeNamespaceNotFound, CodeIndexNotFound:
		return "42P01"
	case CodeNamespaceExists:
		return "42P07"
	case CodeCommandNotFound, CodeUnsupportedOpQueryCommand:
		return "0A000"
	case CodeWriteConflict, CodeTransactionTooOld:
		return "40001"
	case CodeNoSuchTransaction:
		return "25P02"
	case CodeMaxTimeMSExpired, CodeNetworkTimeout:
		return "57014"
	case CodeShutdownInProgress, CodeHostUnreachable:
		return "08006"
	default:
		return "XX000"
	}
}
