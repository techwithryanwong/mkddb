package protocol

import (
	"errors"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestMapErrorCatalogTable(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantCode   int
		wantName   string
		wantLabels []string
	}{
		{"nil", nil, 0, "OK", nil},
		{"duplicate", core.Newf(core.KindDuplicateKey, "dup"), 11000, "DuplicateKey", nil},
		{"validation", core.Newf(core.KindValidation, "bad"), 121, "DocumentValidationFailure", nil},
		{"validation parse", &core.Error{Kind: core.KindValidation, Msg: "x", Details: map[string]string{"reason": "parse"}}, 9, "FailedToParse", nil},
		{"validation type", &core.Error{Kind: core.KindValidation, Msg: "x", Details: map[string]string{"reason": "type"}}, 14, "TypeMismatch", nil},
		{"validation bad value", &core.Error{Kind: core.KindValidation, Msg: "x", Details: map[string]string{"reason": "bad_value"}}, 2, "BadValue", nil},
		{"validation illegal", &core.Error{Kind: core.KindValidation, Msg: "x", Details: map[string]string{"reason": "illegal_operation"}}, 22, "IllegalOperation", nil},
		{"unauthorized", NewCodeError(13, "no auth"), 13, "Unauthorized", nil},
		{"notfound", core.Newf(core.KindNotFound, "missing"), 26, "NamespaceNotFound", nil},
		{"notfound index", &core.Error{Kind: core.KindNotFound, Msg: "x", Details: map[string]string{"resource": "index"}}, 27, "IndexNotFound", nil},
		{"namespace exists", NewCodeError(48, "exists"), 48, "NamespaceExists", nil},
		{"conflict", core.Newf(core.KindConflict, "conflict"), 112, "WriteConflict", []string{LabelTransientTransactionError}},
		{"deadlock", core.Newf(core.KindDeadlock, "dead"), 112, "WriteConflict", []string{LabelTransientTransactionError}},
		{"lock timeout", core.Newf(core.KindLockTimeout, "lock"), 112, "WriteConflict", []string{LabelTransientTransactionError, LabelRetryableWriteError}},
		{"timeout", core.Newf(core.KindTimeout, "slow"), 50, "MaxTimeMSExpired", nil},
		{"network timeout", &core.Error{Kind: core.KindTimeout, Msg: "net", Details: map[string]string{"reason": "network"}}, 89, "NetworkTimeout", []string{LabelRetryableWriteError, LabelUnknownTransactionCommitResult}},
		{"unsupported", core.Newf(core.KindUnsupported, "nope"), 59, "CommandNotFound", nil},
		{"legacy op", &core.Error{Kind: core.KindUnsupported, Msg: "nope", Details: map[string]string{"legacy_op": "true"}}, 115, "UnsupportedOpQueryCommand", nil},
		{"io default", core.Newf(core.KindIO, "io"), 1105, "Location1105", nil},
		{"io network", &core.Error{Kind: core.KindIO, Msg: "x", Details: map[string]string{"reason": "network"}}, 6, "HostUnreachable", []string{LabelRetryableWriteError, LabelUnknownTransactionCommitResult}},
		{"io shutdown", &core.Error{Kind: core.KindIO, Msg: "x", Details: map[string]string{"reason": "shutdown"}}, 91, "ShutdownInProgress", []string{LabelRetryableWriteError, LabelUnknownTransactionCommitResult}},
		{"code override 251", NewCodeError(251, "no txn"), 251, "NoSuchTransaction", []string{LabelTransientTransactionError}},
		{"code override 259", NewCodeError(259, "no session"), 259, "NoSuchSession", nil},
		{"code override 244", NewCodeError(244, "old txn"), 244, "TransactionTooOld", []string{LabelTransientTransactionError}},
		{"code override 211", NewCodeError(211, "key"), 211, "KeyNotFound", nil},
		{"code override 117", NewCodeError(117, "conflict op"), 117, "ConflictingOperationInProgress", nil},
		{"unknown code name", NewCodeError(9999, "weird"), 9999, "Location9999", nil},
		{"storage full", core.Newf(core.KindStorageFull, "full"), 1105, "Location1105", nil},
		{"overloaded", core.Newf(core.KindOverloaded, "busy"), 1105, "Location1105", nil},
		{"corrupt", core.Newf(core.KindCorrupt, "bad"), 1105, "Location1105", nil},
		{"plain error fallback", errors.New("plain"), 1105, "Location1105", nil},
	}
	for _, tc := range cases {
		code, name, labels := MapError(tc.err)
		if code != tc.wantCode || name != tc.wantName {
			t.Errorf("%s: MapError=(%d,%s) want (%d,%s)", tc.name, code, name, tc.wantCode, tc.wantName)
		}
		if len(labels) != len(tc.wantLabels) {
			t.Errorf("%s labels=%v want %v", tc.name, labels, tc.wantLabels)
			continue
		}
		for i := range labels {
			if labels[i] != tc.wantLabels[i] {
				t.Errorf("%s labels=%v want %v", tc.name, labels, tc.wantLabels)
				break
			}
		}
	}
}

func TestErrorReplyShapeAndLabels(t *testing.T) {
	err := core.Newf(core.KindConflict, "write conflict on doc").WithCollection("users").WithKey("1")
	reply := NewErrorReply(err)
	if reply.OK != 0 || reply.Code != 112 || reply.CodeName != "WriteConflict" || reply.Errmsg != "write conflict on doc" {
		t.Fatalf("reply = %+v", reply)
	}
	doc := reply.Document()
	wantKeys := []string{"ok", "errmsg", "code", "codeName", "errorLabels"}
	if len(doc) != len(wantKeys) {
		t.Fatalf("reply doc fields = %+v", doc)
	}
	for i, k := range wantKeys {
		if doc[i].Key != k {
			t.Fatalf("reply field %d = %q want %q", i, doc[i].Key, k)
		}
	}
	if doc[0].Value.Kind != core.KindDouble || doc[0].Value.Double != 0 {
		t.Fatalf("ok field = %+v", doc[0].Value)
	}
	if doc[4].Value.Kind != core.KindArray || len(doc[4].Value.Array) != 1 || doc[4].Value.Array[0].Str != LabelTransientTransactionError {
		t.Fatalf("labels field = %+v", doc[4].Value)
	}
	// No labels -> errorLabels omitted.
	plain := NewErrorReply(core.Newf(core.KindNotFound, "missing")).Document()
	if len(plain) != 4 {
		t.Fatalf("plain reply fields = %d want 4", len(plain))
	}
	// Message override and WithLabel.
	lbl := NewErrorReply(core.Newf(core.KindTimeout, "slow"), "custom message").WithLabel(LabelTransientTransactionError).WithLabel(LabelTransientTransactionError)
	if lbl.Errmsg != "custom message" || len(lbl.ErrorLabels) != 1 || !HasLabel(lbl.ErrorLabels, LabelTransientTransactionError) {
		t.Fatalf("label override reply = %+v", lbl)
	}
	// nil error reply still valid shape.
	nilReply := NewErrorReply(nil)
	if nilReply.Code != 0 || nilReply.CodeName != "OK" || nilReply.Errmsg == "" {
		t.Fatalf("nil reply = %+v", nilReply)
	}
	if BuildErrorReply(nil).CodeName != "OK" {
		t.Fatal("BuildErrorReply alias mismatch")
	}
}

func TestSQLStateStub(t *testing.T) {
	cases := map[int]string{
		11000: "23505",
		121:   "22023",
		13:    "28000",
		26:    "42P01",
		48:    "42P07",
		112:   "40001",
		251:   "25P02",
		50:    "57014",
		59:    "0A000",
		1105:  "XX000",
	}
	for mongo, want := range cases {
		if got := SQLState(NewCodeError(mongo, "x")); got != want {
			t.Errorf("SQLState(code %d) = %s want %s", mongo, got, want)
		}
	}
	if got := SQLState(nil); got == "" {
		t.Fatal("nil SQLState should still return a deterministic code")
	}
}
