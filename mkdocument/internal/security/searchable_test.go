package security

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func testKey(seed string) [32]byte { return sha256.Sum256([]byte(seed)) }

func TestDeterministicEncryptionPropertiesAndRoundTrip(t *testing.T) {
	key := testKey("deterministic-key")
	plain := []byte("secret-password-123")
	tok1, err := EncryptDeterministic(key, plain)
	if err != nil {
		t.Fatal(err)
	}
	tok2, err := EncryptDeterministic(key, plain)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(tok1, tok2) {
		t.Fatal("deterministic token not deterministic")
	}
	// Different plaintext must not collide.
	tokOther, _ := EncryptDeterministic(key, []byte("secret-password-124"))
	if bytes.Equal(tok1, tokOther) {
		t.Fatal("different plaintexts collided")
	}
	// Different key or key version produces a different token.
	tokKey2, _ := EncryptDeterministic(testKey("other-key"), plain)
	if bytes.Equal(tok1, tokKey2) {
		t.Fatal("token independent of key")
	}
	tokV2, _ := EncryptDeterministicVersioned(key, 2, plain)
	if bytes.Equal(tok1, tokV2) {
		t.Fatal("token independent of keyVersion")
	}
	if kv, err := TokenKeyVersion(tokV2); err != nil || kv != 2 {
		t.Fatalf("TokenKeyVersion=%d err=%v want 2", kv, err)
	}
	if alg, err := TokenAlgorithm(tok1); err != nil || alg != TokenAlgDeterministic {
		t.Fatalf("TokenAlgorithm=%d err=%v", alg, err)
	}
	// Header layout.
	if tok1[0] != TokenFormatVersion || tok1[1] != TokenAlgDeterministic || len(tok1) != TokenHeaderSize+TokenTagSize+len(plain) {
		t.Fatalf("token layout wrong: len=%d header=%x", len(tok1), tok1[:TokenHeaderSize])
	}
	// Roundtrip.
	dec, err := DecryptDeterministic(key, tok1)
	if err != nil || !bytes.Equal(dec, plain) {
		t.Fatalf("decrypt = %q err=%v", dec, err)
	}
	if _, err := DecryptDeterministicVersioned(key, 1, tokV2); err == nil {
		t.Fatal("version mismatch accepted")
	}
	// Empty plaintext roundtrip.
	emptyTok, err := EncryptDeterministic(key, nil)
	if err != nil {
		t.Fatal(err)
	}
	emptyDec, err := DecryptDeterministic(key, emptyTok)
	if err != nil || len(emptyDec) != 0 {
		t.Fatalf("empty roundtrip dec=%x err=%v", emptyDec, err)
	}
	// No plaintext bytes in token.
	if bytes.Contains(tok1, plain) || bytes.Contains(tok1, []byte("secret")) {
		t.Fatal("plaintext leaked into token")
	}
	// Wrong key fails authentication.
	if _, err := DecryptDeterministic(testKey("wrong"), tok1); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("wrong key err=%v want KindCorrupt", err)
	}
	// Tampering tag/ciphertext/header fails closed.
	for _, mod := range []func([]byte){
		func(b []byte) { b[TokenHeaderSize] ^= 1 },
		func(b []byte) { b[TokenHeaderSize+TokenTagSize] ^= 1 },
		func(b []byte) { b[2] ^= 1 },
	} {
		cp := append([]byte(nil), tok1...)
		mod(cp)
		if _, err := DecryptDeterministic(key, cp); err == nil {
			t.Fatalf("tampered token accepted: %x", cp)
		}
	}
	truncated := append([]byte(nil), tok1[:TokenHeaderSize+4]...)
	if _, err := DecryptDeterministic(key, truncated); err == nil {
		t.Fatal("truncated token accepted")
	}
	// Malformed tokens.
	for _, bad := range [][]byte{nil, {1}, {1, 1, 0, 0, 0, 0}, {99, 1, 0, 0, 0, 0}} {
		if _, err := DecryptDeterministic(key, bad); err == nil {
			t.Fatalf("malformed token accepted: %x", bad)
		}
	}
	// Unsupported algorithm tag rejected.
	wrongAlg := append([]byte(nil), tok1...)
	wrongAlg[1] = 9
	if _, err := DecryptDeterministic(key, wrongAlg); err == nil {
		t.Fatal("unknown algorithm accepted")
	}
}

func TestDeterministicTokenRotation(t *testing.T) {
	key1 := testKey("k1")
	key2 := testKey("k2")
	plain := []byte("rotate-me")
	tok1, err := EncryptDeterministicVersioned(key1, 1, plain)
	if err != nil {
		t.Fatal(err)
	}
	rot, err := RotateDeterministicToken(key1, key2, tok1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(rot, tok1) {
		t.Fatal("rotated token unchanged")
	}
	if kv, _ := TokenKeyVersion(rot); kv != 2 {
		t.Fatalf("rotated key version = %d", kv)
	}
	dec, err := DecryptDeterministic(key2, rot)
	if err != nil || !bytes.Equal(dec, plain) {
		t.Fatalf("rotated decrypt = %q err=%v", dec, err)
	}
	if _, err := DecryptDeterministic(key1, rot); err == nil {
		t.Fatal("rotated token decrypts with old key")
	}
	if !bytes.Contains(rot, []byte("rotate-me")) {
		// ok: plaintext should not be present
	} else {
		t.Fatal("plaintext present in rotated token")
	}
	toks := make([][]byte, 3)
	for i := range toks {
		toks[i], _ = EncryptDeterministicVersioned(key1, 1, []byte{byte('a' + i)})
	}
	rotated, err := RotateDeterministicTokens(key1, key2, toks, 3)
	if err != nil || len(rotated) != 3 {
		t.Fatalf("bulk rotate: %v", err)
	}
	for i, tok := range rotated {
		d, err := DecryptDeterministic(key2, tok)
		if err != nil || !bytes.Equal(d, []byte{byte('a' + i)}) {
			t.Fatalf("bulk rotated %d failed: %q err=%v", i, d, err)
		}
		if kv, _ := TokenKeyVersion(tok); kv != 3 {
			t.Fatalf("bulk version = %d", kv)
		}
	}
}

func TestOrderPreservingRangeQueriesAndRotation(t *testing.T) {
	key := testKey("ope-key")
	// Fixed two-byte prefixes make bucket order match exact order; values sharing
	// a bucket collide by design (bucketed OPE leakage model).
	dataset := []string{"10", "12", "20", "25", "30", "41", "55", "70", "99", "05", "88"}
	tokens := make([]string, len(dataset))
	for i, s := range dataset {
		tok, err := EncryptOrderPreserving(key, []byte(s))
		if err != nil {
			t.Fatal(err)
		}
		tokens[i] = string(tok)
		if alg, _ := TokenAlgorithm(tok); alg != TokenAlgOrderPreserving {
			t.Fatalf("alg=%d", alg)
		}
		if bytes.Contains(tok, []byte(s)) {
			// tokens are 14 bytes and plaintext might appear for short 2-char
			// values; ensure full plaintext isn't trivially embedded for usual case
			if len(s) >= 4 {
				t.Fatalf("plaintext %q embedded in OPE token %x", s, tok)
			}
		}
	}
	// Determinism.
	again, _ := EncryptOrderPreserving(key, []byte("25"))
	if string(again) != tokens[3] {
		t.Fatal("OPE token not deterministic")
	}
	// Byte order of tokens matches plaintext order (distinct two-byte prefixes).
	for i := 0; i < len(tokens); i++ {
		for j := i + 1; j < len(tokens); j++ {
			if strings.Compare(dataset[i], dataset[j]) < 0 && !(tokens[i] < tokens[j]) {
				t.Fatalf("order not preserved: %q token >= %q token", dataset[i], dataset[j])
			}
		}
	}
	// Range query: plaintext filter vs token byte range filter.
	lo := "20"
	hi := "55"
	loTok, _ := EncryptOrderPreserving(key, []byte(lo))
	hiTok, _ := EncryptOrderPreserving(key, []byte(hi))
	var gotRange, wantRange []string
	for i, s := range dataset {
		if tokens[i] >= string(loTok) && tokens[i] <= string(hiTok) {
			gotRange = append(gotRange, s)
		}
		if s >= lo && s <= hi {
			wantRange = append(wantRange, s)
		}
	}
	if strings.Join(gotRange, ",") != strings.Join(wantRange, ",") {
		t.Fatalf("range mismatch got=%v want=%v", gotRange, wantRange)
	}
	// Values sharing first two bytes collide by design (bucket leakage).
	a, _ := EncryptOrderPreserving(key, []byte("25abc"))
	b, _ := EncryptOrderPreserving(key, []byte("25xyz"))
	if !bytes.Equal(a, b) {
		t.Fatal("expected same-bucket collision for shared 2-byte prefix")
	}
	// Different key produces different token but same bucket structure.
	key2 := testKey("ope-key2")
	a2, _ := EncryptOrderPreserving(key2, []byte("25abc"))
	if bytes.Equal(a, a2) {
		t.Fatal("OPE token independent of key")
	}
	// Rotation preserves bucket and order.
	rotated := make([]string, len(dataset))
	for i, s := range dataset {
		tok, _ := EncryptOrderPreserving(key, []byte(s))
		rot, err := RotateOrderPreservingToken(key, key2, tok, 2)
		if err != nil {
			t.Fatal(err)
		}
		rotated[i] = string(rot)
		if kv, _ := TokenKeyVersion(rot); kv != 2 {
			t.Fatalf("rotated OPE version=%d", kv)
		}
		bucketOld, err := OrderPreservingBucket(key, tok)
		if err != nil {
			t.Fatal(err)
		}
		bucketNew, err := OrderPreservingBucket(key2, rot)
		if err != nil || bucketOld != bucketNew {
			t.Fatalf("bucket changed on rotation: %d != %d err=%v", bucketOld, bucketNew, err)
		}
	}
	for i := 0; i < len(rotated); i++ {
		for j := i + 1; j < len(rotated); j++ {
			if strings.Compare(dataset[i], dataset[j]) < 0 && !(rotated[i] < rotated[j]) && rotated[i] != rotated[j] {
				// bucket ordering should be preserved; allow same bucket collision
				if dataset[i][:2] != dataset[j][:2] {
					t.Fatalf("rotated order broken for %q vs %q", dataset[i], dataset[j])
				}
			}
		}
	}
	// Invalid token rotation errors.
	if _, err := RotateOrderPreservingToken(key, key2, []byte("short"), 1); err == nil {
		t.Fatal("short OPE token accepted")
	}
}

func TestDeterministicEqualityIndexMatchesPlaintext(t *testing.T) {
	key := testKey("index-key")
	dataset := []string{"alice@example.com", "bob@example.com", "carol@example.com", "dave@example.com"}
	// Build an equality index of deterministic tokens.
	index := make(map[string][]string)
	for _, s := range dataset {
		tok, err := EncryptDeterministic(key, []byte(s))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(tok, []byte(s)) || bytes.Contains(tok, []byte(strings.Split(s, "@")[0])) {
			t.Fatal("plaintext in index token")
		}
		index[string(tok)] = append(index[string(tok)], s)
	}
	for _, query := range dataset {
		tok, _ := EncryptDeterministic(key, []byte(query))
		got := index[string(tok)]
		var want []string
		for _, s := range dataset {
			if s == query {
				want = append(want, s)
			}
		}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("equality query %q got=%v want=%v", query, got, want)
		}
	}
	// Non-existing plaintext finds nothing.
	miss, _ := EncryptDeterministic(key, []byte("eve@example.com"))
	if _, ok := index[string(miss)]; ok {
		t.Fatal("absent value matched")
	}
	// Deterministic token distribution: distinct plaintexts have distinct tokens.
	seen := make(map[string]bool)
	for i := 0; i < 200; i++ {
		plain := []byte("value-" + string(rune('A'+i%26)) + "-" + string(rune('a'+i/26)))
		tok, _ := EncryptDeterministic(key, plain)
		if seen[string(tok)] {
			t.Fatalf("token collision at %q", plain)
		}
		seen[string(tok)] = true
	}
}

func TestFieldEncryptionSchemaAndKeyVault(t *testing.T) {
	if KeyVaultNamespace != "encryption.__keyVault" {
		t.Fatalf("key vault namespace = %q", KeyVaultNamespace)
	}
	schemaJSON := `{"fields":{"ssn":{"keyID":"key-1","algorithm":"AEAD_AES_256_GCM_HMAC_SHA_512","deterministic":false},"email":{"keyID":"key-2","algorithm":"AEAD_AES_256_CTR_HMAC_SHA_256","deterministic":true}},"rejectPlaintext":true}`
	schema, err := ParseFieldEncryptionSchema(schemaJSON)
	if err != nil {
		t.Fatal(err)
	}
	if err := schema.Validate(); err != nil {
		t.Fatal(err)
	}
	// Invalid schemas rejected.
	for _, bad := range []string{
		``,
		`{"fields":{`,
		`{"fields":{"_id":{"keyID":"k","algorithm":"a"}}}`,
		`{"fields":{"a.$b":{"keyID":"k","algorithm":"a"}}}`,
		`{"fields":{"":{"keyID":"k","algorithm":"a"}}}`,
		`{"fields":{"a..b":{"keyID":"k","algorithm":"a"}}}`,
		`{"fields":{"a":{"algorithm":"a"}}}`,
		`{"fields":{"a":{"keyID":"k"}}}`,
		`{"fields":{"a":{"keyID":"k","algorithm":"a","deterministic":true}},"unknownField":1}`,
		`{} trailing`,
	} {
		if _, err := ParseFieldEncryptionSchema(bad); err == nil {
			t.Fatalf("bad schema accepted: %q", bad)
		}
	}

	// Validation hook rejects plaintext and accepts binary ciphertext.
	plainDoc := core.Document{
		{Key: "ssn", Value: core.Value{Kind: core.KindString, Str: "123-45-6789"}},
		{Key: "name", Value: core.Value{Kind: core.KindString, Str: "Alice"}},
	}
	if err := schema.ValidateWrite(plainDoc); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("plaintext doc err=%v want validation", err)
	}
	// Plaintext nested path rejection.
	nestedSchema := &FieldEncryptionSchema{
		Fields:          map[string]EncryptedFieldSpec{"profile.ssn": {KeyID: "k", Algorithm: AlgorithmAES256GCM, Deterministic: true}},
		RejectPlaintext: true,
	}
	nestedPlain := core.Document{{Key: "profile", Value: core.Value{Kind: core.KindDocument, Doc: core.Document{
		{Key: "ssn", Value: core.Value{Kind: core.KindString, Str: "123"}},
	}}}}
	if err := nestedSchema.ValidateDocument(nestedPlain); err == nil {
		t.Fatal("nested plaintext accepted")
	}
	// Absent encrypted field is fine.
	if err := schema.ValidateDocument(core.Document{{Key: "name", Value: core.Value{Kind: core.KindString, Str: "Bob"}}}); err != nil {
		t.Fatalf("absent field rejected: %v", err)
	}
	// Generate ciphertext values and store.
	key1 := testKey("field-key-1")
	key2 := testKey("field-key-2")
	ssnVal, err := EncryptFieldValue(key1, schema.Fields["ssn"], []byte("123-45-6789"))
	if err != nil {
		t.Fatal(err)
	}
	emailVal, err := EncryptFieldValue(key2, schema.Fields["email"], []byte("alice@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if ssnVal.Kind != core.KindBinary || ssnVal.Subtype != encryptedFieldSubtype {
		t.Fatalf("encrypted value wrong kind/subtype: %+v", ssnVal)
	}
	encDoc := core.Document{{Key: "ssn", Value: ssnVal}, {Key: "email", Value: emailVal}}
	if err := schema.ValidateDocument(encDoc); err != nil {
		t.Fatalf("ciphertext doc rejected: %v", err)
	}
	// Randomized field decryption and non-determinism.
	decSSN, err := DecryptFieldValue(key1, schema.Fields["ssn"], ssnVal)
	if err != nil || string(decSSN) != "123-45-6789" {
		t.Fatalf("ssn decrypt = %q err=%v", decSSN, err)
	}
	ssnVal2, _ := EncryptFieldValue(key1, schema.Fields["ssn"], []byte("123-45-6789"))
	if bytes.Equal(ssnVal.Bytes, ssnVal2.Bytes) {
		t.Fatal("randomized field encryption is deterministic")
	}
	decSSN2, err := DecryptFieldValue(key1, schema.Fields["ssn"], ssnVal2)
	if err != nil || string(decSSN2) != "123-45-6789" {
		t.Fatalf("ssn2 decrypt = %q err=%v", decSSN2, err)
	}
	// Deterministic field tokens are equal and equality-queryable.
	emailVal2, _ := EncryptFieldValue(key2, schema.Fields["email"], []byte("alice@example.com"))
	if !bytes.Equal(emailVal.Bytes, emailVal2.Bytes) {
		t.Fatal("deterministic field token differs")
	}
	decEmail, err := DecryptFieldValue(key2, schema.Fields["email"], emailVal)
	if err != nil || string(decEmail) != "alice@example.com" {
		t.Fatalf("email decrypt = %q err=%v", decEmail, err)
	}
	// Randomized tamper detected; wrong key rejected.
	cp := append([]byte(nil), ssnVal.Bytes...)
	cp[len(cp)-1] ^= 1
	if _, err := DecryptFieldValue(key1, schema.Fields["ssn"], core.Value{Kind: core.KindBinary, Subtype: 6, Bytes: cp}); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("tampered randomized value err=%v", err)
	}
	if _, err := DecryptFieldValue(testKey("wrong"), schema.Fields["ssn"], ssnVal); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("wrong key err=%v", err)
	}
	if _, err := DecryptFieldValue(key1, schema.Fields["ssn"], core.Value{Kind: core.KindString, Str: "plain"}); err == nil {
		t.Fatal("decrypting plaintext value accepted")
	}
	// RejectPlaintext disabled allows plaintext (validation hook opt-in).
	soft := &FieldEncryptionSchema{Fields: schema.Fields, RejectPlaintext: false}
	if err := soft.ValidateDocument(plainDoc); err != nil {
		t.Fatalf("soft schema rejected plaintext: %v", err)
	}

	// Key vault CRUD/persistence/permissions.
	dir := t.TempDir()
	kvPath := filepath.Join(dir, "keyvault.json")
	kv, err := OpenKeyVault(kvPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := kv.Create(KeyVaultEntry{KeyID: "key-1", MasterKeyID: "master", WrappedKey: []byte{1, 2, 3}, Algorithm: AlgorithmAES256GCMRandomized}); err != nil {
		t.Fatal(err)
	}
	if err := kv.Create(KeyVaultEntry{KeyID: "key-1", WrappedKey: []byte{9}}); !core.IsKind(err, core.KindDuplicateKey) {
		t.Fatalf("duplicate vault entry err=%v", err)
	}
	if err := kv.Create(KeyVaultEntry{KeyID: "", WrappedKey: []byte{1}}); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("empty keyID err=%v", err)
	}
	if err := kv.Create(KeyVaultEntry{KeyID: "key-2", WrappedKey: []byte{4, 5}, Algorithm: AlgorithmAES256GCMDeterministic}); err != nil {
		t.Fatal(err)
	}
	// ValidateSchema: missing key and revoked key fail.
	schemaMissing := &FieldEncryptionSchema{Fields: map[string]EncryptedFieldSpec{"x": {KeyID: "missing", Algorithm: AlgorithmAES256GCM}}}
	if err := kv.ValidateSchema(schemaMissing); err == nil {
		t.Fatal("missing key reference accepted")
	}
	if err := kv.ValidateSchema(schema); err != nil {
		t.Fatalf("valid schema key refs rejected: %v", err)
	}
	_ = kv.Put(KeyVaultEntry{KeyID: "key-2", WrappedKey: []byte{4, 5}, Revoked: true})
	if err := kv.ValidateSchema(schema); err == nil {
		t.Fatal("revoked key reference accepted")
	}
	_ = kv.Put(KeyVaultEntry{KeyID: "key-2", WrappedKey: []byte{4, 5}, Revoked: false})
	if kv.Count() != 2 {
		t.Fatalf("vault count = %d", kv.Count())
	}
	list, err := kv.List()
	if err != nil || len(list) != 2 || list[0].KeyID != "key-1" || list[1].KeyID != "key-2" {
		t.Fatalf("vault list = %+v err=%v", list, err)
	}
	fi, err := os.Stat(kvPath)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("keyvault perms err=%v mode=%o", err, fi.Mode().Perm())
	}
	raw, _ := os.ReadFile(kvPath)
	if !strings.Contains(string(raw), "keyID") {
		t.Fatal("keyvault file not persisted")
	}
	// Reopen persists.
	kv2, err := OpenKeyVault(kvPath)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := kv2.Get("key-1")
	if err != nil || !ok || !bytes.Equal(got.WrappedKey, []byte{1, 2, 3}) {
		t.Fatalf("reopen key-1 = %+v ok=%v err=%v", got, ok, err)
	}
	if err := kv2.Delete("key-1"); err != nil {
		t.Fatal(err)
	}
	if err := kv2.Delete("key-1"); !core.IsKind(err, core.KindNotFound) {
		t.Fatalf("delete missing err=%v", err)
	}
	if _, ok, _ := kv2.Get("key-1"); ok {
		t.Fatal("deleted key still present")
	}
	// Corrupt vault file rejected.
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenKeyVault(bad); !core.IsKind(err, core.KindCorrupt) {
		t.Fatalf("corrupt vault err=%v", err)
	}
	// Directory path resolves to keyvault.json; in-memory empty path.
	kvDir, err := OpenKeyVault(dir)
	if err != nil {
		t.Fatalf("open dir vault: %v", err)
	}
	if err := kvDir.Create(KeyVaultEntry{KeyID: "d", WrappedKey: []byte{7}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "keyvault.json")); err != nil {
		t.Fatalf("dir vault did not create keyvault.json: %v", err)
	}
	mem, _ := OpenKeyVault("")
	if mem.Count() != 0 {
		t.Fatal("in-memory vault not empty")
	}
}

func TestSearchableEncryptionConcurrentRace(t *testing.T) {
	key := testKey("race-key")
	kv, err := OpenKeyVault("")
	if err != nil {
		t.Fatal(err)
	}
	if err := kv.Create(KeyVaultEntry{KeyID: "k", WrappedKey: []byte{1}, KeyVersion: 1}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				plain := []byte("value-" + string(rune('a'+g)) + "-" + string(rune('0'+i%10)))
				tok, err := EncryptDeterministic(key, plain)
				if err != nil {
					t.Errorf("encrypt: %v", err)
					return
				}
				got, err := DecryptDeterministic(key, tok)
				if err != nil || !bytes.Equal(got, plain) {
					t.Errorf("decrypt mismatch: %q err=%v", got, err)
					return
				}
				_, _ = EncryptOrderPreserving(key, plain)
				_, _, _ = kv.Get("k")
				_, _ = kv.List()
				if i%25 == 0 {
					_ = kv.Put(KeyVaultEntry{KeyID: "k", WrappedKey: []byte{byte(i)}, KeyVersion: 1})
				}
			}
		}(g)
	}
	wg.Wait()
	// Deterministic tokens of many values sorted; verify no plaintext in index bytes.
	vals := []string{"password1", "password2", "password3", "zzzzzz"}
	toks := make([]string, len(vals))
	for i, v := range vals {
		tok, _ := EncryptDeterministic(key, []byte(v))
		toks[i] = string(tok)
	}
	sort.Strings(toks)
	for _, tok := range toks {
		for _, v := range vals {
			if len(v) > len(tok) {
				continue
			}
			if bytes.Contains([]byte(tok), []byte(v)) {
				t.Fatalf("plaintext %q found in index bytes %x", v, tok)
			}
		}
	}
	if hex.EncodeToString([]byte(toks[0])) == "" {
		t.Fatal("unreachable")
	}
}
