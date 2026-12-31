package protocol

import (
	"crypto/pbkdf2"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
	"github.com/techwithryanwong/mkddb/mkdocument/internal/security"
)

func makeLookup(password string, salt []byte, iterations int) SCRAMLookup {
	cred, _ := security.DeriveSCRAM(password, salt, iterations)
	return func(username, source string) (SCRAMCredential, bool, error) {
		if username != "user" || source != "admin" {
			return SCRAMCredential{}, false, nil
		}
		return SCRAMCredential{
			Salt:       cred.Salt,
			Iterations: cred.Iterations,
			StoredKey:  cred.StoredKey,
			ServerKey:  cred.ServerKey,
		}, true, nil
	}
}

func clientProof(password string, salt []byte, iterations int, authMessage string) (proofB64 string, expectedStored, expectedServer []byte) {
	salted, _ := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	clientKey := hmacSHA256Bytes(salted, []byte("Client Key"))
	stored := sha256.Sum256(clientKey)
	serverKey := hmacSHA256Bytes(salted, []byte("Server Key"))
	clientSig := hmacSHA256Bytes(stored[:], []byte(authMessage))
	proof := make([]byte, len(clientKey))
	for i := range clientKey {
		proof[i] = clientKey[i] ^ clientSig[i]
	}
	return base64.StdEncoding.EncodeToString(proof), stored[:], serverKey
}

func TestSCRAMRFC7677TestVectorAndRoundTrip(t *testing.T) {
	salt, _ := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	lookup := makeLookup("pencil", salt, 4096)
	srv := NewScramServer(lookup)
	srv.ServerNonceFunc = func() (string, error) {
		return "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0", nil
	}
	clientFirst := "n,,n=user,r=rOprNGfwEbeRWgbNEkqO"
	sf, err := srv.Start(MechScramSHA256, []byte(clientFirst))
	if err != nil {
		t.Fatal(err)
	}
	wantServerFirst := "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
	if string(sf) != wantServerFirst {
		t.Fatalf("server-first = %q want %q", sf, wantServerFirst)
	}
	clientFinal := "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	resp, err := srv.ContinueSASL([]byte(clientFinal))
	if err != nil {
		t.Fatal(err)
	}
	if want := "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="; string(resp) != want {
		t.Fatalf("server-final = %q want %q", resp, want)
	}
	if !srv.Done() || !srv.Authenticated() || srv.Username() != "user" || srv.SourceDB() != "admin" {
		t.Fatalf("state wrong: done=%v auth=%v user=%q source=%q", srv.Done(), srv.Authenticated(), srv.Username(), srv.SourceDB())
	}

	// Full round-trip with random nonce and a fresh password.
	cred, _ := security.DeriveSCRAM("correct horse", salt, 15000)
	lookup2 := func(username, source string) (SCRAMCredential, bool, error) {
		if username != "user" || source != "admin" {
			return SCRAMCredential{}, false, nil
		}
		return SCRAMCredential{Salt: salt, Iterations: 15000, StoredKey: cred.StoredKey, ServerKey: cred.ServerKey}, true, nil
	}
	srv2 := NewScramServer(lookup2)
	cn := "clientNonce123"
	sf2, err := srv2.Start(MechScramSHA256, []byte("n,,n=user,r="+cn))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(sf2), "r="+cn) {
		t.Fatalf("combined nonce missing client prefix: %q", sf2)
	}
	serverFirst := string(sf2)
	// Re-extract combined nonce (r is before first comma).
	comma := strings.IndexByte(serverFirst, ',')
	combined := serverFirst[len("r="):comma]
	// client-final-without-proof per RFC.
	withoutProof := "c=biws,r=" + combined
	authMessage := "n=user,r=" + cn + "," + serverFirst + "," + withoutProof
	proof, _, _ := clientProof("correct horse", salt, 15000, authMessage)
	resp2, err := srv2.ContinueSASL([]byte(withoutProof + ",p=" + proof))
	if err != nil {
		t.Fatalf("continue: %v", err)
	}
	if !strings.HasPrefix(string(resp2), "v=") || srv2.Username() != "user" {
		t.Fatalf("resp=%q user=%q", resp2, srv2.Username())
	}
}

func TestSCRAMBadPasswordProofNonceIterationErrors(t *testing.T) {
	salt := []byte("0123456789abcdef")
	goodLookup := makeLookup("pw", salt, 4096)

	runWithProof := func(password string, mutate func(serverFirst string, withoutProof string) string) error {
		srv := NewScramServer(goodLookup)
		srv.ServerNonceFunc = func() (string, error) { return "serverNonce", nil }
		cn := "clientNonce"
		sf, err := srv.Start(MechScramSHA256, []byte("n,,n=user,r="+cn))
		if err != nil {
			return err
		}
		serverFirst := string(sf)
		comma := strings.IndexByte(serverFirst, ',')
		combined := serverFirst[len("r="):comma]
		withoutProof := "c=biws,r=" + combined
		authMessage := "n=user,r=" + cn + "," + serverFirst + "," + withoutProof
		proof, _, _ := clientProof(password, salt, 4096, authMessage)
		msg := withoutProof + ",p=" + proof
		if mutate != nil {
			msg = mutate(serverFirst, withoutProof)
		}
		_, err = srv.ContinueSASL([]byte(msg))
		return err
	}
	// Wrong password => wrong proof.
	if err := runWithProof("wrong-password", nil); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("wrong password err=%v", err)
	}
	// Wrong nonce.
	if err := runWithProof("pw", func(_ string, w string) string {
		return strings.Replace(w, "clientNonce", "clientNonceX", 1) + ",p=" + base64.StdEncoding.EncodeToString(make([]byte, 32))
	}); err == nil {
		t.Fatal("wrong nonce accepted")
	}
	// Wrong c= (channel binding header).
	if err := runWithProof("pw", func(_ string, w string) string {
		return strings.Replace(w, "c=biws", "c=AAAA", 1) + ",p=" + base64.StdEncoding.EncodeToString(make([]byte, 32))
	}); err == nil {
		t.Fatal("wrong channel binding header accepted")
	}
	// Malformed proof base64.
	if err := runWithProof("pw", func(_ string, w string) string {
		return w + ",p=not-base64!!!"
	}); err == nil {
		t.Fatal("bad proof base64 accepted")
	}
	// Duplicate r attribute.
	if err := runWithProof("pw", func(_ string, w string) string {
		return w + ",r=dup,p=" + base64.StdEncoding.EncodeToString(make([]byte, 32))
	}); err == nil {
		t.Fatal("duplicate attribute accepted")
	}
	// Channel binding attempt p=... rejected at Start.
	srv := NewScramServer(goodLookup)
	if _, err := srv.Start(MechScramSHA256, []byte("p=tls-server-end-point,,n=user,r=abc")); err == nil || !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("channel binding Start err=%v want unsupported", err)
	}
	// Bad iterations in stored credential.
	for _, iters := range []int{0, -5, maxSCRAMIterations + 1} {
		bad := func(username, source string) (SCRAMCredential, bool, error) {
			return SCRAMCredential{Salt: salt, Iterations: iters, StoredKey: make([]byte, 32), ServerKey: make([]byte, 32)}, true, nil
		}
		s := NewScramServer(bad)
		if _, err := s.Start(MechScramSHA256, []byte("n,,n=user,r=nonce")); err == nil {
			t.Fatalf("iterations %d accepted", iters)
		}
	}
	// Malformed credential key lengths.
	badLen := func(username, source string) (SCRAMCredential, bool, error) {
		return SCRAMCredential{Salt: salt, Iterations: 4096, StoredKey: []byte{1}, ServerKey: make([]byte, 32)}, true, nil
	}
	if _, err := NewScramServer(badLen).Start(MechScramSHA256, []byte("n,,n=user,r=nonce")); err == nil {
		t.Fatal("short stored key accepted")
	}
	// Unknown user, unknown extra attribute, bad nonce.
	if _, err := NewScramServer(goodLookup).Start(MechScramSHA256, []byte("n,,n=nobody,r=nonce")); err == nil {
		t.Fatal("unknown user accepted")
	}
	if _, err := NewScramServer(goodLookup).Start(MechScramSHA256, []byte("n,,n=user,r=nonce,x=1")); err == nil {
		t.Fatal("extra attribute accepted")
	}
	if _, err := NewScramServer(goodLookup).Start(MechScramSHA256, []byte("n,,n=user,r=a,b")); err == nil {
		t.Fatal("nonce containing comma accepted")
	}
	// Conversation misuse.
	s := NewScramServer(goodLookup)
	if _, err := s.Start(MechPlain, []byte("n,,n=user,r=nonce")); err == nil {
		t.Fatal("non-SCRAM mechanism started SCRAM")
	}
	s = NewScramServer(goodLookup)
	if _, err := s.ContinueSASL([]byte("c=biws,r=x,p=y")); err == nil {
		t.Fatal("ContinueSASL before Start succeeded")
	}
	s = NewScramServer(goodLookup)
	if _, err := s.Start(MechScramSHA256, []byte("n,,n=user,r=nonce")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Start(MechScramSHA256, []byte("n,,n=user,r=nonce")); err == nil {
		t.Fatal("Start called twice succeeded")
	}
	// Nil / unconfigured server.
	var nilSrv *ScramServer
	if _, err := nilSrv.Start(MechScramSHA256, []byte("n,,n=user,r=x")); err == nil {
		t.Fatal("nil server accepted")
	}
	if _, err := (&ScramServer{}).Start(MechScramSHA256, []byte("n,,n=user,r=x")); err == nil {
		t.Fatal("nil lookup accepted")
	}
	// Errors never include secrets.
	err := runWithProof("super-secret-password", nil)
	if err == nil {
		t.Fatal("expected error")
	}
	for _, secret := range []string{"super-secret-password", "clientNonce", "serverNonce", base64.StdEncoding.EncodeToString(salt)} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("auth error leaked secret %q: %v", secret, err)
		}
	}
}

func TestSCRAMUsernameEscapingAndSASLprep(t *testing.T) {
	if got := EscapeSCRAMUsername("a,b=c"); got != "a=2Cb=3Dc" {
		t.Fatalf("escape = %q", got)
	}
	u, err := unescapeSCRAMUsername("a=2Cb=3Dc")
	if err != nil || u != "a,b=c" {
		t.Fatalf("unescape = %q err=%v", u, err)
	}
	for _, bad := range []string{"a=2", "a=ZZ", "a,b", "a\x00b", "a\nb"} {
		if _, err := unescapeSCRAMUsername(bad); err == nil {
			t.Fatalf("bad username %q accepted", bad)
		}
	}
	if got, err := saslprep("plain"); err != nil || got != "plain" {
		t.Fatalf("ascii prep = %q err=%v", got, err)
	}
	if got, err := saslprep("a\u00a0b"); err != nil || got != "a b" {
		t.Fatalf("nbsp prep = %q err=%v", got, err)
	}
	if got, err := saslprep("\ufb01"); err != nil || got != "fi" {
		t.Fatalf("nfkc prep = %q err=%v", got, err)
	}
	if _, err := saslprep("a\x01b"); err == nil {
		t.Fatal("control char accepted")
	}
	// Server accepts escaped username and matches unescaped lookup key.
	salt := []byte("0123456789abcdef")
	cred, _ := security.DeriveSCRAM("pw", salt, 1000)
	var seenUser string
	lookup := func(username, source string) (SCRAMCredential, bool, error) {
		seenUser = username
		return SCRAMCredential{Salt: salt, Iterations: 1000, StoredKey: cred.StoredKey, ServerKey: cred.ServerKey}, true, nil
	}
	srv := NewScramServer(lookup)
	if _, err := srv.Start(MechScramSHA256, []byte("n,,n=user=2Cname,r=nonce")); err != nil {
		t.Fatal(err)
	}
	if seenUser != "user,name" {
		t.Fatalf("lookup username = %q", seenUser)
	}
}

func TestPlainAuthTLSOrLoopbackAndX509(t *testing.T) {
	payload := []byte("\x00alice\x00s3cret")
	verify := func(username, password string) (bool, error) {
		return username == "alice" && password == "s3cret", nil
	}
	if u, err := AuthenticatePlain(payload, AuthTransport{TLS: true}, verify); err != nil || u != "alice" {
		t.Fatalf("plain over TLS: u=%q err=%v", u, err)
	}
	if u, err := AuthenticatePlain(payload, AuthTransport{Loopback: true}, verify); err != nil || u != "alice" {
		t.Fatalf("plain over loopback: u=%q err=%v", u, err)
	}
	if _, err := AuthenticatePlain(payload, AuthTransport{}, verify); err == nil {
		t.Fatal("plain over plaintext remote allowed")
	}
	if _, err := AuthenticatePlain([]byte("\x00alice\x00wrong"), AuthTransport{TLS: true}, verify); err == nil {
		t.Fatal("wrong plain password accepted")
	}
	if _, err := AuthenticatePlain([]byte("\x00other\x00s3cret"), AuthTransport{TLS: true}, func(u, p string) (bool, error) { return true, nil }); err != nil {
		t.Fatalf("verify-ok other: %v", err)
	}
	if _, err := AuthenticatePlain([]byte("a\x00alice\x00s3cret"), AuthTransport{TLS: true}, verify); err == nil {
		t.Fatal("mismatched authzid accepted")
	}
	if _, err := AuthenticatePlain([]byte("bad"), AuthTransport{TLS: true}, verify); err == nil {
		t.Fatal("malformed plain payload accepted")
	}
	if _, err := AuthenticatePlain(payload, AuthTransport{TLS: true}, nil); err == nil {
		t.Fatal("nil verifier accepted")
	}
	if _, err := AuthenticatePlain(payload, AuthTransport{TLS: true}, func(u, p string) (bool, error) {
		return false, errors.New("backend down")
	}); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("verifier error leaked or missing: %v", err)
	}
	// Truncated payload with only two fields rejected.
	if _, err := AuthenticatePlain([]byte("alice\x00s3cret"), AuthTransport{TLS: true}, verify); err == nil {
		t.Fatal("2-field plain payload accepted")
	}

	// X.509 mapping hook.
	cert := &x509.Certificate{Subject: pkix.Name{CommonName: "alice"}}
	u, src, err := AuthenticateX509(cert, nil)
	if err != nil || u != "alice" || src != "admin" {
		t.Fatalf("default x509 mapper: u=%q src=%q err=%v", u, src, err)
	}
	custom := X509MapperFunc(func(c *x509.Certificate) (string, string, error) {
		return "bob", "app", nil
	})
	u, src, err = AuthenticateX509(cert, custom)
	if err != nil || u != "bob" || src != "app" {
		t.Fatalf("custom x509 mapper: u=%q src=%q err=%v", u, src, err)
	}
	if _, _, err := AuthenticateX509(cert, X509MapperFunc(func(*x509.Certificate) (string, string, error) {
		return "", "", errors.New("unknown cert")
	})); err == nil {
		t.Fatal("mapper error ignored")
	}
	if _, _, err := AuthenticateX509(nil, custom); err == nil {
		t.Fatal("nil cert accepted")
	}
	if _, _, err := AuthenticateX509(&x509.Certificate{}, nil); err == nil {
		t.Fatal("empty subject accepted")
	}
}

func TestMechanismParsingAndSASLSupportedMechs(t *testing.T) {
	for _, tc := range []struct {
		name string
		mech Mechanism
	}{
		{"SCRAM-SHA-256", MechScramSHA256},
		{"PLAIN", MechPlain},
		{"MONGODB-X509", MechX509},
	} {
		m, err := ParseMechanism(tc.name)
		if err != nil || m != tc.mech || m.String() != tc.name {
			t.Fatalf("ParseMechanism(%q)=%v,%v", tc.name, m, err)
		}
	}
	if _, err := ParseMechanism("SCRAM-SHA-256-PLUS"); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("PLUS err=%v", err)
	}
	if !NeedsChannelBinding("SCRAM-SHA-256-PLUS") || NeedsChannelBinding("SCRAM-SHA-256") {
		t.Fatal("NeedsChannelBinding wrong")
	}
	if _, err := ParseMechanism("NOPE"); !core.IsKind(err, core.KindValidation) {
		t.Fatalf("unknown mech err=%v", err)
	}
	mechs, err := SASLSupportedMechs("admin.alice")
	if err != nil || len(mechs) != 1 || mechs[0] != "SCRAM-SHA-256" {
		t.Fatalf("SASLSupportedMechs = %v err=%v", mechs, err)
	}
	if m2, err := SaslSupportedMechs("alice"); err != nil || len(m2) != 1 {
		t.Fatalf("bare user spec: %v err=%v", m2, err)
	}
	src, user, err := ParseSASLUserSpec("app.bob")
	if err != nil || src != "app" || user != "bob" {
		t.Fatalf("parse spec = %q,%q,%v", src, user, err)
	}
	for _, bad := range []string{"", ".user", "db.", "db"} {
		if bad == "db" {
			continue
		}
		if _, err := SASLSupportedMechs(bad); err == nil {
			t.Fatalf("spec %q accepted", bad)
		}
	}
	// Random nonce default is valid and changes between calls.
	srv := NewScramServer(func(string, string) (SCRAMCredential, bool, error) {
		return SCRAMCredential{}, false, nil
	})
	n1, err := srv.makeServerNonce()
	if err != nil {
		t.Fatal(err)
	}
	n2, _ := srv.makeServerNonce()
	if !validNonce(n1) || !validNonce(n2) || n1 == n2 {
		t.Fatalf("nonces invalid/reused: %q %q", n1, n2)
	}
	// Random server nonce generation failure surfaces.
	srv.ServerNonceFunc = func() (string, error) { return "", errors.New("rand down") }
	cred, _ := security.DeriveSCRAM("pw", []byte("saltsaltsaltsalt"), 1000)
	srv.Lookup = func(string, string) (SCRAMCredential, bool, error) {
		return SCRAMCredential{Salt: cred.Salt, Iterations: cred.Iterations, StoredKey: cred.StoredKey, ServerKey: cred.ServerKey}, true, nil
	}
	if _, err := srv.Start(MechScramSHA256, []byte("n,,n=user,r=nonce")); err == nil {
		t.Fatal("nonce generator error ignored")
	}
}

func FuzzScramPayloads(f *testing.F) {
	f.Add([]byte("n,,n=user,r=clientNonce"))
	f.Add([]byte("c=biws,r=clientNonceServerNonce,p=AAAA"))
	f.Add([]byte("n,,n=user,r="))
	f.Add([]byte(""))
	f.Add([]byte("n,a=foo,b=bar,n=user,r=nonce"))
	salt := []byte("0123456789abcdef")
	cred, _ := security.DeriveSCRAM("pw", salt, 1000)
	lookup := func(username, source string) (SCRAMCredential, bool, error) {
		return SCRAMCredential{Salt: salt, Iterations: 1000, StoredKey: cred.StoredKey, ServerKey: cred.ServerKey}, true, nil
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		srv := NewScramServer(lookup)
		srv.ServerNonceFunc = func() (string, error) { return "fixedServerNonce", nil }
		if _, err := srv.Start(MechScramSHA256, data); err == nil {
			_, _ = srv.ContinueSASL(data)
			_, _ = srv.ContinueSASL(append([]byte("c=biws,r="), data...))
		}
		// PLAIN parser should never panic either.
		_, _ = AuthenticatePlain(data, AuthTransport{TLS: true}, func(u, p string) (bool, error) { return u == "alice", nil })
	})
}

func TestManagedSCRAMUsesStoredCredentialsAndThrottle(t *testing.T) {
	store, err := security.OpenUserStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err = store.CreateUser(security.User{Username: "user"}, "password"); err != nil {
		t.Fatal(err)
	}
	service := security.NewAuthService(store)
	lookup := func(username, source string) (SCRAMCredential, bool, error) {
		credential, ok, err := store.GetSCRAM(username, source)
		return SCRAMCredential{Salt: credential.Salt, Iterations: credential.Iterations, StoredKey: credential.StoredKey, ServerKey: credential.ServerKey}, ok, err
	}
	newConversation := func() *ScramServer {
		server := NewScramServer(lookup)
		server.BeginAttempt = service.SCRAMAttempt("127.0.0.1")
		return server
	}
	clientFirst := "n=user,r=clientNonce123"
	server := newConversation()
	challenge, err := server.Start(MechScramSHA256, []byte("n,,"+clientFirst))
	if err != nil {
		t.Fatal(err)
	}
	fields, err := parseSCRAMAttrs(string(challenge))
	if err != nil {
		t.Fatal(err)
	}
	salt, err := base64.StdEncoding.DecodeString(fields["s"])
	if err != nil {
		t.Fatal(err)
	}
	withoutProof := "c=biws,r=" + fields["r"]
	proof, _, _ := clientProof("password", salt, security.DefaultSCRAMIterations, clientFirst+","+string(challenge)+","+withoutProof)
	if _, err = server.ContinueSASL([]byte(withoutProof + ",p=" + proof)); err != nil || !server.Authenticated() {
		t.Fatalf("managed SCRAM proof failed %v", err)
	}
	for range 5 {
		server = newConversation()
		if _, err = server.Start(MechScramSHA256, []byte("n,,"+clientFirst)); err != nil {
			t.Fatal(err)
		}
		server.Abort()
	}
	server = newConversation()
	if _, err = server.Start(MechScramSHA256, []byte("n,,"+clientFirst)); !core.IsKind(err, core.KindOverloaded) {
		t.Fatalf("expected SCRAM lockout: %v", err)
	}
}
