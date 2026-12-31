package security

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdoc/internal/core"
)

// Authentication primitives: users, SCRAM-SHA-256 stored keys, API keys.
//
// M5 minimal credential store: persisted atomically in <data_dir>/users.json
// (0600) with SCRAM-SHA-256 salt/iterations/storedKey/serverKey and roles.
// Passwords are never stored or logged. M12 extends roles/API keys/Argon2.

// DefaultSCRAMIterations is the SCRAM-SHA-256 PBKDF2 iteration count used for
// newly created users (docs/SECURITY.md).
const DefaultSCRAMIterations = 15000

// Credential identifies a user to authenticate.
type Credential struct {
	Username string
	Source   string
}

// APIKey is a placeholder credential record for M12 API-key support. Only the
// SHA-256 hash and a non-secret lookup prefix are stored.
type APIKey struct {
	ID          string `json:"id,omitempty"`
	Prefix      string `json:"prefix,omitempty"`
	Hash        string `json:"hash,omitempty"`
	CreatedAtMs int64  `json:"createdAtMs,omitempty"`
	Revoked     bool   `json:"revoked,omitempty"`
}

// User is one stored credential record.
type User struct {
	Username   string   `json:"username"`
	Source     string   `json:"source"`
	Salt       []byte   `json:"salt,omitempty"`
	Iterations int      `json:"iterations,omitempty"`
	StoredKey  []byte   `json:"storedKey,omitempty"`
	ServerKey  []byte   `json:"serverKey,omitempty"`
	Roles      []string `json:"roles,omitempty"`
	APIKeys    []APIKey `json:"apiKeys,omitempty"`
}

// SCRAMCredential holds the derived SCRAM-SHA-256 material for a user.
type SCRAMCredential struct {
	Salt       []byte
	Iterations int
	StoredKey  []byte
	ServerKey  []byte
}

// DeriveSCRAM derives SCRAM-SHA-256 storedKey/serverKey from a password, salt
// and iteration count (RFC 5802/7677).
func DeriveSCRAM(password string, salt []byte, iterations int) (SCRAMCredential, error) {
	if iterations <= 0 {
		return SCRAMCredential{}, core.Newf(core.KindValidation, "SCRAM iterations must be positive")
	}
	if iterations > 10_000_000 {
		return SCRAMCredential{}, core.Newf(core.KindValidation, "SCRAM iterations %d too large", iterations)
	}
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return SCRAMCredential{}, core.Wrap(core.KindInternal, err, "SCRAM key derivation failed")
	}
	clientKey := hmacSHA256(salted, []byte("Client Key"))
	stored := sha256.Sum256(clientKey)
	serverKey := hmacSHA256(salted, []byte("Server Key"))
	return SCRAMCredential{
		Salt:       append([]byte(nil), salt...),
		Iterations: iterations,
		StoredKey:  append([]byte(nil), stored[:]...),
		ServerKey:  append([]byte(nil), serverKey...),
	}, nil
}

// DeriveSCRAMKeys is a tuple convenience form of DeriveSCRAM.
func DeriveSCRAMKeys(password string, salt []byte, iterations int) (storedKey, serverKey []byte, err error) {
	cred, err := DeriveSCRAM(password, salt, iterations)
	if err != nil {
		return nil, nil, err
	}
	return cred.StoredKey, cred.ServerKey, nil
}

func hmacSHA256(key, data []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(data)
	return m.Sum(nil)
}

// CheckPassword verifies password against a stored user's SCRAM verifier in
// constant time.
func CheckPassword(u User, password string) bool {
	if len(u.StoredKey) != sha256.Size || len(u.ServerKey) != sha256.Size || u.Iterations <= 0 {
		return false
	}
	cred, err := DeriveSCRAM(password, u.Salt, u.Iterations)
	if err != nil {
		return false
	}
	okStored := subtle.ConstantTimeCompare(cred.StoredKey, u.StoredKey) == 1
	okServer := subtle.ConstantTimeCompare(cred.ServerKey, u.ServerKey) == 1
	return okStored && okServer
}

// VerifyPassword is an alias for CheckPassword.
func VerifyPassword(u User, password string) bool { return CheckPassword(u, password) }

// AuthService verifies credentials.
type AuthService struct {
	Store *UserStore
}

// NewAuthService creates an AuthService backed by store.
func NewAuthService(store *UserStore) *AuthService { return &AuthService{Store: store} }

// Authenticate verifies credentials for a mechanism and returns a Principal.
// In M5 the secret is the plaintext password (SCRAM proof verification happens
// in the protocol layer using the stored SCRAM credential).
func (s *AuthService) Authenticate(cred Credential, secret []byte) (Principal, error) {
	if s == nil || s.Store == nil {
		return Principal{}, core.Newf(core.KindValidation, "authentication failed")
	}
	u, ok, err := s.Store.Lookup(cred.Username, cred.Source)
	if err != nil {
		return Principal{}, err
	}
	if !ok || !CheckPassword(u, string(secret)) {
		return Principal{}, core.Newf(core.KindValidation, "authentication failed")
	}
	return Principal{Name: u.Username, Roles: append([]string(nil), u.Roles...)}, nil
}

type userFile struct {
	Version int    `json:"version"`
	Users   []User `json:"users"`
}

// UserStore is the minimal persisted credential store.
type UserStore struct {
	mu    sync.RWMutex
	path  string
	users map[string]User // key source+"\x00"+username
}

func userKey(source, username string) string { return source + "\x00" + username }

func normalizeSource(source string) string {
	if source == "" {
		return "admin"
	}
	return source
}

func validUsername(username string) error {
	if username == "" {
		return core.Newf(core.KindValidation, "username must not be empty")
	}
	if len(username) > 255 {
		return core.Newf(core.KindValidation, "username too long (%d > 255 bytes)", len(username))
	}
	if strings.ContainsRune(username, '\x00') || strings.ContainsAny(username, "\r\n\t") {
		return core.Newf(core.KindValidation, "invalid character in username")
	}
	return nil
}

func validateUserMaterial(u *User) error {
	if err := validUsername(u.Username); err != nil {
		return err
	}
	if u.Source == "" {
		u.Source = "admin"
	}
	if u.Iterations <= 0 {
		u.Iterations = DefaultSCRAMIterations
	}
	if u.Iterations > 10_000_000 {
		return core.Newf(core.KindValidation, "SCRAM iterations %d too large", u.Iterations)
	}
	if len(u.Salt) == 0 || len(u.StoredKey) != sha256.Size || len(u.ServerKey) != sha256.Size {
		return core.Newf(core.KindValidation, "user %q is missing SCRAM credentials", u.Username)
	}
	return nil
}

func cloneUser(u User) User {
	cp := u
	cp.Salt = append([]byte(nil), u.Salt...)
	cp.StoredKey = append([]byte(nil), u.StoredKey...)
	cp.ServerKey = append([]byte(nil), u.ServerKey...)
	cp.Roles = append([]string(nil), u.Roles...)
	if u.APIKeys != nil {
		cp.APIKeys = append([]APIKey(nil), u.APIKeys...)
	}
	return cp
}

// resolveUsersPath accepts either a users.json file path or an existing
// directory (in which case users.json is appended).
func resolveUsersPath(path string) (string, error) {
	if path == "" {
		return "", core.Newf(core.KindValidation, "users store path must not be empty")
	}
	if fi, err := os.Stat(path); err == nil && fi.IsDir() {
		return filepath.Join(path, "users.json"), nil
	}
	if strings.HasSuffix(path, string(os.PathSeparator)) {
		if err := os.MkdirAll(path, 0o700); err != nil {
			return "", core.Wrap(core.KindIO, err, "create users directory")
		}
		return filepath.Join(path, "users.json"), nil
	}
	return path, nil
}

// OpenUserStore opens (or creates empty) the credential store at path.
func OpenUserStore(path string) (*UserStore, error) {
	resolved, err := resolveUsersPath(path)
	if err != nil {
		return nil, err
	}
	if dir := filepath.Dir(resolved); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, core.Wrap(core.KindIO, err, "create users directory")
		}
	}
	s := &UserStore{path: resolved, users: make(map[string]User)}
	if fi, statErr := os.Stat(resolved); statErr == nil && !fi.IsDir() {
		if fi.Mode().Perm() != 0o600 {
			_ = os.Chmod(resolved, 0o600)
		}
	}
	data, err := os.ReadFile(resolved)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, core.Wrap(core.KindIO, err, "read users store")
	}
	if len(data) == 0 {
		return s, nil
	}
	var f userFile
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, core.Wrap(core.KindCorrupt, err, "parse users store")
	}
	if f.Version != 0 && f.Version != 1 {
		return nil, core.Newf(core.KindCorrupt, "unsupported users store version %d", f.Version)
	}
	for _, u := range f.Users {
		u = cloneUser(u)
		if err := validateUserMaterial(&u); err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "invalid user record in users store")
		}
		key := userKey(u.Source, u.Username)
		if _, dup := s.users[key]; dup {
			return nil, core.Newf(core.KindCorrupt, "duplicate user %q in users store", u.Username)
		}
		s.users[key] = u
	}
	return s, nil
}

// NewUserStore is an alias for OpenUserStore.
func NewUserStore(path string) (*UserStore, error) { return OpenUserStore(path) }

// Path returns the resolved users.json path.
func (s *UserStore) Path() string { return s.path }

func (s *UserStore) persistLocked() error {
	users := make([]User, 0, len(s.users))
	for _, u := range s.users {
		users = append(users, cloneUser(u))
	}
	sort.Slice(users, func(i, j int) bool {
		if users[i].Source != users[j].Source {
			return users[i].Source < users[j].Source
		}
		return users[i].Username < users[j].Username
	})
	data, err := json.MarshalIndent(userFile{Version: 1, Users: users}, "", "  ")
	if err != nil {
		return core.Wrap(core.KindInternal, err, "encode users store")
	}
	data = append(data, '\n')
	dir := filepath.Dir(s.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return core.Wrap(core.KindIO, err, "create users directory")
		}
	}
	tmp, err := os.CreateTemp(dir, ".users-*.tmp")
	if err != nil {
		return core.Wrap(core.KindIO, err, "create users temp file")
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "chmod users temp file")
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "write users temp file")
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return core.Wrap(core.KindIO, err, "sync users temp file")
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return core.Wrap(core.KindIO, err, "close users temp file")
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		_ = os.Remove(tmpName)
		return core.Wrap(core.KindIO, err, "rename users store")
	}
	if err := os.Chmod(s.path, 0o600); err != nil {
		return core.Wrap(core.KindIO, err, "chmod users store")
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// CreateUser creates a new user with a derived SCRAM-SHA-256 verifier.
// u.Username, u.Source, u.Roles (and optional u.Iterations) are used; password
// must be non-empty. Salt is generated with crypto/rand when u.Salt is empty.
func (s *UserStore) CreateUser(u User, password string) error {
	if s == nil {
		return core.Newf(core.KindInternal, "nil user store")
	}
	if err := validUsername(u.Username); err != nil {
		return err
	}
	if password == "" {
		return core.Newf(core.KindValidation, "password must not be empty")
	}
	u.Source = normalizeSource(u.Source)
	if u.Iterations <= 0 {
		u.Iterations = DefaultSCRAMIterations
	}
	salt := u.Salt
	if len(salt) == 0 {
		salt = make([]byte, 16)
		if _, err := rand.Read(salt); err != nil {
			return core.Wrap(core.KindInternal, err, "generate user salt")
		}
	} else {
		salt = append([]byte(nil), salt...)
	}
	cred, err := DeriveSCRAM(password, salt, u.Iterations)
	if err != nil {
		return err
	}
	u.Salt = cred.Salt
	u.StoredKey = cred.StoredKey
	u.ServerKey = cred.ServerKey
	u.Iterations = cred.Iterations
	u = cloneUser(u)
	s.mu.Lock()
	defer s.mu.Unlock()
	key := userKey(u.Source, u.Username)
	if _, exists := s.users[key]; exists {
		return core.Newf(core.KindDuplicateKey, "user %q already exists in %q", u.Username, u.Source).WithKey(u.Username)
	}
	s.users[key] = u
	if err := s.persistLocked(); err != nil {
		delete(s.users, key)
		return err
	}
	return nil
}

// CreateUserWithPassword is a convenience wrapper around CreateUser.
func (s *UserStore) CreateUserWithPassword(username, source, password string, roles []string, iterations ...int) (*User, error) {
	u := User{Username: username, Source: source, Roles: roles}
	if len(iterations) > 0 {
		u.Iterations = iterations[0]
	}
	if err := s.CreateUser(u, password); err != nil {
		return nil, err
	}
	got, ok, err := s.Lookup(username, source)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, core.Newf(core.KindInternal, "created user %q not found", username)
	}
	return &got, nil
}

// UpdateUser updates roles/API keys (and rotates the password when non-empty).
// The user must already exist.
func (s *UserStore) UpdateUser(u User, password string) error {
	if s == nil {
		return core.Newf(core.KindInternal, "nil user store")
	}
	if err := validUsername(u.Username); err != nil {
		return err
	}
	u.Source = normalizeSource(u.Source)
	s.mu.Lock()
	defer s.mu.Unlock()
	key := userKey(u.Source, u.Username)
	old, exists := s.users[key]
	if !exists {
		return core.Newf(core.KindNotFound, "user %q not found in %q", u.Username, u.Source).WithKey(u.Username)
	}
	next := cloneUser(old)
	if u.Roles != nil {
		next.Roles = append([]string(nil), u.Roles...)
	}
	if u.APIKeys != nil {
		next.APIKeys = append([]APIKey(nil), u.APIKeys...)
	}
	if password != "" {
		iter := u.Iterations
		if iter <= 0 {
			if old.Iterations > 0 {
				iter = old.Iterations
			} else {
				iter = DefaultSCRAMIterations
			}
		}
		salt := make([]byte, 16)
		if _, err := rand.Read(salt); err != nil {
			return core.Wrap(core.KindInternal, err, "generate user salt")
		}
		cred, err := DeriveSCRAM(password, salt, iter)
		if err != nil {
			return err
		}
		next.Salt = cred.Salt
		next.Iterations = cred.Iterations
		next.StoredKey = cred.StoredKey
		next.ServerKey = cred.ServerKey
	}
	s.users[key] = next
	if err := s.persistLocked(); err != nil {
		s.users[key] = old
		return err
	}
	return nil
}

// DropUser removes a user (source defaults to "admin").
func (s *UserStore) DropUser(username string, source ...string) error {
	if s == nil {
		return core.Newf(core.KindInternal, "nil user store")
	}
	src := "admin"
	if len(source) > 0 {
		src = normalizeSource(source[0])
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := userKey(src, username)
	old, exists := s.users[key]
	if !exists {
		return core.Newf(core.KindNotFound, "user %q not found in %q", username, src).WithKey(username)
	}
	delete(s.users, key)
	if err := s.persistLocked(); err != nil {
		s.users[key] = old
		return err
	}
	return nil
}

// Lookup returns the stored user (including SCRAM material; internal callers
// only). source defaults to "admin".
func (s *UserStore) Lookup(username string, source ...string) (User, bool, error) {
	if s == nil {
		return User{}, false, core.Newf(core.KindInternal, "nil user store")
	}
	src := "admin"
	if len(source) > 0 {
		src = normalizeSource(source[0])
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	u, ok := s.users[userKey(src, username)]
	if !ok {
		return User{}, false, nil
	}
	return cloneUser(u), true, nil
}

// GetSCRAM returns the SCRAM credential for username/source (used by the
// protocol SCRAM state machine).
func (s *UserStore) GetSCRAM(username string, source ...string) (SCRAMCredential, bool, error) {
	u, ok, err := s.Lookup(username, source...)
	if err != nil || !ok {
		return SCRAMCredential{}, ok, err
	}
	return SCRAMCredential{
		Salt:       append([]byte(nil), u.Salt...),
		Iterations: u.Iterations,
		StoredKey:  append([]byte(nil), u.StoredKey...),
		ServerKey:  append([]byte(nil), u.ServerKey...),
	}, true, nil
}

// UsersInfo returns redacted user info records (never SCRAM verifier keys).
// username "" or "*" lists all users; source optionally filters. Results are
// sorted by source then username.
func (s *UserStore) UsersInfo(username string, source ...string) ([]User, error) {
	if s == nil {
		return nil, core.Newf(core.KindInternal, "nil user store")
	}
	src := ""
	if len(source) > 0 {
		src = normalizeSource(source[0])
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]User, 0)
	for _, u := range s.users {
		if username != "" && username != "*" && u.Username != username {
			continue
		}
		if src != "" && u.Source != src {
			continue
		}
		pub := User{
			Username: u.Username,
			Source:   u.Source,
			Roles:    append([]string(nil), u.Roles...),
		}
		if len(u.APIKeys) > 0 {
			pub.APIKeys = append([]APIKey(nil), u.APIKeys...)
		}
		out = append(out, pub)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].Username < out[j].Username
	})
	return out, nil
}

// Count returns the number of stored users.
func (s *UserStore) Count() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.users)
}
