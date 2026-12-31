package security

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math"
	"net"
	"time"

	"golang.org/x/crypto/argon2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// Authentication primitives: users, SCRAM-SHA-256 stored keys, API keys.
//
// Embedded credentials are persisted atomically in users.json with mode 0600.

// DefaultSCRAMIterations is the SCRAM-SHA-256 PBKDF2 iteration count used for
// newly created users (docs/SECURITY.md).
const DefaultSCRAMIterations = 15000

// SystemUsersNamespace is the canonical system collection holding user records
// from M5 onward (embedded mode uses the file fallback users.json through the
// same UserCollection seam, so M12-05 has no migration gap).
const SystemUsersNamespace = "admin.system.users"

// UserCollection is the canonical backend for the user store (backed by the
// admin.system.users system collection in server mode, or an adapter around the
// users.json file for embedded mode). LoadUsers/SaveUsers exchange the complete
// user list; implementations must persist atomically.
type UserCollection interface {
	LoadUsers() ([]User, error)
	SaveUsers(users []User) error
}

// Credential identifies a user to authenticate.
type Credential struct {
	Username string
	Source   string
}

// APIKey stores a SHA-256 verifier and a public lookup prefix.
type APIKey struct {
	ID          string `json:"id,omitempty"`
	Prefix      string `json:"prefix,omitempty"`
	Hash        string `json:"hash,omitempty"`
	CreatedAtMs int64  `json:"createdAtMs,omitempty"`
	Revoked     bool   `json:"revoked,omitempty"`
	DeviceID    string `json:"deviceId,omitempty"`
}

// User is one stored credential record.
type User struct {
	ID         string                     `json:"_id,omitempty"`
	Mechanisms map[string]SCRAMCredential `json:"mechanisms,omitempty"`
	CustomData json.RawMessage            `json:"customData,omitempty"`
	AuthzEpoch uint64                     `json:"authzEpoch,omitempty"`
	Sessions   []StoredSession            `json:"sessions,omitempty"`
	Username   string                     `json:"username"`
	Source     string                     `json:"source"`
	Salt       []byte                     `json:"salt,omitempty"`
	Iterations int                        `json:"iterations,omitempty"`
	StoredKey  []byte                     `json:"storedKey,omitempty"`
	ServerKey  []byte                     `json:"serverKey,omitempty"`
	Roles      []string                   `json:"roles,omitempty"`
	APIKeys    []APIKey                   `json:"apiKeys,omitempty"`
}

// SCRAMCredential holds the derived SCRAM-SHA-256 material for a user.
type SCRAMCredential struct {
	Salt       []byte `json:"salt"`
	Iterations int    `json:"iterations"`
	StoredKey  []byte `json:"storedKey"`
	ServerKey  []byte `json:"serverKey"`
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

type userFile struct {
	Version    int    `json:"version"`
	AuthzEpoch uint64 `json:"authzEpoch,omitempty"`
	Users      []User `json:"users"`
}

// UserStore is the persisted credential store. It supports the canonical
// admin.system.users collection backend (UserCollection) or the users.json file
// fallback for embedded mode.
type UserStore struct {
	mu         sync.RWMutex
	path       string
	backend    UserCollection
	users      map[string]User // key source+"\x00"+username
	authzEpoch uint64
	keys       map[string][]string
	sessions   map[string]string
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
	u.Source = normalizeSource(u.Source)
	if len(u.Source) > core.MaxDatabaseNameBytes || strings.ContainsAny(u.Source, "/\x00") {
		return core.Newf(core.KindValidation, "invalid authentication source")
	}
	u.ID = u.Source + "/" + u.Username
	if cred, ok := u.Mechanisms["SCRAM-SHA-256"]; ok {
		u.Salt, u.Iterations, u.StoredKey, u.ServerKey = cred.Salt, cred.Iterations, cred.StoredKey, cred.ServerKey
	}
	if len(u.CustomData) > core.MaxDocumentBytes || (u.CustomData != nil && !json.Valid(u.CustomData)) {
		return core.Newf(core.KindValidation, "invalid user custom data")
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
	cp.CustomData = append(json.RawMessage(nil), u.CustomData...)
	cp.Sessions = append([]StoredSession(nil), u.Sessions...)
	cp.Mechanisms = nil
	if len(u.StoredKey) != 0 {
		cp.Mechanisms = map[string]SCRAMCredential{"SCRAM-SHA-256": {cp.Salt, cp.Iterations, cp.StoredKey, cp.ServerKey}}
	} else if cred, ok := u.Mechanisms["SCRAM-SHA-256"]; ok {
		cp.Mechanisms = map[string]SCRAMCredential{"SCRAM-SHA-256": {
			append([]byte(nil), cred.Salt...), cred.Iterations, append([]byte(nil), cred.StoredKey...), append([]byte(nil), cred.ServerKey...),
		}}
	}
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
	s := &UserStore{path: resolved, users: make(map[string]User), authzEpoch: 1}
	if fi, statErr := os.Stat(resolved); statErr == nil && !fi.IsDir() {
		if fi.Mode().Perm() != 0o600 {
			if err = os.Chmod(resolved, 0o600); err != nil {
				return nil, core.Wrap(core.KindIO, err, "protect users store permissions")
			}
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
	if f.Version != 0 && f.Version != 1 && f.Version != 2 {
		return nil, core.Newf(core.KindCorrupt, "unsupported users store version %d", f.Version)
	}
	if f.AuthzEpoch == 0 {
		f.AuthzEpoch = 1
	}
	s.authzEpoch = f.AuthzEpoch
	for _, u := range f.Users {
		u = cloneUser(u)
		if err := validateUserMaterial(&u); err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "invalid user record in users store")
		}
		key := userKey(u.Source, u.Username)
		if _, dup := s.users[key]; dup {
			return nil, core.Newf(core.KindCorrupt, "duplicate user %q in users store", u.Username)
		}
		if u.AuthzEpoch == 0 {
			u.AuthzEpoch = 1
		}
		s.authzEpoch = max(s.authzEpoch, u.AuthzEpoch)
		s.users[key] = u
	}
	s.reindexLocked()
	return s, nil
}

// OpenUserStoreWithCollection opens a user store backed by the canonical
// admin.system.users collection (UserCollection) instead of a file.
func OpenUserStoreWithCollection(coll UserCollection) (*UserStore, error) {
	if coll == nil {
		return nil, core.Newf(core.KindValidation, "nil user collection backend")
	}
	users, err := coll.LoadUsers()
	if err != nil {
		return nil, err
	}
	s := &UserStore{backend: coll, users: make(map[string]User), authzEpoch: 1}
	for _, u := range users {
		u = cloneUser(u)
		if err := validateUserMaterial(&u); err != nil {
			return nil, core.Wrap(core.KindCorrupt, err, "invalid user record in user collection")
		}
		key := userKey(u.Source, u.Username)
		if _, dup := s.users[key]; dup {
			return nil, core.Newf(core.KindCorrupt, "duplicate user %q in user collection", u.Username)
		}
		if u.AuthzEpoch == 0 {
			u.AuthzEpoch = 1
		}
		s.authzEpoch = max(s.authzEpoch, u.AuthzEpoch)
		s.users[key] = u
	}
	s.reindexLocked()
	return s, nil
}

// NewUserStore is an alias for OpenUserStore.
func NewUserStore(path string) (*UserStore, error) { return OpenUserStore(path) }

// Path returns the resolved users.json path.
func (s *UserStore) Path() string { return s.path }

func (s *UserStore) persistLocked() (err error) {
	defer func() {
		if err == nil {
			s.reindexLocked()
		}
	}()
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
	if s.backend != nil {
		return s.backend.SaveUsers(users)
	}
	for i := range users {
		users[i].Salt = nil
		users[i].Iterations = 0
		users[i].StoredKey = nil
		users[i].ServerKey = nil
	}
	data, err := json.MarshalIndent(userFile{Version: 2, AuthzEpoch: s.authzEpoch, Users: users}, "", "  ")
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
	u.Mechanisms = nil
	u.Sessions = nil
	if err := validateUserMaterial(&u); err != nil {
		return err
	}
	u = cloneUser(u)
	s.mu.Lock()
	defer s.mu.Unlock()
	key := userKey(u.Source, u.Username)
	if _, exists := s.users[key]; exists {
		return core.Newf(core.KindDuplicateKey, "user %q already exists in %q", u.Username, u.Source).WithKey(u.Username)
	}
	oldEpoch := s.authzEpoch
	s.authzEpoch = oldEpoch + 1
	u.AuthzEpoch = s.authzEpoch
	s.users[key] = u
	if err := s.persistLocked(); err != nil {
		delete(s.users, key)
		s.authzEpoch = oldEpoch
		return err
	}
	BumpAuthzEpoch()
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
	if u.CustomData != nil {
		if len(u.CustomData) > core.MaxDocumentBytes || !json.Valid(u.CustomData) {
			return core.Newf(core.KindValidation, "invalid user custom data")
		}
		next.CustomData = append(json.RawMessage(nil), u.CustomData...)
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
		next.Sessions = nil
	}
	oldEpoch := s.authzEpoch
	s.authzEpoch = oldEpoch + 1
	next.AuthzEpoch = s.authzEpoch
	s.users[key] = next
	if err := s.persistLocked(); err != nil {
		s.users[key] = old
		s.authzEpoch = oldEpoch
		return err
	}
	BumpAuthzEpoch()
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
	oldEpoch := s.authzEpoch
	s.authzEpoch = oldEpoch + 1
	delete(s.users, key)
	if err := s.persistLocked(); err != nil {
		s.users[key] = old
		s.authzEpoch = oldEpoch
		return err
	}
	BumpAuthzEpoch()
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
			ID: u.ID, AuthzEpoch: u.AuthzEpoch, CustomData: append(json.RawMessage(nil), u.CustomData...),
			Username: u.Username,
			Source:   u.Source,
			Roles:    append([]string(nil), u.Roles...),
		}
		if len(u.APIKeys) > 0 {
			pub.APIKeys = append([]APIKey(nil), u.APIKeys...)
			for i := range pub.APIKeys {
				pub.APIKeys[i].Hash = ""
			}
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

// AuthzEpoch returns the persisted authorization epoch (initialized to 1 and
// bumped on every user mutation).
func (s *UserStore) AuthzEpoch() uint64 {
	if s == nil {
		return 1
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.authzEpoch == 0 {
		return 1
	}
	return s.authzEpoch
}

// Epoch is an alias for AuthzEpoch.
func (s *UserStore) Epoch() uint64 { return s.AuthzEpoch() }

func isAdminRole(role string) bool {
	switch role {
	case "root", "userAdminAnyDatabase", "userAdmin", "dbAdmin":
		return true
	}
	return false
}

// HasRole reports whether any user holds role.
func (s *UserStore) HasRole(role string) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, u := range s.users {
		for _, r := range u.Roles {
			if r == role {
				return true
			}
		}
	}
	return false
}

// HasAdmin reports whether at least one stored user has an admin role.
func (s *UserStore) HasAdmin() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, u := range s.users {
		for _, r := range u.Roles {
			if isAdminRole(r) {
				return true
			}
		}
	}
	return false
}

// BootstrapPolicy describes listener/auth settings used to decide whether the
// server may start and whether the localhost first-admin window is open.
type BootstrapPolicy struct {
	Loopback            bool // listener bound only to loopback addresses
	TLSEnabled          bool // TLS configured for listeners
	AuthDisabled        bool // explicit auth-off opt-out (allowed on loopback)
	InsecureAllowRemote bool // explicit --insecure-allow-remote override
}

// BootstrapState is the evaluated auth bootstrap state.
type BootstrapState struct {
	AuthRequired     bool
	BootstrapWindow  bool // localhost exception window allowing first admin creation
	InsecureOverride bool
	Users            int
	HasAdmin         bool
	AuthzEpoch       uint64
	Reason           string
}

// EvaluateBootstrap enforces secure auth defaults:
//   - loopback with no users: auth optional, localhost exception window open for
//     creating the first admin;
//   - loopback with users (and not explicitly auth-disabled): auth required;
//   - non-loopback: requires TLS AND an existing admin user, unless the explicit
//     InsecureAllowRemote override is set; no localhost exception on remote binds.
func EvaluateBootstrap(store *UserStore, policy BootstrapPolicy) (BootstrapState, error) {
	if store == nil {
		return BootstrapState{}, core.Newf(core.KindValidation, "nil user store")
	}
	users := store.Count()
	hasAdmin := store.HasAdmin()
	st := BootstrapState{
		Users:      users,
		HasAdmin:   hasAdmin,
		AuthzEpoch: store.AuthzEpoch(),
	}
	if !policy.Loopback {
		if policy.InsecureAllowRemote {
			st.InsecureOverride = true
			st.AuthRequired = users > 0
			st.Reason = "explicit --insecure-allow-remote override (logs a warning)"
			return st, nil
		}
		if !policy.TLSEnabled {
			return st, core.Newf(core.KindValidation, "non-loopback listener requires TLS and authentication")
		}
		if !hasAdmin {
			return st, core.Newf(core.KindValidation, "non-loopback listener requires an existing admin user; create one with --create-user or mkdocument user create")
		}
		st.AuthRequired = true
		st.Reason = "non-loopback listener requires authentication"
		return st, nil
	}
	// Loopback listener.
	if policy.AuthDisabled {
		st.AuthRequired = false
		st.Reason = "authentication explicitly disabled on loopback"
		return st, nil
	}
	if users > 0 {
		st.AuthRequired = true
		st.Reason = "users exist; authentication required on loopback"
		return st, nil
	}
	st.AuthRequired = false
	st.BootstrapWindow = true
	st.Reason = "no users exist; localhost first-admin bootstrap window is open"
	return st, nil
}

// AuthBootstrap manages first-admin creation and admin-gated user creation.
type AuthBootstrap struct {
	mu     sync.Mutex
	store  *UserStore
	policy BootstrapPolicy
	window bool
	state  BootstrapState
}

// NewAuthBootstrap evaluates policy and returns nil,error when startup must be
// refused (e.g. non-loopback without TLS/admin). The localhost window opens
// only for loopback listeners with no users.
func NewAuthBootstrap(store *UserStore, policy BootstrapPolicy) (*AuthBootstrap, error) {
	st, err := EvaluateBootstrap(store, policy)
	if err != nil {
		return nil, err
	}
	return &AuthBootstrap{
		store:  store,
		policy: policy,
		window: st.BootstrapWindow,
		state:  st,
	}, nil
}

// State returns the current bootstrap state.
func (b *AuthBootstrap) State() BootstrapState {
	if b == nil {
		return BootstrapState{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.state
	st.Users = b.store.Count()
	st.HasAdmin = b.store.HasAdmin()
	st.AuthzEpoch = b.store.AuthzEpoch()
	st.BootstrapWindow = b.window && b.policy.Loopback && st.Users == 0
	st.AuthRequired = b.policy.Loopback && !b.policy.AuthDisabled && st.Users > 0
	if !b.policy.Loopback && !b.policy.InsecureAllowRemote {
		st.AuthRequired = true
	}
	return st
}

// WindowOpen reports whether the localhost first-admin exception is active.
func (b *AuthBootstrap) WindowOpen() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.window && b.policy.Loopback && b.store.Count() == 0
}

// CloseWindow closes the localhost exception window.
func (b *AuthBootstrap) CloseWindow() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.window = false
	b.mu.Unlock()
}

func (b *AuthBootstrap) createFirstAdminLocked(username, password string) (*User, error) {
	if !b.policy.Loopback {
		return nil, core.Newf(core.KindValidation, "first-admin bootstrap window is only available on loopback")
	}
	if !b.window || b.store.Count() != 0 {
		return nil, core.Newf(core.KindValidation, "unauthorized: first-admin bootstrap window is closed")
	}
	u, err := b.store.CreateUserWithPassword(username, "admin", password, []string{"root"})
	if err != nil {
		return nil, err
	}
	b.window = false
	b.state.Users = b.store.Count()
	b.state.HasAdmin = b.store.HasAdmin()
	b.state.AuthzEpoch = b.store.AuthzEpoch()
	b.state.BootstrapWindow = false
	if !b.policy.AuthDisabled {
		b.state.AuthRequired = true
	}
	return u, nil
}

// CreateFirstAdmin creates the root user through the localhost exception
// window. A second call (or a call when users already exist) is rejected.
func (b *AuthBootstrap) CreateFirstAdmin(username, password string) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil auth bootstrap")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	_, err := b.createFirstAdminLocked(username, password)
	return err
}

// CreateFirstAdminUser is like CreateFirstAdmin and returns the created user.
func (b *AuthBootstrap) CreateFirstAdminUser(username, password string) (*User, error) {
	if b == nil {
		return nil, core.Newf(core.KindInternal, "nil auth bootstrap")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.createFirstAdminLocked(username, password)
}

func principalHasAdminRole(p Principal) bool {
	for _, r := range p.Roles {
		if isAdminRole(r) {
			return true
		}
	}
	return false
}

func (b *AuthBootstrap) createUserAsLocked(actor Principal, u User, password string) error {
	if b.store == nil {
		return core.Newf(core.KindValidation, "no user store configured")
	}
	if actor.Name == "" || !principalHasAdminRole(actor) {
		return core.Newf(core.KindValidation, "unauthorized: user creation requires an authenticated admin")
	}
	// The actor must correspond to an existing admin user in the store; a
	// principal is only authenticated after lookup/SCRAM in the auth layer.
	stored, ok, err := b.store.Lookup(actor.Name)
	if err != nil {
		return err
	}
	if !ok || !principalHasAdminRole(Principal{Name: stored.Username, Roles: stored.Roles}) {
		return core.Newf(core.KindValidation, "unauthorized: user creation requires an authenticated admin")
	}
	return b.store.CreateUser(u, password)
}

// CreateUser creates a user when actor is an authenticated admin. Any other
// caller (including the closed bootstrap window) is rejected.
func (b *AuthBootstrap) CreateUser(actor Principal, u User, password string) error {
	if b == nil {
		return core.Newf(core.KindInternal, "nil auth bootstrap")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.createUserAsLocked(actor, u, password)
}

// BootstrapAdminOffline is the CLI path (`mkdocumentd --create-user` /
// `mkdocument user create`) for creating the first admin before startup. It is only
// allowed when no users exist yet; subsequent users must be created by an
// authenticated admin (or another explicit local admin tool invocation).
func BootstrapAdminOffline(store *UserStore, username, password string) (*User, error) {
	if store == nil {
		return nil, core.Newf(core.KindValidation, "nil user store")
	}
	if store.Count() != 0 {
		return nil, core.Newf(core.KindValidation, "first admin already exists; create additional users as an authenticated admin")
	}
	return store.CreateUserWithPassword(username, "admin", password, []string{"root"})
}

// BootstrapFirstAdmin is an alias for BootstrapAdminOffline.
func BootstrapFirstAdmin(store *UserStore, username, password string) (*User, error) {
	return BootstrapAdminOffline(store, username, password)
}

// StoredSession holds the verifier and expiry, while the bearer token is
// returned once at issuance.
type StoredSession struct {
	Hash        string `json:"hash"`
	DeviceID    string `json:"deviceId,omitempty"`
	ExpiresAtMs int64  `json:"expiresAtMs"`
}

// HashSecret creates an Argon2id PHC verifier for a non-wire secret.
func HashSecret(secret []byte) (string, error) {
	if len(secret) == 0 || len(secret) > 64<<10 {
		return "", core.Newf(core.KindValidation, "invalid secret length")
	}
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return "", core.Wrap(core.KindInternal, err, "generate password salt")
	}
	hash := argon2.IDKey(secret, salt[:], 3, 64*1024, 1, 32)
	b64 := base64.RawStdEncoding
	return "$argon2id$v=19$m=65536,t=3,p=1$" + b64.EncodeToString(salt[:]) + "$" + b64.EncodeToString(hash), nil
}

// VerifySecret accepts the fixed Argon2id cost profile used by HashSecret.
// Parsing the stored verifier never selects attacker-controlled work factors.
func VerifySecret(secret []byte, verifier string) bool {
	if len(secret) == 0 || len(secret) > 64<<10 || len(verifier) > 128 {
		return false
	}
	b64 := base64.RawStdEncoding.Strict()
	data, ok := strings.CutPrefix(verifier, "$argon2id$v=19$m=65536,t=3,p=1$")
	if !ok {
		return false
	}
	saltText, hashText, ok := strings.Cut(data, "$")
	if !ok {
		return false
	}
	salt, err := b64.DecodeString(saltText)
	if err != nil || len(salt) != 16 {
		return false
	}
	hash, err := b64.DecodeString(hashText)
	if err != nil || len(hash) != 32 {
		return false
	}
	candidate := argon2.IDKey(secret, salt, 3, 64*1024, 1, 32)
	return subtle.ConstantTimeCompare(candidate, hash) == 1
}

func (s *UserStore) reindexLocked() {
	s.keys = make(map[string][]string)
	s.sessions = make(map[string]string)
	for owner, user := range s.users {
		for _, key := range user.APIKeys {
			if !key.Revoked {
				s.keys[key.Prefix] = append(s.keys[key.Prefix], owner)
			}
		}
		for _, session := range user.Sessions {
			s.sessions[session.Hash] = owner
		}
	}
}

func (s *UserStore) mutateUser(cred Credential, change func(*User) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := userKey(normalizeSource(cred.Source), cred.Username)
	old, ok := s.users[key]
	if !ok {
		return core.Newf(core.KindNotFound, "user not found")
	}
	next := cloneUser(old)
	if err := change(&next); err != nil {
		return err
	}
	if s.authzEpoch == math.MaxUint64 {
		return core.Newf(core.KindInternal, "authorization epoch exhausted")
	}
	previousEpoch := s.authzEpoch
	s.authzEpoch++
	next.AuthzEpoch = s.authzEpoch
	s.users[key] = next
	if err := s.persistLocked(); err != nil {
		s.users[key] = old
		s.authzEpoch = previousEpoch
		return err
	}
	BumpAuthzEpoch()
	return nil
}

func (s *UserStore) GrantRoles(cred Credential, roles ...string) error {
	return s.mutateUser(cred, func(u *User) error {
		for _, role := range roles {
			if role == "" || len(role) > 255 || strings.ContainsRune(role, 0) {
				return core.Newf(core.KindValidation, "invalid role")
			}
			found := false
			for _, old := range u.Roles {
				found = found || old == role
			}
			if !found {
				u.Roles = append(u.Roles, role)
			}
		}
		return nil
	})
}

func (s *UserStore) RevokeRoles(cred Credential, roles ...string) error {
	remove := make(map[string]bool, len(roles))
	for _, r := range roles {
		remove[r] = true
	}
	return s.mutateUser(cred, func(u *User) error {
		retained := u.Roles[:0]
		for _, role := range u.Roles {
			if !remove[role] {
				retained = append(retained, role)
			}
		}
		u.Roles = retained
		return nil
	})
}

func tokenHash(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (s *UserStore) issueAPIKey(cred Credential, device string, now time.Time) (string, APIKey, error) {
	if len(device) > 255 || strings.ContainsRune(device, 0) {
		return "", APIKey{}, core.Newf(core.KindValidation, "invalid device ID")
	}
	var random [40]byte
	if _, e := rand.Read(random[:]); e != nil {
		return "", APIKey{}, core.Wrap(core.KindInternal, e, "generate API key")
	}
	prefix := "mk_" + base64.RawURLEncoding.EncodeToString(random[:8])
	token := prefix + "." + base64.RawURLEncoding.EncodeToString(random[8:])
	key := APIKey{ID: prefix, Prefix: prefix, Hash: tokenHash(token), CreatedAtMs: now.UnixMilli(), DeviceID: device}
	err := s.mutateUser(cred, func(u *User) error {
		if len(u.APIKeys) >= 1024 {
			return core.Newf(core.KindOverloaded, "user API key limit reached")
		}
		for _, old := range u.APIKeys {
			if old.ID == key.ID {
				return core.Newf(core.KindDuplicateKey, "API key ID collision")
			}
		}
		u.APIKeys = append(u.APIKeys, key)
		return nil
	})
	if err != nil {
		return "", APIKey{}, err
	}
	key.Hash = ""
	return token, key, nil
}

func (s *UserStore) RevokeAPIKey(cred Credential, id string) error {
	return s.mutateUser(cred, func(u *User) error {
		for i := range u.APIKeys {
			if u.APIKeys[i].ID == id {
				u.APIKeys[i].Revoked = true
				return nil
			}
		}
		return core.Newf(core.KindNotFound, "API key not found")
	})
}

func (s *UserStore) issueSession(cred Credential, device string, now time.Time, ttl time.Duration) (string, error) {
	if ttl < time.Millisecond || len(device) > 255 || strings.ContainsRune(device, 0) {
		return "", core.Newf(core.KindValidation, "invalid session expiry or device")
	}
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", core.Wrap(core.KindInternal, err, "generate session token")
	}
	token := base64.RawURLEncoding.EncodeToString(random[:])
	session := StoredSession{Hash: tokenHash(token), ExpiresAtMs: now.Add(ttl).UnixMilli(), DeviceID: device}
	err := s.mutateUser(cred, func(u *User) error {
		active := u.Sessions[:0]
		for _, entry := range u.Sessions {
			if entry.ExpiresAtMs > now.UnixMilli() {
				active = append(active, entry)
			}
		}
		if len(active) >= 1024 {
			return core.Newf(core.KindOverloaded, "user session limit reached")
		}
		u.Sessions = append(active, session)
		return nil
	})
	if err != nil {
		return "", err
	}
	return token, nil
}

func (s *UserStore) RevokeSession(cred Credential, token string) error {
	if len(token) != 43 {
		return core.Newf(core.KindValidation, "invalid session token")
	}
	hash := tokenHash(token)
	return s.mutateUser(cred, func(u *User) error {
		for i, session := range u.Sessions {
			if session.Hash == hash {
				u.Sessions = append(u.Sessions[:i], u.Sessions[i+1:]...)
				return nil
			}
		}
		return core.Newf(core.KindNotFound, "session not found")
	})
}

type AuthEvent struct {
	Username, Source, IP, Action, Outcome string
}

type AuthOptions struct {
	Now        func() time.Time
	Audit      func(AuthEvent)
	WipeDevice func(Credential, string) error
}

type authAttempt struct {
	count           int
	last, lockUntil time.Time
}

type AuthService struct {
	Store     *UserStore
	options   AuthOptions
	mu        sync.Mutex
	attempts  map[string]authAttempt
	lastSweep time.Time
}

func NewAuthService(store *UserStore, options ...AuthOptions) *AuthService {
	var opts AuthOptions
	if len(options) > 0 {
		opts = options[0]
	}
	return &AuthService{Store: store, options: opts}
}

func (s *AuthService) now() time.Time {
	if s.options.Now != nil {
		return s.options.Now()
	}
	return time.Now()
}

func (s *AuthService) audit(cred Credential, ip, action, outcome string) {
	if f := s.options.Audit; f != nil {
		f(AuthEvent{cred.Username, normalizeSource(cred.Source), ip, action, outcome})
	}
}

// BeginAttempt reserves an authentication attempt for both user and IP.
// SCRAM dispatch may use this around its challenge/proof exchange and report
// completion with the returned closure.
func (s *AuthService) BeginAttempt(cred Credential, ip, mechanism string) (func(bool), error) {
	if host, _, err := net.SplitHostPort(ip); err == nil {
		ip = host
	}
	if parsed := net.ParseIP(ip); parsed != nil {
		ip = parsed.String()
	}
	if len(ip) > 255 || len(cred.Username) > 255 || len(cred.Source) > core.MaxDatabaseNameBytes {
		return nil, authDenied()
	}
	now := s.now()
	s.mu.Lock()
	if s.attempts == nil {
		s.attempts = make(map[string]authAttempt)
	}
	if now.Sub(s.lastSweep) >= time.Minute {
		for key, a := range s.attempts {
			if now.Sub(a.last) > 15*time.Minute && !now.Before(a.lockUntil) {
				delete(s.attempts, key)
			}
		}
		s.lastSweep = now
	}
	keys := []string{"user:" + userKey(normalizeSource(cred.Source), cred.Username)}
	limits := []int{5}
	if ip != "" {
		keys = append(keys, "ip:"+ip)
		limits = append(limits, 20)
	}
	for _, key := range keys {
		a, known := s.attempts[key]
		if now.Before(a.lockUntil) || (!known && len(s.attempts) >= 65536) {
			s.mu.Unlock()
			s.audit(cred, ip, mechanism, "throttled")
			return nil, core.Newf(core.KindOverloaded, "authentication throttled")
		}
	}
	for i, key := range keys {
		a := s.attempts[key]
		if now.Sub(a.last) > 15*time.Minute {
			a = authAttempt{}
		}
		a.count = min(a.count+1, limits[i]+8)
		a.last = now
		if a.count >= limits[i] {
			a.lockUntil = now.Add(time.Second << uint(a.count-limits[i]))
		}
		s.attempts[key] = a
	}
	s.mu.Unlock()
	var once sync.Once
	return func(ok bool) {
		once.Do(func() {
			outcome := "failure"
			if ok {
				outcome = "success"
				s.mu.Lock()
				for i, key := range keys {
					a := s.attempts[key]
					a.count = max(0, a.count-1)
					if a.count < limits[i] {
						a.lockUntil = time.Time{}
					}
					if a.count == 0 {
						delete(s.attempts, key)
					} else {
						s.attempts[key] = a
					}
				}
				s.mu.Unlock()
			}
			s.audit(cred, ip, mechanism, outcome)
		})
	}, nil
}

func authDenied() error { return core.Newf(core.KindValidation, "authentication failed") }
func principal(u User) Principal {
	return Principal{Name: u.Username, Roles: append([]string(nil), u.Roles...)}
}

func (s *AuthService) Authenticate(cred Credential, secret []byte) (Principal, error) {
	return s.AuthenticateFromIP(cred, secret, "")
}

func (s *AuthService) AuthenticateFromIP(cred Credential, secret []byte, ip string) (Principal, error) {
	if s == nil || s.Store == nil {
		return Principal{}, authDenied()
	}
	finish, err := s.BeginAttempt(cred, ip, "password")
	if err != nil {
		return Principal{}, err
	}
	ok := false
	defer func() { finish(ok) }()
	user, found, err := s.Store.Lookup(cred.Username, cred.Source)
	if err != nil {
		return Principal{}, err
	}
	if !found {
		// Consume the default derivation time on misses to reduce username leakage.
		if len(secret) <= 64<<10 {
			_, _ = DeriveSCRAM(string(secret), make([]byte, 16), DefaultSCRAMIterations)
		}
		return Principal{}, authDenied()
	}
	if len(secret) > 64<<10 || !CheckPassword(user, string(secret)) {
		return Principal{}, authDenied()
	}
	// A password rotation or drop may have happened while deriving the proof.
	current, exists, err := s.Store.Lookup(cred.Username, cred.Source)
	if err != nil {
		return Principal{}, err
	}
	if !exists || subtle.ConstantTimeCompare(user.StoredKey, current.StoredKey) != 1 {
		return Principal{}, authDenied()
	}
	ok = true
	return principal(current), nil
}

func (s *AuthService) IssueAPIKey(cred Credential, device string) (string, APIKey, error) {
	token, key, err := s.Store.issueAPIKey(cred, device, s.now())
	if err == nil {
		s.audit(cred, "", "issue_api_key", "success")
	}
	return token, key, err
}

func (s *AuthService) AuthenticateAPIKey(token, ip string) (Principal, error) {
	prefix, _, valid := strings.Cut(token, ".")
	if !valid || len(prefix) != 14 || !strings.HasPrefix(prefix, "mk_") || len(token) != 58 {
		prefix = ""
	}
	s.Store.mu.RLock()
	owners := s.Store.keys[prefix]
	cred := Credential{Username: "[api-key]"}
	if len(owners) == 1 {
		u := s.Store.users[owners[0]]
		cred = Credential{Username: u.Username, Source: u.Source}
	}
	s.Store.mu.RUnlock()
	finish, err := s.BeginAttempt(cred, ip, "api_key")
	if err != nil {
		return Principal{}, err
	}
	ok := false
	defer func() { finish(ok) }()
	if prefix == "" {
		return Principal{}, authDenied()
	}
	hash := tokenHash(token)
	s.Store.mu.RLock()
	defer s.Store.mu.RUnlock()
	for _, owner := range s.Store.keys[prefix] {
		u := s.Store.users[owner]
		for _, key := range u.APIKeys {
			if !key.Revoked && key.Prefix == prefix && subtle.ConstantTimeCompare([]byte(key.Hash), []byte(hash)) == 1 {
				ok = true
				return principal(u), nil
			}
		}
	}
	return Principal{}, authDenied()
}

func (s *AuthService) IssueSession(cred Credential, device string, ttl time.Duration) (string, error) {
	token, err := s.Store.issueSession(cred, device, s.now(), ttl)
	if err == nil {
		s.audit(cred, "", "issue_session", "success")
	}
	return token, err
}

func (s *AuthService) AuthenticateSession(token, ip string) (Principal, error) {
	hash := ""
	if len(token) == 43 {
		hash = tokenHash(token)
	}
	s.Store.mu.RLock()
	owner := s.Store.sessions[hash]
	u, exists := s.Store.users[owner]
	cred := Credential{Username: "[session]"}
	if exists {
		cred = Credential{Username: u.Username, Source: u.Source}
	}
	s.Store.mu.RUnlock()
	finish, err := s.BeginAttempt(cred, ip, "session")
	if err != nil {
		return Principal{}, err
	}
	ok := false
	defer func() { finish(ok) }()
	now := s.now().UnixMilli()
	s.Store.mu.RLock()
	defer s.Store.mu.RUnlock()
	u, exists = s.Store.users[s.Store.sessions[hash]]
	if exists {
		for _, session := range u.Sessions {
			if session.Hash == hash && session.ExpiresAtMs > now {
				ok = true
				return principal(u), nil
			}
		}
	}
	return Principal{}, authDenied()
}

func (s *AuthService) RevokeDevice(cred Credential, device string) error {
	if device == "" {
		return core.Newf(core.KindValidation, "device ID required")
	}
	err := s.Store.mutateUser(cred, func(u *User) error {
		for i := range u.APIKeys {
			if u.APIKeys[i].DeviceID == device {
				u.APIKeys[i].Revoked = true
			}
		}
		active := u.Sessions[:0]
		for _, session := range u.Sessions {
			if session.DeviceID != device {
				active = append(active, session)
			}
		}
		u.Sessions = active
		return nil
	})
	if err != nil {
		return err
	}
	s.audit(cred, "", "revoke_device", "success")
	if wipe := s.options.WipeDevice; wipe != nil {
		return wipe(cred, device)
	}
	return nil
}

// SCRAMAttempt returns a connection-scoped attempt hook for wire SCRAM.
func (s *AuthService) SCRAMAttempt(ip string) func(string, string) (func(bool), error) {
	return func(username, source string) (func(bool), error) {
		return s.BeginAttempt(Credential{Username: username, Source: source}, ip, "scram")
	}
}
