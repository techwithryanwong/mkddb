package mkadmin

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Admin account roles.
const (
	RoleAdmin    = "admin"
	RoleEditor   = "editor"
	RoleReadOnly = "readonly"
)

// ValidRole reports whether role is one of the admin account roles.
func ValidRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleAdmin, RoleEditor, RoleReadOnly:
		return true
	}
	return false
}

func normalizeRole(role string) (string, error) {
	r := strings.ToLower(strings.TrimSpace(role))
	if r == "" {
		r = RoleEditor
	}
	if !ValidRole(r) {
		return "", fmt.Errorf("invalid role %q (use admin, editor, or readonly)", role)
	}
	return r, nil
}

func validAccountUsername(username string) bool {
	if len(username) < 1 || len(username) > 64 {
		return false
	}
	for _, r := range username {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' || r == '@' {
			continue
		}
		return false
	}
	return true
}

// Account is a persisted admin UI account. PasswordHash is never returned to clients.
type Account struct {
	Username     string `json:"username"`
	PasswordHash string `json:"password_hash"`
	Role         string `json:"role"`
	Disabled     bool   `json:"disabled,omitempty"`
	UpdatedAt    string `json:"updated_at,omitempty"`
}

// AccountInfo is the public view of an admin account.
type AccountInfo struct {
	Username  string `json:"username"`
	Role      string `json:"role"`
	Disabled  bool   `json:"disabled"`
	UpdatedAt string `json:"updated_at,omitempty"`
}

type accountFile struct {
	FormatVersion int        `json:"format_version"`
	Accounts      []*Account `json:"accounts"`
}

// AccountStore manages a JSON file of admin UI accounts.
type AccountStore struct {
	mu       sync.RWMutex
	path     string
	accounts map[string]*Account
}

// NewAccountStore creates an empty account store backed by path ("" = memory only).
func NewAccountStore(path string) *AccountStore {
	return &AccountStore{path: path, accounts: map[string]*Account{}}
}

// EnsureHash creates an account from an existing password hash if the username
// is not already present (used to bootstrap a users file from single-admin flags).
func (s *AccountStore) EnsureHash(username, passwordHash, role string) error {
	if s == nil {
		return errors.New("account store unavailable")
	}
	username = strings.TrimSpace(username)
	if !validAccountUsername(username) {
		return errors.New("username must be 1-64 characters of letters, digits, . _ - @")
	}
	if passwordHash == "" {
		return errors.New("password hash is required")
	}
	r, err := normalizeRole(role)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if _, exists := s.accounts[username]; exists {
		s.mu.Unlock()
		return nil
	}
	s.accounts[username] = &Account{
		Username:     username,
		PasswordHash: passwordHash,
		Role:         r,
		UpdatedAt:    time.Now().UTC().Format(time.RFC3339),
	}
	s.mu.Unlock()
	return s.Save()
}

// LoadAccountStore loads accounts from path. An empty path creates an
// in-memory-only store (useful for tests).
func LoadAccountStore(path string) (*AccountStore, error) {
	s := &AccountStore{path: path, accounts: map[string]*Account{}}
	if path == "" {
		return s, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("accounts file %s does not exist (create one with: mkadmin account add --users-file %s --username admin --role admin)", path, path)
		}
		return nil, err
	}
	var f accountFile
	if err := json.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("parse accounts file: %w", err)
	}
	for _, a := range f.Accounts {
		if a == nil {
			continue
		}
		a.Username = strings.TrimSpace(a.Username)
		if a.Username == "" {
			continue
		}
		role, err := normalizeRole(a.Role)
		if err != nil {
			return nil, fmt.Errorf("account %q: %w", a.Username, err)
		}
		a.Role = role
		s.accounts[a.Username] = a
	}
	return s, nil
}

// Path returns the backing file path ("" for in-memory stores).
func (s *AccountStore) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

// Save atomically persists the account store to disk.
func (s *AccountStore) Save() error {
	if s == nil || s.path == "" {
		return nil
	}
	s.mu.RLock()
	names := make([]string, 0, len(s.accounts))
	for n := range s.accounts {
		names = append(names, n)
	}
	sort.Strings(names)
	accounts := make([]*Account, 0, len(names))
	for _, n := range names {
		cp := *s.accounts[n]
		accounts = append(accounts, &cp)
	}
	s.mu.RUnlock()
	data, err := json.MarshalIndent(accountFile{FormatVersion: 1, Accounts: accounts}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(data, '\n')); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, s.path)
}

// List returns all accounts sorted by username.
func (s *AccountStore) List() []AccountInfo {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	names := make([]string, 0, len(s.accounts))
	for n := range s.accounts {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]AccountInfo, 0, len(names))
	for _, n := range names {
		a := s.accounts[n]
		out = append(out, AccountInfo{Username: a.Username, Role: a.Role, Disabled: a.Disabled, UpdatedAt: a.UpdatedAt})
	}
	return out
}

// Get returns a copy of an account by username.
func (s *AccountStore) Get(username string) (Account, bool) {
	if s == nil {
		return Account{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	a, ok := s.accounts[strings.TrimSpace(username)]
	if !ok {
		return Account{}, false
	}
	return *a, true
}

// Authenticate verifies username/password against enabled accounts.
func (s *AccountStore) Authenticate(username, password string) (Account, bool) {
	if s == nil {
		return Account{}, false
	}
	s.mu.RLock()
	a, ok := s.accounts[strings.TrimSpace(username)]
	var cp Account
	if ok {
		cp = *a
	}
	s.mu.RUnlock()
	if !ok || cp.Disabled {
		// Burn comparable time even for unknown/disabled accounts.
		_ = VerifyPassword(password, "pbkdf2-sha256$120000$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
		return Account{}, false
	}
	if !VerifyPassword(password, cp.PasswordHash) {
		return Account{}, false
	}
	return cp, true
}

// Count returns the number of accounts.
func (s *AccountStore) Count() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.accounts)
}

func (s *AccountStore) activeAdminCountLocked() int {
	n := 0
	for _, a := range s.accounts {
		if a.Role == RoleAdmin && !a.Disabled {
			n++
		}
	}
	return n
}

// Create adds a new account.
func (s *AccountStore) Create(username, password, role string) (AccountInfo, error) {
	if s == nil {
		return AccountInfo{}, errors.New("multi-user accounts are not configured")
	}
	username = strings.TrimSpace(username)
	if !validAccountUsername(username) {
		return AccountInfo{}, errors.New("username must be 1-64 characters of letters, digits, . _ - @")
	}
	if password == "" {
		return AccountInfo{}, errors.New("password is required")
	}
	r, err := normalizeRole(role)
	if err != nil {
		return AccountInfo{}, err
	}
	hash, err := HashPassword(password)
	if err != nil {
		return AccountInfo{}, err
	}
	now := time.Now().UTC().Format(time.RFC3339)
	s.mu.Lock()
	if _, exists := s.accounts[username]; exists {
		s.mu.Unlock()
		return AccountInfo{}, fmt.Errorf("account %q already exists", username)
	}
	a := &Account{Username: username, PasswordHash: hash, Role: r, UpdatedAt: now}
	s.accounts[username] = a
	s.mu.Unlock()
	if err := s.Save(); err != nil {
		s.mu.Lock()
		delete(s.accounts, username)
		s.mu.Unlock()
		return AccountInfo{}, err
	}
	return AccountInfo{Username: a.Username, Role: a.Role, Disabled: a.Disabled, UpdatedAt: a.UpdatedAt}, nil
}

// Update changes an account's role, disabled flag, and/or password (non-empty password).
func (s *AccountStore) Update(username string, password string, role *string, disabled *bool) (AccountInfo, error) {
	if s == nil {
		return AccountInfo{}, errors.New("multi-user accounts are not configured")
	}
	username = strings.TrimSpace(username)
	s.mu.Lock()
	a, ok := s.accounts[username]
	if !ok {
		s.mu.Unlock()
		return AccountInfo{}, &SQLAdminError{Code: 1146, Message: fmt.Sprintf("account %q does not exist", username)}
	}
	oldRole, oldDisabled, oldHash, oldUpdated := a.Role, a.Disabled, a.PasswordHash, a.UpdatedAt
	if role != nil {
		r, err := normalizeRole(*role)
		if err != nil {
			s.mu.Unlock()
			return AccountInfo{}, err
		}
		a.Role = r
	}
	if disabled != nil {
		a.Disabled = *disabled
	}
	if password != "" {
		hash, err := HashPassword(password)
		if err != nil {
			s.mu.Unlock()
			return AccountInfo{}, err
		}
		a.PasswordHash = hash
	}
	if s.activeAdminCountLocked() == 0 {
		a.Role, a.Disabled, a.PasswordHash, a.UpdatedAt = oldRole, oldDisabled, oldHash, oldUpdated
		s.mu.Unlock()
		return AccountInfo{}, errors.New("cannot remove the last active admin account")
	}
	a.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	info := AccountInfo{Username: a.Username, Role: a.Role, Disabled: a.Disabled, UpdatedAt: a.UpdatedAt}
	s.mu.Unlock()
	if err := s.Save(); err != nil {
		s.mu.Lock()
		a.Role, a.Disabled, a.PasswordHash, a.UpdatedAt = oldRole, oldDisabled, oldHash, oldUpdated
		s.mu.Unlock()
		return AccountInfo{}, err
	}
	return info, nil
}

// Delete removes an account.
func (s *AccountStore) Delete(username string) error {
	if s == nil {
		return errors.New("multi-user accounts are not configured")
	}
	username = strings.TrimSpace(username)
	s.mu.Lock()
	a, ok := s.accounts[username]
	if !ok {
		s.mu.Unlock()
		return &SQLAdminError{Code: 1146, Message: fmt.Sprintf("account %q does not exist", username)}
	}
	delete(s.accounts, username)
	if s.activeAdminCountLocked() == 0 {
		s.accounts[username] = a
		s.mu.Unlock()
		return errors.New("cannot delete the last active admin account")
	}
	s.mu.Unlock()
	if err := s.Save(); err != nil {
		s.mu.Lock()
		s.accounts[username] = a
		s.mu.Unlock()
		return err
	}
	return nil
}
