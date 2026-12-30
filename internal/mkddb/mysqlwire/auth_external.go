package mysqlwire

import (
	"crypto/subtle"
	"crypto/tls"
	"fmt"
	"strings"
	"time"
)

// externalAuthConfig stores optional PAM/LDAP/Kerberos server plugin settings.
// Access is guarded by Server.authExtMu.
type externalAuthConfig struct {
	pamConfigured      bool
	pam                PAMConfig
	ldapConfigured     bool
	ldap               LDAPConfig
	kerberosConfigured bool
	kerberos           KerberosConfig
}

// PAMConfig configures the authentication_pam server plugin.
// Service defaults to "mysql". Authenticator may be supplied by embedders to
// call into a host PAM stack; Accounts provides a static PAM user directory
// (useful for tests and container images without a host PAM service).
type PAMConfig struct {
	Service       string
	Authenticator func(service, user, password string) bool
	Accounts      map[string]string
}

// ConfigurePAM installs settings for the authentication_pam plugin.
func (s *Server) ConfigurePAM(cfg PAMConfig) error {
	service := strings.TrimSpace(cfg.Service)
	if service == "" {
		service = "mysql"
	}
	accounts := map[string]string{}
	for user, pass := range cfg.Accounts {
		u := strings.ToLower(strings.TrimSpace(user))
		if u == "" {
			continue
		}
		accounts[u] = pass
	}
	cfg.Service = service
	cfg.Accounts = accounts
	s.authExtMu.Lock()
	s.authExt.pam = cfg
	s.authExt.pamConfigured = true
	s.authExtMu.Unlock()
	return nil
}

func (s *Server) pamConfig() (PAMConfig, bool) {
	s.authExtMu.RLock()
	defer s.authExtMu.RUnlock()
	return s.authExt.pam, s.authExt.pamConfigured
}

// LDAPConfig configures the authentication_ldap_simple and
// authentication_ldap_sasl server plugins.
//
// Users are authenticated either by binding directly with a DN built from
// UserDNTemplate (which must contain %s) or by searching BaseDN for
// UserAttribute=%s (or UserFilter of the form "(attr=%s)") using BindDN /
// BindPassword and then binding as the entry's DN with the supplied password.
type LDAPConfig struct {
	URLs           []string
	UserDNTemplate string
	BaseDN         string
	UserAttribute  string
	UserFilter     string
	BindDN         string
	BindPassword   string
	StartTLS       bool
	TLSConfig      *tls.Config
	SASLMechanism  string
	Timeout        time.Duration
}

// ConfigureLDAP validates and installs settings for the LDAP auth plugins.
func (s *Server) ConfigureLDAP(cfg LDAPConfig) error {
	if len(cfg.URLs) == 0 {
		return fmt.Errorf("ldap config requires at least one URL")
	}
	for _, raw := range cfg.URLs {
		if err := validateLDAPURL(raw); err != nil {
			return err
		}
	}
	cfg.UserDNTemplate = strings.TrimSpace(cfg.UserDNTemplate)
	cfg.BaseDN = strings.TrimSpace(cfg.BaseDN)
	if cfg.UserDNTemplate != "" && !strings.Contains(cfg.UserDNTemplate, "%s") {
		return fmt.Errorf("ldap UserDNTemplate must contain %%s")
	}
	if cfg.BindPassword != "" && strings.TrimSpace(cfg.BindDN) == "" {
		return fmt.Errorf("ldap BindPassword requires BindDN")
	}
	if cfg.UserAttribute == "" {
		cfg.UserAttribute = "uid"
	}
	if cfg.UserFilter != "" {
		attr, ok := parseLDAPEqualityFilter(cfg.UserFilter)
		if !ok {
			return fmt.Errorf("ldap UserFilter must have the form (attribute=%%s)")
		}
		cfg.UserAttribute = attr
	}
	if cfg.SASLMechanism == "" {
		cfg.SASLMechanism = "PLAIN"
	}
	cfg.SASLMechanism = strings.ToUpper(strings.TrimSpace(cfg.SASLMechanism))
	switch cfg.SASLMechanism {
	case "PLAIN":
	default:
		return fmt.Errorf("unsupported LDAP SASL mechanism %q (supported: PLAIN)", cfg.SASLMechanism)
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	s.authExtMu.Lock()
	s.authExt.ldap = cfg
	s.authExt.ldapConfigured = true
	s.authExtMu.Unlock()
	return nil
}

func (s *Server) ldapConfig() (LDAPConfig, bool) {
	s.authExtMu.RLock()
	defer s.authExtMu.RUnlock()
	return s.authExt.ldap, s.authExt.ldapConfigured
}

// KerberosConfig configures the authentication_kerberos (GSSAPI) plugin.
// Token cryptographic validation is delegated to Verify or VerifyCommand; the
// server parses the SPNEGO/GSSAPI/Kerberos token to extract the client and
// service principals and enforces ServicePrincipal / Realm when configured.
type KerberosConfig struct {
	ServicePrincipal string
	Realm            string
	Verify           func(servicePrincipal, user string, token []byte) (principal string, ok bool)
	VerifyCommand    string
	Timeout          time.Duration
}

// ConfigureKerberos installs settings for the authentication_kerberos plugin.
func (s *Server) ConfigureKerberos(cfg KerberosConfig) error {
	if cfg.Verify == nil && strings.TrimSpace(cfg.VerifyCommand) == "" {
		return fmt.Errorf("kerberos config requires Verify or VerifyCommand")
	}
	cfg.ServicePrincipal = strings.TrimSpace(cfg.ServicePrincipal)
	cfg.Realm = strings.TrimSpace(cfg.Realm)
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	s.authExtMu.Lock()
	s.authExt.kerberos = cfg
	s.authExt.kerberosConfigured = true
	s.authExtMu.Unlock()
	return nil
}

func (s *Server) kerberosConfig() (KerberosConfig, bool) {
	s.authExtMu.RLock()
	defer s.authExtMu.RUnlock()
	return s.authExt.kerberos, s.authExt.kerberosConfigured
}

// externalPasswordFallback verifies a cleartext password for PAM/LDAP plugins
// when no external directory is configured, using the SQL account's stored
// verifier, the server's ConfigureAuth credentials, or the root bootstrap rule.
func externalPasswordFallback(s *Server, user, pass, pluginName string) bool {
	if s.db != nil {
		if p, exists := s.db.AuthUserPlugin(user); exists && strings.EqualFold(strings.TrimSpace(p), pluginName) {
			if ok, found := s.db.VerifyUserPlainPassword(user, pass); found {
				return ok
			}
		}
	}
	authUser, authPass, authEnabled := s.authConfig()
	if authEnabled {
		if authUser == "" || emailEqualFoldish(user, authUser) {
			return subtle.ConstantTimeCompare([]byte(authPass), []byte(pass)) == 1
		}
		return false
	}
	if s.db != nil && s.db.HasAuthzUsers() {
		return false
	}
	return strings.EqualFold(user, "root") && pass == ""
}
