package mysqlwire

import (
	"crypto/subtle"
	"strings"
)

// pamAuthPlugin implements MySQL's authentication_pam server-side plugin. The
// client-side plugin is mysql_clear_password, which sends the password in
// cleartext over the connection (TLS or loopback is strongly recommended).
type pamAuthPlugin struct{}

func (pamAuthPlugin) Name() string { return "authentication_pam" }

func (pamAuthPlugin) ClientPluginName() string { return "mysql_clear_password" }

func (pamAuthPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	pass := strings.TrimRight(string(response), "\x00")
	cfg, configured := s.pamConfig()
	if configured {
		service := cfg.Service
		if service == "" {
			service = "mysql"
		}
		if cfg.Authenticator != nil {
			return cfg.Authenticator(service, user, pass)
		}
		if len(cfg.Accounts) > 0 {
			want, ok := cfg.Accounts[strings.ToLower(strings.TrimSpace(user))]
			if !ok {
				return false
			}
			return subtle.ConstantTimeCompare([]byte(want), []byte(pass)) == 1
		}
	}
	return externalPasswordFallback(s, user, pass, "authentication_pam")
}
