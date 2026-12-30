package main

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"strings"

	"world.local/playground/internal/mkddb/mysqlwire"
)

type cliExternalAuthConfig struct {
	pamSet          bool
	pamService      string
	pamAccountsFile string

	ldapSet            bool
	ldapURLs           []string
	ldapUserDNTemplate string
	ldapBaseDN         string
	ldapUserAttribute  string
	ldapUserFilter     string
	ldapBindDN         string
	ldapBindPassword   string
	ldapStartTLS       bool
	ldapSASLMechanism  string
	ldapCAFile         string

	kerberosSet              bool
	kerberosServicePrincipal string
	kerberosRealm            string
	kerberosVerifyCommand    string
}

var cliExternalAuth cliExternalAuthConfig

func splitCSVFlag(v string) []string {
	var out []string
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func parsePAMAccountsFile(path string) (map[string]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read PAM accounts file: %w", err)
	}
	accounts := map[string]string{}
	for i, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		idx := strings.IndexByte(line, ':')
		if idx <= 0 {
			return nil, fmt.Errorf("%s:%d: expected user:password", path, i+1)
		}
		user := strings.TrimSpace(line[:idx])
		if user == "" {
			return nil, fmt.Errorf("%s:%d: empty username", path, i+1)
		}
		accounts[user] = line[idx+1:]
	}
	return accounts, nil
}

func applyCLIExternalAuth(srv *mysqlwire.Server, cfg cliExternalAuthConfig) error {
	if cfg.pamSet || cfg.pamAccountsFile != "" {
		pam := mysqlwire.PAMConfig{Service: cfg.pamService}
		if cfg.pamAccountsFile != "" {
			accounts, err := parsePAMAccountsFile(cfg.pamAccountsFile)
			if err != nil {
				return err
			}
			pam.Accounts = accounts
		}
		if err := srv.ConfigurePAM(pam); err != nil {
			return err
		}
	}
	if cfg.ldapSet {
		ldap := mysqlwire.LDAPConfig{
			URLs:           append([]string(nil), cfg.ldapURLs...),
			UserDNTemplate: cfg.ldapUserDNTemplate,
			BaseDN:         cfg.ldapBaseDN,
			UserAttribute:  cfg.ldapUserAttribute,
			UserFilter:     cfg.ldapUserFilter,
			BindDN:         cfg.ldapBindDN,
			BindPassword:   cfg.ldapBindPassword,
			StartTLS:       cfg.ldapStartTLS,
			SASLMechanism:  cfg.ldapSASLMechanism,
		}
		if cfg.ldapCAFile != "" {
			pemData, err := os.ReadFile(cfg.ldapCAFile)
			if err != nil {
				return fmt.Errorf("read LDAP CA file: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemData) {
				return fmt.Errorf("parse LDAP CA file %s", cfg.ldapCAFile)
			}
			ldap.TLSConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
		}
		if err := srv.ConfigureLDAP(ldap); err != nil {
			return err
		}
	}
	if cfg.kerberosSet {
		if err := srv.ConfigureKerberos(mysqlwire.KerberosConfig{
			ServicePrincipal: cfg.kerberosServicePrincipal,
			Realm:            cfg.kerberosRealm,
			VerifyCommand:    cfg.kerberosVerifyCommand,
		}); err != nil {
			return err
		}
	}
	return nil
}
