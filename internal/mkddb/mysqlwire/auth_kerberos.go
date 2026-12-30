package mysqlwire

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

const (
	oidKerberosV5   = "1.2.840.113554.1.2.2"
	oidMSKerberosV5 = "1.2.840.48018.1.2.2"
	oidSPNEGO       = "1.3.6.1.5.5.2"
)

// GSSAPITokenInfo describes identity information extracted from a GSSAPI /
// SPNEGO / Kerberos AP-REQ token.
type GSSAPITokenInfo struct {
	Mechanism        string
	ClientPrincipal  string
	ClientRealm      string
	ServicePrincipal string
	ServiceRealm     string
}

// ParseGSSAPIToken extracts the client and service principals from an
// authentication_kerberos client token. It accepts raw Kerberos AP-REQ tokens,
// GSSAPI InitialContextToken wrappers, and SPNEGO NegTokenInit/NegTokenResp
// messages. Parsing is structural only; cryptographic verification is the
// responsibility of the configured Kerberos verifier.
func ParseGSSAPIToken(token []byte) (GSSAPITokenInfo, error) {
	var info GSSAPITokenInfo
	apReq, mechanism, err := extractAPReq(token, 0)
	if err != nil {
		return info, err
	}
	info.Mechanism = mechanism
	parsed, err := parseAPReq(apReq)
	if err != nil {
		return info, err
	}
	parsed.Mechanism = mechanism
	return parsed, nil
}

func extractAPReq(token []byte, depth int) ([]byte, string, error) {
	if depth > 6 {
		return nil, "", fmt.Errorf("gssapi: token nesting too deep")
	}
	if len(token) == 0 {
		return nil, "", fmt.Errorf("gssapi: empty token")
	}
	// RFC 1964/4121 initial token TOK_ID prefix.
	if len(token) >= 2 && token[0] == 0x01 && token[1] == 0x00 {
		return extractAPReq(token[2:], depth+1)
	}
	// Direct Kerberos AP-REQ: APPLICATION 14 constructed = 0x6e.
	if token[0] == 0x6e {
		return token, oidKerberosV5, nil
	}
	tag, content, _, err := berReadTLV(token)
	if err != nil {
		return nil, "", fmt.Errorf("gssapi: malformed token: %w", err)
	}
	switch tag {
	case 0x60: // GSSAPI InitialContextToken ([APPLICATION 0] SEQUENCE)
		oidTag, oidContent, rest, err := berReadTLV(content)
		if err != nil || oidTag != berTagOID {
			return nil, "", fmt.Errorf("gssapi: missing mechanism OID")
		}
		oid, err := berDecodeOIDContent(oidContent)
		if err != nil {
			return nil, "", err
		}
		switch oid {
		case oidSPNEGO:
			return extractSPNEGO(rest, depth+1)
		case oidKerberosV5, oidMSKerberosV5:
			return extractAPReq(rest, depth+1)
		default:
			return nil, "", fmt.Errorf("gssapi: unsupported mechanism OID %s", oid)
		}
	case 0xa0, 0xa1, 0x30: // bare NegTokenInit / NegTokenResp
		return extractSPNEGO(token, depth+1)
	default:
		return nil, "", fmt.Errorf("gssapi: unsupported token tag 0x%02x", tag)
	}
}

func extractSPNEGO(token []byte, depth int) ([]byte, string, error) {
	tag, content, _, err := berReadTLV(token)
	if err != nil {
		return nil, "", fmt.Errorf("spnego: malformed token: %w", err)
	}
	if tag != 0xa0 && tag != 0xa1 && tag != 0x30 {
		return nil, "", fmt.Errorf("spnego: unexpected tag 0x%02x", tag)
	}
	// Context wrapper may explicitly contain the NegTokenInit/Resp SEQUENCE.
	if len(content) > 0 && content[0] == 0x30 {
		if t2, c2, _, err2 := berReadTLV(content); err2 == nil && t2 == 0x30 {
			content = c2
		}
	}
	fields := content
	for len(fields) > 0 {
		ftag, fcontent, rest, err := berReadTLV(fields)
		if err != nil {
			return nil, "", fmt.Errorf("spnego: malformed field: %w", err)
		}
		fields = rest
		if ftag != 0xa2 { // mechToken (NegTokenInit) / responseToken (NegTokenResp)
			continue
		}
		inner := fcontent
		if len(inner) > 0 && inner[0] == berTagOctetString {
			if it, ic, _, err2 := berReadTLV(inner); err2 == nil && it == berTagOctetString {
				inner = ic
			}
		}
		return extractAPReq(inner, depth+1)
	}
	return nil, "", fmt.Errorf("spnego: token has no mechToken")
}

func parseKerberosString(content []byte) string {
	if len(content) > 0 && content[0] == 0x30 {
		if t, c, _, err := berReadTLV(content); err == nil && t == 0x30 {
			content = c
		}
	}
	if len(content) >= 2 {
		if t, c, _, err := berReadTLV(content); err == nil {
			switch t {
			case 0x1b, 0x16, 0x0c, berTagOctetString: // GeneralString, IA5String, UTF8String, OCTET STRING
				return string(c)
			}
		}
	}
	return string(content)
}

func parsePrincipalName(content []byte) string {
	if len(content) > 0 && content[0] == 0x30 {
		if t, c, _, err := berReadTLV(content); err == nil && t == 0x30 {
			content = c
		}
	}
	var parts []string
	fields := content
	for len(fields) > 0 {
		ftag, fcontent, rest, err := berReadTLV(fields)
		if err != nil {
			break
		}
		fields = rest
		if ftag != 0xa1 { // name-string [1]
			continue
		}
		seq := fcontent
		if len(seq) > 0 && seq[0] == 0x30 {
			if t, c, _, err := berReadTLV(seq); err == nil && t == 0x30 {
				seq = c
			}
		}
		for len(seq) > 0 {
			st, sc, srest, err := berReadTLV(seq)
			if err != nil {
				break
			}
			seq = srest
			switch st {
			case 0x1b, 0x16, 0x0c, berTagOctetString:
				parts = append(parts, string(sc))
			}
		}
	}
	return strings.Join(parts, "/")
}

func parseAPReq(apReq []byte) (GSSAPITokenInfo, error) {
	var info GSSAPITokenInfo
	tag, content, _, err := berReadTLV(apReq)
	if err != nil {
		return info, err
	}
	if tag != 0x6e {
		return info, fmt.Errorf("kerberos: expected AP-REQ (0x6e), got 0x%02x", tag)
	}
	var reqBody []byte
	fields := content
	for len(fields) > 0 {
		ftag, fcontent, rest, err := berReadTLV(fields)
		if err != nil {
			return info, err
		}
		fields = rest
		if ftag == 0xa3 { // req-body
			reqBody = fcontent
		}
	}
	if reqBody == nil {
		return info, fmt.Errorf("kerberos: AP-REQ missing req-body")
	}
	body := reqBody
	if len(body) > 0 && body[0] == 0x30 {
		if t, c, _, err := berReadTLV(body); err == nil && t == 0x30 {
			body = c
		}
	}
	var clientName, serviceName, realm string
	fields = body
	for len(fields) > 0 {
		ftag, fcontent, rest, err := berReadTLV(fields)
		if err != nil {
			return info, err
		}
		fields = rest
		switch ftag {
		case 0xa1:
			clientName = parsePrincipalName(fcontent)
		case 0xa2:
			realm = parseKerberosString(fcontent)
		case 0xa3:
			serviceName = parsePrincipalName(fcontent)
		}
	}
	info.ClientRealm = realm
	info.ServiceRealm = realm
	if clientName != "" && realm != "" {
		info.ClientPrincipal = clientName + "@" + realm
	} else {
		info.ClientPrincipal = clientName
	}
	if serviceName != "" && realm != "" {
		info.ServicePrincipal = serviceName + "@" + realm
	} else {
		info.ServicePrincipal = serviceName
	}
	if info.ClientPrincipal == "" && info.ServicePrincipal == "" {
		return info, fmt.Errorf("kerberos: AP-REQ has no principal names")
	}
	return info, nil
}

func kerberosPrincipalLocal(principal string) string {
	p := strings.TrimSpace(principal)
	if i := strings.IndexByte(p, '@'); i >= 0 {
		p = p[:i]
	}
	if i := strings.IndexByte(p, '/'); i >= 0 {
		p = p[:i]
	}
	return p
}

func kerberosUserMatches(principal, user string) bool {
	p := strings.TrimSpace(principal)
	u := strings.TrimSpace(user)
	if p == "" || u == "" {
		return false
	}
	if strings.EqualFold(p, u) {
		return true
	}
	if strings.Contains(u, "@") {
		return strings.EqualFold(p, u)
	}
	return strings.EqualFold(kerberosPrincipalLocal(p), u)
}

func kerberosPrincipalMatches(got, want string) bool {
	got = strings.TrimSpace(got)
	want = strings.TrimSpace(want)
	if got == "" || want == "" {
		return false
	}
	if strings.EqualFold(got, want) {
		return true
	}
	if !strings.Contains(want, "@") {
		g := got
		if i := strings.IndexByte(g, '@'); i >= 0 {
			g = g[:i]
		}
		return strings.EqualFold(g, want)
	}
	return false
}

func runKerberosVerifyCommand(cfg KerberosConfig, user string, token []byte) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, cfg.VerifyCommand)
	cmd.Env = append(os.Environ(),
		"KERBEROS_SERVICE_PRINCIPAL="+cfg.ServicePrincipal,
		"KERBEROS_USER="+user,
	)
	cmd.Stdin = bytes.NewReader(token)
	out, err := cmd.Output()
	if err != nil {
		return "", false
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	return strings.TrimSpace(lines[len(lines)-1]), true
}

type kerberosAuthPlugin struct{}

func (kerberosAuthPlugin) Name() string { return "authentication_kerberos" }

func (kerberosAuthPlugin) ClientPluginName() string { return "authentication_kerberos" }

func (kerberosAuthPlugin) Verify(s *Server, user string, scramble, response []byte) bool {
	if len(response) == 0 {
		return false
	}
	cfg, configured := s.kerberosConfig()
	if !configured {
		return false
	}
	info, parseErr := ParseGSSAPIToken(response)
	if cfg.ServicePrincipal != "" {
		if parseErr != nil || !kerberosPrincipalMatches(info.ServicePrincipal, cfg.ServicePrincipal) {
			return false
		}
	}
	if cfg.Realm != "" {
		if parseErr != nil || !strings.EqualFold(strings.TrimSpace(info.ClientRealm), strings.TrimSpace(cfg.Realm)) {
			return false
		}
	}
	var principal string
	switch {
	case cfg.Verify != nil:
		p, ok := cfg.Verify(cfg.ServicePrincipal, user, response)
		if !ok {
			return false
		}
		principal = p
	case cfg.VerifyCommand != "":
		p, ok := runKerberosVerifyCommand(cfg, user, response)
		if !ok {
			return false
		}
		principal = p
	default:
		return false
	}
	if principal == "" && parseErr == nil {
		principal = info.ClientPrincipal
	}
	return kerberosUserMatches(principal, user)
}
