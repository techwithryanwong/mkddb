package query

import "strings"

// ---- SHOW ----

var profileTypes = map[string]string{
	"ALL": "ALL", "BLOCK IO": "BLOCK IO", "CONTEXT SWITCHES": "CONTEXT SWITCHES",
	"CPU": "CPU", "IPC": "IPC", "MEMORY": "MEMORY", "PAGE FAULTS": "PAGE FAULTS",
	"SOURCE": "SOURCE", "SWAPS": "SWAPS",
}

func (p *parser) parseShowStmt() (*Statement, error) {
	p.advance() // SHOW
	full := false
	extended := false
	for {
		if !full && p.acceptKW("FULL") {
			full = true
			continue
		}
		if !extended && p.acceptKW("EXTENDED") {
			extended = true
			continue
		}
		break
	}
	_, _ = full, extended
	if p.cur().Kind != tokIdent || p.cur().Quoted {
		return nil, p.errf("expected SHOW target")
	}
	kw := upper(p.cur().Text)

	switch kw {
	case "PROFILE":
		p.advance()
		if err := p.parseShowProfile(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "PROFILES":
		p.advance()
		return &Statement{Kind: "show"}, nil
	case "ENGINE":
		p.advance()
		if err := p.parseShowEngine(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "ENGINES":
		p.advance()
		return &Statement{Kind: "show"}, nil
	case "STORAGE":
		p.advance()
		if err := p.expectKW("ENGINES"); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "BINARY":
		p.advance()
		if p.acceptKW("LOGS") {
			return &Statement{Kind: "show"}, nil
		}
		if p.acceptKW("LOG") {
			if err := p.expectKW("STATUS"); err != nil {
				return nil, err
			}
			return &Statement{Kind: "show"}, nil
		}
		return nil, p.errf("expected LOGS or LOG STATUS after SHOW BINARY")
	case "BINLOG":
		p.advance()
		if err := p.expectKW("EVENTS"); err != nil {
			return nil, err
		}
		if err := p.parseShowBinlogEvents(false); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "RELAYLOG":
		p.advance()
		if err := p.expectKW("EVENTS"); err != nil {
			return nil, err
		}
		if err := p.parseShowBinlogEvents(true); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "CHARACTER":
		p.advance()
		if err := p.expectKW("SET"); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "CHARSET":
		p.advance()
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "COLLATION":
		p.advance()
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "CREATE":
		p.advance()
		if err := p.parseShowCreate(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "TABLESPACES":
		p.advance()
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "DATABASES", "SCHEMAS":
		p.advance()
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "ERRORS", "WARNINGS":
		p.advance()
		if err := p.parseShowLimit(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "EVENTS":
		p.advance()
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "FUNCTION", "PROCEDURE":
		p.advance()
		if p.acceptKW("CODE") {
			if _, err := p.parseQualifiedName(false); err != nil {
				return nil, err
			}
			return &Statement{Kind: "show"}, nil
		}
		if p.acceptKW("STATUS") {
			if err := p.parseShowLikeWhere(); err != nil {
				return nil, err
			}
			return &Statement{Kind: "show"}, nil
		}
		return nil, p.errf("expected CODE or STATUS after SHOW %s", kw)
	case "GRANTS":
		p.advance()
		if p.acceptKW("FOR") {
			for {
				if _, err := p.parseUserSpec(); err != nil {
					return nil, err
				}
				if !p.acceptSym(",") {
					break
				}
			}
			if p.acceptKW("USING") {
				for {
					if _, err := p.parseUserSpec(); err != nil {
						return nil, err
					}
					if !p.acceptSym(",") {
						break
					}
				}
			}
		}
		return &Statement{Kind: "show"}, nil
	case "INDEX", "INDEXES", "KEYS":
		p.advance()
		if !p.acceptKW("FROM") && !p.acceptKW("IN") {
			return nil, p.errf("expected FROM or IN after SHOW %s", kw)
		}
		if _, err := p.parseTableNameParts(); err != nil {
			return nil, err
		}
		if p.acceptKW("FROM") || p.acceptKW("IN") {
			if _, err := p.parseTableNameParts(); err != nil {
				return nil, err
			}
		}
		if p.acceptKW("WHERE") {
			if _, err := p.parseExpr(); err != nil {
				return nil, err
			}
		}
		return &Statement{Kind: "show"}, nil
	case "COLUMNS", "FIELDS":
		p.advance()
		if !p.acceptKW("FROM") && !p.acceptKW("IN") {
			return nil, p.errf("expected FROM or IN after SHOW %s", kw)
		}
		if _, err := p.parseTableNameParts(); err != nil {
			return nil, err
		}
		if p.acceptKW("FROM") || p.acceptKW("IN") {
			if _, err := p.parseTableNameParts(); err != nil {
				return nil, err
			}
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "TABLES":
		p.advance()
		if p.acceptKW("FROM") || p.acceptKW("IN") {
			if _, err := p.parseTableNameParts(); err != nil {
				return nil, err
			}
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "MASTER":
		p.advance()
		if !p.acceptKW("STATUS") && !p.acceptKW("LOGS") {
			return nil, p.errf("expected STATUS after SHOW MASTER")
		}
		return &Statement{Kind: "show"}, nil
	case "SLAVE":
		p.advance()
		if p.acceptKW("HOSTS") {
			return &Statement{Kind: "show"}, nil
		}
		if p.acceptKW("STATUS") {
			if p.acceptKW("FOR") {
				if err := p.expectKW("CHANNEL"); err != nil {
					return nil, err
				}
				if _, err := p.parseString(); err != nil {
					return nil, err
				}
			}
			return &Statement{Kind: "show"}, nil
		}
		return nil, p.errf("expected HOSTS or STATUS after SHOW SLAVE")
	case "REPLICA":
		p.advance()
		if err := p.expectKW("STATUS"); err != nil {
			return nil, err
		}
		if p.acceptKW("FOR") {
			if err := p.expectKW("CHANNEL"); err != nil {
				return nil, err
			}
			if _, err := p.parseString(); err != nil {
				return nil, err
			}
		}
		return &Statement{Kind: "show"}, nil
	case "REPLICATION":
		p.advance()
		if err := p.expectKW("CHANNELS"); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "REPLICAS":
		p.advance()
		return &Statement{Kind: "show"}, nil
	case "OPEN":
		p.advance()
		if err := p.expectKW("TABLES"); err != nil {
			return nil, err
		}
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "PLUGINS", "PRIVILEGES", "PROCESSLIST":
		p.advance()
		return &Statement{Kind: "show"}, nil
	case "STATUS", "VARIABLES":
		p.advance()
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "GLOBAL", "SESSION":
		p.advance()
		// SHOW GLOBAL variables/status or SHOW GLOBAL <custom var>
		if p.cur().Kind == tokIdent {
			p.advance()
		} else {
			return nil, p.errf("expected SHOW GLOBAL/SESSION target")
		}
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "TABLE":
		p.advance()
		if err := p.expectKW("STATUS"); err != nil {
			return nil, err
		}
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "TRIGGERS":
		p.advance()
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "UNRESOLVED":
		p.advance()
		if err := p.expectKW("TRANSACTIONS"); err != nil {
			return nil, err
		}
		if p.acceptKW("FOR") {
			if _, err := p.expectAnyIdent(); err != nil {
				return nil, err
			}
		}
		return &Statement{Kind: "show"}, nil
	case "TRANSACTION":
		p.advance()
		if err := p.expectKW("STATUS"); err != nil {
			return nil, err
		}
		p.acceptKW("FOR")
		if p.cur().Kind == tokString || p.cur().Kind == tokIdent {
			p.advance()
		} else {
			return nil, p.errf("expected transaction status target")
		}
		return &Statement{Kind: "show"}, nil
	case "VITESS_MIGRATIONS":
		p.advance()
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "VITESS_MIGRATION":
		p.advance()
		if _, err := p.parseString(); err != nil {
			return nil, err
		}
		if p.acceptKW("LOGS") {
			return &Statement{Kind: "show"}, nil
		}
		return nil, p.errf("expected LOGS after SHOW VITESS_MIGRATION '<uuid>'")
	case "VITESS_THROTTLER":
		p.advance()
		if err := p.expectKW("STATUS"); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "VITESS_METADATA":
		p.advance()
		if p.cur().Kind == tokIdent {
			p.advance()
		}
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "VITESS_KEYSPACES", "VITESS_REPLICATION_STATUS", "VITESS_SHARDS", "VITESS_TABLETS", "VITESS_THROTTLED_APPS":
		p.advance()
		if err := p.parseShowFromDB(); err != nil {
			return nil, err
		}
		if err := p.parseShowLikeWhere(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "show"}, nil
	case "VSCHEMA":
		p.advance()
		if p.cur().Kind != tokIdent {
			return nil, p.errf("expected TABLES, KEYSPACES, or VINDEXES after SHOW VSCHEMA")
		}
		p.advance()
		if p.acceptKW("FROM") || p.acceptKW("ON") {
			if _, err := p.parseTableNameParts(); err != nil {
				return nil, err
			}
		}
		return &Statement{Kind: "show"}, nil
	default:
		return nil, p.errf("unsupported SHOW target %q", kw)
	}
}

func (p *parser) parseShowProfile() error {
	if !p.isKW("FOR") && !p.isKW("LIMIT") && p.cur().Kind != tokEOF && !p.isSym(";") {
		for {
			t := p.cur()
			if t.Kind != tokIdent || t.Quoted {
				return p.errf("invalid SHOW PROFILE type %q", t.Text)
			}
			first := upper(p.advance().Text)
			word := first
			if first == "BLOCK" || first == "CONTEXT" || first == "PAGE" {
				if p.cur().Kind != tokIdent || p.cur().Quoted {
					return p.errf("invalid SHOW PROFILE type %q", first)
				}
				word = first + " " + upper(p.advance().Text)
			}
			if _, ok := profileTypes[word]; !ok {
				return p.errf("invalid SHOW PROFILE type %q", word)
			}
			if p.acceptSym(",") {
				continue
			}
			break
		}
	}
	if p.acceptKW("FOR") {
		if err := p.expectKW("QUERY"); err != nil {
			return err
		}
		if _, err := p.expectNonNegIntToken(); err != nil {
			return err
		}
	}
	if p.acceptKW("LIMIT") {
		if _, err := p.expectNonNegIntToken(); err != nil {
			return err
		}
		if p.acceptSym(",") {
			if _, err := p.expectNonNegIntToken(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *parser) parseShowEngine() error {
	// Engine name can be a non-reserved word, backtick identifier, or string.
	t := p.cur()
	if t.Kind == tokString {
		p.advance()
	} else if t.Kind == tokIdent {
		if !t.Quoted && strings.EqualFold(t.Text, "SELECT") {
			return p.errf("invalid engine name %q", t.Text)
		}
		p.advance()
	} else {
		return p.errf("expected engine name after SHOW ENGINE")
	}
	t = p.cur()
	if t.Kind != tokIdent || t.Quoted {
		return p.errf("expected STATUS, MUTEX, or LOGS after SHOW ENGINE <name>")
	}
	typ := upper(p.advance().Text)
	if typ != "STATUS" && typ != "MUTEX" && typ != "LOGS" {
		return p.errf("expected STATUS, MUTEX, or LOGS after SHOW ENGINE <name>")
	}
	return nil
}

func (p *parser) parseShowBinlogEvents(relay bool) error {
	for {
		switch {
		case p.acceptKW("IN"):
			if _, err := p.parseString(); err != nil {
				return err
			}
		case p.acceptKW("FROM"):
			if _, err := p.expectNonNegIntToken(); err != nil {
				return err
			}
		case p.acceptKW("LIMIT"):
			if _, err := p.expectNonNegIntToken(); err != nil {
				return err
			}
			if p.acceptSym(",") {
				if _, err := p.expectNonNegIntToken(); err != nil {
					return err
				}
			}
		case relay && p.acceptKW("FOR"):
			if err := p.expectKW("CHANNEL"); err != nil {
				return err
			}
			if _, err := p.parseString(); err != nil {
				return err
			}
		default:
			return nil
		}
	}
}

func (p *parser) parseShowCreate() error {
	if p.cur().Kind != tokIdent {
		return p.errf("expected object type after SHOW CREATE")
	}
	obj := upper(p.advance().Text)
	switch obj {
	case "TABLE", "VIEW":
		if _, err := p.parseQualifiedName(false); err != nil {
			return err
		}
	case "DATABASE", "SCHEMA", "PROCEDURE", "FUNCTION", "TRIGGER", "EVENT", "TABLESPACE", "SERVER":
		if _, err := p.parseQualifiedName(false); err != nil {
			return err
		}
	case "USER":
		if _, err := p.parseUserSpec(); err != nil {
			return err
		}
	default:
		return p.errf("unsupported SHOW CREATE object %q", obj)
	}
	return nil
}

func (p *parser) parseShowLikeWhere() error {
	if p.acceptKW("LIKE") {
		if _, err := p.parseString(); err != nil {
			return err
		}
		return nil
	}
	if p.acceptKW("WHERE") {
		if _, err := p.parseExpr(); err != nil {
			return err
		}
		return nil
	}
	return nil
}

func (p *parser) parseShowFromDB() error {
	if p.acceptKW("FROM") || p.acceptKW("IN") {
		if _, err := p.parseTableNameParts(); err != nil {
			return err
		}
	}
	return nil
}

func (p *parser) parseShowLimit() error {
	if p.acceptKW("LIMIT") {
		if _, err := p.expectNonNegIntToken(); err != nil {
			return err
		}
		if p.acceptSym(",") {
			if _, err := p.expectNonNegIntToken(); err != nil {
				return err
			}
		}
	}
	return nil
}

// ---- SET ----

func (p *parser) parseSetStmt() (*Statement, error) {
	p.advance() // SET
	if p.cur().Kind == tokEOF || p.isSym(";") {
		return nil, p.errf("SET requires an option")
	}
	for {
		if err := p.parseSetItem(); err != nil {
			return nil, err
		}
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return &Statement{Kind: "set"}, nil
}

func (p *parser) parseSetItem() error {
	scope := ""
	if p.isAnyKW("GLOBAL", "SESSION", "LOCAL", "PERSIST", "PERSIST_ONLY") {
		// Only treat as a scope modifier if something follows that can be a target.
		nxt := p.peek(1)
		if nxt.Kind != tokEOF && !(nxt.Kind == tokSymbol && (nxt.Text == "=" || nxt.Text == ":=" || nxt.Text == ",")) {
			scope = upper(p.advance().Text)
		}
	}
	switch {
	case p.acceptKW("NAMES"):
		if _, err := p.parseIdentOrString(); err != nil {
			return err
		}
		if p.acceptKW("COLLATE") {
			if _, err := p.parseIdentOrString(); err != nil {
				return err
			}
		}
		return nil
	case p.acceptKW("CHARACTER"):
		if err := p.expectKW("SET"); err != nil {
			return err
		}
		if _, err := p.parseIdentOrString(); err != nil {
			return err
		}
		return nil
	case p.acceptKW("CHARSET"):
		if _, err := p.parseIdentOrString(); err != nil {
			return err
		}
		return nil
	case p.acceptKW("TRANSACTION"):
		return p.parseTransactionCharacteristics()
	case p.isKW("RESOURCE") && p.peek(1).Kind == tokIdent && strings.EqualFold(p.peek(1).Text, "GROUP"):
		p.advance()
		p.advance()
		for p.cur().Kind != tokEOF && !p.isSym(";") {
			p.advance()
		}
		return nil
	}
	// Variable assignment.
	t := p.cur()
	switch t.Kind {
	case tokSystemVar, tokUserVar:
		p.advance()
	case tokIdent:
		// allow any variable identifier (non-reserved words, or unusual system vars)
		p.advance()
		if p.acceptSym(".") {
			if p.cur().Kind != tokIdent {
				return p.errf("expected identifier after '.'")
			}
			p.advance()
		}
	default:
		return p.errf("expected SET variable")
	}
	_ = scope
	if !p.acceptSym("=") && !p.acceptSym(":=") {
		return p.errf("expected '=' in SET")
	}
	// MySQL accepts bare ON/OFF as boolean literals in SET values.
	if p.isKW("ON") || p.isKW("OFF") {
		nxt := p.peek(1)
		if nxt.Kind == tokEOF || (nxt.Kind == tokSymbol && (nxt.Text == "," || nxt.Text == ";")) {
			p.advance()
			return nil
		}
	}
	if _, err := p.parseExpr(); err != nil {
		return err
	}
	return nil
}

func (p *parser) parseTransactionCharacteristics() error {
	first := true
	for {
		if !first {
			if !p.acceptSym(",") {
				return nil
			}
		}
		first = false
		switch {
		case p.acceptKW("ISOLATION"):
			if err := p.expectKW("LEVEL"); err != nil {
				return err
			}
			switch {
			case p.acceptKW("READ"):
				if !p.acceptKW("COMMITTED") && !p.acceptKW("UNCOMMITTED") {
					return p.errf("expected COMMITTED or UNCOMMITTED after READ")
				}
			case p.acceptKW("REPEATABLE"):
				if err := p.expectKW("READ"); err != nil {
					return err
				}
			case p.acceptKW("SERIALIZABLE"):
			default:
				return p.errf("expected isolation level")
			}
		case p.acceptKW("READ"):
			if !p.acceptKW("ONLY") && !p.acceptKW("WRITE") {
				return p.errf("expected ONLY or WRITE after READ")
			}
		default:
			return nil
		}
		// Continue only if a comma is followed by another characteristic keyword.
		if p.isSym(",") {
			nxt := p.peek(1)
			if nxt.Kind == tokIdent && (strings.EqualFold(nxt.Text, "ISOLATION") || strings.EqualFold(nxt.Text, "READ")) {
				continue
			}
		}
		return nil
	}
}

// ---- EXPLAIN / DESCRIBE / VEXPLAIN ----

func (p *parser) parseExplainStmt() (*Statement, error) {
	p.advance() // EXPLAIN
	unsupported := ""
	format := ""
	for {
		switch {
		case p.acceptKW("ANALYZE"):
			unsupported = "EXPLAIN ANALYZE outside v0 executor"
		case p.acceptKW("EXTENDED"), p.acceptKW("PARTITIONS"):
		case p.acceptKW("FORMAT"):
			p.acceptSym("=")
			v, err := p.parseIdentOrString()
			if err != nil {
				return nil, err
			}
			switch strings.ToLower(v) {
			case "traditional":
				format = "traditional"
			case "json", "tree":
				format = strings.ToLower(v)
			case "vitess":
				if unsupported == "" {
					unsupported = "EXPLAIN FORMAT=VITESS outside v0 executor"
				}
			default:
				return nil, p.errf("invalid EXPLAIN format %q", v)
			}
		case p.acceptKW("FOR"):
			if err := p.expectKW("CONNECTION"); err != nil {
				return nil, err
			}
			if _, err := p.expectNonNegIntToken(); err != nil {
				return nil, err
			}
			return &Statement{Kind: "explain_other"}, nil
		default:
			goto doneExplainOpts
		}
	}
doneExplainOpts:
	if p.isKW("SELECT") || p.isKW("WITH") || p.isKW("VALUES") || (p.isSym("(") && p.startsQueryExpr()) {
		q, err := p.parseQueryExpr()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: "explain", Explain: &Explain{Select: q, Format: format, Unsupported: unsupported}}, nil
	}
	if p.isAnyKW("INSERT", "UPDATE", "DELETE", "REPLACE") {
		if _, err := p.parseStatement(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "explain_other"}, nil
	}
	// Table description form: EXPLAIN table [column|'pattern']
	if _, err := p.parseTableNameParts(); err != nil {
		return nil, err
	}
	if p.cur().Kind == tokIdent || p.cur().Kind == tokString {
		p.advance()
	}
	return &Statement{Kind: "describe"}, nil
}

func (p *parser) parseDescribeStmt() (*Statement, error) {
	p.advance() // DESC / DESCRIBE
	if p.isKW("SELECT") || p.isKW("WITH") || p.isKW("VALUES") || (p.isSym("(") && p.startsQueryExpr()) {
		if _, err := p.parseQueryExpr(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "describe"}, nil
	}
	if _, err := p.parseTableNameParts(); err != nil {
		return nil, err
	}
	if p.cur().Kind == tokIdent || p.cur().Kind == tokString {
		p.advance()
	}
	return &Statement{Kind: "describe"}, nil
}

func (p *parser) parseVExplainStmt() (*Statement, error) {
	p.advance() // VEXPLAIN
	if p.cur().Kind == tokIdent && !p.isAnyKW("SELECT", "WITH", "VALUES", "INSERT", "UPDATE", "DELETE", "REPLACE") {
		p.advance()
	}
	if p.isKW("SELECT") || p.isKW("WITH") || p.isKW("VALUES") || (p.isSym("(") && p.startsQueryExpr()) {
		if _, err := p.parseQueryExpr(); err != nil {
			return nil, err
		}
	} else if p.isAnyKW("INSERT", "UPDATE", "DELETE", "REPLACE") {
		if _, err := p.parseStatement(); err != nil {
			return nil, err
		}
	} else {
		return nil, p.errf("expected query after VEXPLAIN")
	}
	return &Statement{Kind: "vexplain"}, nil
}

// ---- USE / transactions / admin ----

func (p *parser) parseUseStmt() (*Statement, error) {
	p.advance() // USE
	t := p.cur()
	if t.Kind == tokUserVar {
		p.advance()
		return &Statement{Kind: "use"}, nil
	}
	if t.Kind != tokIdent {
		return nil, p.errf("expected database name after USE")
	}
	p.advance()
	if p.cur().Kind == tokUserVar {
		p.advance()
		return &Statement{Kind: "use"}, nil
	}
	if p.acceptSym("@") {
		if p.cur().Kind != tokIdent {
			return nil, p.errf("expected identifier after '@' in USE")
		}
		p.advance()
	}
	return &Statement{Kind: "use"}, nil
}

func (p *parser) parseTransactionStmt() (*Statement, error) {
	switch {
	case p.acceptKW("START"):
		if p.acceptKW("REPLICA") || p.acceptKW("SLAVE") || p.acceptKW("GROUP_REPLICATION") {
			p.consumeRest()
			return &Statement{Kind: "replication"}, nil
		}
		if err := p.expectKW("TRANSACTION"); err != nil {
			return nil, err
		}
		for p.cur().Kind != tokEOF && !p.isSym(";") {
			if p.acceptKV("READ", "WRITE") || p.acceptKV("READ", "ONLY") {
				continue
			}
			if p.acceptKW("WITH") {
				if err := p.expectKW("CONSISTENT"); err != nil {
					return nil, err
				}
				if err := p.expectKW("SNAPSHOT"); err != nil {
					return nil, err
				}
				continue
			}
			if p.acceptSym(",") {
				continue
			}
			return nil, p.errf("unexpected START TRANSACTION option %q", p.cur().Text)
		}
		return &Statement{Kind: "transaction"}, nil
	case p.acceptKW("BEGIN"):
		p.acceptKW("WORK")
		return &Statement{Kind: "transaction"}, nil
	case p.acceptKW("COMMIT"):
		p.acceptKW("WORK")
		if p.acceptKW("AND") {
			p.acceptKW("NO")
			if err := p.expectKW("CHAIN"); err != nil {
				return nil, err
			}
		}
		if p.acceptKW("NO") {
			p.acceptKW("RELEASE")
		} else {
			p.acceptKW("RELEASE")
		}
		return &Statement{Kind: "transaction"}, nil
	case p.acceptKW("ROLLBACK"):
		p.acceptKW("WORK")
		if p.acceptKW("AND") {
			p.acceptKW("NO")
			if err := p.expectKW("CHAIN"); err != nil {
				return nil, err
			}
		}
		if p.acceptKW("NO") {
			p.acceptKW("RELEASE")
		} else {
			p.acceptKW("RELEASE")
		}
		if p.acceptKW("TO") {
			p.acceptKW("SAVEPOINT")
			if _, err := p.expectAnyIdent(); err != nil {
				return nil, err
			}
		}
		return &Statement{Kind: "transaction"}, nil
	case p.acceptKW("SAVEPOINT"):
		if _, err := p.expectAnyIdent(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "transaction"}, nil
	case p.acceptKW("RELEASE"):
		if err := p.expectKW("SAVEPOINT"); err != nil {
			return nil, err
		}
		if _, err := p.expectAnyIdent(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "transaction"}, nil
	}
	return nil, p.errf("unexpected transaction statement")
}

func (p *parser) acceptKV(a, b string) bool {
	save := p.pos
	if p.acceptKW(a) && p.acceptKW(b) {
		return true
	}
	p.pos = save
	return false
}

func (p *parser) parseFlushStmt() (*Statement, error) {
	p.advance() // FLUSH
	p.acceptKW("NO_WRITE_TO_BINLOG")
	p.acceptKW("LOCAL")
	for {
		if err := p.parseFlushItem(); err != nil {
			return nil, err
		}
		if p.acceptSym(",") {
			continue
		}
		break
	}
	return &Statement{Kind: "flush"}, nil
}

func (p *parser) parseFlushItem() error {
	if p.acceptKW("TABLES") {
		// Optional table list, then WITH READ LOCK or FOR EXPORT.
		for {
			if p.isFlushClauseStart() || p.cur().Kind != tokIdent {
				break
			}
			if _, err := p.parseTableNameParts(); err != nil {
				return err
			}
			if p.isSym(",") {
				nxt := p.peek(1)
				if nxt.Kind == tokIdent && !p.isFlushItemKeywordAt(p.pos+1) {
					p.advance()
					continue
				}
			}
			break
		}
		if p.acceptKW("WITH") {
			if err := p.expectKW("READ"); err != nil {
				return err
			}
			if err := p.expectKW("LOCK"); err != nil {
				return err
			}
		} else if p.acceptKW("FOR") {
			if err := p.expectKW("EXPORT"); err != nil {
				return err
			}
		}
		return nil
	}
	if p.isAnyKW("BINARY", "ENGINE", "ERROR", "GENERAL", "SLOW", "RELAY") {
		kind := upper(p.advance().Text)
		if err := p.expectKW("LOGS"); err != nil {
			return err
		}
		if kind == "RELAY" && p.acceptKW("FOR") {
			if err := p.expectKW("CHANNEL"); err != nil {
				return err
			}
			if p.cur().Kind != tokString {
				return p.errf("FLUSH RELAY LOGS FOR CHANNEL requires a string literal")
			}
			p.advance()
		}
		return nil
	}
	if p.isAnyKW("HOSTS", "LOGS", "PRIVILEGES", "OPTIMIZER_COSTS", "STATUS", "USER_RESOURCES") {
		p.advance()
		return nil
	}
	return p.errf("unsupported FLUSH item")
}

func (p *parser) isFlushClauseStart() bool {
	if p.cur().Kind != tokIdent || p.cur().Quoted {
		return false
	}
	return p.isAnyKW("WITH", "FOR")
}

func (p *parser) isFlushItemKeywordAt(idx int) bool {
	if idx >= len(p.toks) {
		return false
	}
	t := p.toks[idx]
	if t.Kind != tokIdent || t.Quoted {
		return false
	}
	switch upper(t.Text) {
	case "TABLES", "BINARY", "ENGINE", "ERROR", "GENERAL", "SLOW", "RELAY", "HOSTS", "LOGS", "PRIVILEGES", "OPTIMIZER_COSTS", "STATUS", "USER_RESOURCES":
		return true
	}
	return false
}

func (p *parser) parseTableAdminStmt() (*Statement, error) {
	p.advance() // ANALYZE / CHECK / OPTIMIZE / REPAIR / CHECKSUM
	p.acceptKW("NO_WRITE_TO_BINLOG")
	p.acceptKW("LOCAL")
	p.acceptKW("TABLE")
	for {
		if _, err := p.parseTableNameParts(); err != nil {
			return nil, err
		}
		if !p.acceptSym(",") {
			break
		}
	}
	// Options (QUICK, FAST, MEDIUM, EXTENDED, CHANGED, FOR UPGRADE, PARTITION (...), etc.)
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		if p.isSym("(") {
			p.advance()
			if err := p.consumeBalancedParens(true); err != nil {
				return nil, err
			}
			continue
		}
		p.advance()
	}
	return &Statement{Kind: "table_admin"}, nil
}

func (p *parser) parseLockStmt() (*Statement, error) {
	if p.acceptKW("UNLOCK") {
		if err := p.expectKW("TABLES"); err != nil {
			return nil, err
		}
		return &Statement{Kind: "unlock"}, nil
	}
	p.advance() // LOCK
	if !p.acceptKW("TABLES") && !p.acceptKW("TABLE") {
		return nil, p.errf("expected TABLES after LOCK")
	}
	for {
		if _, err := p.parseTableNameParts(); err != nil {
			return nil, err
		}
		if p.acceptKW("AS") {
			if _, err := p.parseAliasName(); err != nil {
				return nil, err
			}
		}
		p.acceptKW("LOW_PRIORITY")
		if p.acceptKW("READ") {
			p.acceptKW("LOCAL")
		} else if p.acceptKW("WRITE") {
			// ok
		} else {
			return nil, p.errf("expected READ or WRITE in LOCK TABLES")
		}
		if !p.acceptSym(",") {
			break
		}
	}
	return &Statement{Kind: "lock"}, nil
}

func (p *parser) parseCallStmt() (*Statement, error) {
	p.advance() // CALL
	if _, err := p.parseQualifiedName(false); err != nil {
		return nil, err
	}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	if !p.isSym(")") {
		for {
			if _, err := p.parseExpr(); err != nil {
				return nil, err
			}
			if !p.acceptSym(",") {
				break
			}
		}
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return &Statement{Kind: "call"}, nil
}

func (p *parser) parseDoStmt() (*Statement, error) {
	p.advance() // DO
	for {
		if _, err := p.parseExpr(); err != nil {
			return nil, err
		}
		if !p.acceptSym(",") {
			break
		}
	}
	return &Statement{Kind: "do"}, nil
}

func (p *parser) parseExecuteStmt() (*Statement, error) {
	p.advance() // EXECUTE
	if _, err := p.expectAnyIdent(); err != nil {
		return nil, err
	}
	if p.acceptKW("USING") {
		for {
			if p.cur().Kind != tokUserVar {
				return nil, p.errf("EXECUTE USING requires user variables (@name)")
			}
			p.advance()
			if !p.acceptSym(",") {
				break
			}
		}
	}
	return &Statement{Kind: "execute"}, nil
}

func (p *parser) parsePrepareStmt() (*Statement, error) {
	p.advance() // PREPARE
	if _, err := p.expectAnyIdent(); err != nil {
		return nil, err
	}
	if err := p.expectKW("FROM"); err != nil {
		return nil, err
	}
	if p.cur().Kind != tokString && p.cur().Kind != tokUserVar {
		return nil, p.errf("PREPARE ... FROM requires a string literal or user variable")
	}
	p.advance()
	return &Statement{Kind: "prepare"}, nil
}

func (p *parser) parseDeallocateStmt() (*Statement, error) {
	p.advance() // DEALLOCATE
	p.acceptKW("PREPARE")
	if _, err := p.expectAnyIdent(); err != nil {
		return nil, err
	}
	return &Statement{Kind: "deallocate"}, nil
}

func (p *parser) parseKillStmt() (*Statement, error) {
	p.advance() // KILL
	p.acceptKW("CONNECTION")
	p.acceptKW("QUERY")
	if p.cur().Kind != tokNumber {
		return nil, p.errf("expected connection/query id in KILL")
	}
	p.advance()
	return &Statement{Kind: "kill"}, nil
}

func (p *parser) parsePurgeStmt() (*Statement, error) {
	p.advance() // PURGE
	if !p.acceptKW("BINARY") && !p.acceptKW("MASTER") {
		return nil, p.errf("expected BINARY or MASTER after PURGE")
	}
	if err := p.expectKW("LOGS"); err != nil {
		return nil, err
	}
	if p.acceptKW("TO") || p.acceptKW("BEFORE") {
		if _, err := p.parseString(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "purge"}, nil
	}
	return nil, p.errf("expected TO or BEFORE in PURGE LOGS")
}

func (p *parser) parseRevertStmt() (*Statement, error) {
	p.advance() // REVERT
	p.acceptKW("VITESS_MIGRATION")
	if _, err := p.parseString(); err != nil {
		return nil, err
	}
	return &Statement{Kind: "revert"}, nil
}

func (p *parser) parseStreamStmt() (*Statement, error) {
	p.advance() // STREAM / VSTREAM
	if err := p.expectSym("*"); err != nil {
		return nil, err
	}
	if err := p.expectKW("FROM"); err != nil {
		return nil, err
	}
	if _, err := p.parseTableNameParts(); err != nil {
		return nil, err
	}
	return &Statement{Kind: "stream"}, nil
}

func (p *parser) parseLoadStmt() (*Statement, error) {
	p.advance() // LOAD
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		if p.isSym("(") {
			p.advance()
			if err := p.consumeBalancedParens(true); err != nil {
				return nil, err
			}
			continue
		}
		p.advance()
	}
	return &Statement{Kind: "load"}, nil
}

func (p *parser) parseResetStmt() (*Statement, error) {
	p.advance() // RESET
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		p.advance()
	}
	return &Statement{Kind: "reset"}, nil
}

func (p *parser) parseGrantStmt() (*Statement, error) {
	p.advance() // GRANT / REVOKE
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		if p.isSym("(") {
			p.advance()
			if err := p.consumeBalancedParens(true); err != nil {
				return nil, err
			}
			continue
		}
		p.advance()
	}
	return &Statement{Kind: "grant"}, nil
}
