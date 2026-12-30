package query

import "strings"

func (p *parser) parseAlterStmt() (*Statement, error) {
	p.advance() // ALTER
	switch {
	case p.acceptKW("TABLE"):
		p.acceptKW("ONLINE")
		p.acceptKW("OFFLINE")
		p.acceptKW("IGNORE")
		if err := p.parseAlterTable(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "alter_table"}, nil
	case p.acceptKW("DATABASE") || p.acceptKW("SCHEMA"):
		// Accept database/schema alteration clauses permissively; the valid corpus
		// includes several Vitess-tolerated option spellings.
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
		return &Statement{Kind: "alter_database"}, nil
	case p.isKW("VIEW") || p.isKW("ALGORITHM") || p.isKW("DEFINER") || p.isKW("SQL"):
		for {
			switch {
			case p.acceptKW("ALGORITHM"):
				p.acceptSym("=")
				if _, err := p.parseIdentOrString(); err != nil {
					return nil, err
				}
			case p.acceptKW("DEFINER"):
				p.acceptSym("=")
				if _, err := p.parseUserSpec(); err != nil {
					return nil, err
				}
			case p.acceptKW("SQL"):
				if err := p.expectKW("SECURITY"); err != nil {
					return nil, err
				}
				p.acceptSym("=")
				if _, err := p.parseIdentOrString(); err != nil {
					return nil, err
				}
			default:
				goto doneAlterViewOpts
			}
		}
	doneAlterViewOpts:
		if err := p.expectKW("VIEW"); err != nil {
			return nil, err
		}
		if err := p.parseAlterView(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "alter_view"}, nil
	case p.acceptKW("VSCHEMA"):
		if err := p.parseAlterVschema(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "alter_vschema"}, nil
	case p.acceptKW("VITESS_MIGRATION"):
		if err := p.parseAlterVitessMigration(); err != nil {
			return nil, err
		}
		return &Statement{Kind: "alter_vitess_migration"}, nil
	default:
		// Other ALTER objects (USER, EVENT, PROCEDURE, FUNCTION, TABLESPACE, ...).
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
		return &Statement{Kind: "alter_other"}, nil
	}
}

func (p *parser) parseAlterView() error {
	if _, err := p.parseQualifiedName(false); err != nil {
		return err
	}
	if p.acceptSym("(") {
		if !p.isSym(")") {
			for {
				if _, err := p.parseAliasName(); err != nil {
					return err
				}
				if !p.acceptSym(",") {
					break
				}
			}
		}
		if err := p.expectSym(")"); err != nil {
			return err
		}
	}
	if err := p.expectKW("AS"); err != nil {
		return err
	}
	if _, err := p.parseQueryExpr(); err != nil {
		return err
	}
	if p.acceptKW("WITH") {
		p.acceptKW("CASCADED")
		p.acceptKW("LOCAL")
		if err := p.expectKW("CHECK"); err != nil {
			return err
		}
		if err := p.expectKW("OPTION"); err != nil {
			return err
		}
	}
	return nil
}

func (p *parser) parseAlterVschema() error {
	switch {
	case p.acceptKW("CREATE"):
		if err := p.expectKW("VINDEX"); err != nil {
			return err
		}
		if _, err := p.parseQualifiedName(false); err != nil {
			return err
		}
		if err := p.expectKW("USING"); err != nil {
			return err
		}
		if _, err := p.parseIdentOrString(); err != nil {
			return err
		}
		if p.acceptKW("WITH") {
			if err := p.parseVschemaParams(); err != nil {
				return err
			}
		}
		return nil
	case p.acceptKW("DROP"):
		if !p.acceptKW("VINDEX") && !p.acceptKW("TABLE") {
			return p.errf("expected VINDEX or TABLE after ALTER VSCHEMA DROP")
		}
		if _, err := p.parseQualifiedName(false); err != nil {
			return err
		}
		return nil
	case p.acceptKW("ADD"):
		if !p.acceptKW("TABLE") && !p.acceptKW("SEQUENCE") {
			return p.errf("expected TABLE or SEQUENCE after ALTER VSCHEMA ADD")
		}
		if _, err := p.parseQualifiedName(false); err != nil {
			return err
		}
		return nil
	case p.acceptKW("ON"):
		if _, err := p.parseQualifiedName(false); err != nil {
			return err
		}
		switch {
		case p.acceptKW("ADD"):
			if p.acceptKW("AUTO_INCREMENT") {
				if _, err := p.expectIdent(); err != nil {
					return err
				}
				if err := p.expectKW("USING"); err != nil {
					return err
				}
				if _, err := p.parseIdentOrString(); err != nil {
					return err
				}
				return nil
			}
			if err := p.expectKW("VINDEX"); err != nil {
				return err
			}
			if _, err := p.parseIdentOrString(); err != nil {
				return err
			}
			if err := p.expectSym("("); err != nil {
				return err
			}
			for {
				if _, err := p.parseIdentOrString(); err != nil {
					return err
				}
				if !p.acceptSym(",") {
					break
				}
			}
			if err := p.expectSym(")"); err != nil {
				return err
			}
			if p.acceptKW("USING") {
				if _, err := p.parseIdentOrString(); err != nil {
					return err
				}
			}
			if p.acceptKW("WITH") {
				if err := p.parseVschemaParams(); err != nil {
					return err
				}
			}
			return nil
		case p.acceptKW("DROP"):
			if err := p.expectKW("VINDEX"); err != nil {
				return err
			}
			if _, err := p.parseIdentOrString(); err != nil {
				return err
			}
			return nil
		default:
			return p.errf("expected ADD or DROP after ALTER VSCHEMA ON <table>")
		}
	default:
		return p.errf("unexpected ALTER VSCHEMA form")
	}
}

func (p *parser) parseVschemaParams() error {
	for {
		if _, err := p.expectAnyIdent(); err != nil {
			return err
		}
		if p.acceptSym("=") {
			t := p.cur()
			if t.Kind == tokNumber || t.Kind == tokString || t.Kind == tokIdent {
				p.advance()
			} else {
				return p.errf("expected VSchema parameter value")
			}
		}
		if !p.acceptSym(",") {
			break
		}
	}
	return nil
}

func (p *parser) parseAlterVitessMigration() error {
	targetFirst := ""
	if p.cur().Kind == tokString {
		targetFirst = p.advance().Text
	}
	cmdTok := p.cur()
	if cmdTok.Kind != tokIdent {
		return p.errf("expected ALTER VITESS_MIGRATION command")
	}
	cmd := upper(p.advance().Text)
	if targetFirst != "" {
		switch cmd {
		case "RETRY", "CLEANUP", "CANCEL", "UNTHROTTLE", "FORCE_CUTOVER":
			// no further arguments for these target-qualified commands (cleanup may
			// also be target-less; UUID form accepts no extra)
		case "LAUNCH", "COMPLETE":
			if p.acceptKW("VITESS_SHARDS") {
				if _, err := p.parseString(); err != nil {
					return err
				}
			}
		case "POSTPONE":
			if err := p.expectKW("COMPLETE"); err != nil {
				return err
			}
		case "CUTOVER_THRESHOLD":
			if _, err := p.parseString(); err != nil {
				return err
			}
		case "THROTTLE":
			if err := p.parseThrottleOptions(); err != nil {
				return err
			}
		default:
			return p.errf("unknown ALTER VITESS_MIGRATION command %q", cmd)
		}
		return p.ensureMigrationEnd()
	}
	// Target-less command form.
	switch cmd {
	case "POSTPONE":
		if err := p.expectKW("COMPLETE"); err != nil {
			return err
		}
		if err := p.parseMigrationTarget(); err != nil {
			return err
		}
	case "CLEANUP", "LAUNCH", "COMPLETE", "CANCEL", "FORCE_CUTOVER", "THROTTLE", "UNTHROTTLE":
		if err := p.parseMigrationTarget(); err != nil {
			return err
		}
		if cmd == "THROTTLE" {
			if err := p.parseThrottleOptions(); err != nil {
				return err
			}
		}
	default:
		return p.errf("unknown ALTER VITESS_MIGRATION command %q", cmd)
	}
	return p.ensureMigrationEnd()
}

func (p *parser) ensureMigrationEnd() error {
	if p.cur().Kind != tokEOF && !p.isSym(";") {
		return p.errf("unexpected token %q in ALTER VITESS_MIGRATION", p.cur().Text)
	}
	return nil
}

func (p *parser) parseMigrationTarget() error {
	if p.acceptKW("ALL") {
		return nil
	}
	if p.acceptKW("CONTEXT") {
		s, err := p.parseString()
		if err != nil {
			return err
		}
		if s == "" {
			return p.errf("VITESS_MIGRATION context must not be empty")
		}
		return nil
	}
	return p.errf("expected ALL or CONTEXT after ALTER VITESS_MIGRATION command")
}

func (p *parser) parseThrottleOptions() error {
	for {
		switch {
		case p.acceptKW("EXPIRE"):
			if _, err := p.parseString(); err != nil {
				return err
			}
		case p.acceptKW("RATIO"):
			if p.cur().Kind != tokNumber {
				return p.errf("expected numeric ratio")
			}
			p.advance()
		default:
			return nil
		}
	}
}

// ---- ALTER TABLE ----

var alterSpecStartWords = map[string]bool{
	"ADD": true, "DROP": true, "ALTER": true, "CHANGE": true, "MODIFY": true, "RENAME": true,
	"CONVERT": true, "CHARACTER": true, "COLLATE": true, "DEFAULT": true, "COMMENT": true,
	"AUTO_INCREMENT": true, "ALGORITHM": true, "LOCK": true, "ORDER": true, "ENABLE": true,
	"DISABLE": true, "DISCARD": true, "IMPORT": true, "FORCE": true, "TRUNCATE": true,
	"COALESCE": true, "EXCHANGE": true, "ANALYZE": true, "CHECK": true, "OPTIMIZE": true,
	"REBUILD": true, "REPAIR": true, "REMOVE": true, "UPGRADE": true, "PARTITION": true,
	"REORGANIZE": true, "WITH": true, "WITHOUT": true, "ENGINE": true, "ROW_FORMAT": true,
	"DATA": true, "INDEX": true,
}

func (p *parser) isAlterSpecStart() bool {
	t := p.cur()
	if t.Kind != tokIdent || t.Quoted {
		return false
	}
	return alterSpecStartWords[upper(t.Text)]
}

type alterSpecInfo struct {
	partitionOp bool
	neutral     bool // algorithm/lock options may accompany a partition operation
}

func (p *parser) parseAlterTable() error {
	if _, err := p.parseTableNameParts(); err != nil {
		return err
	}
	partitionOps := 0
	nonPartitionOther := false
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		info, err := p.parseAlterTableSpec()
		if err != nil {
			return err
		}
		if info.partitionOp {
			partitionOps++
		} else if !info.neutral {
			nonPartitionOther = true
		}
		if p.acceptSym(",") {
			continue
		}
		break
	}
	if partitionOps > 1 {
		return p.errf("multiple partition operations are not allowed in a single ALTER TABLE")
	}
	if partitionOps > 0 && nonPartitionOther {
		return p.errf("partition operations cannot be combined with other ALTER TABLE specifications")
	}
	// Any remaining unknown tokens are tolerated (Vitess drops unknown trailing words),
	// unless they are stray commas/symbols.
	for p.cur().Kind != tokEOF && !p.isSym(";") {
		p.advance()
	}
	return nil
}

func (p *parser) parseAlterTableSpec() (alterSpecInfo, error) {
	info := alterSpecInfo{}
	switch {
	case p.acceptKW("ADD"):
		// ADD PARTITION
		if p.isKW("PARTITION") {
			p.advance()
			if p.acceptSym("(") {
				if err := p.consumeBalancedParens(true); err != nil {
					return info, err
				}
			}
			info.partitionOp = true
			return info, nil
		}
		// ADD PARTITIONS n (rare)
		if p.acceptKW("PARTITIONS") {
			if _, err := p.expectNonNegIntToken(); err != nil {
				return info, err
			}
			info.partitionOp = true
			return info, nil
		}
		// ADD columns / constraints / indexes
		hadColumn := p.acceptKW("COLUMN")
		if hadColumn && p.acceptSym("(") {
			if !p.isSym(")") {
				for {
					if _, err := p.parseColumnDef(); err != nil {
						return info, err
					}
					if !p.acceptSym(",") {
						break
					}
				}
			}
			if err := p.expectSym(")"); err != nil {
				return info, err
			}
			return info, nil
		}
		if p.isTableConstraintStart() {
			dummy := &CreateTable{}
			if err := p.parseTableConstraint(dummy); err != nil {
				return info, err
			}
			return info, nil
		}
		cd, err := p.parseColumnDef()
		if err != nil {
			return info, err
		}
		_ = cd
		if err := p.parseFirstAfter(); err != nil {
			return info, err
		}
		return info, nil
	case p.acceptKW("DROP"):
		if p.acceptKW("PARTITION") {
			if err := p.parsePartitionNameList(); err != nil {
				return info, err
			}
			info.partitionOp = true
			return info, nil
		}
		if p.acceptKW("FOREIGN") {
			if err := p.expectKW("KEY"); err != nil {
				return info, err
			}
			if _, err := p.expectIdent(); err != nil {
				return info, err
			}
			return info, nil
		}
		if p.acceptKW("PRIMARY") {
			if err := p.expectKW("KEY"); err != nil {
				return info, err
			}
			return info, nil
		}
		if p.acceptKW("INDEX") || p.acceptKW("KEY") {
			if _, err := p.expectIdent(); err != nil {
				return info, err
			}
			return info, nil
		}
		if p.acceptKW("CHECK") || p.acceptKW("CONSTRAINT") {
			if _, err := p.expectIdent(); err != nil {
				return info, err
			}
			return info, nil
		}
		p.acceptKW("COLUMN")
		if _, err := p.expectIdent(); err != nil {
			return info, err
		}
		if !p.acceptKW("RESTRICT") {
			p.acceptKW("CASCADE")
		}
		return info, nil
	case p.acceptKW("CHANGE"):
		p.acceptKW("COLUMN")
		if _, err := p.expectIdent(); err != nil { // old name
			return info, err
		}
		if _, err := p.parseColumnDef(); err != nil { // new name + type/attrs
			return info, err
		}
		if err := p.parseFirstAfter(); err != nil {
			return info, err
		}
		return info, nil
	case p.acceptKW("MODIFY"):
		p.acceptKW("COLUMN")
		if _, err := p.parseColumnDef(); err != nil {
			return info, err
		}
		if err := p.parseFirstAfter(); err != nil {
			return info, err
		}
		return info, nil
	case p.acceptKW("ALTER"):
		switch {
		case p.acceptKW("INDEX"):
			if _, err := p.expectAnyIdent(); err != nil {
				return info, err
			}
			if !p.acceptKW("VISIBLE") && !p.acceptKW("INVISIBLE") {
				return info, p.errf("expected VISIBLE or INVISIBLE after ALTER INDEX")
			}
			return info, nil
		case p.acceptKW("CHECK"):
			if _, err := p.expectAnyIdent(); err != nil {
				return info, err
			}
			if err := p.parseEnforced(); err != nil {
				return info, err
			}
			return info, nil
		default:
			p.acceptKW("COLUMN")
			if _, err := p.expectIdent(); err != nil {
				return info, err
			}
			if p.acceptKW("SET") {
				switch {
				case p.acceptKW("DEFAULT"):
					if _, err := p.parseExpr(); err != nil {
						return info, err
					}
				case p.acceptKW("NOT"):
					if err := p.expectKW("NULL"); err != nil {
						return info, err
					}
				case p.acceptKW("VISIBLE"):
				case p.acceptKW("INVISIBLE"):
				default:
					return info, p.errf("unsupported ALTER COLUMN SET option")
				}
			} else if p.acceptKW("DROP") {
				if !p.acceptKW("DEFAULT") && !p.acceptKW("NOT") {
					return info, p.errf("expected DEFAULT or NOT after ALTER COLUMN DROP")
				}
				if strings.EqualFold(p.toks[p.pos-1].Text, "NOT") {
					if err := p.expectKW("NULL"); err != nil {
						return info, err
					}
				}
			} else {
				return info, p.errf("expected SET or DROP in ALTER COLUMN")
			}
			return info, nil
		}
	case p.acceptKW("RENAME"):
		switch {
		case p.acceptKW("COLUMN"):
			if _, err := p.expectIdent(); err != nil {
				return info, err
			}
			if err := p.expectKW("TO"); err != nil {
				return info, err
			}
			if _, err := p.expectIdent(); err != nil {
				return info, err
			}
			return info, nil
		case p.acceptKW("INDEX") || p.acceptKW("KEY"):
			if _, err := p.expectIdent(); err != nil {
				return info, err
			}
			if err := p.expectKW("TO"); err != nil {
				return info, err
			}
			if _, err := p.expectIdent(); err != nil {
				return info, err
			}
			return info, nil
		default:
			p.acceptKW("TO")
			p.acceptKW("AS")
			if _, err := p.parseTableNameParts(); err != nil {
				return info, err
			}
			return info, nil
		}
	case p.acceptKW("CONVERT"):
		if err := p.expectKW("TO"); err != nil {
			return info, err
		}
		if err := p.expectKW("CHARACTER"); err != nil {
			return info, err
		}
		if err := p.expectKW("SET"); err != nil {
			return info, err
		}
		if _, err := p.parseCharsetValue(); err != nil {
			return info, err
		}
		if p.acceptKW("COLLATE") {
			p.acceptSym("=")
			if _, err := p.parseCharsetValue(); err != nil {
				return info, err
			}
		}
		return info, nil
	case p.acceptKW("CHARACTER"):
		if err := p.expectKW("SET"); err != nil {
			return info, err
		}
		p.acceptSym("=")
		if _, err := p.parseCharsetValue(); err != nil {
			return info, err
		}
		if p.acceptKW("COLLATE") {
			p.acceptSym("=")
			if _, err := p.parseCharsetValue(); err != nil {
				return info, err
			}
		}
		return info, nil
	case p.acceptKW("COLLATE"):
		p.acceptSym("=")
		if _, err := p.parseCharsetValue(); err != nil {
			return info, err
		}
		return info, nil
	case p.acceptKW("DEFAULT"):
		if p.acceptKW("CHARACTER") {
			if err := p.expectKW("SET"); err != nil {
				return info, err
			}
			p.acceptSym("=")
			if _, err := p.parseCharsetValue(); err != nil {
				return info, err
			}
		} else if p.acceptKW("CHARSET") || p.acceptKW("COLLATE") {
			p.acceptSym("=")
			if _, err := p.parseCharsetValue(); err != nil {
				return info, err
			}
		} else {
			return info, p.errf("expected CHARACTER SET, CHARSET, or COLLATE after DEFAULT")
		}
		return info, nil
	case p.acceptKW("COMMENT"):
		p.acceptSym("=")
		if _, err := p.parseString(); err != nil {
			return info, err
		}
		return info, nil
	case p.acceptKW("AUTO_INCREMENT"):
		p.acceptSym("=")
		if _, err := p.parseExpr(); err != nil {
			return info, err
		}
		return info, nil
	case p.acceptKW("ALGORITHM"):
		p.acceptSym("=")
		if _, err := p.parseIdentOrString(); err != nil {
			return info, err
		}
		info.neutral = true
		return info, nil
	case p.acceptKW("LOCK"):
		p.acceptSym("=")
		if _, err := p.parseIdentOrString(); err != nil {
			return info, err
		}
		info.neutral = true
		return info, nil
	case p.acceptKW("ORDER"):
		if err := p.expectKW("BY"); err != nil {
			return info, err
		}
		if _, err := p.parseOrderByList(); err != nil {
			return info, err
		}
		return info, nil
	case p.acceptKW("ENABLE") || p.acceptKW("DISABLE"):
		p.acceptKW("KEYS")
		return info, nil
	case p.acceptKW("FORCE"):
		return info, nil
	case p.acceptKW("DISCARD") || p.acceptKW("IMPORT"):
		if p.acceptKW("PARTITION") {
			info.partitionOp = true
			if !p.acceptKW("ALL") {
				for {
					if _, err := p.expectAnyIdent(); err != nil {
						return info, err
					}
					if !p.acceptSym(",") {
						break
					}
				}
			}
			p.acceptKW("TABLESPACE")
			return info, nil
		}
		p.acceptKW("TABLESPACE")
		return info, nil
	case p.acceptKW("TRUNCATE"):
		if p.acceptKW("PARTITION") {
			info.partitionOp = true
			for {
				if _, err := p.expectAnyIdent(); err != nil {
					return info, err
				}
				if !p.acceptSym(",") {
					break
				}
			}
			return info, nil
		}
		return info, nil
	case p.acceptKW("COALESCE"):
		if err := p.expectKW("PARTITION"); err != nil {
			return info, err
		}
		if _, err := p.expectNonNegIntToken(); err != nil {
			return info, err
		}
		info.partitionOp = true
		return info, nil
	case p.acceptKW("EXCHANGE"):
		if err := p.expectKW("PARTITION"); err != nil {
			return info, err
		}
		if _, err := p.expectAnyIdent(); err != nil {
			return info, err
		}
		if err := p.expectKW("WITH"); err != nil {
			return info, err
		}
		if err := p.expectKW("TABLE"); err != nil {
			return info, err
		}
		if _, err := p.parseTableNameParts(); err != nil {
			return info, err
		}
		if p.acceptKW("WITHOUT") || p.acceptKW("WITH") {
			if err := p.expectKW("VALIDATION"); err != nil {
				return info, err
			}
		}
		info.partitionOp = true
		return info, nil
	case p.isAnyKW("ANALYZE", "CHECK", "OPTIMIZE", "REBUILD", "REPAIR"):
		p.advance()
		if err := p.expectKW("PARTITION"); err != nil {
			return info, err
		}
		if !p.acceptKW("ALL") {
			for {
				if _, err := p.expectAnyIdent(); err != nil {
					return info, err
				}
				if !p.acceptSym(",") {
					break
				}
			}
		}
		info.partitionOp = true
		return info, nil
	case p.acceptKW("REMOVE") || p.acceptKW("UPGRADE"):
		if err := p.expectKW("PARTITIONING"); err != nil {
			return info, err
		}
		info.partitionOp = true
		return info, nil
	case p.acceptKW("REORGANIZE"):
		if err := p.expectKW("PARTITION"); err != nil {
			return info, err
		}
		for {
			if _, err := p.expectAnyIdent(); err != nil {
				return info, err
			}
			if !p.acceptSym(",") {
				break
			}
		}
		if err := p.expectKW("INTO"); err != nil {
			return info, err
		}
		if err := p.expectSym("("); err != nil {
			return info, err
		}
		if err := p.consumeBalancedParens(true); err != nil {
			return info, err
		}
		info.partitionOp = true
		return info, nil
	case p.acceptKW("PARTITION"):
		if err := p.expectKW("BY"); err != nil {
			return info, err
		}
		// Consume the rest of the partition definition.
		for p.cur().Kind != tokEOF && !p.isSym(";") {
			if p.isSym("(") {
				p.advance()
				if err := p.consumeBalancedParens(true); err != nil {
					return info, err
				}
				continue
			}
			if p.isSym(",") && p.peek(1).Kind == tokEOF {
				break
			}
			p.advance()
		}
		info.partitionOp = true
		return info, nil
	case p.acceptKW("WITH") || p.acceptKW("WITHOUT"):
		if strings.EqualFold(p.toks[p.pos-1].Text, "WITHOUT") {
			if err := p.expectKW("VALIDATION"); err != nil {
				return info, err
			}
		} else {
			if err := p.expectKW("VALIDATION"); err != nil {
				return info, err
			}
		}
		return info, nil
	case p.isKW("DATA") || p.isKW("INDEX"):
		p.advance()
		if !p.acceptKW("DIRECTORY") {
			// Tolerate other DATA/INDEX option tokens the way the parser does for
			// unknown table options.
			return info, nil
		}
		p.acceptSym("=")
		if p.cur().Kind == tokString || p.cur().Kind == tokIdent || p.cur().Kind == tokNumber || p.isSym("'") || p.isSym("\"") {
			p.advance()
		}
		return info, nil
	case p.acceptKW("ENGINE") || p.acceptKW("ROW_FORMAT") || p.acceptKW("KEY_BLOCK_SIZE") || p.acceptKW("MAX_ROWS") || p.acceptKW("MIN_ROWS") || p.acceptKW("AVG_ROW_LENGTH") || p.acceptKW("CHECKSUM") || p.acceptKW("COMPRESSION") || p.acceptKW("CONNECTION") || p.acceptKW("DELAY_KEY_WRITE") || p.acceptKW("ENCRYPTION") || p.acceptKW("INSERT_METHOD") || p.acceptKW("PACK_KEYS") || p.acceptKW("STATS_AUTO_RECALC") || p.acceptKW("STATS_PERSISTENT") || p.acceptKW("STATS_SAMPLE_PAGES") || p.acceptKW("TABLESPACE") || p.acceptKW("UNION"):
		p.acceptSym("=")
		if p.cur().Kind != tokEOF && !p.isSym(";") {
			if p.isSym("(") {
				p.advance()
				if err := p.consumeBalancedParens(true); err != nil {
					return info, err
				}
			} else if p.cur().Kind == tokIdent || p.cur().Kind == tokString || p.cur().Kind == tokNumber {
				p.advance()
			}
		}
		return info, nil
	default:
		// Vitess tolerates some unknown trailing alter options; consume one token.
		if p.cur().Kind == tokEOF || p.isSym(";") {
			return info, p.errf("expected ALTER TABLE specification")
		}
		p.advance()
		return info, nil
	}
}

func (p *parser) parseFirstAfter() error {
	if p.acceptKW("FIRST") {
		return nil
	}
	if p.acceptKW("AFTER") {
		if _, err := p.expectIdent(); err != nil {
			return err
		}
	}
	return nil
}

func (p *parser) parsePartitionNameList() error {
	// First name.
	if _, err := p.expectAnyIdent(); err != nil {
		return err
	}
	for p.isSym(",") {
		nxt := p.peek(1)
		if nxt.Kind == tokIdent && !nxt.Quoted && alterSpecStartWords[upper(nxt.Text)] {
			break
		}
		p.advance() // comma
		if _, err := p.expectAnyIdent(); err != nil {
			// Could be a non-ident list terminator; stop if we consumed nothing else.
			return err
		}
	}
	return nil
}
