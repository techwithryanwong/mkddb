package mysqlwire

import "fmt"

func (sess *session) handleChangeUser(seq byte, data []byte) error {
	off := 0
	user, next, ok := readNullString(data, off)
	if !ok {
		return sess.writeErrPacket(seq+1, 1043, "08S01", "malformed COM_CHANGE_USER packet")
	}
	off = next
	if off >= len(data) {
		return sess.writeErrPacket(seq+1, 1043, "08S01", "malformed COM_CHANGE_USER auth response")
	}
	n := int(data[off])
	off++
	if off+n > len(data) {
		return sess.writeErrPacket(seq+1, 1043, "08S01", "malformed COM_CHANGE_USER auth response")
	}
	authResp := data[off : off+n]
	off += n
	dbname := ""
	// database follows as null-terminated string if present
	if off < len(data) {
		if d, nx, ok := readNullString(data, off); ok {
			dbname = d
			off = nx
		}
	}
	if user == "" {
		user = "root"
	}
	if !sess.srv.verifyAuth(sess, user, sess.scramble, authResp, sess.authPlugin) {
		return sess.writeErrPacket(seq+1, 1045, "28000", fmt.Sprintf("Access denied for user '%s'", user))
	}
	sess.user = user
	if sess.db != nil {
		sess.db.SetSessionUser(user)
	}
	sess.usingPassword = len(authResp) > 0
	if err := sess.enforceAccountTLSRequirement(); err != nil {
		return sess.writeErrPacket(seq+1, 1045, "28000", err.Error())
	}
	// Roll back any active transaction before switching user/session state.
	sess.cleanupTransaction()
	sess.user = user
	sess.currentRole = ""
	if sess.db != nil {
		sess.db.SetSessionUser(user)
		sess.db.SetSessionRole("")
	}
	if dbname != "" {
		sess.currentDB = dbname
		if sess.db != nil {
			sess.db.SetCurrentDatabase(dbname)
		}
	}
	sess.stmts = map[uint32]*preparedStmt{}
	sess.userVars = map[string]any{}
	sess.queryAttrs = map[string]string{}
	sess.lastTracked = map[string]string{}
	sess.db.ClearQueryAttributes()
	sess.bindParams = nil
	sess.status = serverStatusAutocommit
	return sess.writeOK(seq+1, 0, 0)
}
