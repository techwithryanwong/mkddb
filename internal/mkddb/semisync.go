package mkddb

import (
	"strconv"
	"time"
)

// Semi-sync source-side state and statistics helpers (rpl_semi_sync_source_*
// and legacy rpl_semi_sync_master_* names).

func (db *DB) SemiSyncEnabled() bool {
	if db == nil || db.core == nil {
		return false
	}
	db.core.varsMu.Lock()
	defer db.core.varsMu.Unlock()
	return db.core.semiSyncEnabled
}

func (db *DB) SetSemiSyncEnabled(v bool) {
	if db == nil || db.core == nil {
		return
	}
	db.core.varsMu.Lock()
	db.core.semiSyncEnabled = v
	if db.core.globalVars != nil {
		db.core.globalVars["rpl_semi_sync_source_enabled"] = boolONOFF(v)
		db.core.globalVars["rpl_semi_sync_master_enabled"] = boolONOFF(v)
	}
	db.core.varsMu.Unlock()
}

// SemiSyncReplicaEnabled reports the replica-side semi-sync opt-in variable.
func (db *DB) SemiSyncReplicaEnabled() bool {
	if db == nil || db.core == nil {
		return false
	}
	db.core.varsMu.Lock()
	defer db.core.varsMu.Unlock()
	on, ok := parseOnOff(db.core.globalVars["rpl_semi_sync_replica_enabled"])
	return ok && on
}

func (db *DB) SemiSyncTimeout() time.Duration {
	if db == nil || db.core == nil {
		return 10 * time.Second
	}
	db.core.varsMu.Lock()
	defer db.core.varsMu.Unlock()
	ms := db.core.semiSyncTimeoutMs
	if ms <= 0 {
		ms = 10000
	}
	return time.Duration(ms) * time.Millisecond
}

func (db *DB) SemiSyncClientConnected() {
	if db == nil || db.core == nil {
		return
	}
	db.core.varsMu.Lock()
	db.core.semiSyncClients++
	db.core.varsMu.Unlock()
}

func (db *DB) SemiSyncClientDisconnected() {
	if db == nil || db.core == nil {
		return
	}
	db.core.varsMu.Lock()
	if db.core.semiSyncClients > 0 {
		db.core.semiSyncClients--
	}
	db.core.varsMu.Unlock()
}

func (db *DB) SemiSyncNoteTransaction(acked bool) {
	if db == nil || db.core == nil {
		return
	}
	db.core.varsMu.Lock()
	if acked {
		db.core.semiSyncYesTx++
	} else {
		db.core.semiSyncNoTx++
	}
	db.core.varsMu.Unlock()
}

func (db *DB) SemiSyncNoteAck(wait time.Duration) {
	if db == nil || db.core == nil {
		return
	}
	ms := wait.Milliseconds()
	db.core.varsMu.Lock()
	db.core.semiSyncAcks++
	db.core.semiSyncWaitTimeMs += ms
	db.core.varsMu.Unlock()
}

func (db *DB) SemiSyncNoteTimeout() {
	if db == nil || db.core == nil {
		return
	}
	db.core.varsMu.Lock()
	db.core.semiSyncTimeouts++
	db.core.varsMu.Unlock()
}

func (db *DB) SemiSyncStatusRows() map[string]string {
	out := map[string]string{}
	if db == nil || db.core == nil {
		return out
	}
	db.core.varsMu.Lock()
	enabled := db.core.semiSyncEnabled
	clients := db.core.semiSyncClients
	yes := db.core.semiSyncYesTx
	no := db.core.semiSyncNoTx
	acks := db.core.semiSyncAcks
	waitMs := db.core.semiSyncWaitTimeMs
	timeouts := db.core.semiSyncTimeouts
	db.core.varsMu.Unlock()
	status := "OFF"
	if enabled {
		status = "ON"
	}
	avg := int64(0)
	if acks > 0 {
		avg = waitMs / acks
	}
	vars := map[string]string{
		"Rpl_semi_sync_source_clients":          strconv.FormatInt(clients, 10),
		"Rpl_semi_sync_source_status":           status,
		"Rpl_semi_sync_source_yes_transactions": strconv.FormatInt(yes, 10),
		"Rpl_semi_sync_source_no_transactions":  strconv.FormatInt(no, 10),
		"Rpl_semi_sync_source_avg_wait_time":    strconv.FormatInt(avg, 10),
		"Rpl_semi_sync_source_wait_timeouts":    strconv.FormatInt(timeouts, 10),
		"Rpl_semi_sync_source_wait_sessions":    strconv.FormatInt(clients, 10),
		"Rpl_semi_sync_source_acks":             strconv.FormatInt(acks, 10),
	}
	for k, v := range vars {
		out[k] = v
		legacy := "Rpl_semi_sync_master_" + k[len("Rpl_semi_sync_source_"):]
		out[legacy] = v
	}
	return out
}
