package edge

import (
	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// PurgeDocument removes a document from the scope sync state and appends a
// derived scope_exit/delete tombstone change so online/offline clients drop
// their cached copies on the next pull or stream. The tombstone/log entry is
// governed by the configured tombstone/oplog retention windows: once retention
// prunes it, checkpoints older than the floor receive
// resyncRequired(tombstone_gap) and bootstrap fresh.
func (s *SyncServer) PurgeDocument(namespace, id string) error {
	if s == nil {
		return core.Newf(core.KindInternal, "nil sync server")
	}
	if namespace == "" || id == "" {
		return core.Newf(core.KindValidation, "purge requires namespace and id")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := syncDocKey(namespace, id)
	st, ok := s.docs[key]
	if !ok {
		return core.Newf(core.KindNotFound, "sync document %s/%s not found", namespace, id).WithDetail("reason", "document_not_found")
	}
	if st.Deleted {
		return nil
	}
	now := s.nowMS()
	oldVersion := st.Version
	oldDoc := st.Doc.Clone()
	newVersion := oldVersion + 1
	if newVersion == 0 {
		newVersion = 1
	}
	s.docs[key] = &syncDocState{
		ID:          id,
		Namespace:   namespace,
		Deleted:     true,
		Version:     newVersion,
		UpdatedAtMS: now,
		DeletedAtMS: now,
	}
	// OpUpdate with nil After yields OpScopeExit for scope-filtered clients and
	// tombstone delete semantics for unfiltered scopes (matching OFFLINE_SYNC
	// §9.3 purge propagation).
	s.appendLogLocked(syncLogEntry{
		Namespace:   namespace,
		ID:          id,
		Op:          OpUpdate,
		Version:     newVersion,
		BaseVersion: oldVersion,
		Before:      oldDoc,
		After:       nil,
		Tombstone:   true,
		TimeMS:      now,
	})
	if err := s.saveLocked(); err != nil {
		return err
	}
	s.wakeStreamsLocked()
	return nil
}
