package evidence

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Record matches methodology §7.2 with a deterministic canonical digest.
type Record struct {
	EvidenceID       string `json:"evidence_id"`
	SHA256           string `json:"sha256"`
	ProducerType     string `json:"producer_type"`
	ProducerID       string `json:"producer_id"`
	ProducedAt       string `json:"produced_at"`
	EntityType       string `json:"entity_type"`
	EntityID         string `json:"entity_id"`
	EntityVersion    int64  `json:"entity_version"`
	CommandID        string `json:"command_id"`
	CommitHash       string `json:"commit_hash"`
	DiffHash         string `json:"diff_hash"`
	ArtifactHash     string `json:"artifact_hash"`
	ValidatorName    string `json:"validator_name"`
	ValidatorVersion string `json:"validator_version"`
	ToolchainVersion string `json:"toolchain_version"`
	ExitCode         int    `json:"exit_code"`
	Passed           bool   `json:"passed"`
	LogHash          string `json:"log_hash"`
	LogURI           string `json:"log_uri"`
}

// recordDigestPayload excludes evidence_id and sha256 to avoid circularity.
type recordDigestPayload struct {
	ProducerType     string `json:"producer_type"`
	ProducerID       string `json:"producer_id"`
	ProducedAt       string `json:"produced_at"`
	EntityType       string `json:"entity_type"`
	EntityID         string `json:"entity_id"`
	EntityVersion    int64  `json:"entity_version"`
	CommandID        string `json:"command_id"`
	CommitHash       string `json:"commit_hash"`
	DiffHash         string `json:"diff_hash"`
	ArtifactHash     string `json:"artifact_hash"`
	ValidatorName    string `json:"validator_name"`
	ValidatorVersion string `json:"validator_version"`
	ToolchainVersion string `json:"toolchain_version"`
	ExitCode         int    `json:"exit_code"`
	Passed           bool   `json:"passed"`
	LogHash          string `json:"log_hash"`
	LogURI           string `json:"log_uri"`
}

func digestPayload(r Record) recordDigestPayload {
	return recordDigestPayload{
		ProducerType:     r.ProducerType,
		ProducerID:       r.ProducerID,
		ProducedAt:       r.ProducedAt,
		EntityType:       r.EntityType,
		EntityID:         r.EntityID,
		EntityVersion:    r.EntityVersion,
		CommandID:        r.CommandID,
		CommitHash:       r.CommitHash,
		DiffHash:         r.DiffHash,
		ArtifactHash:     r.ArtifactHash,
		ValidatorName:    r.ValidatorName,
		ValidatorVersion: r.ValidatorVersion,
		ToolchainVersion: r.ToolchainVersion,
		ExitCode:         r.ExitCode,
		Passed:           r.Passed,
		LogHash:          r.LogHash,
		LogURI:           r.LogURI,
	}
}

// RecordDigest computes the canonical digest of a record.
func RecordDigest(r Record) (string, error) {
	b, err := json.Marshal(digestPayload(r))
	if err != nil {
		return "", err
	}
	return HexDigest(b), nil
}

// Normalize fills EvidenceID and SHA256 and validates produced_at.
func (r *Record) Normalize() error {
	if r.ProducedAt == "" {
		r.ProducedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if _, err := time.Parse(time.RFC3339Nano, r.ProducedAt); err != nil {
		if _, err2 := time.Parse(time.RFC3339, r.ProducedAt); err2 != nil {
			return fmt.Errorf("evidence produced_at invalid: %w", err)
		}
	}
	hex, err := RecordDigest(*r)
	if err != nil {
		return err
	}
	r.SHA256 = "sha256:" + hex
	r.EvidenceID = "ev_" + hex[:16]
	return nil
}

// Store is a content-addressed immutable blob store under <root>/sha256/<hex>,
// with evidence records indexed by self-digest under <root>/records/<hex>.json.
type Store struct {
	root string
}

// NewStore creates a store rooted at root.
func NewStore(root string) *Store { return &Store{root: root} }

// Root returns the store root.
func (s *Store) Root() string { return s.root }

// BlobPathFor returns the blob path for a digest-like reference.
func (s *Store) BlobPathFor(ref string) string {
	h := DigestHex(ref)
	return filepath.Join(s.root, "sha256", h)
}

// RecordPathFor returns the record path for a record digest-like reference.
func (s *Store) RecordPathFor(ref string) string {
	h := DigestHex(ref)
	return filepath.Join(s.root, "records", h+".json")
}

// PutBlob stores bytes immutably and returns their digest and URI.
func (s *Store) PutBlob(data []byte) (string, string, error) {
	h := HexDigest(data)
	dir := filepath.Join(s.root, "sha256")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", "", err
	}
	p := filepath.Join(dir, h)
	if _, err := os.Stat(p); err == nil {
		return "sha256:" + h, "evidence://sha256/" + h, nil
	}
	if err := atomicWrite(p, data); err != nil {
		return "", "", err
	}
	return "sha256:" + h, "evidence://sha256/" + h, nil
}

// GetBlob reads and verifies blob content by digest or URI.
func (s *Store) GetBlob(ref string) ([]byte, error) {
	if !IsDigest(ref) {
		return nil, fmt.Errorf("invalid evidence reference %q", ref)
	}
	data, err := os.ReadFile(s.BlobPathFor(ref))
	if err != nil {
		return nil, err
	}
	if HexDigest(data) != DigestHex(ref) {
		return nil, fmt.Errorf("evidence blob hash mismatch for %s", ref)
	}
	return data, nil
}

// VerifyBlob verifies a stored blob matches its digest.
func (s *Store) VerifyBlob(ref string) error {
	_, err := s.GetBlob(ref)
	return err
}

// PutRecord normalizes and stores the immutable record under records/<digest>.json.
func (s *Store) PutRecord(r Record) (Record, error) {
	if err := r.Normalize(); err != nil {
		return Record{}, err
	}
	b, err := json.Marshal(r)
	if err != nil {
		return Record{}, err
	}
	dir := filepath.Join(s.root, "records")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Record{}, err
	}
	p := s.RecordPathFor(r.SHA256)
	if _, err := os.Stat(p); err == nil {
		if existing, err := s.GetRecord(r.SHA256); err == nil && existing == r {
			return r, nil
		} else if err != nil {
			return Record{}, err
		}
		return Record{}, fmt.Errorf("evidence record %s already exists with different content", r.SHA256)
	}
	if err := atomicWrite(p, b); err != nil {
		return Record{}, err
	}
	return r, nil
}

// GetRecord loads and verifies an evidence record by its self digest or uri.
func (s *Store) GetRecord(ref string) (Record, error) {
	if !IsDigest(ref) {
		return Record{}, fmt.Errorf("invalid evidence record reference %q", ref)
	}
	data, err := os.ReadFile(s.RecordPathFor(ref))
	if err != nil {
		return Record{}, err
	}
	var r Record
	if err := json.Unmarshal(data, &r); err != nil {
		return Record{}, fmt.Errorf("invalid evidence record JSON: %w", err)
	}
	if err := VerifyRecord(r); err != nil {
		return Record{}, err
	}
	if DigestHex(r.SHA256) != DigestHex(ref) {
		return Record{}, fmt.Errorf("evidence record path mismatch: have %s want %s", ref, r.SHA256)
	}
	return r, nil
}

// VerifyRecord checks self-digest, sha field, evidence_id, and required fields.
func VerifyRecord(r Record) error {
	hex, err := RecordDigest(r)
	if err != nil {
		return err
	}
	if r.SHA256 != "sha256:"+hex {
		return fmt.Errorf("evidence record digest mismatch: have %s want %s", r.SHA256, "sha256:"+hex)
	}
	if r.EvidenceID != "ev_"+hex[:16] {
		return fmt.Errorf("evidence_id mismatch: have %s", r.EvidenceID)
	}
	if r.ProducerType == "" || r.ProducerID == "" || r.ValidatorName == "" || r.ValidatorVersion == "" {
		return errors.New("evidence record missing producer/validator identity")
	}
	if _, err := time.Parse(time.RFC3339Nano, r.ProducedAt); err != nil {
		if _, err2 := time.Parse(time.RFC3339, r.ProducedAt); err2 != nil {
			return errors.New("evidence record produced_at invalid")
		}
	}
	return nil
}

// URI returns the logical URI for an evidence record digest.
func RecordURI(ref string) string { return "evidence://record/sha256/" + DigestHex(ref) }

func atomicWrite(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		tmp.Close()
		os.Remove(tmpName)
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Chmod(tmpName, 0o444); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}
