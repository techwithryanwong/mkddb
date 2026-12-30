package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"world.local/playground/internal/evidence"
	"world.local/playground/internal/validators"
)

type bundle struct {
	BundleVersion string `json:"bundle_version"`
	Validators    []struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	} `json:"validators"`
}

type manifestRecord struct {
	Validator        string `json:"validator"`
	ValidatorVersion string `json:"validator_version"`
	Passed           bool   `json:"passed"`
	ExitCode         int    `json:"exit_code"`
	EvidenceID       string `json:"evidence_id"`
	SHA256           string `json:"sha256"`
	LogHash          string `json:"log_hash"`
}

type manifest struct {
	CommitHash       string           `json:"commit_hash"`
	BaseCommit       string           `json:"base_commit"`
	DiffHash         string           `json:"diff_hash"`
	ArtifactHash     string           `json:"artifact_hash"`
	ToolchainVersion string           `json:"toolchain_version"`
	BundleVersion    string           `json:"bundle_version"`
	EntityType       string           `json:"entity_type"`
	EntityID         string           `json:"entity_id"`
	EntityVersion    int64            `json:"entity_version"`
	AllPassed        bool             `json:"all_passed"`
	Records          []manifestRecord `json:"records"`
	CreatedAt        string           `json:"created_at"`
}

func main() {
	fs := flag.NewFlagSet("worldci", flag.ExitOnError)
	rootFlag := fs.String("root", "", "playground root")
	entityType := fs.String("entity-type", "change", "entity type")
	entityID := fs.String("entity-id", "change_001", "entity id")
	entityVersion := fs.Int64("entity-version", 0, "entity version being verified (required)")
	baseCommit := fs.String("base-commit", "main", "base commit/ref for diff and protected-path checks")
	commit := fs.String("commit", "HEAD", "commit/ref being verified")
	artifact := fs.String("artifact", "", "artifact path (default ROOT/.world/artifacts/mkddb)")
	outPath := fs.String("out", "", "manifest output path")
	_ = fs.Parse(os.Args[1:])

	if *entityVersion <= 0 {
		fatal(errors.New("--entity-version must be positive"))
	}
	root := *rootFlag
	if root == "" {
		cwd, err := os.Getwd()
		if err != nil {
			fatal(err)
		}
		root, err = findRoot(cwd)
		if err != nil {
			fatal(err)
		}
	}
	root, _ = filepath.Abs(root)
	commitFull, err := gitOut(root, "rev-parse", *commit)
	if err != nil {
		fatal(fmt.Errorf("resolve commit: %w", err))
	}
	baseFull, err := gitOut(root, "rev-parse", *baseCommit)
	if err != nil {
		fatal(fmt.Errorf("resolve base commit %q: %w", *baseCommit, err))
	}
	diffBytes, err := gitOutBytes(root, "diff", "--binary", baseFull, commitFull)
	if err != nil {
		fatal(fmt.Errorf("git diff: %w", err))
	}
	diffHash := sha256Hex(diffBytes)
	if *artifact == "" {
		*artifact = filepath.Join(root, ".world", "artifacts", "mkddb")
	}

	bundleBytes, err := os.ReadFile(filepath.Join(root, "ci", "validator_bundle.json"))
	if err != nil {
		fatal(err)
	}
	var b bundle
	if err := json.Unmarshal(bundleBytes, &b); err != nil {
		fatal(err)
	}

	store := evidence.NewStore(filepath.Join(root, ".world", "evidence"))
	now := time.Now().UTC()
	type ranValidator struct {
		name    string
		version string
		res     validators.Result
	}
	var ran []ranValidator
	allPassed := true
	artifactHash := ""

	for _, v := range b.Validators {
		fmt.Fprintf(os.Stderr, "worldci: running %s...\n", v.Name)
		ctx := validators.Context{
			Root:         root,
			BaseCommit:   baseFull,
			Commit:       commitFull,
			DiffHash:     diffHash,
			ArtifactPath: *artifact,
		}
		if v.Name == "benchmark" {
			ctx.Timeout = 20 * time.Minute
		}
		res := validators.Run(v.Name, v.Version, ctx)
		if res.ArtifactHash != "" {
			artifactHash = res.ArtifactHash
		}
		if respath := res.ArtifactPath; respath != "" && res.Passed {
			if h, err := fileHash(respath); err == nil {
				artifactHash = h
			}
		}
		ran = append(ran, ranValidator{name: v.Name, version: v.Version, res: res})
		if !res.Passed {
			allPassed = false
			fmt.Fprintf(os.Stderr, "worldci: %s FAILED (exit %d): %s\n", v.Name, res.ExitCode, firstLine(string(res.Log)))
		} else {
			fmt.Fprintf(os.Stderr, "worldci: %s passed\n", v.Name)
		}
	}
	if len(ran) == 0 {
		fatal(errors.New("validator bundle is empty"))
	}
	// Bind every evidence record to the final artifact hash (computed after build).
	if artifactHash == "" {
		if h, err := fileHash(*artifact); err == nil {
			artifactHash = h
		}
	}

	records := make([]manifestRecord, 0, len(ran))
	toolchain := goToolchainVersion(root)
	for _, rv := range ran {
		producedAt := time.Now().UTC().Format(time.RFC3339Nano)
		logHash, logURI, err := store.PutBlob(rv.res.Log)
		if err != nil {
			fatal(fmt.Errorf("store log for %s: %w", rv.name, err))
		}
		rec, err := store.PutRecord(evidence.Record{
			ProducerType:     "ci",
			ProducerID:       "ci:local-runner",
			ProducedAt:       producedAt,
			EntityType:       *entityType,
			EntityID:         *entityID,
			EntityVersion:    *entityVersion,
			CommandID:        "worldci_run",
			CommitHash:       commitFull,
			DiffHash:         diffHash,
			ArtifactHash:     artifactHash,
			ValidatorName:    rv.name,
			ValidatorVersion: rv.version,
			ToolchainVersion: toolchain,
			ExitCode:         rv.res.ExitCode,
			Passed:           rv.res.Passed,
			LogHash:          logHash,
			LogURI:           logURI,
		})
		if err != nil {
			fatal(fmt.Errorf("store evidence record for %s: %w", rv.name, err))
		}
		records = append(records, manifestRecord{
			Validator:        rv.name,
			ValidatorVersion: rv.version,
			Passed:           rv.res.Passed,
			ExitCode:         rv.res.ExitCode,
			EvidenceID:       rec.EvidenceID,
			SHA256:           rec.SHA256,
			LogHash:          logHash,
		})
	}

	m := manifest{
		CommitHash:       commitFull,
		BaseCommit:       baseFull,
		DiffHash:         diffHash,
		ArtifactHash:     artifactHash,
		ToolchainVersion: toolchain,
		BundleVersion:    b.BundleVersion,
		EntityType:       *entityType,
		EntityID:         *entityID,
		EntityVersion:    *entityVersion,
		AllPassed:        allPassed,
		Records:          records,
		CreatedAt:        now.Format(time.RFC3339Nano),
	}
	out := *outPath
	if out == "" {
		short := commitFull
		if len(short) > 12 {
			short = short[:12]
		}
		out = filepath.Join(root, ".world", "runs", "worldci-"+short+".json")
	}
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		fatal(err)
	}
	mb, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		fatal(err)
	}
	if err := os.WriteFile(out, append(mb, '\n'), 0o644); err != nil {
		fatal(err)
	}
	fmt.Println(string(mb))
	if !allPassed {
		os.Exit(1)
	}
}

func findRoot(start string) (string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "WORLD.md")); err == nil {
			if _, err2 := os.Stat(filepath.Join(dir, "go.mod")); err2 == nil {
				return dir, nil
			}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("could not find playground root; pass --root")
		}
		dir = parent
	}
}

func gitOut(root string, args ...string) (string, error) {
	b, err := gitOutBytes(root, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func gitOutBytes(root string, args ...string) ([]byte, error) {
	full := append([]string{"-C", root}, args...)
	cmd := exec.Command("git", full...)
	out, err := cmd.Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("git %s: %s", strings.Join(args, " "), strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, err
	}
	return out, nil
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func fileHash(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return sha256Hex(b), nil
}

func goToolchainVersion(root string) string {
	cmd := exec.Command("go", "env", "GOVERSION")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

func firstLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) == 0 {
		return ""
	}
	line := lines[len(lines)-1]
	if len(line) > 240 {
		line = line[:240]
	}
	return line
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "worldci:", err)
	os.Exit(1)
}
