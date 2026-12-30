package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"world.local/playground/internal/world"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]
	var err error
	switch sub {
	case "init":
		err = cmdInit(args)
	case "apply":
		err = cmdApply(args)
	case "state":
		err = cmdState(args)
	case "ledger":
		err = cmdLedger(args)
	case "verify":
		err = cmdVerify(args)
	case "help", "-h", "--help":
		usage()
		return
	default:
		err = fmt.Errorf("unknown subcommand %q", sub)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "worldd:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `worldd — methodology kernel CLI

usage:
  worldd init   [--root DIR] [--db PATH]
  worldd apply  [--root DIR] [--db PATH] --command-file FILE|-   (reads stdin if omitted)
  worldd state  [--root DIR] [--db PATH] --entity-type TYPE --entity-id ID
  worldd ledger [--root DIR] [--db PATH] [--entity-type TYPE] [--entity-id ID]
  worldd verify [--root DIR] [--db PATH]`)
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
			return "", errors.New("could not find playground root (WORLD.md + go.mod); pass --root")
		}
		dir = parent
	}
}

func openKernel(rootFlag, dbFlag string) (*world.Kernel, string, error) {
	root := rootFlag
	if root == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return nil, "", err
		}
		root, err = findRoot(cwd)
		if err != nil {
			return nil, "", err
		}
	}
	dbPath := dbFlag
	if dbPath == "" {
		dbPath = filepath.Join(root, ".world", "ledger.sqlite")
	}
	k, err := world.NewKernel(root, dbPath)
	if err != nil {
		return nil, "", err
	}
	return k, dbPath, nil
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func cmdInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	root := fs.String("root", "", "playground root")
	db := fs.String("db", "", "ledger path")
	_ = fs.Parse(args)
	k, dbPath, err := openKernel(*root, *db)
	if err != nil {
		return err
	}
	defer k.Close()
	if _, err := k.Verify(context.Background()); err != nil {
		return err
	}
	printJSON(map[string]any{"ok": true, "db": dbPath, "law_version": world.LawVersion, "guard_set_hash": world.GuardSetHash()})
	return nil
}

func cmdApply(args []string) error {
	fs := flag.NewFlagSet("apply", flag.ExitOnError)
	root := fs.String("root", "", "playground root")
	db := fs.String("db", "", "ledger path")
	commandFile := fs.String("command-file", "", "command JSON file, or - for stdin")
	_ = fs.Parse(args)
	var data []byte
	var err error
	if *commandFile == "" || *commandFile == "-" {
		data, err = io.ReadAll(os.Stdin)
	} else {
		data, err = os.ReadFile(*commandFile)
	}
	if err != nil {
		return err
	}
	cmd, err := world.ParseCommandJSON(data)
	if err != nil {
		return fmt.Errorf("parse command: %w", err)
	}
	k, _, err := openKernel(*root, *db)
	if err != nil {
		return err
	}
	defer k.Close()
	res, err := k.Apply(context.Background(), cmd)
	if err != nil {
		return err
	}
	printJSON(res)
	return nil
}

func cmdState(args []string) error {
	fs := flag.NewFlagSet("state", flag.ExitOnError)
	root := fs.String("root", "", "playground root")
	db := fs.String("db", "", "ledger path")
	entityType := fs.String("entity-type", "", "entity type")
	entityID := fs.String("entity-id", "", "entity id")
	_ = fs.Parse(args)
	if *entityType == "" || *entityID == "" {
		return errors.New("--entity-type and --entity-id are required")
	}
	k, _, err := openKernel(*root, *db)
	if err != nil {
		return err
	}
	defer k.Close()
	head, err := k.State(context.Background(), *entityType, *entityID)
	if err != nil {
		return err
	}
	printJSON(map[string]any{
		"entity_type":     *entityType,
		"entity_id":       *entityID,
		"exists":          head.Exists,
		"state":           head.State,
		"version":         head.Version,
		"last_event_hash": head.LastEventHash,
	})
	return nil
}

func cmdLedger(args []string) error {
	fs := flag.NewFlagSet("ledger", flag.ExitOnError)
	root := fs.String("root", "", "playground root")
	db := fs.String("db", "", "ledger path")
	entityType := fs.String("entity-type", "", "entity type filter")
	entityID := fs.String("entity-id", "", "entity id filter")
	_ = fs.Parse(args)
	k, _, err := openKernel(*root, *db)
	if err != nil {
		return err
	}
	defer k.Close()
	evs, err := k.Ledger.Events(context.Background(), *entityType, *entityID)
	if err != nil {
		return err
	}
	if evs == nil {
		evs = []world.Event{}
	}
	printJSON(evs)
	return nil
}

func cmdVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	root := fs.String("root", "", "playground root")
	db := fs.String("db", "", "ledger path")
	_ = fs.Parse(args)
	k, _, err := openKernel(*root, *db)
	if err != nil {
		return err
	}
	defer k.Close()
	rep, err := k.Verify(context.Background())
	if err != nil {
		return err
	}
	printJSON(map[string]any{"ok": true, "events": rep.Events, "entities": rep.Entities, "law_version": world.LawVersion, "guard_set_hash": world.GuardSetHash()})
	return nil
}
