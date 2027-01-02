package main

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
)

const (
	defaultSQLListen   = "127.0.0.1:3306"
	defaultRedisListen = "127.0.0.1:6379"
	defaultDocListen   = "127.0.0.1:27017"
)

type allEndpoints struct {
	sqlListen   string
	redisListen string
	docListen   string
	bothDataDir string
	docDataDir  string
}

func allEndpointsFrom(root string, opt options) allEndpoints {
	sqlListen := defaultSQLListen
	redisListen := defaultRedisListen
	docListen := defaultDocListen
	if opt.listen != "" {
		sqlListen = opt.listen
	}
	bothDir := filepath.Join(root, "data", "both")
	docDir := filepath.Join(root, "data", "document")
	if opt.dataDir != "" {
		if filepath.IsAbs(opt.dataDir) {
			bothDir = opt.dataDir
		} else {
			bothDir = filepath.Join(root, opt.dataDir)
		}
	}
	return allEndpoints{
		sqlListen:   sqlListen,
		redisListen: redisListen,
		docListen:   docListen,
		bothDataDir: bothDir,
		docDataDir:  docDir,
	}
}

func printAllConnections(out io.Writer, ep allEndpoints) {
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Connect your application with standard clients:")
	fmt.Fprintf(out, "  sql       mysql://root@%s/          (any MySQL driver)\n", ep.sqlListen)
	fmt.Fprintf(out, "  kv        redis://%s                (any Redis client)\n", ep.redisListen)
	fmt.Fprintf(out, "  document  mongodb://%s/            (any MongoDB driver)\n", ep.docListen)
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Typical split: sql for relational data, kv for cache/sessions, document for flexible records.")
	fmt.Fprintln(out, "Press Ctrl-C to stop all servers.")
	fmt.Fprintln(out)
}

func formatAllCommands(root string, ep allEndpoints) string {
	bin := filepath.Join(root, ".world", "bin")
	mkddb := filepath.Join(bin, "mkddb")
	docd := filepath.Join(bin, "mkdocumentd")
	line1 := fmt.Sprintf("%s --data-dir %s --bind %s --mode standalone", docd, ep.docDataDir, ep.docListen)
	line2 := fmt.Sprintf("%s --db %s serve --engine both --listen %s --redis-listen %s",
		mkddb, ep.bothDataDir, ep.sqlListen, ep.redisListen)
	return line1 + "\n" + line2
}

func ensureAllBinaries(root string, rebuild bool, stderr io.Writer) error {
	binDir := filepath.Join(root, ".world", "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return err
	}
	mod := filepath.Join(root, "mkdocument")
	mkddb := filepath.Join(binDir, "mkddb")
	cli := filepath.Join(binDir, "mkdocument")
	daemon := filepath.Join(binDir, "mkdocumentd")
	if binaryNeedsBuild(mkddb, rebuild, filepath.Join(root, "cmd", "mkddb"), filepath.Join(root, "internal"), filepath.Join(root, "go.mod")) {
		fmt.Fprintln(stderr, "building sql/kv engine...")
		if err := runBuild(root, mkddb, "./cmd/mkddb", os.Stdout, stderr); err != nil {
			return err
		}
	}
	if binaryNeedsBuild(cli, rebuild, filepath.Join(mod, "cmd", "mkdocument"), filepath.Join(mod, "internal"), filepath.Join(mod, "go.mod")) {
		fmt.Fprintln(stderr, "building document engine...")
		if err := runBuild(mod, cli, "./cmd/mkdocument", os.Stdout, stderr); err != nil {
			return err
		}
	}
	if binaryNeedsBuild(daemon, rebuild, filepath.Join(mod, "cmd", "mkdocumentd"), filepath.Join(mod, "internal"), filepath.Join(mod, "go.mod")) {
		fmt.Fprintln(stderr, "building document server...")
		if err := runBuild(mod, daemon, "./cmd/mkdocumentd", os.Stdout, stderr); err != nil {
			return err
		}
	}
	return nil
}

func ensureAllDataDirs(root string, ep allEndpoints, stderr io.Writer) error {
	cli := filepath.Join(root, ".world", "bin", "mkdocument")
	plan := launchPlan{
		dataDir:    ep.docDataDir,
		initBinary: cli,
		initArgs:   []string{"init", "--data-dir", ep.docDataDir},
	}
	if err := ensureDataDir(plan, os.Stdout, stderr); err != nil {
		return err
	}
	return os.MkdirAll(ep.bothDataDir, 0o755)
}

func runAllStack(root string, opt options, stdout, stderr io.Writer) int {
	ep := allEndpointsFrom(root, opt)
	if err := ensureAllBinaries(root, opt.rebuild, stderr); err != nil {
		fmt.Fprintf(stderr, "start: %v\n", err)
		return 1
	}
	if err := ensureAllDataDirs(root, ep, stderr); err != nil {
		fmt.Fprintf(stderr, "start: %v\n", err)
		return 1
	}

	bin := filepath.Join(root, ".world", "bin")
	docd := filepath.Join(bin, "mkdocumentd")
	mkddb := filepath.Join(bin, "mkddb")

	fmt.Fprintln(stderr, "starting all engines (sql + kv + document)")
	fmt.Fprintf(stderr, "sql/kv data: %s\n", ep.bothDataDir)
	fmt.Fprintf(stderr, "document data: %s\n", ep.docDataDir)

	docCmd := exec.Command(docd, "--data-dir", ep.docDataDir, "--bind", ep.docListen, "--mode", "standalone")
	docCmd.Stdout = stderr
	docCmd.Stderr = stderr
	if err := docCmd.Start(); err != nil {
		fmt.Fprintf(stderr, "start: document server: %v\n", err)
		return 1
	}
	stopDoc := func() {
		if docCmd.Process != nil {
			_ = docCmd.Process.Kill()
			_, _ = docCmd.Process.Wait()
		}
	}
	defer stopDoc()

	printAllConnections(stderr, ep)

	mkddbCmd := exec.Command(mkddb, "--db", ep.bothDataDir, "serve",
		"--engine", "both", "--listen", ep.sqlListen, "--redis-listen", ep.redisListen)
	mkddbCmd.Stdin = os.Stdin
	mkddbCmd.Stdout = stdout
	mkddbCmd.Stderr = stderr
	if err := mkddbCmd.Run(); err != nil {
		stopDoc()
		if exitErr, ok := err.(*exec.ExitError); ok {
			return exitErr.ExitCode()
		}
		fmt.Fprintf(stderr, "start: sql/kv server: %v\n", err)
		return 1
	}
	stopDoc()
	return 0
}