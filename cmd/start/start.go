package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const (
	engineSQL      = "sql"
	engineKV       = "kv"
	engineDocument = "document"
	engineBoth     = "both"
	engineAll      = "all"

	actionCLI   = "cli"
	actionServe = "serve"
)

type options struct {
	engine  string
	action  string
	dataDir string
	listen  string
	help    bool
	rebuild bool
	print   bool
	extra   []string
}

type launchPlan struct {
	engine     string
	action     string
	dataDir    string
	listen     string
	binary     string
	args       []string
	initBinary string
	initArgs   []string
	hint       string
}

func parseArgs(args []string) (options, error) {
	var opt options
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch a {
		case "-h", "--help", "help":
			opt.help = true
		case "--rebuild":
			opt.rebuild = true
		case "--print":
			opt.print = true
		case "--data", "--db", "--data-dir":
			if i+1 >= len(args) {
				return opt, fmt.Errorf("%s requires a directory", a)
			}
			i++
			opt.dataDir = args[i]
		case "--listen":
			if i+1 >= len(args) {
				return opt, fmt.Errorf("--listen requires HOST:PORT")
			}
			i++
			opt.listen = args[i]
		case "--":
			opt.extra = append(opt.extra, args[i+1:]...)
			return opt, nil
		default:
			if strings.HasPrefix(a, "-") {
				return opt, fmt.Errorf("unknown flag %q", a)
			}
			if opt.engine == "" {
				engine, err := normalizeEngine(a)
				if err != nil {
					return opt, err
				}
				opt.engine = engine
				continue
			}
			if opt.action == "" {
				action, err := normalizeAction(a)
				if err != nil {
					return opt, err
				}
				opt.action = action
				continue
			}
			opt.extra = append(opt.extra, a)
		}
	}
	return opt, nil
}

func normalizeEngine(s string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "sql", "mysql", "tables":
		return engineSQL, nil
	case "2", "kv", "redis", "keyvalue", "key-value":
		return engineKV, nil
	case "3", "document", "documents", "doc", "nosql", "mongo", "mongodb", "mkdocument":
		return engineDocument, nil
	case "both", "sql+kv", "sqlkv":
		return engineBoth, nil
	case "4", "all", "everything", "stack", "app":
		return engineAll, nil
	default:
		return "", fmt.Errorf("unknown engine %q (choose sql, kv, document, both, or all)", s)
	}
}

func normalizeAction(s string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "cli", "shell", "repl":
		return actionCLI, nil
	case "2", "serve", "server", "listen":
		return actionServe, nil
	default:
		return "", fmt.Errorf("unknown action %q (choose cli or serve)", s)
	}
}

func defaultAction(engine string) string {
	if engine == engineKV || engine == engineBoth {
		return actionServe
	}
	return actionCLI
}

func defaultDataDir(engine string) string {
	switch engine {
	case engineKV:
		return filepath.Join("data", "kv")
	case engineDocument:
		return filepath.Join("data", "document")
	case engineBoth:
		return filepath.Join("data", "both")
	default:
		return filepath.Join("data", "sql")
	}
}

func defaultListen(engine, action string) string {
	if action != actionServe {
		return ""
	}
	switch engine {
	case engineKV:
		return "127.0.0.1:6379"
	case engineDocument:
		return "127.0.0.1:27017"
	default:
		return "127.0.0.1:3306"
	}
}

func usageText() string {
	return `start — choose an engine and run it

This is the single starting point for the repository. Pick sql, kv, or document.

usage:
  ./start                         interactive engine menu
  ./start sql                     SQL shell
  ./start kv                      key/value server (Redis protocol)
  ./start document                document shell
  ./start sql serve               SQL server (MySQL protocol)
  ./start document serve          document server (MongoDB protocol)
  ./start both                    SQL + key/value servers in one process
  ./start all                     all three servers for application development

engines:
  sql        tables and SQL
  kv         keys and values
  document   documents and collections
  both       sql and kv together
  all        sql + kv + document servers (what most apps need)

actions:
  cli        interactive shell (sql and document)
  serve      network server

flags:
  --data DIR     data directory (defaults: data/sql, data/kv, data/document)
  --listen ADDR  server listen address
  --rebuild      rebuild engine binaries before starting
  --print        print the command that would run, then exit
  --help         show this help

Pass extra engine flags after -- :
  ./start sql -- --exec "SELECT 1"
  ./start document -- exec 'db.users.find({})'
`
}

func findRepoRoot(start string) (string, error) {
	dir, err := filepath.Abs(start)
	if err != nil {
		return "", err
	}
	for {
		if fileExists(filepath.Join(dir, "go.mod")) &&
			fileExists(filepath.Join(dir, "cmd", "mkddb", "main.go")) &&
			fileExists(filepath.Join(dir, "mkdocument", "go.mod")) {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("could not find repository root from %s", start)
		}
		dir = parent
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func promptChoice(scanner *bufio.Scanner, out io.Writer, prompt string) (string, error) {
	fmt.Fprint(out, prompt)
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return "", err
		}
		return "", fmt.Errorf("no choice entered")
	}
	return strings.TrimSpace(scanner.Text()), nil
}

func chooseInteractively(in io.Reader, out io.Writer, opt options) (options, error) {
	scanner := bufio.NewScanner(in)
	if opt.engine == "" {
		fmt.Fprintln(out, "Choose an engine:")
		fmt.Fprintln(out)
		fmt.Fprintln(out, "  1  sql        tables and SQL")
		fmt.Fprintln(out, "  2  kv         keys and values")
		fmt.Fprintln(out, "  3  document   documents and collections")
		fmt.Fprintln(out, "  4  all        all three servers (for an application)")
		fmt.Fprintln(out)
		choice, err := promptChoice(scanner, out, "Engine [1-4]: ")
		if err != nil {
			return opt, err
		}
		engine, err := normalizeEngine(choice)
		if err != nil {
			return opt, err
		}
		opt.engine = engine
	}
	if opt.engine == engineAll {
		opt.action = actionServe
		return opt, nil
	}
	if opt.action == "" && (opt.engine == engineSQL || opt.engine == engineDocument) {
		fmt.Fprintln(out)
		fmt.Fprintln(out, "Start as:")
		fmt.Fprintln(out)
		fmt.Fprintln(out, "  1  cli     interactive shell")
		fmt.Fprintln(out, "  2  serve   network server")
		fmt.Fprintln(out)
		choice, err := promptChoice(scanner, out, "Action [1]: ")
		if err != nil {
			return opt, err
		}
		if choice == "" {
			opt.action = actionCLI
		} else {
			action, err := normalizeAction(choice)
			if err != nil {
				return opt, err
			}
			opt.action = action
		}
	}
	return opt, nil
}

func planLaunch(root string, opt options) (launchPlan, error) {
	if opt.engine == "" {
		return launchPlan{}, fmt.Errorf("engine is required")
	}
	action := opt.action
	if action == "" {
		action = defaultAction(opt.engine)
	}
	if opt.engine == engineAll {
		if action == actionCLI {
			return launchPlan{}, fmt.Errorf("all starts the three application servers; use ./start all (not cli)")
		}
		action = actionServe
	}
	if (opt.engine == engineKV || opt.engine == engineBoth) && action == actionCLI {
		return launchPlan{}, fmt.Errorf("%s starts as a server; use ./start %s serve", opt.engine, opt.engine)
	}
	dataDir := opt.dataDir
	if dataDir == "" {
		dataDir = defaultDataDir(opt.engine)
	}
	if !filepath.IsAbs(dataDir) {
		dataDir = filepath.Join(root, dataDir)
	}
	listen := opt.listen
	if listen == "" {
		listen = defaultListen(opt.engine, action)
	}

	binDir := filepath.Join(root, ".world", "bin")
	plan := launchPlan{
		engine:  opt.engine,
		action:  action,
		dataDir: dataDir,
		listen:  listen,
	}

	switch opt.engine {
	case engineAll:
		return launchPlan{}, fmt.Errorf("internal: use runAllStack for engine all")
	case engineSQL, engineKV, engineBoth:
		plan.binary = filepath.Join(binDir, "mkddb")
		plan.args = []string{"--db", dataDir}
		if action == actionServe {
			plan.args = append(plan.args, "serve")
			switch opt.engine {
			case engineKV:
				plan.args = append(plan.args, "--engine", "redis", "--listen", listen)
				plan.hint = "Connect with redis-cli -h 127.0.0.1 -p " + portOf(listen)
			case engineBoth:
				redisListen := "127.0.0.1:6379"
				plan.args = append(plan.args, "--engine", "both", "--listen", listen, "--redis-listen", redisListen)
				plan.hint = "SQL on " + listen + "; key/value on " + redisListen
			default:
				plan.args = append(plan.args, "--engine", "mysql", "--listen", listen)
				plan.hint = "Connect with a MySQL client on " + listen
			}
		}
	case engineDocument:
		cli := filepath.Join(binDir, "mkdocument")
		daemon := filepath.Join(binDir, "mkdocumentd")
		plan.initBinary = cli
		plan.initArgs = []string{"init", "--data-dir", dataDir}
		if action == actionServe {
			plan.binary = daemon
			plan.args = []string{"--data-dir", dataDir, "--bind", listen, "--mode", "standalone"}
			plan.hint = "Connect with a MongoDB client at mongodb://" + listen + "/"
		} else {
			plan.binary = cli
			plan.args = []string{"--data-dir", dataDir}
			if len(opt.extra) == 0 {
				plan.args = append(plan.args, "shell")
			}
		}
	default:
		return launchPlan{}, fmt.Errorf("unknown engine %q", opt.engine)
	}
	plan.args = append(plan.args, opt.extra...)
	return plan, nil
}

func portOf(listen string) string {
	if i := strings.LastIndex(listen, ":"); i >= 0 && i+1 < len(listen) {
		return listen[i+1:]
	}
	return listen
}

func binaryNeedsBuild(bin string, rebuild bool, sources ...string) bool {
	if rebuild {
		return true
	}
	info, err := os.Stat(bin)
	if err != nil {
		return true
	}
	binTime := info.ModTime()
	for _, src := range sources {
		newer, err := treeNewerThan(src, binTime)
		if err != nil || newer {
			return true
		}
	}
	return false
}

func treeNewerThan(root string, t time.Time) (bool, error) {
	newer := false
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			base := info.Name()
			if base == ".git" || base == ".world" || base == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if info.ModTime().After(t) {
			newer = true
			return errNewer
		}
		return nil
	})
	if err == errNewer {
		return true, nil
	}
	return newer, err
}

var errNewer = fmt.Errorf("newer source")

func ensureEngineBinaries(root string, plan launchPlan, rebuild bool, stdout, stderr io.Writer) error {
	binDir := filepath.Join(root, ".world", "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		return err
	}
	switch plan.engine {
	case engineAll:
		if err := ensureAllBinaries(root, rebuild, stderr); err != nil {
			return err
		}
	case engineSQL, engineKV, engineBoth:
		bin := filepath.Join(binDir, "mkddb")
		if binaryNeedsBuild(bin, rebuild, filepath.Join(root, "cmd", "mkddb"), filepath.Join(root, "internal"), filepath.Join(root, "go.mod")) {
			fmt.Fprintln(stderr, "building sql/kv engine...")
			if err := runBuild(root, bin, "./cmd/mkddb", stdout, stderr); err != nil {
				return err
			}
		}
	case engineDocument:
		mod := filepath.Join(root, "mkdocument")
		cli := filepath.Join(binDir, "mkdocument")
		daemon := filepath.Join(binDir, "mkdocumentd")
		needCLI := binaryNeedsBuild(cli, rebuild, filepath.Join(mod, "cmd", "mkdocument"), filepath.Join(mod, "internal"), filepath.Join(mod, "go.mod"))
		needDaemon := plan.action == actionServe && binaryNeedsBuild(daemon, rebuild, filepath.Join(mod, "cmd", "mkdocumentd"), filepath.Join(mod, "internal"), filepath.Join(mod, "go.mod"))
		if needCLI {
			fmt.Fprintln(stderr, "building document engine...")
			if err := runBuild(mod, cli, "./cmd/mkdocument", stdout, stderr); err != nil {
				return err
			}
		}
		if needDaemon {
			fmt.Fprintln(stderr, "building document server...")
			if err := runBuild(mod, daemon, "./cmd/mkdocumentd", stdout, stderr); err != nil {
				return err
			}
		}
	}
	return nil
}

func runBuild(dir, output, pkg string, stdout, stderr io.Writer) error {
	cmd := exec.Command("go", "build", "-o", output, pkg)
	cmd.Dir = dir
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("go build %s: %w", pkg, err)
	}
	return nil
}

func ensureDataDir(plan launchPlan, stdout, stderr io.Writer) error {
	if err := os.MkdirAll(plan.dataDir, 0o755); err != nil {
		return err
	}
	if plan.initBinary == "" {
		return nil
	}
	if fileExists(filepath.Join(plan.dataDir, "catalog.json")) {
		return nil
	}
	cmd := exec.Command(plan.initBinary, plan.initArgs...)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("initialize document data directory: %w", err)
	}
	return nil
}

func formatPlan(plan launchPlan) string {
	parts := append([]string{plan.binary}, plan.args...)
	return strings.Join(parts, " ")
}
