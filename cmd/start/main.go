package main

import (
	"fmt"
	"os"
	"syscall"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, isTerminal(os.Stdin)))
}

func run(args []string, stdin *os.File, stdout, stderr *os.File, interactive bool) int {
	opt, err := parseArgs(args)
	if err != nil {
		fmt.Fprintf(stderr, "start: %v\n", err)
		fmt.Fprint(stderr, usageText())
		return 2
	}
	if opt.help {
		fmt.Fprint(stdout, usageText())
		return 0
	}

	if opt.engine == "" {
		if !interactive {
			fmt.Fprint(stderr, usageText())
			return 2
		}
		opt, err = chooseInteractively(stdin, stdout, opt)
		if err != nil {
			fmt.Fprintf(stderr, "start: %v\n", err)
			return 2
		}
	}
	if opt.engine == engineAll && interactive && opt.action == "" {
		opt.action = actionServe
	}
	if opt.engine == "" {
		fmt.Fprint(stderr, usageText())
		return 2
	}
	if opt.engine == engineAll {
		opt.action = actionServe
	} else if opt.action == "" {
		opt.action = defaultAction(opt.engine)
	}

	wd, err := os.Getwd()
	if err != nil {
		fmt.Fprintf(stderr, "start: %v\n", err)
		return 1
	}
	root, err := findRepoRoot(wd)
	if err != nil {
		fmt.Fprintf(stderr, "start: %v\n", err)
		return 1
	}
	if opt.engine == engineAll {
		if opt.print {
			fmt.Fprint(stdout, formatAllCommands(root, allEndpointsFrom(root, opt)))
			return 0
		}
		return runAllStack(root, opt, stdout, stderr)
	}
	plan, err := planLaunch(root, opt)
	if err != nil {
		fmt.Fprintf(stderr, "start: %v\n", err)
		return 2
	}
	if opt.print {
		fmt.Fprintln(stdout, formatPlan(plan))
		return 0
	}
	if err := ensureEngineBinaries(root, plan, opt.rebuild, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "start: %v\n", err)
		return 1
	}
	if err := ensureDataDir(plan, stdout, stderr); err != nil {
		fmt.Fprintf(stderr, "start: %v\n", err)
		return 1
	}

	fmt.Fprintf(stderr, "starting %s %s\n", plan.engine, plan.action)
	fmt.Fprintf(stderr, "data: %s\n", plan.dataDir)
	if plan.listen != "" {
		fmt.Fprintf(stderr, "listen: %s\n", plan.listen)
	}
	if plan.hint != "" {
		fmt.Fprintln(stderr, plan.hint)
	}

	argv := append([]string{plan.binary}, plan.args...)
	if err := syscall.Exec(plan.binary, argv, os.Environ()); err != nil {
		fmt.Fprintf(stderr, "start: exec %s: %v\n", plan.binary, err)
		return 1
	}
	return 0
}

func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}
