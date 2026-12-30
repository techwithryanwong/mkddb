package validators

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
)

type allowlistFile struct {
	Dependencies []struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	} `json:"dependencies"`
	MkddbRuntimeNonstdlib []string `json:"mkddb_runtime_nonstdlib"`
}

func runDependencies(ctx Context) Result {
	var log []byte

	// 1. Direct go.mod requires must be allowlisted with matching versions.
	modBytes, err := os.ReadFile(filepath.Join(ctx.Root, "go.mod"))
	if err != nil {
		return failLog(1, nil, "read go.mod: "+err.Error())
	}
	allowedBytes, err := os.ReadFile(filepath.Join(ctx.Root, "policies", "dependency_allowlist.json"))
	if err != nil {
		return failLog(1, nil, "read dependency allowlist: "+err.Error())
	}
	var allowed allowlistFile
	if err := json.Unmarshal(allowedBytes, &allowed); err != nil {
		return failLog(1, nil, "parse allowlist: "+err.Error())
	}
	allowedMap := map[string]string{}
	for _, d := range allowed.Dependencies {
		allowedMap[d.Name] = d.Version
	}
	direct := parseDirectRequires(string(modBytes))
	for _, req := range direct {
		ver, ok := allowedMap[req.name]
		if !ok {
			log = append(log, []byte("unallowlisted direct dependency: "+req.name+" "+req.version+"\n")...)
			return failLog(1, log, "direct dependency not in allowlist")
		}
		if ver != req.version {
			log = append(log, []byte("version mismatch for "+req.name+": go.mod="+req.version+" allowlist="+ver+"\n")...)
			return failLog(1, log, "dependency version mismatch")
		}
		log = append(log, []byte("allowed direct dep: "+req.name+" "+req.version+"\n")...)
	}

	// 2. go.sum must exist and be non-trivial.
	sumBytes, err := os.ReadFile(filepath.Join(ctx.Root, "go.sum"))
	if err != nil || len(strings.TrimSpace(string(sumBytes))) == 0 {
		return failLog(1, log, "go.sum missing or empty")
	}
	log = append(log, []byte("go.sum present ("+itoa(len(sumBytes))+" bytes)\n")...)

	// 3. mkddb binary must import only stdlib + own module packages.
	args := []string{"go", "list", "-deps", "./cmd/mkddb"}
	exit, out := execCmd(ctx, ctx.Root, args...)
	log = append(log, logHeader(args...)...)
	if exit != 0 {
		log = append(log, out...)
		return failLog(exit, log, "go list -deps ./cmd/mkddb failed")
	}
	// install stdlib detection via go list -f '{{if .Standard}}...' instead of path heuristics.
	argsStd := []string{"go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./cmd/mkddb"}
	exit2, out2 := execCmd(ctx, ctx.Root, argsStd...)
	log = append(log, logHeader(argsStd...)...)
	log = append(log, out2...)
	if exit2 != 0 {
		return failLog(exit2, log, "go list standard filter failed")
	}
	for _, line := range strings.Split(string(out2), "\n") {
		p := strings.TrimSpace(line)
		if p == "" {
			continue
		}
		if strings.HasPrefix(p, "world.local/playground/") || p == "world.local/playground" {
			continue
		}
		return failLog(1, log, "mkddb imports non-stdlib package: "+p)
	}
	if len(allowed.MkddbRuntimeNonstdlib) != 0 {
		return failLog(1, log, "allowlist declares mkddb runtime non-stdlib deps; v0 requires none")
	}

	// 4. Record full module graph for transparency (not a pass/fail criterion beyond above).
	argsAll := []string{"go", "list", "-m", "all"}
	exit3, out3 := execCmd(ctx, ctx.Root, argsAll...)
	log = append(log, logHeader(argsAll...)...)
	log = append(log, out3...)
	if exit3 != 0 {
		return failLog(exit3, log, "go list -m all failed")
	}
	return okLog(0, append(log, []byte("dependencies: mkddb runtime imports are stdlib-only\n")...))
}

type modReq struct{ name, version string }

func parseDirectRequires(gomod string) []modReq {
	var out []modReq
	inBlock := false
	sc := bufio.NewScanner(strings.NewReader(gomod))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, "require (") {
			inBlock = true
			continue
		}
		if inBlock && line == ")" {
			inBlock = false
			continue
		}
		if strings.HasPrefix(line, "require ") && !strings.Contains(line, "(") {
			fields := strings.Fields(strings.TrimPrefix(line, "require "))
			if len(fields) >= 2 && !strings.Contains(strings.Join(fields[2:], " "), "indirect") {
				out = append(out, modReq{fields[0], fields[1]})
			}
			continue
		}
		if inBlock && line != "" && !strings.HasPrefix(line, "//") {
			indirect := strings.Contains(line, "// indirect")
			line = strings.Split(line, "//")[0]
			fields := strings.Fields(line)
			if len(fields) >= 2 && !indirect {
				out = append(out, modReq{fields[0], fields[1]})
			}
		}
	}
	return out
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
