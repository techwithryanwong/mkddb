package validators

import (
	"os"
	"path/filepath"
	"strings"
)

func runStackLaw(ctx Context) Result {
	var log []byte
	// Check for forbidden frontend/build files.
	forbiddenFiles := []string{"package.json", "package-lock.json", "yarn.lock", "pnpm-lock.yaml", "node_modules"}
	for _, f := range forbiddenFiles {
		if _, err := os.Stat(filepath.Join(ctx.Root, f)); err == nil {
			return failLog(1, log, "forbidden stack artifact present: "+f)
		}
	}
	// Check all package imports for forbidden Go frameworks/ORMs.
	args := []string{"go", "list", "-f", "{{.ImportPath}}|{{join .Imports \",\"}}", "./..."}
	exit, out := execCmd(ctx, ctx.Root, args...)
	log = append(log, logHeader(args...)...)
	log = append(log, out...)
	if exit != 0 {
		return failLog(exit, log, "go list imports failed")
	}
	forbiddenImports := []string{"gin-gonic/gin", "labstack/echo", "gofiber/fiber", "gorm.io/gorm", "facebook/react", "vue", "svelte", "angular"}
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "|", 2)
		if len(parts) != 2 {
			continue
		}
		imports := strings.Split(parts[1], ",")
		for _, imp := range imports {
			low := strings.ToLower(strings.TrimSpace(imp))
			for _, f := range forbiddenImports {
				if low == f || strings.Contains(low, "/"+f) || strings.HasPrefix(low, f+"/") {
					return failLog(1, log, "forbidden import in "+parts[0]+": "+imp)
				}
			}
		}
	}
	// Check no hidden frontend state files by extension in the tree (skip .git/.world).
	var bad []string
	_ = filepath.WalkDir(ctx.Root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if name == ".git" || name == ".world" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		ext := strings.ToLower(filepath.Ext(name))
		if ext == ".jsx" || ext == ".tsx" || ext == ".vue" || ext == ".svelte" {
			rel, _ := filepath.Rel(ctx.Root, path)
			bad = append(bad, rel)
		}
		return nil
	})
	if len(bad) > 0 {
		log = append(log, []byte("forbidden frontend files: "+strings.Join(bad, ", ")+"\n")...)
		return failLog(1, log, "forbidden frontend files present")
	}
	return okLog(0, append(log, []byte("stack law clean: no forbidden frameworks/ORMs/frontend state\n")...))
}
