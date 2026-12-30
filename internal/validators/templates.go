package validators

import (
	"html/template"
	"os"
	"path/filepath"
	"strings"
)

func runTemplates(ctx Context) Result {
	var log []byte
	dir := filepath.Join(ctx.Root, "templates")
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return okLog(0, append(log, []byte("templates validator: no templates/ directory in v0 (explicit pass, no templates to parse)\n")...))
	}
	if err != nil {
		return failLog(1, log, "read templates dir: "+err.Error())
	}
	count := 0
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(strings.ToLower(name), ".html") {
			continue
		}
		count++
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return failLog(1, log, "read template "+name+": "+err.Error())
		}
		if _, err := template.New(name).Parse(string(b)); err != nil {
			return failLog(1, log, "parse template "+name+": "+err.Error())
		}
		log = append(log, []byte("parsed template "+name+"\n")...)
	}
	if count == 0 {
		return okLog(0, append(log, []byte("templates validator: no .html templates in v0 (explicit pass)\n")...))
	}
	return okLog(0, append(log, []byte("templates parsed and valid\n")...))
}
