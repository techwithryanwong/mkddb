package mkddb

import (
	"archive/zip"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"
)

// TestGenTimezoneZoneNames regenerates timezone_data.go from the Go toolchain
// zoneinfo.zip database. Skipped unless MKDD_GEN_TZ=1.
func TestGenTimezoneZoneNames(t *testing.T) {
	if os.Getenv("MKDD_GEN_TZ") != "1" {
		t.Skip("set MKDD_GEN_TZ=1 to regenerate timezone_data.go")
	}
	zipPath := filepath.Join(runtime.GOROOT(), "lib", "time", "zoneinfo.zip")
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	seen := map[string]bool{"UTC": true}
	for _, f := range zr.File {
		name := f.Name
		if name == "" || strings.HasSuffix(name, "/") || strings.Contains(name, "..") ||
			strings.HasPrefix(name, "posix/") || strings.HasPrefix(name, "right/") {
			continue
		}
		switch name {
		case "iso3166.tab", "zone.tab", "zone1970.tab", "leapseconds", "tzdata.zi", "leap-seconds.list":
			continue
		}
		if strings.Contains(name, ".tab") {
			continue
		}
		if _, err := time.LoadLocation(name); err != nil {
			continue
		}
		seen[name] = true
	}
	names := make([]string, 0, len(seen))
	for n := range seen {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	b.WriteString("package mkddb\n\n// Code generated from the Go timezone database; DO NOT EDIT.\n\nvar ianaZoneNames = []string{\n")
	for _, n := range names {
		fmt.Fprintf(&b, "\t%q,\n", n)
	}
	b.WriteString("}\n")
	if err := os.WriteFile("timezone_data.go", []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("wrote timezone_data.go with %d zones", len(names))
}
