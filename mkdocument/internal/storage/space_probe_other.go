//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly)

package storage

import (
	"os/exec"
	"strconv"
	"strings"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

// platformFreeSpace shells out to `df -kP <path>` and parses the Available
// column (1 KiB blocks) on platforms without a statfs binding here.
func platformFreeSpace(path string) (int64, error) {
	cmd := exec.Command("df", "-kP", path)
	out, err := cmd.Output()
	if err != nil {
		return 0, core.Wrap(core.KindIO, err, "df -kP %q failed", path)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) < 2 {
		return 0, core.Newf(core.KindIO, "df output for %q was malformed", path)
	}
	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 4 {
		return 0, core.Newf(core.KindIO, "df output for %q has too few fields", path)
	}
	kb, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || kb < 0 {
		return 0, core.Newf(core.KindIO, "df available field %q is invalid", fields[3])
	}
	if kb > (1<<63-1)/1024 {
		return 1<<63 - 1, nil
	}
	return kb * 1024, nil
}
