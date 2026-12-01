package buildinfo

import (
	"fmt"
	"strings"
)

// Populated at build time via -ldflags "-X github.com/datf/cotilla-protocol/internal/buildinfo.Version=...".
var (
	Version = "dev"
	Commit  = "unknown"
	Date    = "unknown"
)

// String returns a human-readable build version summary.
func String() string {
	return fmt.Sprintf("%s (commit=%s built=%s)", Version, Commit, Date)
}

// UserAgent returns a normalized "<component>/<version>" HTTP User-Agent string
// (e.g. "cotilla-seeder/0.0.2"), stripping any leading "v" from Version.
func UserAgent(component string) string {
	c := strings.TrimSpace(component)
	if c == "" {
		c = "cotilla"
	}
	v := strings.TrimSpace(strings.TrimPrefix(Version, "v"))
	if v == "" {
		v = "dev"
	}
	return c + "/" + v
}
