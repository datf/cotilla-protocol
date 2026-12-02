//go:build !race

package perfcheck

// RaceEnabled reports whether the binary was built with -race instrumentation.
const RaceEnabled = false
