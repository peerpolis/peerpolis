// Package version exposes build metadata injected at link time via -ldflags.
package version

import "fmt"

// Link-time injectable build metadata. Defaults describe an unstamped development build.
var (
	// Version is the semantic release version (e.g. "0.10.0").
	Version = "0.10.0-dev"
	// Commit is the source revision the binary was built from.
	Commit = "unknown"
	// BuildDate is the UTC build timestamp in RFC 3339 format.
	BuildDate = "unknown"
)

// Short returns just the semantic version string (used by Ping/GetNodeStatus telemetry).
func Short() string {
	return Version
}

// String returns the full human-readable build description.
func String() string {
	return fmt.Sprintf("%s (commit %s, built %s)", Version, Commit, BuildDate)
}
