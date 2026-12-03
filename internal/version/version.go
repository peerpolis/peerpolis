// Package version exposes the repository's semantic version and optional
// release build metadata injected at link time via -ldflags.
//
// VERSION at the repository root is the single source of truth. The committed
// version_gen.go file is generated from it; development builds add SemVer build
// metadata (+dev), while release builds override Version with the bare release
// value through the linker.
package version

import "fmt"

//go:generate go run ./versiongen

// Link-time injectable build metadata. Defaults describe an unstamped
// development build.
var (
	// Version is the semantic release version with +dev for development builds.
	Version = releaseVersion + "+dev"
	// Commit is the source revision the binary was built from.
	Commit = "unknown"
	// BuildDate is the UTC build timestamp in RFC 3339 format.
	BuildDate = "unknown"
)

// Short returns just the semantic version string, including +dev build
// metadata for development builds (used by Ping/GetNodeStatus telemetry).
func Short() string {
	return Version
}

// String returns the full human-readable build description.
func String() string {
	return fmt.Sprintf("%s (commit %s, built %s)", Version, Commit, BuildDate)
}
