package version

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var semverRE = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(\+[0-9A-Za-z.-]+)?$`)

func TestVersionShortAndStringDefaultsAndOverrides(t *testing.T) {
	origVersion, origCommit, origBuildDate := Version, Commit, BuildDate
	t.Cleanup(func() {
		Version, Commit, BuildDate = origVersion, origCommit, origBuildDate
	})

	tests := []struct {
		name      string
		version   string
		commit    string
		buildDate string
		wantShort string
		wantFull  string
	}{
		{
			name:      "development default",
			version:   releaseVersion + "+dev",
			commit:    "unknown",
			buildDate: "unknown",
			wantShort: releaseVersion + "+dev",
			wantFull:  releaseVersion + "+dev (commit unknown, built unknown)",
		},
		{
			name:      "release build",
			version:   releaseVersion,
			commit:    "8c4a866",
			buildDate: "2026-12-01T22:20:55Z",
			wantShort: releaseVersion,
			wantFull:  releaseVersion + " (commit 8c4a866, built 2026-12-01T22:20:55Z)",
		},
		{
			name:      "empty metadata preserved",
			version:   "",
			commit:    "",
			buildDate: "",
			wantShort: "",
			wantFull:  " (commit , built )",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			Version, Commit, BuildDate = tc.version, tc.commit, tc.buildDate
			if got := Short(); got != tc.wantShort {
				t.Fatalf("Short()=%q, want %q", got, tc.wantShort)
			}
			if got := String(); got != tc.wantFull {
				t.Fatalf("String()=%q, want %q", got, tc.wantFull)
			}
		})
	}
}

func TestM15VersionDefaultIsDev(t *testing.T) {
	if Version != releaseVersion+"+dev" {
		t.Fatalf("Version=%q, want %q", Version, releaseVersion+"+dev")
	}
	if !semverRE.MatchString(Short()) {
		t.Fatalf("Short()=%q is not valid SemVer", Short())
	}
	if !strings.HasSuffix(Short(), "+dev") {
		t.Fatalf("Short()=%q does not carry +dev build metadata", Short())
	}
	if strings.Contains(Short(), "-dev") {
		t.Fatalf("Short()=%q uses the rejected -dev prerelease suffix", Short())
	}
}

func TestM15VersionFileMatchesGenerated(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "VERSION"))
	if err != nil {
		t.Fatalf("read VERSION: %v", err)
	}
	version := strings.TrimSuffix(string(data), "\n")
	if !semverRE.MatchString(version) {
		t.Fatalf("VERSION=%q is not valid SemVer", version)
	}
	if strings.Contains(version, "+") || strings.Contains(version, "-") {
		t.Fatalf("VERSION=%q must be a bare release version", version)
	}
	if version != releaseVersion {
		t.Fatalf("VERSION=%q but generated releaseVersion=%q; run 'make version'", version, releaseVersion)
	}
}
