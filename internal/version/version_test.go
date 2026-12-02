package version

import "testing"

func TestShortAndStringDefaultsAndOverrides(t *testing.T) {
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
			name:      "defaults",
			version:   "0.10.0-dev",
			commit:    "unknown",
			buildDate: "unknown",
			wantShort: "0.10.0-dev",
			wantFull:  "0.10.0-dev (commit unknown, built unknown)",
		},
		{
			name:      "release build",
			version:   "0.10.0",
			commit:    "8c4a866",
			buildDate: "2026-12-01T22:20:55Z",
			wantShort: "0.10.0",
			wantFull:  "0.10.0 (commit 8c4a866, built 2026-12-01T22:20:55Z)",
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
