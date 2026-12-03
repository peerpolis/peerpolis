package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestM15VersiongenAcceptsCanonicalVersions(t *testing.T) {
	tests := []string{"0.0.0", "0.15.0", "1.2.3", "10.20.30"}
	for _, version := range tests {
		t.Run(version, func(t *testing.T) {
			if err := validateVersion(version); err != nil {
				t.Fatalf("validateVersion(%q): %v", version, err)
			}
			want := header + "\n\npackage version\n\nconst releaseVersion = \"" + version + "\"\n"
			if got := string(render(version)); got != want {
				t.Fatalf("render(%q) = %q, want %q", version, got, want)
			}
		})
	}
}

func TestM15VersiongenRejectsInvalidVersions(t *testing.T) {
	tests := []string{
		"",
		"v0.15.0",
		"0.15",
		"0.15.0-dev",
		"0.15.0+dev",
		"0.15.0.1",
		"01.15.0",
		"0.015.0",
		"0.15.0 ",
		"0.15.0\n0.15.1",
	}
	for _, version := range tests {
		t.Run(version, func(t *testing.T) {
			if err := validateVersion(version); err == nil {
				t.Fatalf("validateVersion(%q) unexpectedly succeeded", version)
			}
		})
	}
}

func TestM15GeneratedFileMatchesRender(t *testing.T) {
	root := filepath.Join("..", "..", "..")
	versionData, err := os.ReadFile(filepath.Join(root, versionFile))
	if err != nil {
		t.Fatalf("read VERSION: %v", err)
	}
	version, err := parseVersionFile(versionData)
	if err != nil {
		t.Fatalf("parse VERSION: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(root, generatedFile))
	if err != nil {
		t.Fatalf("read %s: %v", generatedFile, err)
	}
	if string(got) != string(render(version)) {
		t.Fatalf("%s does not match the generator output for VERSION %s; run 'make version'", generatedFile, version)
	}
}

func TestM15VersiongenRejectsMultiLineFile(t *testing.T) {
	if _, err := parseVersionFile([]byte("0.15.0\n0.15.1\n")); err == nil {
		t.Fatal("expected multi-line VERSION to be rejected")
	}
	if _, err := parseVersionFile([]byte("0.15.0")); err == nil {
		t.Fatal("expected VERSION without a final LF to be rejected")
	}
	if _, err := parseVersionFile([]byte("0.15.0\r\n")); err == nil {
		t.Fatal("expected CRLF VERSION to be rejected")
	}
	if _, err := parseVersionFile([]byte("0.15.0\n")); err != nil {
		t.Fatalf("canonical VERSION rejected: %v", err)
	}
}
