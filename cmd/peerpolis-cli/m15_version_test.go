package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/version"
)

func TestM15CLIVersionSurfaces(t *testing.T) {
	want := "peerpolis-cli " + version.String() + "\n"

	var out bytes.Buffer
	if err := run([]string{"--version"}, &out); err != nil {
		t.Fatalf("run --version: %v", err)
	}
	if got := out.String(); got != want {
		t.Fatalf("--version output = %q, want %q", got, want)
	}
	fields := strings.Fields(out.String())
	if len(fields) < 2 || fields[0] != "peerpolis-cli" || fields[1] != version.Short() {
		t.Fatalf("--version output is not parseable: %q", out.String())
	}

	out.Reset()
	if err := run([]string{"version"}, &out); err != nil {
		t.Fatalf("run version: %v", err)
	}
	if got := out.String(); got != want {
		t.Fatalf("version output = %q, want %q", got, want)
	}
}
