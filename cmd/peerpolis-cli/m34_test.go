package main

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestM34CLICredentialInitPatchesConfig proves the offline credential workflow:
// one-time password output, 0600 key file, comment-preserving config patch,
// rotation and clear.
func TestM34CLICredentialInitPatchesConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	const pre = `# media server test config; this comment must survive
[mediaserver]
enabled = true
bind = "127.0.0.1:17424"
subsonic = true

[library]
auto_promote = true
`
	if err := os.WriteFile(path, []byte(pre), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	var out bytes.Buffer
	if err := runMediaServerCredentialCommand([]string{"init", "--config", path}, false, &out); err != nil {
		t.Fatalf("credential init: %v", err)
	}
	text := out.String()
	password := extractField(t, text, "password")
	if len(password) != 24 {
		t.Fatalf("password length=%d, want 24 (%q)", len(password), password)
	}
	if !strings.Contains(text, "store the password now") {
		t.Fatalf("init output does not warn that the password is shown once: %s", text)
	}

	patched, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read patched config: %v", err)
	}
	body := string(patched)
	for _, want := range []string{
		"# media server test config; this comment must survive",
		"[library]",
		"auto_promote = true",
		`username = "peerpolis"`,
		`password_sealed = "v1:`,
		`key_file = "`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("patched config missing %q:\n%s", want, body)
		}
	}

	keyPath := filepath.Join(dir, "mediaserver.key")
	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("key file: %v", err)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		t.Fatalf("key file mode=%o, want 0600", perm)
	}

	// A second init without --rotate refuses to overwrite.
	if err := runMediaServerCredentialCommand([]string{"init", "--config", path}, false, &bytes.Buffer{}); err == nil {
		t.Fatalf("second init should require --rotate")
	}

	// show never prints the password.
	var show bytes.Buffer
	if err := runMediaServerCredentialCommand([]string{"show", "--config", path}, false, &show); err != nil {
		t.Fatalf("credential show: %v", err)
	}
	if strings.Contains(show.String(), password) {
		t.Fatalf("credential show leaked the password: %s", show.String())
	}
	if !strings.Contains(show.String(), "credential_configured=true") {
		t.Fatalf("credential show did not report the configured state: %s", show.String())
	}

	// Rotation produces a different password and updates the seal.
	var rotated bytes.Buffer
	if err := runMediaServerCredentialCommand([]string{"init", "--rotate", "--config", path}, false, &rotated); err != nil {
		t.Fatalf("credential rotate: %v", err)
	}
	newPassword := extractField(t, rotated.String(), "password")
	if newPassword == password {
		t.Fatalf("rotation reused the old password")
	}

	// clear removes only the seal.
	var cleared bytes.Buffer
	if err := runMediaServerCredentialCommand([]string{"clear", "--config", path}, false, &cleared); err != nil {
		t.Fatalf("credential clear: %v", err)
	}
	if !strings.Contains(cleared.String(), "credential_cleared=true") {
		t.Fatalf("clear output: %s", cleared.String())
	}
	finalConfig, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read final config: %v", err)
	}
	if !strings.Contains(string(finalConfig), `password_sealed = ""`) {
		t.Fatalf("clear did not empty the seal:\n%s", string(finalConfig))
	}
	if !strings.Contains(string(finalConfig), "enabled = true") {
		t.Fatalf("clear changed unrelated media-server keys:\n%s", string(finalConfig))
	}

	// Invalid username is rejected before any write.
	if err := runMediaServerCredentialCommand([]string{"init", "--rotate", "--username", "bad user!", "--config", path}, false, &bytes.Buffer{}); err == nil {
		t.Fatalf("invalid username was accepted")
	}
}

// extractField returns the value of a key=value line.
func extractField(t *testing.T, output, field string) string {
	t.Helper()
	rx := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(field) + `=(.*)$`)
	m := rx.FindStringSubmatch(output)
	if len(m) != 2 {
		t.Fatalf("output has no %q field: %s", field, output)
	}
	return strings.TrimSpace(m[1])
}
