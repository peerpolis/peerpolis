package api

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestM34CredentialSealedRoundTripAndRotation proves the reversible credential
// storage, key-file permissions, AAD binding and rotation.
func TestM34CredentialSealedRoundTripAndRotation(t *testing.T) {
	dir := t.TempDir()
	key, err := GenerateMediaServerKey()
	if err != nil {
		t.Fatalf("GenerateMediaServerKey: %v", err)
	}
	password, err := GenerateMediaServerPassword()
	if err != nil {
		t.Fatalf("GenerateMediaServerPassword: %v", err)
	}
	if len(password) != 24 {
		t.Fatalf("password length=%d, want 24", len(password))
	}

	sealed, err := SealMediaServerPassword(password, "peerpolis", key)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if !strings.HasPrefix(sealed, "v1:") {
		t.Fatalf("sealed blob lacks v1 prefix: %q", sealed)
	}
	opened, err := OpenMediaServerPassword(sealed, "peerpolis", key)
	if err != nil || opened != password {
		t.Fatalf("Open round-trip failed: %v", err)
	}

	// A different key cannot open it.
	otherKey, _ := GenerateMediaServerKey()
	if _, err := OpenMediaServerPassword(sealed, "peerpolis", otherKey); err == nil {
		t.Fatalf("wrong key opened the sealed password")
	}
	// A different username is different AAD, so the blob is invalid.
	if _, err := OpenMediaServerPassword(sealed, "someone-else", key); err == nil {
		t.Fatalf("renamed user opened the sealed password")
	}

	// Key file is written 0600 and read back.
	keyPath := filepath.Join(dir, "mediaserver.key")
	if err := WriteMediaServerKey(keyPath, key); err != nil {
		t.Fatalf("WriteMediaServerKey: %v", err)
	}
	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("stat key: %v", err)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		t.Fatalf("key file mode=%o, want 0600", perm)
	}
	loaded, err := ReadMediaServerKey(keyPath)
	if err != nil || string(loaded) != string(key) {
		t.Fatalf("ReadMediaServerKey round-trip: %v", err)
	}

	// A world-readable key file is rejected.
	loosePath := filepath.Join(dir, "loose.key")
	if err := os.WriteFile(loosePath, []byte(base64.RawURLEncoding.EncodeToString(key)+"\n"), 0o644); err != nil {
		t.Fatalf("write loose key: %v", err)
	}
	if _, err := ReadMediaServerKey(loosePath); err == nil {
		t.Fatalf("0644 key file was accepted")
	}

	// Rotation: the old password stops working, the new one works.
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, nil)
	if _, body := getSubsonic(t, f, "ping", subsonicAuthValues("", "aa11", nil)); !strings.Contains(string(body), `status="ok"`) {
		t.Fatalf("baseline credential failed: %s", body)
	}

	newPassword, _ := GenerateMediaServerPassword()
	newSealed, err := SealMediaServerPassword(newPassword, "peerpolis", key)
	if err != nil {
		t.Fatalf("seal rotated password: %v", err)
	}
	rotated, err := NewMediaServer(MediaServerOptions{
		Bind:           "127.0.0.1:0",
		AllowLAN:       true,
		Subsonic:       true,
		Username:       "peerpolis",
		PasswordSealed: newSealed,
		KeyFile:        keyPath,
		DeviceID:       "device-rotated",
		Library:        lib,
		DisableSSDP:    true,
	})
	if err != nil {
		t.Fatalf("rotated NewMediaServer: %v", err)
	}
	if _, code := rotated.cred.verify("peerpolis", md5Hex(newPassword+"aa11"), "aa11", ""); code != 0 {
		t.Fatalf("rotated server rejected the new password: %d", code)
	}
	if _, code := rotated.cred.verify("peerpolis", md5Hex(f.password+"aa11"), "aa11", ""); code == 0 {
		t.Fatalf("rotated server still accepted the previous password")
	}
}

// TestM34AuthRateLimitThrottlesRepeatedFailures proves the per-IP failure budget
// stops verification work once exhausted and recovers after the window.
func TestM34AuthRateLimitThrottlesRepeatedFailures(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	throttle := newMediaServerAuthThrottle(3, time.Minute, clock)
	ip := "192.168.1.20"
	for i := 0; i < 3; i++ {
		if !throttle.allow(ip) {
			t.Fatalf("attempt %d should be allowed", i+1)
		}
		throttle.noteFailure(ip)
	}
	if throttle.allow(ip) {
		t.Fatalf("4th attempt should be throttled")
	}
	if !throttle.allow("192.168.1.21") {
		t.Fatalf("unrelated IPs must stay allowed")
	}
	now = now.Add(2 * time.Minute)
	if !throttle.allow(ip) {
		t.Fatalf("window expiry should restore the budget")
	}

	// The server returns error 40 immediately while throttled.
	lib, _ := standardLibrary(t)
	f := startMediaServer(t, lib, func(o *MediaServerOptions) {
		o.Clock = func() time.Time { return now }
	})
	bad := func() string {
		values := subsonicAuthValues("", "aa11", nil)
		values.Set("t", strings.Repeat("0", 32))
		_, body := getSubsonic(t, f, "ping", values)
		return string(body)
	}
	for i := 0; i < mediaServerAuthFailureLimit+2; i++ {
		body := bad()
		if !strings.Contains(body, `code="40"`) {
			t.Fatalf("attempt %d: expected code 40, got %s", i+1, body)
		}
	}
	telemetry := f.server.MediaServerTelemetry()
	if telemetry.AuthFailuresTotal == 0 {
		t.Fatalf("auth failure counter was not incremented")
	}
	if !strings.Contains(bad(), "Too many failed authentication attempts") {
		t.Fatalf("throttle message missing after the failure budget")
	}
}
