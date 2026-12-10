package api

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/md5" //nolint:gosec // Subsonic token auth is defined as md5(password+salt).
	"crypto/rand"
	"crypto/subtle"
	"encoding/base32"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

const (
	// mediaServerSealedAADPrefix binds a sealed password blob to the media-server
	// credential purpose and to the username, so renaming the user invalidates it.
	mediaServerSealedAADPrefix = "peerpolis-mediaserver-v1|"
	// mediaServerKeyBytes is the AES-256 key length.
	mediaServerKeyBytes = 32
	// mediaServerPasswordBytes yields a 24-character base32 password (~120 bits).
	mediaServerPasswordBytes = 15
	// DefaultMediaServerKeyFileName is the key file written next to config.toml.
	DefaultMediaServerKeyFileName = "mediaserver.key"
	// mediaServerAuthFailureLimit is the per-IP failure budget inside the window.
	mediaServerAuthFailureLimit = 10
	// mediaServerAuthFailureWindow is the throttle window.
	mediaServerAuthFailureWindow = time.Minute
)

var (
	// ErrMediaServerCredentialUnavailable means no usable password is configured.
	ErrMediaServerCredentialUnavailable = errors.New("mediaserver: credential not configured")
	// ErrMediaServerKeyInvalid means the key file is missing, mis-permissioned or malformed.
	ErrMediaServerKeyInvalid = errors.New("mediaserver: invalid credential key")
)

// GenerateMediaServerKey returns a fresh 32-byte AES-256 key.
func GenerateMediaServerKey() ([]byte, error) {
	key := make([]byte, mediaServerKeyBytes)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("mediaserver: generate key: %w", err)
	}
	return key, nil
}

// GenerateMediaServerPassword returns a fresh 24-character base32 password.
func GenerateMediaServerPassword() (string, error) {
	raw := make([]byte, mediaServerPasswordBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("mediaserver: generate password: %w", err)
	}
	encoded := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(raw)
	return strings.ToLower(encoded), nil
}

// SealMediaServerPassword encrypts password for username with AES-256-GCM and
// returns the "v1:" blob stored in config.toml.
//
// The password must remain recoverable because Subsonic token authentication is
// md5(password + client_salt): a one-way hash cannot verify it. This mirrors what
// Navidrome and Airsonic-Advanced do, and the residual risk (a host-level attacker
// who can read both the config and the key file) is documented in SPEC.md M34.
func SealMediaServerPassword(password, username string, key []byte) (string, error) {
	if len(key) != mediaServerKeyBytes {
		return "", fmt.Errorf("%w: key must be %d bytes", ErrMediaServerKeyInvalid, mediaServerKeyBytes)
	}
	gcm, err := newMediaServerGCM(key)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("mediaserver: seal nonce: %w", err)
	}
	sealed := gcm.Seal(nil, nonce, []byte(password), mediaServerAAD(username))
	payload := append(nonce, sealed...)
	return "v1:" + base64.RawURLEncoding.EncodeToString(payload), nil
}

// OpenMediaServerPassword decrypts a "v1:" blob for username.
func OpenMediaServerPassword(sealed, username string, key []byte) (string, error) {
	if len(key) != mediaServerKeyBytes {
		return "", fmt.Errorf("%w: key must be %d bytes", ErrMediaServerKeyInvalid, mediaServerKeyBytes)
	}
	if !strings.HasPrefix(sealed, "v1:") {
		return "", fmt.Errorf("%w: unsupported sealed format", ErrMediaServerKeyInvalid)
	}
	payload, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(sealed, "v1:"))
	if err != nil {
		return "", fmt.Errorf("%w: decode sealed payload: %v", ErrMediaServerKeyInvalid, err)
	}
	gcm, err := newMediaServerGCM(key)
	if err != nil {
		return "", err
	}
	nonceSize := gcm.NonceSize()
	if len(payload) < nonceSize+gcm.Overhead() {
		return "", fmt.Errorf("%w: sealed payload too short", ErrMediaServerKeyInvalid)
	}
	plain, err := gcm.Open(nil, payload[:nonceSize], payload[nonceSize:], mediaServerAAD(username))
	if err != nil {
		return "", fmt.Errorf("%w: open sealed password", ErrMediaServerKeyInvalid)
	}
	return string(plain), nil
}

func newMediaServerGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("mediaserver: aes: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("mediaserver: gcm: %w", err)
	}
	return gcm, nil
}

func mediaServerAAD(username string) []byte {
	return []byte(mediaServerSealedAADPrefix + username)
}

// WriteMediaServerKey writes key base64url-encoded to path with mode 0600,
// creating parent directories when needed.
func WriteMediaServerKey(path string, key []byte) error {
	if len(key) != mediaServerKeyBytes {
		return fmt.Errorf("%w: key must be %d bytes", ErrMediaServerKeyInvalid, mediaServerKeyBytes)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("mediaserver: create key dir: %w", err)
	}
	payload := base64.RawURLEncoding.EncodeToString(key) + "\n"
	if err := os.WriteFile(path, []byte(payload), 0o600); err != nil {
		return fmt.Errorf("mediaserver: write key file: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return fmt.Errorf("mediaserver: chmod key file: %w", err)
	}
	return nil
}

// ReadMediaServerKey reads and validates a 0600 key file.
func ReadMediaServerKey(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrMediaServerKeyInvalid, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: not a regular file", ErrMediaServerKeyInvalid)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: key file must not be group/world accessible (mode 0600)", ErrMediaServerKeyInvalid)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrMediaServerKeyInvalid, err)
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(string(data)))
	if err != nil || len(raw) != mediaServerKeyBytes {
		return nil, fmt.Errorf("%w: key file must contain base64url of %d bytes", ErrMediaServerKeyInvalid, mediaServerKeyBytes)
	}
	return raw, nil
}

// mediaServerCredential is the resolved Subsonic-compatible credential.
type mediaServerCredential struct {
	username   string
	password   string
	configured bool
}

// resolveMediaServerCredential opens the sealed password with keyFile (or the
// default key file next to configPath).
func resolveMediaServerCredential(username, sealed, keyFile, configDir string) (mediaServerCredential, error) {
	cred := mediaServerCredential{username: strings.TrimSpace(username), configured: false}
	if cred.username == "" {
		cred.username = "peerpolis"
	}
	sealed = strings.TrimSpace(sealed)
	if sealed == "" {
		return cred, nil
	}
	path := strings.TrimSpace(keyFile)
	if path == "" {
		path = filepath.Join(configDir, DefaultMediaServerKeyFileName)
	}
	key, err := ReadMediaServerKey(path)
	if err != nil {
		return mediaServerCredential{}, err
	}
	password, err := OpenMediaServerPassword(sealed, cred.username, key)
	if err != nil {
		return mediaServerCredential{}, err
	}
	cred.password = password
	cred.configured = true
	return cred, nil
}

// mediaServerAuthMode classifies how a request authenticated.
type mediaServerAuthMode string

const (
	mediaServerAuthNone    mediaServerAuthMode = "none"
	mediaServerAuthToken   mediaServerAuthMode = "token"
	mediaServerAuthEncoded mediaServerAuthMode = "encoded"
	mediaServerAuthPlain   mediaServerAuthMode = "plain"
)

// verify checks the Subsonic credential parameters and returns the auth mode plus
// a Subsonic error code (0 means authenticated).
func (c *mediaServerCredential) verify(user, token, salt, password string) (mediaServerAuthMode, int) {
	if c == nil || !c.configured || c.password == "" {
		return mediaServerAuthNone, subsonicErrWrongCredentials
	}
	if subtle.ConstantTimeCompare([]byte(user), []byte(c.username)) != 1 {
		return mediaServerAuthNone, subsonicErrWrongCredentials
	}
	switch {
	case token != "" || salt != "":
		if len(token) != 32 || salt == "" {
			return mediaServerAuthNone, subsonicErrMissingParameter
		}
		expected := md5Hex(c.password + salt)
		if subtle.ConstantTimeCompare([]byte(strings.ToLower(token)), []byte(expected)) != 1 {
			return mediaServerAuthNone, subsonicErrWrongCredentials
		}
		return mediaServerAuthToken, 0
	case password != "":
		mode := mediaServerAuthPlain
		candidate := password
		if strings.HasPrefix(password, "enc:") {
			mode = mediaServerAuthEncoded
			raw, err := hex.DecodeString(strings.TrimPrefix(password, "enc:"))
			if err != nil {
				return mediaServerAuthNone, subsonicErrWrongCredentials
			}
			candidate = string(raw)
		}
		if subtle.ConstantTimeCompare([]byte(candidate), []byte(c.password)) != 1 {
			return mediaServerAuthNone, subsonicErrWrongCredentials
		}
		return mode, 0
	default:
		return mediaServerAuthNone, subsonicErrMissingParameter
	}
}

// md5Hex returns the lowercase hex md5 digest of s (Subsonic token definition).
func md5Hex(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}

// mediaServerAuthThrottle is a per-source-IP failure budget. It performs no
// cryptographic work once an address is throttled, so a password-guessing client
// cannot turn the media server into an oracle.
type mediaServerAuthThrottle struct {
	mu      sync.Mutex
	now     func() time.Time
	limit   int
	window  time.Duration
	entries map[string]*mediaServerAuthEntry
}

type mediaServerAuthEntry struct {
	count   int
	resetAt time.Time
}

func newMediaServerAuthThrottle(limit int, window time.Duration, now func() time.Time) *mediaServerAuthThrottle {
	if limit <= 0 {
		limit = mediaServerAuthFailureLimit
	}
	if window <= 0 {
		window = mediaServerAuthFailureWindow
	}
	if now == nil {
		now = time.Now
	}
	return &mediaServerAuthThrottle{
		now:     now,
		limit:   limit,
		window:  window,
		entries: make(map[string]*mediaServerAuthEntry),
	}
}

// allow reports whether ip may attempt a login right now.
func (t *mediaServerAuthThrottle) allow(ip string) bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[ip]
	if !ok {
		return true
	}
	if !t.now().Before(entry.resetAt) {
		delete(t.entries, ip)
		return true
	}
	return entry.count < t.limit
}

// noteFailure records one authentication failure for ip.
func (t *mediaServerAuthThrottle) noteFailure(ip string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	entry, ok := t.entries[ip]
	if !ok || !now.Before(entry.resetAt) {
		t.entries[ip] = &mediaServerAuthEntry{count: 1, resetAt: now.Add(t.window)}
		return
	}
	entry.count++
}

// reset clears the budget for ip after a successful login.
func (t *mediaServerAuthThrottle) reset(ip string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.entries, ip)
}
