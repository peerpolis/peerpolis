package youtubesource

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/lrstanley/go-ytdlp"
)

// SessionState is the stable verdict vocabulary for YouTube sessions (Core M29).
// Clients must treat unknown values as session_unknown, never as success.
type SessionState string

const (
	// SessionOK means the source is enabled and its binary/API configuration is usable.
	SessionOK SessionState = "ok"
	// SessionDisabled means [youtube] is disabled.
	SessionDisabled SessionState = "disabled"
	// SessionNoBinary means no usable yt-dlp binary was found.
	SessionNoBinary SessionState = "binary_missing"
	// SessionNetwork means the last interaction failed at the transport layer.
	SessionNetwork SessionState = "network"
	// SessionConsentWall means YouTube asked for a consent/cookie acceptance.
	SessionConsentWall SessionState = "consent_wall"
	// SessionAgeWall means the content is age-restricted and needs credentials.
	SessionAgeWall SessionState = "age_wall"
	// SessionPrivate means the item is private or unavailable (not a session problem).
	SessionPrivate SessionState = "private_unavailable"
	// SessionExpired means the configured session/cookies are stale or rejected.
	SessionExpired SessionState = "session_expired"
	// SessionUnknown covers anything the engine could not classify.
	SessionUnknown SessionState = "unknown"
)

// SessionStatus is the credential-free session verdict exposed to clients. It never
// carries cookie contents, cookie paths, URLs or account identifiers.
type SessionStatus struct {
	State             SessionState `json:"state"`
	Reason            string       `json:"reason,omitempty"`
	BinaryState       string       `json:"binary_state,omitempty"`
	BinaryVersion     string       `json:"binary_version,omitempty"`
	YouTubeMusicAPI   bool         `json:"youtube_music_api"`
	CookiesConfigured bool         `json:"cookies_configured"`
	CookiesPresent    bool         `json:"cookies_present"`
	Enabled           bool         `json:"enabled"`
	RenewalHint       string       `json:"renewal_hint,omitempty"`
	CheckedAtUnix     int64        `json:"checked_at_unix"`
}

// SessionRenewalHint is the documented, credential-free renewal guidance.
const SessionRenewalHint = "Export your browser cookies in Netscape format to [youtube].cookies_file and retry; credential contents are read by yt-dlp only and never leave this device."

// sessionIssue remembers the last classified upstream problem so the status RPC can
// explain a failure without performing extra network work. It expires so a stale
// failure does not masquerade as the current state forever.
type sessionIssue struct {
	state  SessionState
	reason string
	at     time.Time
}

// forgetSessionIssue clears the cached verdict (tests and successful operations).
func (s *Service) forgetSessionIssue() {
	if s == nil {
		return
	}
	s.sessionMu.Lock()
	s.lastIssue = sessionIssue{}
	s.sessionMu.Unlock()
}

func (s *Service) noteSessionIssue(err error) {
	if s == nil || err == nil {
		return
	}
	state, reason := classifySessionError(err)
	if state == "" {
		return
	}
	s.sessionMu.Lock()
	now := s.now
	if now == nil {
		now = time.Now
	}
	s.lastIssue = sessionIssue{state: state, reason: reason, at: now()}
	s.sessionMu.Unlock()
}

// SetSessionClock overrides the clock used for issue expiry (tests).
func (s *Service) SetSessionClock(fn func() time.Time) {
	if s == nil || fn == nil {
		return
	}
	s.sessionMu.Lock()
	s.now = fn
	s.sessionMu.Unlock()
}

// applyAuth adds the configured cookie file to a yt-dlp command. The file is only
// attached when it exists and is a regular file; a missing file is reported through
// the session verdict instead of failing every command.
func (s *Service) applyAuth(cmd *ytdlp.Command) {
	if s == nil || cmd == nil {
		return
	}
	cfg := s.currentConfig()
	path := strings.TrimSpace(cfg.CookiesFile)
	if path == "" {
		return
	}
	info, err := os.Stat(path)
	if err != nil || info.IsDir() {
		return
	}
	cmd.Cookies(path)
}

// CookiesConfigured reports whether a cookie file path is configured, and whether it
// currently exists. Neither the path nor its contents leave the daemon.
func (s *Service) CookiesConfigured() (configured, present bool) {
	if s == nil {
		return false, false
	}
	cfg := s.currentConfig()
	path := strings.TrimSpace(cfg.CookiesFile)
	if path == "" {
		return false, false
	}
	info, err := os.Stat(path)
	return true, err == nil && !info.IsDir()
}

// SessionStatus builds the credential-free verdict. It performs no network call: the
// binary probe is local and the last upstream issue (if any, still fresh) supplies the
// consent/age/expired/network classification.
func (s *Service) SessionStatus(ctx context.Context) SessionStatus {
	out := SessionStatus{
		State:         SessionUnknown,
		Enabled:       false,
		CheckedAtUnix: time.Now().UTC().Unix(),
	}
	if s == nil {
		return out
	}
	cfg := s.currentConfig()
	out.Enabled = cfg.Enabled
	out.YouTubeMusicAPI = cfg.UseYouTubeMusicAPI
	out.CookiesConfigured, out.CookiesPresent = s.CookiesConfigured()
	if cookiesConfigured, cookiesPresent := out.CookiesConfigured, out.CookiesPresent; cookiesConfigured && !cookiesPresent {
		out.RenewalHint = SessionRenewalHint
	}
	if !cfg.Enabled {
		out.State = SessionDisabled
		return out
	}
	cap := s.Probe(ctx)
	out.BinaryState = string(cap.State)
	out.BinaryVersion = cap.YtDlpVersion
	switch cap.State {
	case CapabilityDisabled:
		out.State = SessionDisabled
	case CapabilityMissing, CapabilityInvalidBinary:
		out.State = SessionNoBinary
		out.Reason = cap.Message
	case CapabilityOutdated:
		// An outdated binary still works for session purposes; report ok but surface
		// the recommendation through the probe surface.
		out.State = SessionOK
	default:
		out.State = SessionOK
	}

	s.sessionMu.Lock()
	issue := s.lastIssue
	s.sessionMu.Unlock()
	nowFn := time.Now
	if s.now != nil {
		nowFn = s.now
	}
	now := nowFn()
	if issue.state != "" && now.Sub(issue.at) <= sessionIssueTTL {
		out.State = issue.state
		out.Reason = issue.reason
		if issue.state == SessionExpired || issue.state == SessionConsentWall || issue.state == SessionAgeWall {
			out.RenewalHint = SessionRenewalHint
		}
	}
	return out
}

// sessionIssueTTL bounds how long a classified failure is reported as the current state.
const sessionIssueTTL = 15 * time.Minute

// classifySessionError maps a transport or extraction failure to the stable vocabulary.
func classifySessionError(err error) (SessionState, string) {
	if err == nil {
		return "", ""
	}
	msg := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return SessionNetwork, "request timed out or was cancelled"
	case isNetworkError(err):
		return SessionNetwork, "network unavailable"
	case strings.Contains(msg, "sign in to confirm your age"),
		strings.Contains(msg, "age-restricted"),
		strings.Contains(msg, "age restricted"),
		strings.Contains(msg, "age_check_required"):
		return SessionAgeWall, "age-restricted content requires credentials"
	case strings.Contains(msg, "consent"):
		return SessionConsentWall, "YouTube asked for consent/cookie acceptance"
	// The private/unavailable vocabulary wins over the generic sign-in wording: a
	// private item often says "sign in if you have access" without being a session
	// problem at all.
	case strings.Contains(msg, "private video"),
		strings.Contains(msg, "video unavailable"),
		strings.Contains(msg, "playlist does not exist"),
		strings.Contains(msg, "this video is unavailable"),
		strings.Contains(msg, "removed by the uploader"):
		return SessionPrivate, "the item is private or unavailable"
	case strings.Contains(msg, "http status 401"),
		strings.Contains(msg, "http status 403"),
		strings.Contains(msg, "login_required"),
		strings.Contains(msg, "sign in"),
		strings.Contains(msg, "cookies"):
		return SessionExpired, "the YouTube session or cookies are missing, stale or rejected"
	}
	return SessionUnknown, ""
}

// isNetworkError detects transport-level failures without matching arbitrary text.
func isNetworkError(err error) bool {
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var urlErr interface{ Unwrap() error }
	_ = urlErr
	return errors.Is(err, net.ErrClosed) || errors.Is(err, http.ErrServerClosed)
}
