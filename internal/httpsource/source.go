// Package httpsource implements the generic, hardened external HTTP data plane
// used by the archive.org provider (Core M20). It intentionally has no
// archive.org knowledge: callers supply a URL and a host policy.
package httpsource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const (
	defaultTimeout      = 60 * time.Second
	defaultMaxRedirects = 5
	defaultMaxBytes     = uint64(40 << 30) // 40 GiB hard ceiling for one file
	partSuffix          = ".part"
)

var (
	ErrPolicyDenied     = errors.New("httpsource: host policy denied")
	ErrSchemeDenied     = errors.New("httpsource: scheme not allowed")
	ErrTooLarge         = errors.New("httpsource: response exceeds size cap")
	ErrBadRedirect      = errors.New("httpsource: redirect not allowed")
	ErrSizeMismatch     = errors.New("httpsource: size mismatch")
	ErrHashMismatch     = errors.New("httpsource: hash mismatch")
	ErrRangeUnsupported = errors.New("httpsource: server does not honor Range")
)

// Policy is the allowlist/denylist host policy. A literal "*" matches every
// public host. Allowlist takes priority over denylist. Loopback/private/
// link-local/metadata targets are refused unless AllowPrivate is set; plain
// http:// is refused unless AllowLoopbackHTTP is set and the host is loopback
// (hermetic tests only).
type Policy struct {
	Mode              string // denylist|allowlist
	Allowlist         []string
	Denylist          []string
	AllowPrivate      bool
	AllowLoopbackHTTP bool
}

// Config configures a Client.
type Config struct {
	UserAgent    string
	Timeout      time.Duration
	MaxRedirects int
	MaxBytes     uint64
	Policy       Policy
	// RatePerSecond bounds requests per second across all hosts (0 = unlimited).
	RatePerSecond float64
	Burst         int
}

type destLockEntry struct {
	mu   sync.Mutex
	refs int
}

// Client is a hardened external HTTP client.
type Client struct {
	cfg     Config
	client  *http.Client
	limiter *rate.Limiter

	destMu    sync.Mutex
	destLocks map[string]*destLockEntry
}

// lockDest serializes downloads targeting the same canonical destination path.
// The returned function releases the lock and reference-counted entry.
func (c *Client) lockDest(dest string) func() {
	key := filepath.Clean(dest)
	c.destMu.Lock()
	if c.destLocks == nil {
		c.destLocks = make(map[string]*destLockEntry)
	}
	entry := c.destLocks[key]
	if entry == nil {
		entry = &destLockEntry{}
		c.destLocks[key] = entry
	}
	entry.refs++
	c.destMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		c.destMu.Lock()
		entry.refs--
		if entry.refs == 0 && c.destLocks[key] == entry {
			delete(c.destLocks, key)
		}
		c.destMu.Unlock()
	}
}

// Probe is a lightweight HEAD/Range probe result.
type Probe struct {
	Size         uint64
	ContentType  string
	ETag         string
	LastModified string
	AcceptRanges bool
}

// DownloadRequest describes one file download.
type DownloadRequest struct {
	URL          string
	DestPath     string
	MaxBytes     uint64
	ExpectedSize uint64
	SHA256       string
	Progress     func(done, total uint64)
}

// DownloadResult reports a completed download.
type DownloadResult struct {
	Size         uint64
	SHA256       string
	ETag         string
	LastModified string
}

// New constructs a Client.
func New(cfg Config) (*Client, error) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultTimeout
	}
	if cfg.MaxRedirects <= 0 {
		cfg.MaxRedirects = defaultMaxRedirects
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = defaultMaxBytes
	}
	cfg.Policy.Mode = strings.ToLower(strings.TrimSpace(cfg.Policy.Mode))
	if cfg.Policy.Mode == "" {
		cfg.Policy.Mode = "denylist"
	}
	if cfg.Policy.Mode != "denylist" && cfg.Policy.Mode != "allowlist" {
		return nil, fmt.Errorf("httpsource: invalid policy mode %q", cfg.Policy.Mode)
	}
	c := &Client{cfg: cfg}
	if cfg.RatePerSecond > 0 {
		burst := cfg.Burst
		if burst <= 0 {
			burst = 1
		}
		c.limiter = rate.NewLimiter(rate.Limit(cfg.RatePerSecond), burst)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DisableCompression = true
	c.client = &http.Client{
		Timeout:   cfg.Timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= cfg.MaxRedirects {
				return fmt.Errorf("%w: too many redirects", ErrBadRedirect)
			}
			if err := c.validateURL(req.Context(), req.URL); err != nil {
				return err
			}
			// Cross-origin redirects must not carry caller credentials.
			origin := via[0].URL.Scheme + "://" + via[0].URL.Host
			next := req.URL.Scheme + "://" + req.URL.Host
			if !strings.EqualFold(origin, next) {
				req.Header.Del("Authorization")
				req.Header.Del("Cookie")
				req.Header.Del("Proxy-Authorization")
			}
			return nil
		},
	}
	return c, nil
}

// validateURL applies scheme and host policy, including DNS resolution for
// private/link-local/loopback targets.
func (c *Client) validateURL(ctx context.Context, u *url.URL) error {
	if u == nil || u.Hostname() == "" {
		return fmt.Errorf("%w: empty host", ErrPolicyDenied)
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	loopback := isLoopbackHost(host)
	if u.User != nil {
		return fmt.Errorf("%w: userinfo not allowed", ErrPolicyDenied)
	}
	if scheme != "https" {
		if !(scheme == "http" && c.cfg.Policy.AllowLoopbackHTTP && loopback) {
			return fmt.Errorf("%w: %q", ErrSchemeDenied, scheme)
		}
	}
	allowed := matchHostList(c.cfg.Policy.Allowlist, host)
	denied := matchHostList(c.cfg.Policy.Denylist, host)
	if allowed {
		// allowlist priority over denylist
	} else if c.cfg.Policy.Mode == "allowlist" {
		return fmt.Errorf("%w: %s not in allowlist", ErrPolicyDenied, host)
	} else if denied {
		return fmt.Errorf("%w: %s in denylist", ErrPolicyDenied, host)
	}
	// Hard SSRF floor. AllowPrivate only relaxes the resolved-IP check, never
	// the non-loopback scheme check above.
	if !c.cfg.Policy.AllowPrivate {
		if loopback && !c.cfg.Policy.AllowLoopbackHTTP {
			return fmt.Errorf("%w: loopback host", ErrPolicyDenied)
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return fmt.Errorf("httpsource: resolve host %q: %w", host, err)
		}
		for _, ip := range ips {
			if isBlockedIP(ip.IP) {
				return fmt.Errorf("%w: private/reserved address", ErrPolicyDenied)
			}
		}
	} else if loopback {
		if !c.cfg.Policy.AllowLoopbackHTTP {
			return fmt.Errorf("%w: loopback host", ErrPolicyDenied)
		}
	}
	return nil
}

func matchHostList(list []string, host string) bool {
	host = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	for _, raw := range list {
		pattern := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(raw), "."))
		if pattern == "" {
			continue
		}
		if pattern == "*" {
			return true
		}
		if strings.HasPrefix(pattern, "*.") {
			suffix := pattern[1:] // ".archive.org"
			if strings.HasSuffix(host, suffix) {
				return true
			}
			continue
		}
		if host == pattern {
			return true
		}
	}
	return false
}

func isLoopbackHost(host string) bool {
	ip := net.ParseIP(host)
	if ip != nil {
		return ip.IsLoopback()
	}
	return strings.EqualFold(host, "localhost")
}

func isBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsUnspecified() || ip.IsMulticast() {
		return true
	}
	// IPv4 metadata services.
	if v4 := ip.To4(); v4 != nil {
		if v4[0] == 169 && v4[1] == 254 {
			return true
		}
	}
	return false
}

func (c *Client) wait(ctx context.Context) error {
	if c.limiter == nil {
		return nil
	}
	return c.limiter.Wait(ctx)
}

func (c *Client) newRequest(ctx context.Context, method, rawURL string) (*http.Request, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil, fmt.Errorf("httpsource: parse url: %w", err)
	}
	if err := c.validateURL(ctx, u); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("httpsource: build request: %w", err)
	}
	if ua := strings.TrimSpace(c.cfg.UserAgent); ua != "" {
		req.Header.Set("User-Agent", ua)
	}
	return req, nil
}

// Probe resolves size/content type using HEAD, falling back to a one-byte Range
// GET for servers that reject HEAD.
func (c *Client) Probe(ctx context.Context, rawURL string) (Probe, error) {
	if err := c.wait(ctx); err != nil {
		return Probe{}, err
	}
	req, err := c.newRequest(ctx, http.MethodHead, rawURL)
	if err != nil {
		return Probe{}, err
	}
	resp, err := c.client.Do(req)
	if err == nil {
		defer resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			p := Probe{ContentType: resp.Header.Get("Content-Type"), ETag: resp.Header.Get("ETag"),
				LastModified: resp.Header.Get("Last-Modified"),
				AcceptRanges: strings.Contains(strings.ToLower(resp.Header.Get("Accept-Ranges")), "bytes")}
			if n, perr := strconv.ParseUint(strings.TrimSpace(resp.Header.Get("Content-Length")), 10, 64); perr == nil {
				p.Size = n
			}
			return p, nil
		}
	}
	if err := c.wait(ctx); err != nil {
		return Probe{}, err
	}
	req, err = c.newRequest(ctx, http.MethodGet, rawURL)
	if err != nil {
		return Probe{}, err
	}
	req.Header.Set("Range", "bytes=0-0")
	resp, err = c.client.Do(req)
	if err != nil {
		return Probe{}, fmt.Errorf("httpsource: probe %s: %w", redactURL(rawURL), err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return Probe{}, fmt.Errorf("httpsource: probe %s: HTTP %d", redactURL(rawURL), resp.StatusCode)
	}
	p := Probe{ContentType: resp.Header.Get("Content-Type"), ETag: resp.Header.Get("ETag"),
		LastModified: resp.Header.Get("Last-Modified"),
		AcceptRanges: resp.StatusCode == http.StatusPartialContent}
	if resp.StatusCode == http.StatusPartialContent {
		if _, total, ok := parseContentRange(resp.Header.Get("Content-Range")); ok {
			p.Size = uint64(total)
		}
	} else if n, perr := strconv.ParseUint(strings.TrimSpace(resp.Header.Get("Content-Length")), 10, 64); perr == nil {
		p.Size = n
	}
	return p, nil
}

// Download fetches rawURL into DestPath, resuming a prior .part file when the
// server exposes validators, and verifies size/SHA-256 when supplied.
func (c *Client) Download(ctx context.Context, req DownloadRequest) (DownloadResult, error) {
	if strings.TrimSpace(req.DestPath) == "" {
		return DownloadResult{}, errors.New("httpsource: empty destination")
	}
	unlockDest := c.lockDest(req.DestPath)
	defer unlockDest()
	maxBytes := req.MaxBytes
	if maxBytes == 0 {
		maxBytes = c.cfg.MaxBytes
	}
	probe, _ := c.Probe(ctx, req.URL)
	if req.ExpectedSize > 0 && probe.Size > 0 && req.ExpectedSize != probe.Size {
		return DownloadResult{}, fmt.Errorf("%w: expected %d got %d", ErrSizeMismatch, req.ExpectedSize, probe.Size)
	}
	if probe.Size > maxBytes {
		return DownloadResult{}, fmt.Errorf("%w: %d > %d", ErrTooLarge, probe.Size, maxBytes)
	}
	dest := req.DestPath
	if err := os.MkdirAll(filepath.Dir(dest), 0o750); err != nil {
		return DownloadResult{}, fmt.Errorf("httpsource: create destination dir: %w", err)
	}
	part := dest + partSuffix
	offset := int64(0)
	etag := ""
	lastMod := ""
	if st, err := os.Stat(part); err == nil {
		offset = st.Size()
	}
	if offset > 0 {
		metaPath := part + ".meta"
		if raw, err := os.ReadFile(metaPath); err == nil {
			lines := strings.Split(string(raw), "\n")
			if len(lines) >= 2 {
				etag, lastMod = strings.TrimSpace(lines[0]), strings.TrimSpace(lines[1])
			}
		}
		if etag == "" && lastMod == "" {
			offset = 0
			_ = os.Remove(part)
		}
	}
	if err := c.wait(ctx); err != nil {
		return DownloadResult{}, err
	}
	httpReq, err := c.newRequest(ctx, http.MethodGet, req.URL)
	if err != nil {
		return DownloadResult{}, err
	}
	if offset > 0 {
		httpReq.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
		if etag != "" {
			httpReq.Header.Set("If-Range", etag)
		} else if lastMod != "" {
			httpReq.Header.Set("If-Range", lastMod)
		}
	}
	resp, err := c.client.Do(httpReq)
	if err != nil {
		return DownloadResult{}, fmt.Errorf("httpsource: download %s: %w", redactURL(req.URL), err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusPartialContent:
		if offset == 0 {
			return DownloadResult{}, errors.New("httpsource: unexpected partial response")
		}
	case http.StatusOK:
		offset = 0
		_ = os.Remove(part)
	case http.StatusRequestedRangeNotSatisfiable:
		// A complete part file with matching validators is already downloaded.
		if probe.Size > 0 && uint64(offset) == probe.Size {
			_ = os.Rename(part, dest)
			_ = os.Remove(part + ".meta")
			return c.finalizeDownload(dest, req)
		}
		return DownloadResult{}, fmt.Errorf("httpsource: range rejected")
	default:
		return DownloadResult{}, fmt.Errorf("httpsource: download %s: HTTP %d", redactURL(req.URL), resp.StatusCode)
	}
	expectedSize := req.ExpectedSize
	if expectedSize == 0 {
		switch resp.StatusCode {
		case http.StatusPartialContent:
			if _, total, ok := parseContentRange(resp.Header.Get("Content-Range")); ok && total > 0 {
				expectedSize = uint64(total)
			}
		case http.StatusOK:
			if resp.ContentLength > 0 {
				expectedSize = uint64(resp.ContentLength)
			}
		}
		if expectedSize == 0 && probe.Size > 0 {
			expectedSize = probe.Size
		}
	}
	f, err := os.OpenFile(part, os.O_CREATE|os.O_WRONLY, 0o640)
	if err != nil {
		return DownloadResult{}, fmt.Errorf("httpsource: open part: %w", err)
	}
	if offset > 0 {
		if _, err := f.Seek(offset, io.SeekStart); err != nil {
			_ = f.Close()
			return DownloadResult{}, err
		}
	}
	if etag == "" {
		etag = resp.Header.Get("ETag")
	}
	if lastMod == "" {
		lastMod = resp.Header.Get("Last-Modified")
	}
	_ = os.WriteFile(part+".meta", []byte(etag+"\n"+lastMod+"\n"), 0o640)
	written := uint64(offset)
	buf := make([]byte, 256*1024)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			written += uint64(n)
			if written > maxBytes {
				_ = f.Close()
				_ = os.Remove(part)
				return DownloadResult{}, fmt.Errorf("%w: %d > %d", ErrTooLarge, written, maxBytes)
			}
			if _, werr := f.Write(buf[:n]); werr != nil {
				_ = f.Close()
				return DownloadResult{}, fmt.Errorf("httpsource: write part: %w", werr)
			}
			if req.Progress != nil {
				total := probe.Size
				if total == 0 {
					total = written
				}
				req.Progress(written, total)
			}
		}
		if readErr == io.EOF {
			if expectedSize > 0 && written != expectedSize {
				_ = f.Close()
				return DownloadResult{}, fmt.Errorf("%w: downloaded %d of %d bytes", ErrSizeMismatch, written, expectedSize)
			}
			break
		}
		if readErr != nil {
			_ = f.Close()
			if errors.Is(readErr, io.ErrUnexpectedEOF) && expectedSize > 0 && written != expectedSize {
				return DownloadResult{}, fmt.Errorf("%w: downloaded %d of %d bytes", ErrSizeMismatch, written, expectedSize)
			}
			return DownloadResult{}, fmt.Errorf("httpsource: read body: %w", readErr)
		}
		if err := ctx.Err(); err != nil {
			_ = f.Close()
			return DownloadResult{}, err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return DownloadResult{}, err
	}
	if err := f.Close(); err != nil {
		return DownloadResult{}, err
	}
	if err := os.Rename(part, dest); err != nil {
		return DownloadResult{}, fmt.Errorf("httpsource: finalize download: %w", err)
	}
	_ = os.Remove(part + ".meta")
	return c.finalizeDownload(dest, req)
}

func (c *Client) finalizeDownload(dest string, req DownloadRequest) (DownloadResult, error) {
	f, err := os.Open(dest)
	if err != nil {
		return DownloadResult{}, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return DownloadResult{}, err
	}
	sum := hex.EncodeToString(h.Sum(nil))
	if req.ExpectedSize > 0 && uint64(n) != req.ExpectedSize {
		return DownloadResult{}, fmt.Errorf("%w: expected %d got %d", ErrSizeMismatch, req.ExpectedSize, n)
	}
	if strings.TrimSpace(req.SHA256) != "" && !strings.EqualFold(strings.TrimSpace(req.SHA256), sum) {
		return DownloadResult{}, fmt.Errorf("%w: sha256 mismatch", ErrHashMismatch)
	}
	return DownloadResult{Size: uint64(n), SHA256: sum}, nil
}

// ReadRange fetches a byte range. It is used by ZIP central-directory reads and
// archive seed boundary/webseed fills.
func (c *Client) ReadRange(ctx context.Context, rawURL string, off, length int64) ([]byte, error) {
	if off < 0 || length < 0 {
		return nil, errors.New("httpsource: negative range")
	}
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	req, err := c.newRequest(ctx, http.MethodGet, rawURL)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("httpsource: range %s: %w", redactURL(rawURL), err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		if resp.StatusCode == http.StatusOK {
			return nil, ErrRangeUnsupported
		}
		return nil, fmt.Errorf("httpsource: range %s: HTTP %d", redactURL(rawURL), resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, length+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > length {
		data = data[:length]
	}
	return data, nil
}

func parseContentRange(raw string) (start, total int64, ok bool) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(strings.ToLower(raw), "bytes ") {
		return 0, 0, false
	}
	rest := strings.TrimSpace(raw[len("bytes "):])
	parts := strings.Split(rest, "/")
	if len(parts) != 2 {
		return 0, 0, false
	}
	rangePart := strings.TrimSpace(parts[0])
	totalPart := strings.TrimSpace(parts[1])
	if totalPart == "*" {
		return 0, 0, false
	}
	total, err := strconv.ParseInt(totalPart, 10, 64)
	if err != nil || total < 0 {
		return 0, 0, false
	}
	rp := strings.Split(rangePart, "-")
	if len(rp) != 2 {
		return 0, 0, false
	}
	start, err = strconv.ParseInt(strings.TrimSpace(rp[0]), 10, 64)
	if err != nil || start < 0 {
		return 0, 0, false
	}
	return start, total, true
}

func redactURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "<url>"
	}
	return u.Scheme + "://" + u.Host + u.EscapedPath()
}

// OpenRangeReader returns a lazy io.ReadSeekCloser backed by HTTP Range requests.
// It is used by the local loopback stream proxy for archive HTTP sources.
func (c *Client) OpenRangeReader(ctx context.Context, rawURL string, size int64) (io.ReadSeekCloser, error) {
	if size < 0 {
		return nil, errors.New("httpsource: negative size")
	}
	if err := c.wait(ctx); err != nil {
		return nil, err
	}
	req, err := c.newRequest(ctx, http.MethodHead, rawURL)
	if err != nil {
		return nil, err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("httpsource: open reader %s: %w", redactURL(rawURL), err)
	}
	_ = resp.Body.Close()
	return &rangeReadSeeker{ctx: ctx, client: c, url: rawURL, size: size}, nil
}

type rangeReadSeeker struct {
	ctx    context.Context
	client *Client
	url    string
	size   int64
	pos    int64
}

func (r *rangeReadSeeker) Read(p []byte) (int, error) {
	if r.pos >= r.size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	length := int64(len(p))
	if remain := r.size - r.pos; length > remain {
		length = remain
	}
	data, err := r.client.ReadRange(r.ctx, r.url, r.pos, length)
	if err != nil {
		return 0, err
	}
	n := copy(p, data)
	r.pos += int64(n)
	return n, nil
}

func (r *rangeReadSeeker) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.pos + offset
	case io.SeekEnd:
		next = r.size + offset
	default:
		return 0, errors.New("httpsource: invalid seek whence")
	}
	if next < 0 {
		return 0, errors.New("httpsource: negative seek")
	}
	r.pos = next
	return next, nil
}

func (r *rangeReadSeeker) Close() error { return nil }
