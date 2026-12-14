package diag

import (
	"container/list"
	"context"
	"encoding/hex"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// maxDisplaySwarms bounds how many active swarms may be enriched in one
	// diagnostics snapshot. Summaries are already sorted deterministically, so
	// the cap always selects the same subset.
	maxDisplaySwarms = 64
	// maxDisplayGroups bounds the distinct event-log scans per snapshot.
	maxDisplayGroups = 8
	// maxDisplayManifestRows bounds the rows examined per group.
	maxDisplayManifestRows = storage.DefaultManifestBatchRows
	// maxDisplayTagFiles bounds the tag scan of a single manifest. Above it the
	// artist/album fields stay empty instead of doing unbounded work.
	maxDisplayTagFiles = 4096
	// maxDisplayFieldRunes and maxDisplayFieldBytes bound every display value.
	maxDisplayFieldRunes = 120
	maxDisplayFieldBytes = 512
	// swarmDisplayTimeout bounds the optional manifest lookup. A timeout yields a
	// partial result, never a GetDiagnostics error.
	swarmDisplayTimeout = 250 * time.Millisecond
	// displayCacheCapacity and the TTLs keep the polling path cheap. Manifests are
	// content-addressed, so a positive entry is stable; a negative entry expires
	// quickly so a newly published manifest becomes visible.
	displayCacheCapacity    = 256
	displayCachePositiveTTL = 5 * time.Minute
	displayCacheNegativeTTL = 30 * time.Second
)

// SwarmDisplayMetadataProvider resolves already-published display metadata for
// active swarms. *storage.Repository implements it. A nil provider disables the
// display fields (older embedders and tests keep compiling unchanged).
type SwarmDisplayMetadataProvider interface {
	GetManifestsByInfoHashBatch(
		ctx context.Context,
		refs []storage.SwarmManifestRef,
		maxRowsPerGroup int,
	) (map[storage.SwarmManifestRef]*pbv1.ContentManifest, error)
}

// swarmDisplayMetadata is the derived, sanitized projection cached per manifest.
type swarmDisplayMetadata struct {
	title      string
	artist     string
	album      string
	visibility pbv1.SwarmVisibility
	resolved   bool
}

type displayCacheEntry struct {
	key       storage.SwarmManifestRef
	meta      swarmDisplayMetadata
	expiresAt time.Time
}

// displayMetadataCache is a bounded FIFO cache with a per-entry TTL. Reads and
// writes are independent critical sections; the provider call never holds the
// lock, so a slow lookup cannot stall /metrics.
type displayMetadataCache struct {
	mu      sync.Mutex
	entries map[storage.SwarmManifestRef]*list.Element
	order   *list.List
	now     func() time.Time
}

func newDisplayMetadataCache() *displayMetadataCache {
	return &displayMetadataCache{
		entries: make(map[storage.SwarmManifestRef]*list.Element),
		order:   list.New(),
		now:     time.Now,
	}
}

func (c *displayMetadataCache) get(key storage.SwarmManifestRef) (swarmDisplayMetadata, bool) {
	if c == nil {
		return swarmDisplayMetadata{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[key]
	if !ok {
		return swarmDisplayMetadata{}, false
	}
	entry := elem.Value.(*displayCacheEntry)
	if !c.now().Before(entry.expiresAt) {
		c.order.Remove(elem)
		delete(c.entries, key)
		return swarmDisplayMetadata{}, false
	}
	return entry.meta, true
}

func (c *displayMetadataCache) put(key storage.SwarmManifestRef, meta swarmDisplayMetadata) {
	if c == nil {
		return
	}
	ttl := displayCacheNegativeTTL
	if meta.resolved {
		ttl = displayCachePositiveTTL
	}
	expiresAt := c.now().Add(ttl)

	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[key]; ok {
		entry := elem.Value.(*displayCacheEntry)
		entry.meta = meta
		entry.expiresAt = expiresAt
		return
	}
	elem := c.order.PushBack(&displayCacheEntry{key: key, meta: meta, expiresAt: expiresAt})
	c.entries[key] = elem
	for len(c.entries) > displayCacheCapacity {
		front := c.order.Front()
		if front == nil {
			break
		}
		c.order.Remove(front)
		delete(c.entries, front.Value.(*displayCacheEntry).key)
	}
}

// attachSwarmDisplayMetadata fills the M40 fields on summaries in place. It is
// best-effort by design: a missing manifest, a visibility mismatch, a timeout or
// a storage error all leave the fields empty, and GetDiagnostics still succeeds.
func (c *Collector) attachSwarmDisplayMetadata(ctx context.Context, summaries []*pbv1.SwarmBottleneckSummary) {
	if c == nil || c.display == nil || c.displayCache == nil || len(summaries) == 0 {
		return
	}

	type candidate struct {
		summary *pbv1.SwarmBottleneckSummary
		ref     storage.SwarmManifestRef
	}
	candidates := make([]candidate, 0, maxDisplaySwarms)
	groups := make(map[string]struct{}, maxDisplayGroups)
	for _, summary := range summaries {
		if len(candidates) >= maxDisplaySwarms {
			break
		}
		if !displayEligible(summary) {
			continue
		}
		groupID := strings.TrimSpace(summary.GetGroupId())
		if _, ok := groups[groupID]; !ok {
			if len(groups) >= maxDisplayGroups {
				continue
			}
			groups[groupID] = struct{}{}
		}
		candidates = append(candidates, candidate{
			summary: summary,
			ref: storage.SwarmManifestRef{
				GroupID:       groupID,
				InfoHashV2Hex: strings.ToLower(strings.TrimSpace(summary.GetInfoHashV2Hex())),
			},
		})
	}
	if len(candidates) == 0 {
		return
	}

	missed := make([]candidate, 0, len(candidates))
	for _, candidate := range candidates {
		meta, ok := c.displayCache.get(candidate.ref)
		if !ok {
			missed = append(missed, candidate)
			continue
		}
		applySwarmDisplayMetadata(candidate.summary, meta)
	}
	if len(missed) == 0 {
		return
	}

	refs := make([]storage.SwarmManifestRef, len(missed))
	for i := range missed {
		refs[i] = missed[i].ref
	}
	lookupCtx, cancel := context.WithTimeout(ctx, swarmDisplayTimeout)
	defer cancel()
	manifests, err := c.display.GetManifestsByInfoHashBatch(lookupCtx, refs, maxDisplayManifestRows)

	for _, candidate := range missed {
		manifest := manifests[candidate.ref]
		if manifest == nil {
			// Only cache a genuine miss. A failed lookup may be transient, so it is
			// retried on the next snapshot instead of being negatively cached.
			if err == nil {
				c.displayCache.put(candidate.ref, swarmDisplayMetadata{resolved: false})
			}
			continue
		}
		meta := deriveSwarmDisplayMetadata(manifest, candidate.ref.InfoHashV2Hex)
		c.displayCache.put(candidate.ref, meta)
		applySwarmDisplayMetadata(candidate.summary, meta)
	}
}

func applySwarmDisplayMetadata(summary *pbv1.SwarmBottleneckSummary, meta swarmDisplayMetadata) {
	if summary == nil || !meta.resolved {
		return
	}
	if !displayVisibilityMatches(summary, meta.visibility) {
		return
	}
	summary.DisplayTitle = meta.title
	summary.DisplayArtist = meta.artist
	summary.DisplayAlbum = meta.album
}

// displayEligible enforces the plane/visibility pairing of the running swarm. A
// private-plane swarm only accepts ISOLATED metadata; a public-plane swarm only
// accepts HYBRID_RECIPROCAL or PUBLIC_OPEN metadata.
func displayEligible(summary *pbv1.SwarmBottleneckSummary) bool {
	if summary == nil || strings.TrimSpace(summary.GetGroupId()) == "" {
		return false
	}
	if !isDisplayInfoHash(summary.GetInfoHashV2Hex()) {
		return false
	}
	plane := strings.ToLower(strings.TrimSpace(summary.GetClientPlane()))
	switch summary.GetSwarmVisibility() {
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED:
		return plane == "private"
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL,
		pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN:
		return plane == "public"
	default:
		return false
	}
}

// displayVisibilityMatches accepts an exact visibility match or a legacy manifest
// whose visibility predates the field. The running swarm's plane was already
// checked by displayEligible.
func displayVisibilityMatches(summary *pbv1.SwarmBottleneckSummary, manifestVisibility pbv1.SwarmVisibility) bool {
	swarmVisibility := summary.GetSwarmVisibility()
	if swarmVisibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
		return false
	}
	if manifestVisibility == pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
		return true
	}
	return manifestVisibility == swarmVisibility
}

func isDisplayInfoHash(value string) bool {
	value = strings.TrimSpace(value)
	if len(value) != 64 {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 32
}

// deriveSwarmDisplayMetadata applies the M40 precedence: the published manifest
// title, then a single-file title tag, then a multi-file album tag; artist and
// album are unanimous per-file tags. Every value is bounded and redacted.
func deriveSwarmDisplayMetadata(manifest *pbv1.ContentManifest, infoHashHex string) swarmDisplayMetadata {
	meta := swarmDisplayMetadata{
		visibility: manifest.GetSwarmVisibility(),
		resolved:   true,
	}
	meta.title = normalizeDisplayField(manifest.GetTitle(), infoHashHex)
	files := manifest.GetFiles()
	if meta.title == "" {
		if len(files) == 1 {
			meta.title = uniformTagValue(files, "title", infoHashHex)
		} else if len(files) > 1 {
			meta.title = uniformTagValue(files, "album", infoHashHex)
		}
	}
	meta.artist = uniformTagValue(files, "artist", infoHashHex)
	meta.album = uniformTagValue(files, "album", infoHashHex)
	return meta
}

// uniformTagValue returns the sanitized tag value when every file that carries
// the tag agrees (case-insensitively), and empty on the first disagreement.
func uniformTagValue(files []*pbv1.FileEntry, key, infoHashHex string) string {
	if len(files) == 0 || len(files) > maxDisplayTagFiles {
		return ""
	}
	value := ""
	for _, file := range files {
		if file == nil {
			continue
		}
		normalized := normalizeDisplayField(file.GetTags()[key], infoHashHex)
		if normalized == "" {
			continue
		}
		if value == "" {
			value = normalized
			continue
		}
		if !strings.EqualFold(value, normalized) {
			return ""
		}
	}
	return value
}

// normalizeDisplayField returns a safe display value or "" when the value is
// empty, malformed, path/URL-bearing, hash-shaped, filename-shaped, or outside
// the bounds. It never truncates: a rejected value is omitted.
func normalizeDisplayField(raw, infoHashHex string) string {
	if raw == "" || !utf8.ValidString(raw) {
		return ""
	}
	var builder strings.Builder
	builder.Grow(len(raw))
	pendingSpace := false
	for _, r := range raw {
		if isUnsafeDisplayRune(r) {
			return ""
		}
		if unicode.IsSpace(r) {
			if !pendingSpace && builder.Len() > 0 {
				builder.WriteByte(' ')
				pendingSpace = true
			}
			continue
		}
		pendingSpace = false
		builder.WriteRune(r)
	}
	value := strings.TrimSpace(builder.String())
	if value == "" {
		return ""
	}
	if utf8.RuneCountInString(value) > maxDisplayFieldRunes || len(value) > maxDisplayFieldBytes {
		return ""
	}
	// A path separator can turn a title into a filesystem-shaped value or a
	// relative path that no leading-slash rule would catch; omit it entirely.
	if strings.ContainsAny(value, `/\~`) {
		return ""
	}
	lower := strings.ToLower(value)
	for _, marker := range []string{"://", "magnet:", "file:", "urn:btih", "urn:btmh", "data:", "%2f", "%5c", "%00"} {
		if strings.Contains(lower, marker) {
			return ""
		}
	}
	if looksLikeDisplayHash(value) || strings.EqualFold(value, infoHashHex) {
		return ""
	}
	if looksLikeDisplayFilename(lower) {
		return ""
	}
	return value
}

func isUnsafeDisplayRune(r rune) bool {
	if r == 0 || r < 0x20 || r == 0x7f {
		return true
	}
	if r >= 0x80 && r <= 0x9f {
		return true
	}
	if r == 0x2028 || r == 0x2029 {
		return true
	}
	switch {
	case r >= 0x200b && r <= 0x200f:
		return true
	case r >= 0x202a && r <= 0x202e:
		return true
	case r >= 0x2066 && r <= 0x2069:
		return true
	case r == 0xfeff:
		return true
	default:
		return false
	}
}

func looksLikeDisplayHash(value string) bool {
	if len(value) == 40 || len(value) == 64 {
		if _, err := hex.DecodeString(value); err == nil {
			return true
		}
	}
	if strings.HasPrefix(strings.ToLower(value), "sha256:") {
		rest := value[len("sha256:"):]
		if len(rest) == 64 {
			if _, err := hex.DecodeString(rest); err == nil {
				return true
			}
		}
	}
	return false
}

func looksLikeDisplayFilename(lower string) bool {
	for _, extension := range []string{".flac", ".mp3", ".m4a", ".ogg", ".opus", ".wav", ".aif", ".aiff", ".ape", ".wv", ".mp4", ".mkv", ".webm"} {
		if strings.HasSuffix(lower, extension) {
			return true
		}
	}
	return false
}
