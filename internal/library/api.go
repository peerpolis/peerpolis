// Package library owns the daemon's single content library: one physical file per
// content, a deterministic human-readable layout, content identity, pins/references,
// move-tolerant scanning, and one-time legacy import.
//
// The package deliberately depends only on the standard library, internal/storage, and
// the generated protocol types; it never imports internal/api, internal/control, or
// internal/contract.
package library

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"
)

// PinKind classifies why a content is retained.
type PinKind string

const (
	// PinDeliberate marks an explicit user download/pin.
	PinDeliberate PinKind = "deliberate"
	// PinAutoCache marks album auto-cache / next-track prefetch.
	PinAutoCache PinKind = "auto_cache"
	// PinPrefetch marks speculative prefetching ahead of playback.
	PinPrefetch PinKind = "prefetch"
	// PinPoolSeed marks a collective pool retention pin.
	PinPoolSeed PinKind = "pool_seed"
)

// Valid reports whether the pin kind is one of the four supported values.
func (k PinKind) Valid() bool {
	switch k {
	case PinDeliberate, PinAutoCache, PinPrefetch, PinPoolSeed:
		return true
	default:
		return false
	}
}

// Origin records how a library item entered the library.
type Origin string

const (
	OriginTorrent      Origin = "torrent"
	OriginDebrid       Origin = "debrid"
	OriginExternal     Origin = "external"
	OriginLegacyImport Origin = "legacy_import"
	// OriginArchiveOrg marks content ingested from an archive.org item (external
	// HTTP, ZIP or archive torrent transport).
	OriginArchiveOrg Origin = "archive_org"
	// OriginYouTubeMusic marks content ingested from the YouTube Music source engine.
	OriginYouTubeMusic Origin = "youtube_music"
)

// State is the observed availability of one library item.
type State string

const (
	StatePresent State = "present"
	StateMissing State = "missing"
	StateStaging State = "staging"
)

// Supported media extensions used for naming and scanning.
const (
	MaxComponentBytes = 120
	StagingDirName    = "_staging"
	OtherDirName      = "_Other"
	AlbumSidecarName  = ".peerpolis-album.json"
	RootMarkerKind    = "library"
	ContentIDPrefix   = "sha256:"
)

// Sentinel errors surfaced by the library service.
var (
	ErrItemNotFound      = errors.New("library: item not found")
	ErrStagedFileMissing = errors.New("library: staged file not found")
	ErrRootInvalid       = errors.New("library: invalid root")
	ErrRootUnowned       = errors.New("library: root has no ownership marker")
	ErrCrossDevice       = errors.New("library: staging and canonical roots are on different filesystems")
	ErrCollisionExhaust  = errors.New("library: collision suffix space exhausted")
	ErrInvalidKey        = errors.New("library: invalid resolve key")
	ErrUnsafePath        = errors.New("library: path escapes the library root")
)

// TrackMeta is the tag-derived metadata for one media file.
type TrackMeta struct {
	Artist      string
	AlbumArtist string
	Album       string
	Title       string
	MIME        string
	TrackNo     int
	DiscNo      int
	Year        int
}

// Source describes where a file came from and its torrent-relative location.
type Source struct {
	Kind        Origin
	TorrentName string
	RelPath     string
	// PiecesRoot is the BEP 52 file root for this file when the source is a torrent.
	PiecesRoot []byte
	// InfoHashV2 is the torrent info hash used for origin bookkeeping.
	InfoHashV2 []byte
	GroupID    string
}

// Key resolves a library item by content identity or BEP 52 pieces root.
type Key struct {
	ContentID  string
	PiecesRoot []byte
}

// PinRequest asks the service to retain one content.
type PinRequest struct {
	Key       Key
	PinKind   PinKind
	ScopeType string
	ScopeID   string
	ExpiresAt int64
}

// PinResult is the outcome of one pin request.
type PinResult struct {
	OK      bool
	PinID   string
	Item    *Item
	AbsPath string
	Action  string // "existing" or "downloaded"
	Error   string
}

// Item is one indexed physical file in the library.
type Item struct {
	ItemID         string
	ContentID      string
	PiecesRoot     []byte
	RelPath        string
	SizeBytes      int64
	MIMEType       string
	Artist         string
	AlbumArtist    string
	Album          string
	Title          string
	TrackNo        int
	DiscNo         int
	Year           int
	Origin         Origin
	OriginRef      string
	State          State
	CreatedAt      int64
	LastVerifiedAt int64
	Shared         bool
	Codec          string
	BitrateKbps    uint32
	SampleRateHz   uint32
	BitDepth       uint32
	Channels       uint32
	// DurationMS is the probe-derived track duration in milliseconds (0 = unknown).
	// Core M34 persists it so DIDL-Lite res@duration and Subsonic song.duration do
	// not need to re-probe the file on every request.
	DurationMS int64
	// Core M44: sanitized download source provenance and live reciprocal seeding
	// state attached by the library service when populating item views.
	Provenance     *Provenance
	SeedingActive  bool
	UploadedBytes  uint64
	SeedLinksCount uint32
}

// Pin is one durable retention record.
type Pin struct {
	PinID     string
	ContentID string
	PinKind   PinKind
	ScopeType string
	ScopeID   string
	ExpiresAt int64
	CreatedAt int64
	Item      *Item
}

// Stage is a reserved staging directory for an in-progress transfer.
type Stage struct {
	TransferID string
	Dir        string
	CreatedAt  int64
}

// StageHint describes a transfer that is about to write staged bytes.
type StageHint struct {
	TransferID string
	Name       string
	MIME       string
	SizeBytes  int64
}

// ScanReport summarizes one ScanRoot pass.
type ScanReport struct {
	Scanned         uint32
	Reattached      uint32
	Missing         uint32
	Orphans         uint32
	Warnings        []string
	HashedFiles     uint64
	HashedBytes     uint64
	Truncated       bool
	Incomplete      bool
	BudgetReason    string
	Unreadable      uint32
	Skipped         uint32
	Unmatched       uint32
	ContentMismatch uint32
	DBErrors        uint32
	Deferred        uint32
}

// Stats summarizes the library.
type Stats struct {
	LibraryDir               string
	Items                    uint64
	Bytes                    uint64
	DedupeHits               uint64
	DuplicatesPreventedBytes uint64
	Missing                  uint64
	PinsDeliberate           uint64
	PinsAutoCache            uint64
	PinsPrefetch             uint64
	PinsPoolSeed             uint64
	ReferenceLeases          uint64
}

// ImportEntry is one legacy offline file supplied by the client for migration.
type ImportEntry struct {
	Path          string
	Artist        string
	AlbumArtist   string
	Album         string
	Title         string
	TrackNo       int
	DiscNo        int
	Year          int
	RecordingMBID string
	ScopeType     string
	ScopeID       string
	PinID         string
}

// ImportResult is the outcome of one legacy import entry.
type ImportResult struct {
	PinID   string
	Status  string // imported | duplicate | rejected
	Item    *Item
	AbsPath string
	Error   string
}

// ConsolidateReport summarizes pool-lease consolidation.
type ConsolidateReport struct {
	Scanned   uint32
	Converted uint32
	Imported  uint32
	Deleted   uint32
	Skipped   uint32
	Warnings  []string
}

// RefReport summarizes reference-count verification.
type RefReport struct {
	Checked  uint32
	Drift    uint32
	Repaired uint32
	Details  []string
}

// Options configures a Service.
type Options struct {
	// StoreUUID is the daemon storage identity written into the root marker.
	StoreUUID string
	// UserID is written into a freshly created marker (optional).
	UserID string
	// Clock is the time source (defaults to time.Now).
	Clock func() time.Time
	// Logger is optional structured logging.
	Logger *slog.Logger
	// ProtectedPaths are directories the library root must not live inside.
	ProtectedPaths []string
	// PoolDir is the collective pool root; consolidation only deletes duplicate pool
	// copies proven to live inside it.
	PoolDir string
	// StagingTTL is the maximum age of an orphaned staging transfer (default 24h).
	StagingTTL time.Duration
	// ActivePath reports whether a path is currently used by an active swarm/reader.
	// When nil, consolidation never deletes a duplicate pool copy.
	ActivePath func(absPath string) bool
	// ShareMounts reports the absolute paths of user-owned share mounts. Core M36
	// curation writes (sidecar, artwork, duplicate deletion) are refused under any of
	// them. A nil provider means "unknown": metadata edits skip the sidecar and
	// filesystem mutations are refused (fail-closed).
	ShareMounts func(ctx context.Context) ([]string, error)
}

// LibraryResolver is the data-plane seam satisfied by *Service. It is documented here
// as the canonical shape; internal/data declares the identical interface to avoid an
// import cycle.
type LibraryResolver interface {
	ResolveByPiecesRoot(ctx context.Context, piecesRoot []byte) (absPath, contentID string, ok bool, err error)
	StageReserve(ctx context.Context, hint StageHint) (Stage, error)
	Promote(ctx context.Context, transferID string, meta TrackMeta, src Source) (*Item, error)
}

// Identity streams sha256 over r and returns "sha256:<hex>" plus the number of bytes hashed.
func Identity(r io.Reader) (contentID string, size int64, err error) {
	return identity(r)
}
