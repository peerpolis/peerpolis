package library

import (
	"errors"
	"fmt"
)

// Core M36 curation surface: metadata edit, artwork, duplicate merge and the
// portable library manifest. Everything here is additive; identity (content_id,
// pieces_root, size_bytes, rel_path) is never mutated by curation.

// Sentinel errors surfaced by the curation methods.
var (
	// ErrShareMountsUnavailable means the daemon cannot prove that a path is not
	// inside a ShareMount. Filesystem writes are refused; DB-only edits are allowed.
	ErrShareMountsUnavailable = errors.New("library: share mounts are unavailable")
	// ErrShareMountWrite denies a write whose target lives inside a ShareMount.
	ErrShareMountWrite = errors.New("library: refusing to write under a ShareMount")
	// ErrManifestInvalid reports a malformed or unsupported manifest payload.
	ErrManifestInvalid = errors.New("library: invalid library manifest")
	// ErrContentInUse denies a delete or overwrite of a file an active reader or
	// seed currently owns.
	ErrContentInUse = errors.New("library: content is in active use")
)

// MetadataPatch carries the editable fields of one library item. A nil field means
// "leave unchanged".
type MetadataPatch struct {
	Artist      *string
	AlbumArtist *string
	Album       *string
	Title       *string
	TrackNo     *uint32
	DiscNo      *uint32
	Year        *uint32
}

// FieldChange is one old → new value pair in a metadata edit.
type FieldChange struct {
	Field    string
	OldValue string
	NewValue string
}

// MetadataEdit is the result of EditMetadata. Applied is false for a preview.
type MetadataEdit struct {
	Applied       bool
	Item          *Item
	Changes       []FieldChange
	SidecarStatus string // written | skipped | failed
	Warnings      []string
}

// ArtworkEdit is the result of EditArtwork.
type ArtworkEdit struct {
	Applied   bool
	Changed   bool
	FileName  string
	SizeBytes int64
	MimeType  string
	Warnings  []string
}

// DuplicateKind classifies a duplicate group.
type DuplicateKind string

const (
	// DuplicateByte is the same bytes at more than one path.
	DuplicateByte DuplicateKind = "byte_duplicate"
	// DuplicateEncoding is the same track metadata with different bytes.
	DuplicateEncoding DuplicateKind = "encoding_duplicate"
)

// DuplicateMember is one candidate inside a duplicate group.
type DuplicateMember struct {
	ContentID string
	RelPath   string
	Indexed   bool
	Canonical bool
	Deleted   bool
	Pinned    bool
	SizeBytes int64
	Quality   string
	item      *Item
}

// DuplicateGroup is one detected duplicate set.
type DuplicateGroup struct {
	GroupID            string
	Kind               DuplicateKind
	Members            []DuplicateMember
	CanonicalContentID string
	Deletable          bool
	Reason             string
	ReclaimableBytes   uint64
}

// DuplicateOptions configures detection.
type DuplicateOptions struct {
	// All selects every detected group for a merge.
	All bool
	// GroupIDs selects specific groups (mutually exclusive with All).
	GroupIDs []string
	// MaxFiles bounds the library walk (0 = default).
	MaxFiles uint32
	// MaxHashBytes bounds hashing (0 = default).
	MaxHashBytes uint64
}

// MergeOptions configures a merge. Apply=false returns the plan only.
type MergeOptions struct {
	DuplicateOptions
	Apply bool
	// CanonicalContentID overrides the automatic canonical choice for every
	// selected group, but only when it is a member of that group.
	CanonicalContentID string
}

// MergeReport is the detection/merge result.
type MergeReport struct {
	GroupsFound    uint32
	Groups         []DuplicateGroup
	Merged         uint32
	BytesReclaimed uint64
	Skipped        uint32
	Warnings       []string
	Truncated      bool
}

// ManifestTrack is one track entry of the portable library manifest (v1).
type ManifestTrack struct {
	ContentID      string `json:"content_id"`
	PiecesRoot     []byte `json:"pieces_root,omitempty"`
	RelPath        string `json:"rel_path"`
	SizeBytes      int64  `json:"size_bytes"`
	MIMEType       string `json:"mime_type,omitempty"`
	Artist         string `json:"artist,omitempty"`
	AlbumArtist    string `json:"album_artist,omitempty"`
	Album          string `json:"album,omitempty"`
	Title          string `json:"title"`
	TrackNo        int    `json:"track_no,omitempty"`
	DiscNo         int    `json:"disc_no,omitempty"`
	Year           int    `json:"year,omitempty"`
	Codec          string `json:"codec,omitempty"`
	BitrateKbps    uint32 `json:"bitrate_kbps,omitempty"`
	SampleRateHz   uint32 `json:"sample_rate_hz,omitempty"`
	BitDepth       uint32 `json:"bit_depth,omitempty"`
	Channels       uint32 `json:"channels,omitempty"`
	DurationMS     int64  `json:"duration_ms,omitempty"`
	Origin         string `json:"origin,omitempty"`
	OriginRef      string `json:"origin_ref,omitempty"`
	State          string `json:"state"`
	CreatedAt      int64  `json:"created_at,omitempty"`
	LastVerifiedAt int64  `json:"last_verified_at,omitempty"`
}

// ManifestPin is one retention pin of the portable library manifest (v1). The pin
// scope is how a client playlist/album retention set travels: core has no playlist
// domain.
type ManifestPin struct {
	PinID     string `json:"pin_id"`
	ContentID string `json:"content_id"`
	PinKind   string `json:"pin_kind"`
	ScopeType string `json:"scope_type,omitempty"`
	ScopeID   string `json:"scope_id,omitempty"`
	ExpiresAt int64  `json:"expires_at,omitempty"`
	CreatedAt int64  `json:"created_at,omitempty"`
}

// ManifestSection names the exported table.
type ManifestSection string

const (
	// ManifestTracks exports library items.
	ManifestTracks ManifestSection = "tracks"
	// ManifestPins exports retention pins.
	ManifestPins ManifestSection = "pins"
)

// ManifestPage is one bounded export page.
type ManifestPage struct {
	Section     ManifestSection
	Offset      uint32
	NextOffset  uint32
	Total       uint32
	Tracks      []ManifestTrack
	Pins        []ManifestPin
	GeneratedAt int64
	Fingerprint string
}

// ImportOptions configures a manifest import. Apply=false returns the report only.
type ImportOptions struct {
	Apply        bool
	IncludePins  bool
	ApplyTags    bool
	MaxHashFiles uint32
	MaxHashBytes uint64
}

// ImportIssue is one reportable import outcome.
type ImportIssue struct {
	ContentID string
	RelPath   string
	Code      string
	Detail    string
}

// ImportReport is the import result.
type ImportReport struct {
	Applied      bool
	Matched      uint32
	Reattached   uint32
	Conflicted   uint32
	Missing      uint32
	Rejected     uint32
	TagsUpdated  uint32
	PinsRestored uint32
	Issues       []ImportIssue
	Warnings     []string
	Truncated    bool
}

// maxCurationIssues bounds issue lists returned over the wire.
const maxCurationIssues = 500

// maxArtworkUploadBytes bounds one artwork upload (the gRPC receive cap is 16 MiB,
// the served-art cap stays ArtMaxBytes/8 MiB).
const maxArtworkUploadBytes = 4 << 20

func addIssue(rep *ImportReport, issue ImportIssue) {
	if rep == nil {
		return
	}
	if len(rep.Issues) >= maxCurationIssues {
		rep.Truncated = true
		return
	}
	rep.Issues = append(rep.Issues, issue)
}

func addWarning(rep *MergeReport, code string) {
	if rep == nil || code == "" {
		return
	}
	for _, existing := range rep.Warnings {
		if existing == code {
			return
		}
	}
	rep.Warnings = append(rep.Warnings, code)
}

// validateEditableStrings enforces the shared component caps.
func validateEditableStrings(fields map[string]string) (map[string]string, error) {
	out := make(map[string]string, len(fields))
	for name, raw := range fields {
		clean := SanitizeComponent(raw)
		if len(clean) > MaxComponentBytes {
			return nil, fmt.Errorf("%w: %s is longer than %d bytes", ErrInvalidKey, name, MaxComponentBytes)
		}
		out[name] = clean
	}
	return out, nil
}
