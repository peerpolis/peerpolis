// Package youtubesource implements the Core M20.3 YouTube Music source engine:
// yt-dlp binary lifecycle management, bounded search & metadata matching,
// durable download jobs, unified-library ingestion with BEP 52 hashing, and
// loopback Range streaming. All yt-dlp invocations use go-ytdlp's typed
// command builder (never RunRaw/BuildCommandRaw with untrusted input).
package youtubesource

import (
	"errors"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var (
	ErrDisabled      = errors.New("youtube: provider disabled")
	ErrBinaryMissing = errors.New("youtube: yt-dlp binary missing")
	ErrBinaryInvalid = errors.New("youtube: yt-dlp binary invalid")
	ErrUnsupported   = errors.New("youtube: unsupported")
	ErrInvalidInput  = errors.New("youtube: invalid argument")
	ErrNotFound      = errors.New("youtube: not found")
	ErrUnavailable   = errors.New("youtube: item unavailable")
	ErrRestricted    = errors.New("youtube: item restricted or private")
	ErrRateLimited   = errors.New("youtube: rate limited")
	ErrAutoCacheFull = errors.New("youtube: auto-cache budget exceeded")
	ErrTooLarge      = errors.New("youtube: media exceeds size limit")
	ErrTimeout       = errors.New("youtube: operation timed out")
	ErrStreamExpired = errors.New("youtube: stream unavailable or expired")
	ErrUpstream      = errors.New("youtube: upstream extraction failed")
	ErrActiveJob     = errors.New("youtube: active job already exists")
)

// CapabilityState reports the daemon's runtime readiness for yt-dlp.
type CapabilityState string

const (
	CapabilityReady         CapabilityState = "ready"
	CapabilityMissing       CapabilityState = "missing"
	CapabilityOutdated      CapabilityState = "outdated"
	CapabilityInvalidBinary CapabilityState = "invalid_binary"
	CapabilityDisabled      CapabilityState = "disabled"
)

// SearchKind selects single-track vs album/playlist search.
type SearchKind string

const (
	SearchKindTrack SearchKind = "track"
	SearchKindAlbum SearchKind = "album"
)

// JobState is the durable YouTube job lifecycle state.
type JobState string

const (
	JobQueued      JobState = "queued"
	JobRunning     JobState = "running"
	JobReady       JobState = "ready"
	JobPartial     JobState = "partial"
	JobError       JobState = "error"
	JobCanceled    JobState = "canceled"
	JobInterrupted JobState = "interrupted"
)

// JobPhase is the fine-grained execution stage inside a job.
type JobPhase string

const (
	PhaseQueued      JobPhase = "queued"
	PhaseResolving   JobPhase = "resolving"
	PhaseDownloading JobPhase = "downloading"
	PhaseVerifying   JobPhase = "verifying"
	PhaseRemuxing    JobPhase = "remuxing"
	PhaseImporting   JobPhase = "importing"
	PhaseDone        JobPhase = "done"
)

// FileState is the per-track job file state.
type FileState string

const (
	FilePending     FileState = "pending"
	FileDownloading FileState = "downloading"
	FileVerifying   FileState = "verifying"
	FileImporting   FileState = "importing"
	FileImported    FileState = "imported"
	FileDuplicate   FileState = "duplicate"
	FileFailed      FileState = "failed"
	FileCanceled    FileState = "canceled"
)

// Capability describes yt-dlp and optional ffmpeg readiness.
type Capability struct {
	Enabled            bool
	State              CapabilityState
	YtDlpVersion       string
	YtDlpSource        string // config | managed | path | ""
	YtDlpPath          string // internal only; not exposed to untrusted telemetry
	FFmpegAvailable    bool
	FFmpegVersion      string
	FFmpegPath         string
	MinSupported       string
	UpgradeRecommended bool
	Message            string
}

// InstallResult summarizes an explicit InstallYouTubeBinary call.
type InstallResult struct {
	State           CapabilityState
	YtDlpVersion    string
	BinaryPath      string
	FFmpegAvailable bool
	Message         string
}

// Candidate is one sanitized search or album track result. It never carries
// direct upstream CDN stream URLs.
type Candidate struct {
	VideoID          string
	AlbumID          string
	Title            string
	Artist           string
	Album            string
	TrackNo          int
	DiscNo           int
	Year             int
	DurationMS       int64
	ThumbnailURL     string
	IsOfficialMusic  bool
	VideoType        string // atv | omv | ugc | ""
	OfficialAlbum    bool
	MatchScore       float64
	AvailableFormats []string
	InLibrary        bool
	LibraryContentID string
	Codec            string
	BitrateKbps      uint32
	SampleRateHz     uint32
	BitDepth         uint32
	Channels         uint32
}

// Album is a YouTube Music album/playlist tracklist.
type Album struct {
	AlbumID      string
	Title        string
	Artist       string
	Year         int
	ThumbnailURL string
	TrackCount   int
	Tracks       []Candidate
}

// TrackHint carries caller-known metadata for library naming and tagging.
type TrackHint struct {
	VideoID     string
	Title       string
	Artist      string
	AlbumArtist string
	Album       string
	TrackNo     int
	DiscNo      int
	Year        int
	DurationMS  int64
}

// SearchRequest describes a track or album search.
type SearchRequest struct {
	Query             string
	Artist            string
	Album             string
	Title             string
	DurationMS        int64
	Kind              SearchKind
	Limit             int
	IncludeUnofficial bool
}

// SearchResult returns ranked candidates and an optional non-fatal warning.
type SearchResult struct {
	Candidates []Candidate
	Warning    string
}

// StartRequest starts a durable download job for one track or album.
type StartRequest struct {
	VideoID       string
	AlbumID       string
	TrackVideoIDs []string
	FormatPref    string
	PinKind       string
	Seed          bool
	MaxBytes      uint64
	MetadataHints []TrackHint
}

// OpenStreamRequest requests a loopback stream URL for one video.
type OpenStreamRequest struct {
	VideoID          string
	PreferredFormat  string
	MetadataHint     TrackHint
	TriggerAutoCache bool
}

// OpenStreamResult describes a loopback Range stream session.
type OpenStreamResult struct {
	StreamURL         string
	TransferID        string
	JobID             string
	MimeType          string
	SizeBytes         int64
	ExpiresAt         time.Time
	ServedFromLibrary bool
	LibraryContentID  string
	LibraryPath       string
	Codec             string
	BitrateKbps       uint32
	SampleRateHz      uint32
	BitDepth          uint32
	Channels          uint32
}

// JobFile is one durable per-track row inside a download job.
type JobFile struct {
	JobID      string
	VideoID    string
	State      FileState
	Title      string
	Artist     string
	Album      string
	TrackNo    int
	DiscNo     int
	Year       int
	DurationMS int64
	Format     string
	MimeType   string
	SizeBytes  int64
	BytesDone  int64
	ContentID  string
	PiecesRoot []byte
	RelPath    string
	AbsPath    string
	PinID      string
	SeedState  string
	ErrorCode  string
	ErrorText  string
	UpdatedAt  time.Time
}

// Job is one durable YouTube download job.
type Job struct {
	JobID          string
	TargetKind     string // track | album
	TargetID       string // video_id or album_id
	FormatPref     string
	PinKind        string
	Selection      []string
	State          JobState
	Phase          JobPhase
	TransferID     string
	TotalBytes     int64
	BytesDone      int64
	FileCount      int
	CompletedCount int
	FailedCount    int
	Seed           bool
	SeedState      string
	ErrorCode      string
	ErrorText      string
	Attempts       int
	StagingDir     string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	FinishedAt     time.Time
	Files          []JobFile
}

// TelemetrySnapshot exports privacy-safe counters for diagnostics and Prometheus.
type TelemetrySnapshot struct {
	Enabled              bool
	CapabilityState      string
	YtDlpVersion         string
	FFmpegAvailable      bool
	ActiveJobs           uint64
	QueuedJobs           uint64
	SearchesTotal        uint64
	SearchFailuresTotal  uint64
	DownloadsReadyTotal  uint64
	DownloadsErrorTotal  uint64
	BytesDownloaded      uint64
	RateLimitedTotal     uint64
	StreamRefreshesTotal uint64
}

var urlTokenRe = regexp.MustCompile(`https?://[^\s"'<>]+`)

// redactText strips URLs (and query parameters) from diagnostic/error messages
// so search queries, signed CDN links, or tokens never leak into logs or DB rows.
func redactText(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	return urlTokenRe.ReplaceAllStringFunc(trimmed, func(match string) string {
		u, err := url.Parse(match)
		if err != nil || u.Host == "" {
			return "<url>"
		}
		return u.Scheme + "://" + u.Host + "/<redacted>"
	})
}
