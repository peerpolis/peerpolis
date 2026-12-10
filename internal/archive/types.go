// Package archive implements the M20 archive.org provider: API discovery,
// item/file source planning, durable download jobs, ZIP ingestion and archive
// torrent seeding. It is media-generic; audio presentation lives in clients.
package archive

import (
	"time"
)

// JobState is the durable archive job lifecycle.
type JobState string

const (
	JobQueued      JobState = "queued"
	JobResolving   JobState = "resolving"
	JobFetching    JobState = "fetching"
	JobVerifying   JobState = "verifying"
	JobExtracting  JobState = "extracting"
	JobImporting   JobState = "importing"
	JobSeeding     JobState = "seeding"
	JobCompleted   JobState = "completed"
	JobPartial     JobState = "partial"
	JobFailed      JobState = "failed"
	JobCanceled    JobState = "canceled"
	JobInterrupted JobState = "interrupted"
)

// TransportKind is the selected external transport.
type TransportKind string

const (
	TransportTorrent  TransportKind = "torrent"
	TransportHTTPFile TransportKind = "http_file"
	TransportHTTPZip  TransportKind = "http_zip"
	// TransportHTTPZipRange reads the ZIP central directory over HTTP Range and
	// fetches only the selected members (M31.1).
	TransportHTTPZipRange TransportKind = "http_zip_range"
)

// FileState is the per-file job state.
type FileState string

const (
	FilePending    FileState = "pending"
	FileFetching   FileState = "fetching"
	FileVerifying  FileState = "verifying"
	FileExtracting FileState = "extracting"
	FileImporting  FileState = "importing"
	FileImported   FileState = "imported"
	FileDuplicate  FileState = "duplicate"
	FileFailed     FileState = "failed"
	FileSkipped    FileState = "skipped"
	FileCanceled   FileState = "canceled"
)

// ItemSummary is a lightweight search result.
type ItemSummary struct {
	Identifier  string
	Title       string
	Creator     string
	Year        int
	MediaType   string
	Collections []string
	Formats     []string
	ItemSize    int64
	FilesCount  int
	HasTorrent  bool
	Restricted  bool
	Dark        bool
}

// File is one archive item file.
type File struct {
	Name        string
	Format      string
	MimeType    string
	SizeBytes   int64
	Source      string // original|derivative|metadata
	Original    string
	Private     bool
	Restricted  bool
	MD5         string
	SHA1        string
	CRC32       string
	Title       string
	Artist      string
	Album       string
	AlbumArtist string
	TrackNo     int
	DiscNo      int
	Year        int
	DurationMS  int64
	BitrateKbps int
	// ZipMember marks a File projected from ZipInfo.Members: it has no per-file
	// HTTP URL and must not build the http_file transport (M31.1).
	ZipMember bool
	// ZipBundle marks the whole-archive fallback selection used when a ZIP-only
	// item's directory cannot be enumerated; it only supports the whole-ZIP
	// transport (M31.1).
	ZipBundle bool
	// TorrentFileIndex is -1 when the file is not present in the archive torrent.
	TorrentFileIndex  int
	Seedable          bool
	SeedabilityReason string
}

// TorrentInfo describes an item's archive BitTorrent artifact.
type TorrentInfo struct {
	Available  bool
	Valid      bool
	Stale      bool
	InfoHash   string
	Trackers   []string
	Webseeds   []string
	FileCount  int
	TotalBytes int64
	// Metainfo is the raw bencoded torrent (kept for HTTP/torrent transport and seeding).
	Metainfo []byte
	// FileMap maps torrent-relative paths to v1 file metadata.
	Files []TorrentFile
}

// TorrentFile is one v1 torrent file entry.
type TorrentFile struct {
	Index     int
	Path      string
	SizeBytes int64
	Offset    int64
}

// ZipInfo describes archive ZIP availability.
type ZipInfo struct {
	Available bool
	Formats   []string
	Kind      string // compress|uploader|none
	// Members is populated for ZIP-only items by the bounded, cached directory
	// probe (M31.1); it is empty when the item exposes per-file entries or the
	// directory could not be read.
	Members []ZipRangeMember
}

// Item is an archive item with files and source hints.
type Item struct {
	Identifier  string
	Title       string
	Creator     string
	Year        int
	MediaType   string
	Collections []string
	Formats     []string
	ItemSize    int64
	FilesCount  int
	LicenceURL  string
	Rights      string
	PublicDate  string
	WatchURL    string
	Restricted  bool
	Dark        bool
	Torrent     TorrentInfo
	Zip         ZipInfo
	Files       []File
}

// SearchPage is one page of archive search/browse results.
type SearchPage struct {
	Items      []ItemSummary
	NextCursor string
	Total      int64
	Warning    string
}

// TransportOption is one source-plan choice.
type TransportOption struct {
	Kind                TransportKind
	Label               string
	Formats             []string
	Quality             string
	SelectedBytes       int64
	EstimatedBytes      int64
	BoundaryBytes       int64
	FileCount           int
	Seedable            bool
	RequiresPublicSwarm bool
	Recommended         bool
	Fallback            bool
	Reason              string
}

// Plan is the source plan for an item/selection.
type Plan struct {
	Options     []TransportOption
	Recommended TransportOption
	Item        Item
}

// ArchiveConfig is a local alias for the daemon configuration subset the
// provider needs. It intentionally excludes hookable fields.
type RuntimeConfig struct {
	Enabled                  bool
	DefaultTransport         string
	HTTPFallback             bool
	SeedTorrentDefault       bool
	SeedHTTPMatched          bool
	MaxConcurrentJobs        int
	MaxConcurrentDownloads   int
	MaxFileBytes             uint64
	MaxAlbumBytes            uint64
	AutoCacheEnabled         bool
	AutoCacheMaxTotalBytes   uint64
	AutoCacheMaxAlbumBytes   uint64
	AutoCachePromptOverBytes uint64
	CacheMaxBytes            uint64
	CacheTTLSeconds          uint64
	RequestTimeoutSeconds    uint64
	UserAgent                string
	ZipRangeEnabled          bool
	ZipRangeBlockBytes       uint64
	ZipRangeCacheBytes       uint64
	ZipRangeReadaheadBytes   uint64
}

// JobFile is one durable per-file row.
type JobFile struct {
	JobID             string
	FileName          string
	State             FileState
	Format            string
	SizeBytes         int64
	BytesDone         int64
	ContentID         string
	RelPath           string
	AbsPath           string
	PinID             string
	Seedable          bool
	SeedabilityReason string
	SeedState         string
	TorrentFileIndex  int
	ErrorCode         string
	ErrorText         string
	UpdatedAt         time.Time
}

// Job is one durable archive download job.
type Job struct {
	JobID          string
	Identifier     string
	Transport      TransportKind
	PinKind        string
	Selection      []string
	State          JobState
	TransferID     string
	TotalBytes     int64
	BytesDone      int64
	FileCount      int
	CompletedCount int
	FailedCount    int
	Seed           bool
	SeedState      string
	SeedBytes      int64
	ErrorCode      string
	ErrorText      string
	StagingDir     string
	CacheDir       string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	FinishedAt     time.Time
	Files          []JobFile
}

// SeedRecord is one durable archive-swarm seed mapping. It is keyed by
// (content_id, info_hash, file_index) so restart/resume never duplicates rows.
type SeedRecord struct {
	ContentID         string
	JobID             string
	Identifier        string
	InfoHash          string
	TorrentPath       string
	LibraryRelPath    string
	MimeType          string
	MD5               string
	SHA1              string
	CRC32             string
	FileIndex         int
	OffsetBytes       int64
	SizeBytes         int64
	BoundaryCachePath string
	BoundaryBytes     int64
	State             string
	SeedError         string
	UpdatedAt         time.Time
}
