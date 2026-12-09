package config

import (
	"fmt"
	"path/filepath"
	"strings"
)

const (
	DefaultYouTubePreferredFormat          = "opus"
	DefaultYouTubeMaxConcurrentJobs        = 2
	DefaultYouTubeMaxConcurrentSearches    = 2
	DefaultYouTubeSearchLimit              = 8
	DefaultYouTubeSearchTimeoutSeconds     = 20
	DefaultYouTubeDownloadTimeoutSeconds   = 300
	DefaultYouTubeMaxFileBytes             = 512 * 1024 * 1024      // 512 MiB
	DefaultYouTubeMaxAlbumBytes            = 4 * 1024 * 1024 * 1024 // 4 GiB
	DefaultYouTubeAutoCacheMaxAlbumBytes   = 2 * 1024 * 1024 * 1024 // 2 GiB
	DefaultYouTubeAutoCachePromptOverBytes = 512 * 1024 * 1024      // 512 MiB
	DefaultYouTubeStreamURLTTLSeconds      = 1800                   // 30 minutes
	DefaultYouTubeRateLimitPerMinute       = 30
)

// YouTubeConfig configures the Core M20.3 YouTube Music source engine.
// Enabled defaults to false (opt-in); auto_cache total capacity is governed by
// [library].auto_promote_max_total_bytes.
type YouTubeConfig struct {
	Enabled                  bool   `toml:"enabled"`
	BinaryPath               string `toml:"binary_path"`
	FFmpegPath               string `toml:"ffmpeg_path"`
	AllowSystemPath          bool   `toml:"allow_system_path"`
	AutoInstall              bool   `toml:"auto_install"`
	PreferredFormat          string `toml:"preferred_format"` // m4a_or_opus|opus|m4a|bestaudio
	AllowRemux               bool   `toml:"allow_remux"`
	MaxConcurrentJobs        int    `toml:"max_concurrent_jobs"`
	MaxConcurrentSearches    int    `toml:"max_concurrent_searches"`
	SearchLimit              int    `toml:"search_limit"`
	SearchTimeoutSeconds     uint64 `toml:"search_timeout_seconds"`
	DownloadTimeoutSeconds   uint64 `toml:"download_timeout_seconds"`
	MaxFileBytes             uint64 `toml:"max_file_bytes"`
	MaxAlbumBytes            uint64 `toml:"max_album_bytes"`
	AutoCacheEnabled         bool   `toml:"auto_cache_enabled"`
	AutoCacheMaxAlbumBytes   uint64 `toml:"auto_cache_max_album_bytes"`
	AutoCachePromptOverBytes uint64 `toml:"auto_cache_prompt_over_bytes"`
	StreamProxyEnabled       bool   `toml:"stream_proxy_enabled"`
	StreamURLTTLSeconds      uint64 `toml:"stream_url_ttl_seconds"`
	RateLimitPerMinute       int    `toml:"rate_limit_per_minute"`
	UserAgent                string `toml:"user_agent"`
	PreferOfficialMusic      bool   `toml:"prefer_official_music"`
	RejectUnofficialLive     bool   `toml:"reject_unofficial_live"`
	UseYouTubeMusicAPI       bool   `toml:"use_youtube_music_api"`
	// CookiesFile is an optional Netscape-format cookie export used for age/consent
	// restricted content and to renew a stale YouTube session (Core M29). The file is
	// read by yt-dlp only; its path and contents are never logged, returned to clients
	// or persisted in group state.
	CookiesFile string `toml:"cookies_file"`
}

// DefaultYouTubeConfig returns conservative defaults for Core M20.3/M24.
func DefaultYouTubeConfig() YouTubeConfig {
	return YouTubeConfig{
		Enabled:                  false,
		AllowSystemPath:          true,
		AutoInstall:              false,
		PreferredFormat:          DefaultYouTubePreferredFormat,
		AllowRemux:               true,
		MaxConcurrentJobs:        DefaultYouTubeMaxConcurrentJobs,
		MaxConcurrentSearches:    DefaultYouTubeMaxConcurrentSearches,
		SearchLimit:              DefaultYouTubeSearchLimit,
		SearchTimeoutSeconds:     DefaultYouTubeSearchTimeoutSeconds,
		DownloadTimeoutSeconds:   DefaultYouTubeDownloadTimeoutSeconds,
		MaxFileBytes:             DefaultYouTubeMaxFileBytes,
		MaxAlbumBytes:            DefaultYouTubeMaxAlbumBytes,
		AutoCacheEnabled:         true,
		AutoCacheMaxAlbumBytes:   DefaultYouTubeAutoCacheMaxAlbumBytes,
		AutoCachePromptOverBytes: DefaultYouTubeAutoCachePromptOverBytes,
		StreamProxyEnabled:       true,
		StreamURLTTLSeconds:      DefaultYouTubeStreamURLTTLSeconds,
		RateLimitPerMinute:       DefaultYouTubeRateLimitPerMinute,
		PreferOfficialMusic:      true,
		RejectUnofficialLive:     true,
		UseYouTubeMusicAPI:       true,
	}
}

// Normalize fills zero values with conservative defaults and trims paths/strings.
func (c *YouTubeConfig) Normalize() {
	c.BinaryPath = strings.TrimSpace(c.BinaryPath)
	c.FFmpegPath = strings.TrimSpace(c.FFmpegPath)
	c.CookiesFile = strings.TrimSpace(c.CookiesFile)
	c.UserAgent = strings.TrimSpace(c.UserAgent)
	c.PreferredFormat = strings.ToLower(strings.TrimSpace(c.PreferredFormat))
	if c.PreferredFormat == "" {
		c.PreferredFormat = DefaultYouTubePreferredFormat
	}
	if c.MaxConcurrentJobs <= 0 {
		c.MaxConcurrentJobs = DefaultYouTubeMaxConcurrentJobs
	}
	if c.MaxConcurrentSearches <= 0 {
		c.MaxConcurrentSearches = DefaultYouTubeMaxConcurrentSearches
	}
	if c.SearchLimit <= 0 {
		c.SearchLimit = DefaultYouTubeSearchLimit
	}
	if c.SearchTimeoutSeconds == 0 {
		c.SearchTimeoutSeconds = DefaultYouTubeSearchTimeoutSeconds
	}
	if c.DownloadTimeoutSeconds == 0 {
		c.DownloadTimeoutSeconds = DefaultYouTubeDownloadTimeoutSeconds
	}
	if c.MaxFileBytes == 0 {
		c.MaxFileBytes = DefaultYouTubeMaxFileBytes
	}
	if c.MaxAlbumBytes == 0 {
		c.MaxAlbumBytes = DefaultYouTubeMaxAlbumBytes
	}
	if c.AutoCacheMaxAlbumBytes == 0 {
		c.AutoCacheMaxAlbumBytes = DefaultYouTubeAutoCacheMaxAlbumBytes
	}
	if c.AutoCachePromptOverBytes == 0 {
		c.AutoCachePromptOverBytes = DefaultYouTubeAutoCachePromptOverBytes
	}
	if c.StreamURLTTLSeconds == 0 {
		c.StreamURLTTLSeconds = DefaultYouTubeStreamURLTTLSeconds
	}
	if c.RateLimitPerMinute <= 0 {
		c.RateLimitPerMinute = DefaultYouTubeRateLimitPerMinute
	}
}

// Validate checks YouTube configuration bounds and path invariants.
func (c YouTubeConfig) Validate() error {
	if c.BinaryPath != "" && !filepath.IsAbs(c.BinaryPath) {
		return fmt.Errorf("youtube.binary_path %q: must be an absolute path", c.BinaryPath)
	}
	if c.FFmpegPath != "" && !filepath.IsAbs(c.FFmpegPath) {
		return fmt.Errorf("youtube.ffmpeg_path %q: must be an absolute path", c.FFmpegPath)
	}
	switch c.PreferredFormat {
	case "m4a_or_opus", "opus", "m4a", "bestaudio":
	default:
		return fmt.Errorf("youtube.preferred_format %q: must be m4a_or_opus, opus, m4a or bestaudio", c.PreferredFormat)
	}
	if c.MaxConcurrentJobs < 1 || c.MaxConcurrentJobs > 4 {
		return fmt.Errorf("youtube.max_concurrent_jobs %d: must be between 1 and 4", c.MaxConcurrentJobs)
	}
	if c.MaxConcurrentSearches < 1 || c.MaxConcurrentSearches > 4 {
		return fmt.Errorf("youtube.max_concurrent_searches %d: must be between 1 and 4", c.MaxConcurrentSearches)
	}
	if c.SearchLimit < 1 || c.SearchLimit > 20 {
		return fmt.Errorf("youtube.search_limit %d: must be between 1 and 20", c.SearchLimit)
	}
	if c.SearchTimeoutSeconds < 5 || c.SearchTimeoutSeconds > 60 {
		return fmt.Errorf("youtube.search_timeout_seconds %d: must be between 5 and 60", c.SearchTimeoutSeconds)
	}
	if c.DownloadTimeoutSeconds < 30 || c.DownloadTimeoutSeconds > 1800 {
		return fmt.Errorf("youtube.download_timeout_seconds %d: must be between 30 and 1800", c.DownloadTimeoutSeconds)
	}
	if c.MaxFileBytes > 2<<30 {
		return fmt.Errorf("youtube.max_file_bytes %d: maximum 2 GiB", c.MaxFileBytes)
	}
	if c.MaxAlbumBytes < c.MaxFileBytes {
		return fmt.Errorf("youtube.max_album_bytes must be >= youtube.max_file_bytes")
	}
	if c.MaxAlbumBytes > 64<<30 {
		return fmt.Errorf("youtube.max_album_bytes %d: maximum 64 GiB", c.MaxAlbumBytes)
	}
	if c.RateLimitPerMinute < 1 || c.RateLimitPerMinute > 300 {
		return fmt.Errorf("youtube.rate_limit_per_minute %d: must be between 1 and 300", c.RateLimitPerMinute)
	}
	return nil
}
