package config

import (
	"fmt"
	"strconv"
	"strings"
)

// PatchYouTubeConfigFile writes the [youtube] table of the TOML file at path
// without re-encoding unrelated tables, preserving comments and key ordering.
func PatchYouTubeConfigFile(path string, cfg YouTubeConfig) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return fmt.Errorf("patch youtube config: empty path")
	}
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("patch youtube config: %w", err)
	}
	preImage, mode, exists, err := readConfigFileForPatch(path)
	if err != nil {
		return err
	}
	patched, err := patchTableKeys(splitConfigLines(preImage), "youtube", youtubeConfigLines(cfg))
	if err != nil {
		return err
	}
	return writePatchResult(path, joinConfigLines(patched), preImage, mode, exists)
}

func youtubeConfigLines(cfg YouTubeConfig) [][2]string {
	return [][2]string{
		{"enabled", strconv.FormatBool(cfg.Enabled)},
		{"binary_path", quoteTOMLString(cfg.BinaryPath)},
		{"ffmpeg_path", quoteTOMLString(cfg.FFmpegPath)},
		{"allow_system_path", strconv.FormatBool(cfg.AllowSystemPath)},
		{"auto_install", strconv.FormatBool(cfg.AutoInstall)},
		{"preferred_format", quoteTOMLString(cfg.PreferredFormat)},
		{"allow_remux", strconv.FormatBool(cfg.AllowRemux)},
		{"max_concurrent_jobs", strconv.Itoa(cfg.MaxConcurrentJobs)},
		{"max_concurrent_searches", strconv.Itoa(cfg.MaxConcurrentSearches)},
		{"search_limit", strconv.Itoa(cfg.SearchLimit)},
		{"search_timeout_seconds", strconv.FormatUint(cfg.SearchTimeoutSeconds, 10)},
		{"download_timeout_seconds", strconv.FormatUint(cfg.DownloadTimeoutSeconds, 10)},
		{"max_file_bytes", strconv.FormatUint(cfg.MaxFileBytes, 10)},
		{"max_album_bytes", strconv.FormatUint(cfg.MaxAlbumBytes, 10)},
		{"auto_cache_enabled", strconv.FormatBool(cfg.AutoCacheEnabled)},
		{"auto_cache_max_album_bytes", strconv.FormatUint(cfg.AutoCacheMaxAlbumBytes, 10)},
		{"auto_cache_prompt_over_bytes", strconv.FormatUint(cfg.AutoCachePromptOverBytes, 10)},
		{"stream_proxy_enabled", strconv.FormatBool(cfg.StreamProxyEnabled)},
		{"stream_url_ttl_seconds", strconv.FormatUint(cfg.StreamURLTTLSeconds, 10)},
		{"rate_limit_per_minute", strconv.Itoa(cfg.RateLimitPerMinute)},
		{"user_agent", quoteTOMLString(cfg.UserAgent)},
		{"prefer_official_music", strconv.FormatBool(cfg.PreferOfficialMusic)},
		{"reject_unofficial_live", strconv.FormatBool(cfg.RejectUnofficialLive)},
		{"use_youtube_music_api", strconv.FormatBool(cfg.UseYouTubeMusicAPI)},
	}
}
