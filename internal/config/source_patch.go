package config

import (
	"strconv"
	"strings"
)

// SourceDiscoverySettings is the subset of [source] that belongs to signed
// discovery. It exists so a discovery-preference save can patch ONLY its own
// keys and never revert a pending policy/limits change written by
// SetDebridSourceConfig (Core M18.4.1).
type SourceDiscoverySettings struct {
	DiscoverGlobal  bool
	AdvertiseGlobal bool
	DiscoveryGroups []string
	AdvertiseGroups []string
}

// PatchSourceDiscoveryConfigFile patches only the four discovery keys of the
// [source] table, preserving every other key, comment, blank line and table. It
// is used by SetDebridSourceDiscoveryConfig so an unrelated pending
// SetDebridSourceConfig change survives a later discovery save.
func PatchSourceDiscoveryConfigFile(path string, settings SourceDiscoverySettings) error {
	desired := [][2]string{
		{"discover_global", strconv.FormatBool(settings.DiscoverGlobal)},
		{"advertise_global", strconv.FormatBool(settings.AdvertiseGlobal)},
		{"discovery_groups", formatTOMLStringArray(settings.DiscoveryGroups)},
		{"advertise_groups", formatTOMLStringArray(settings.AdvertiseGroups)},
	}
	preImage, mode, exists, err := readConfigFileForPatch(path)
	if err != nil {
		return err
	}
	patched, err := patchTableKeys(splitConfigLines(preImage), "source", desired)
	if err != nil {
		return err
	}
	return writePatchResult(path, joinConfigLines(patched), preImage, mode, exists)
}

// PatchSourceConfigFile writes the [source] table of the TOML file at path
// without re-encoding the rest of the document: comments, blank lines, key
// order and other tables are preserved verbatim. The caller must normalize and
// validate cfg first. The file is replaced atomically with a pre-image backup.
func PatchSourceConfigFile(path string, cfg SourceConfig) error {
	preImage, mode, exists, err := readConfigFileForPatch(path)
	if err != nil {
		return err
	}
	patched, err := patchTableKeys(splitConfigLines(preImage), "source", sourceConfigLines(cfg))
	if err != nil {
		return err
	}
	return writePatchResult(path, joinConfigLines(patched), preImage, mode, exists)
}

// sourceConfigLines renders the [source] keys in a stable order.
func sourceConfigLines(cfg SourceConfig) [][2]string {
	allowlist := make([]string, 0, len(cfg.Allowlist))
	for _, id := range cfg.Allowlist {
		trimmed := strings.TrimSpace(id)
		if trimmed != "" {
			allowlist = append(allowlist, quoteTOMLString(trimmed))
		}
	}
	return [][2]string{
		{"enabled", strconv.FormatBool(cfg.Enabled)},
		{"policy", quoteTOMLString(cfg.Policy)},
		{"allowlist", "[" + strings.Join(allowlist, ", ") + "]"},
		{"max_file_bytes", strconv.FormatUint(cfg.MaxFileBytes, 10)},
		{"max_concurrent_fills", strconv.Itoa(cfg.MaxConcurrentFills)},
		{"queue_size", strconv.Itoa(cfg.QueueSize)},
		{"requests_per_minute", strconv.Itoa(cfg.RequestsPerMinute)},
		{"max_requests_per_day", strconv.Itoa(cfg.MaxRequestsPerDay)},
		{"daily_budget_bytes", strconv.FormatUint(cfg.DailyBudgetBytes, 10)},
		{"daily_max_fills", strconv.Itoa(cfg.DailyMaxFills)},
		{"retention_seconds", strconv.FormatUint(cfg.RetentionSeconds, 10)},
		{"max_cache_bytes", strconv.FormatUint(cfg.MaxCacheBytes, 10)},
		{"fill_timeout_seconds", strconv.FormatUint(cfg.FillTimeoutSeconds, 10)},
		{"verification_grace_seconds", strconv.FormatUint(cfg.VerificationGraceSeconds, 10)},
		{"history_retention_seconds", strconv.FormatUint(cfg.HistoryRetentionSeconds, 10)},
		{"history_max_entries", strconv.Itoa(cfg.HistoryMaxEntries)},
		{"discover_global", strconv.FormatBool(cfg.DiscoverGlobal)},
		{"advertise_global", strconv.FormatBool(cfg.AdvertiseGlobal)},
		{"discovery_groups", formatTOMLStringArray(cfg.DiscoveryGroups)},
		{"advertise_groups", formatTOMLStringArray(cfg.AdvertiseGroups)},
	}
}
