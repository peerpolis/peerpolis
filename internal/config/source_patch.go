package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func formatTOMLStringArray(values []string) string {
	quoted := make([]string, 0, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		quoted = append(quoted, quoteTOMLString(v))
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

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
	patched, err := patchSourceKeys(splitConfigLines(preImage), desired)
	if err != nil {
		return err
	}
	return writeSourcePatchResult(path, joinConfigLines(patched), preImage, mode, exists)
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
	lines := splitConfigLines(preImage)
	patched, err := patchSourceLines(lines, cfg)
	if err != nil {
		return err
	}
	return writeSourcePatchResult(path, joinConfigLines(patched), preImage, mode, exists)
}

func writeSourcePatchResult(path string, joined, preImage []byte, mode os.FileMode, exists bool) error {
	if !exists {
		dir := filepath.Dir(path)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create config dir %q: %w", dir, err)
		}
		if err := os.WriteFile(path, joined, 0o600); err != nil {
			return fmt.Errorf("write config %q: %w", path, err)
		}
		return nil
	}
	return writeConfigFileAtomic(path, joined, preImage, mode)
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

func patchSourceLines(lines []configLine, cfg SourceConfig) ([]configLine, error) {
	return patchSourceKeys(lines, sourceConfigLines(cfg))
}

func patchSourceKeys(lines []configLine, desired [][2]string) ([]configLine, error) {
	eol := preferredLineEnding(lines)
	wanted := make(map[string]string, len(desired))
	for _, kv := range desired {
		wanted[kv[0]] = kv[1]
	}

	sectionStart := -1
	for i, ln := range lines {
		trimmed := strings.TrimSpace(ln.text)
		if !strings.HasPrefix(trimmed, "[source]") {
			continue
		}
		rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "[source]"))
		if rest == "" || strings.HasPrefix(rest, "#") {
			sectionStart = i
			break
		}
	}

	if sectionStart < 0 {
		// Append a fresh table at the end, preserving trailing-newline style.
		texts := []string{"[source]"}
		for _, kv := range desired {
			texts = append(texts, kv[0]+" = "+kv[1])
		}
		if len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1].text) != "" {
			texts = append([]string{""}, texts...)
		}
		return appendLinesAtEnd(lines, texts, eol), nil
	}

	sectionEnd := len(lines)
	for i := sectionStart + 1; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i].text)
		if strings.HasPrefix(trimmed, "[") {
			sectionEnd = i
			break
		}
	}

	replaced := make(map[string]struct{}, len(wanted))
	for i := sectionStart + 1; i < sectionEnd; i++ {
		trimmed := strings.TrimSpace(lines[i].text)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		eq := strings.IndexByte(trimmed, '=')
		if eq < 0 {
			continue
		}
		key := strings.TrimSpace(trimmed[:eq])
		value, ok := wanted[key]
		if !ok {
			continue
		}
		lines[i].text = key + " = " + value
		replaced[key] = struct{}{}
	}

	missing := make([]string, 0, len(desired))
	for _, kv := range desired {
		if _, ok := replaced[kv[0]]; ok {
			continue
		}
		missing = append(missing, kv[0]+" = "+kv[1])
	}
	if len(missing) > 0 {
		insertAt := sectionEnd
		// Insert after the last non-blank content line inside the section so
		// trailing comments/blank separators stay attached to the next table.
		for i := sectionEnd - 1; i > sectionStart; i-- {
			if strings.TrimSpace(lines[i].text) != "" {
				insertAt = i + 1
				break
			}
		}
		inserted := make([]configLine, 0, len(missing))
		for _, text := range missing {
			inserted = append(inserted, configLine{text: text, eol: eol})
		}
		lines = append(lines[:insertAt], append(inserted, lines[insertAt:]...)...)
	}
	return lines, nil
}
