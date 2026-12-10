package config

import (
	"fmt"
	"strconv"
	"strings"
)

// PatchLibraryConfigFile writes the [library] auto-promotion policy table of
// the TOML file at path without re-encoding the rest of the document: comments,
// blank lines, key order, and other tables are preserved verbatim.
func PatchLibraryConfigFile(path string, cfg LibraryConfig) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return fmt.Errorf("patch library config: empty path")
	}
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("patch library config: %w", err)
	}
	preImage, mode, exists, err := readConfigFileForPatch(path)
	if err != nil {
		return err
	}
	patched, err := patchTableKeys(splitConfigLines(preImage), "library", libraryConfigLines(cfg))
	if err != nil {
		return err
	}
	return writePatchResult(path, joinConfigLines(patched), preImage, mode, exists)
}

func libraryConfigLines(cfg LibraryConfig) [][2]string {
	// audit_interval_seconds is intentionally absent: it is a restart-only schedule
	// setting, so patchTableKeys must leave an existing [library] value untouched.
	return [][2]string{
		{"auto_promote", strconv.FormatBool(cfg.AutoPromote)},
		{"auto_promote_origins", formatTOMLStringArray(cfg.AutoPromoteOrigins)},
		{"auto_promote_max_file_bytes", strconv.FormatUint(cfg.AutoPromoteMaxFileBytes, 10)},
		{"auto_promote_max_album_bytes", strconv.FormatUint(cfg.AutoPromoteMaxAlbumBytes, 10)},
		{"auto_promote_max_total_bytes", strconv.FormatUint(cfg.AutoPromoteMaxTotalBytes, 10)},
		{"auto_promote_min_free_bytes", strconv.FormatUint(cfg.AutoPromoteMinFreeBytes, 10)},
		{"auto_promote_min_free_percent", strconv.FormatUint(cfg.AutoPromoteMinFreePercent, 10)},
		{"auto_promote_pin_kind", quoteTOMLString(cfg.AutoPromotePinKind)},
	}
}
