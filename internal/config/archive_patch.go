package config

import (
	"fmt"
	"os"

	"github.com/BurntSushi/toml"
)

// PatchArchiveConfigFile replaces the [archive] table in the daemon TOML while
// preserving the remaining configuration values. It is intentionally additive:
// operators can still hand-edit comments between runs, but the encoder rewrites
// the file in canonical TOML order.
func PatchArchiveConfigFile(path string, archive ArchiveConfig) error {
	path = trimmedPath(path)
	if path == "" {
		return fmt.Errorf("patch archive config: empty path")
	}
	cfg := DefaultConfig()
	if raw, err := os.ReadFile(path); err == nil {
		if err := toml.Unmarshal(raw, &cfg); err != nil {
			return fmt.Errorf("patch archive config: decode %q: %w", path, err)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("patch archive config: read %q: %w", path, err)
	}
	archive.Normalize()
	if err := archive.Validate(); err != nil {
		return fmt.Errorf("patch archive config: %w", err)
	}
	cfg.Archive = archive
	if err := Save(path, cfg); err != nil {
		return fmt.Errorf("patch archive config: %w", err)
	}
	return nil
}

func trimmedPath(p string) string {
	for len(p) > 0 && (p[0] == ' ' || p[0] == '\t') {
		p = p[1:]
	}
	for len(p) > 0 && (p[len(p)-1] == ' ' || p[len(p)-1] == '\t' || p[len(p)-1] == '\n' || p[len(p)-1] == '\r') {
		p = p[:len(p)-1]
	}
	return p
}
