//go:build unix

package config

import (
	"fmt"
	"os"
	"path/filepath"
)

// resolveDefaultDataDir returns the XDG-compliant data directory used on Linux, macOS,
// and other Unix-like platforms ($XDG_DATA_HOME/peerpolis or ~/.local/share/peerpolis).
func resolveDefaultDataDir() (string, error) {
	if xdg := os.Getenv("XDG_DATA_HOME"); xdg != "" {
		return filepath.Join(xdg, "peerpolis"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve user home dir: %w", err)
	}
	return filepath.Join(home, ".local", "share", "peerpolis"), nil
}

// resolveDefaultSocketPath returns the Unix domain socket path. An explicit baseDir always
// keeps the socket next to the data directory; otherwise $XDG_RUNTIME_DIR is preferred.
func resolveDefaultSocketPath(absDataDir, baseDir string) string {
	if baseDir == "" {
		if runtimeDir := os.Getenv("XDG_RUNTIME_DIR"); runtimeDir != "" {
			return filepath.Join(runtimeDir, "peerpolis.sock")
		}
	}
	return filepath.Join(absDataDir, "peerpolis.sock")
}

// DefaultGRPCSocketAddr returns the unix:// URI for p.GRPCSocketPath.
func (p Paths) DefaultGRPCSocketAddr() string {
	return "unix://" + p.GRPCSocketPath
}
