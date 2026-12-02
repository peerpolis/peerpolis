//go:build windows

package config

import (
	"fmt"
	"os"
	"path/filepath"
)

// resolveDefaultDataDir returns the Windows data directory (%LOCALAPPDATA%\peerpolis),
// honoring XDG_DATA_HOME when explicitly configured.
func resolveDefaultDataDir() (string, error) {
	if xdg := os.Getenv("XDG_DATA_HOME"); xdg != "" {
		return filepath.Join(xdg, "peerpolis"), nil
	}
	if localAppData := os.Getenv("LOCALAPPDATA"); localAppData != "" {
		return filepath.Join(localAppData, "peerpolis"), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve user home dir: %w", err)
	}
	return filepath.Join(home, "AppData", "Local", "peerpolis"), nil
}

// resolveDefaultSocketPath leaves the Unix socket path empty on Windows so the daemon
// defaults to loopback TCP gRPC instead of a POSIX domain socket.
func resolveDefaultSocketPath(_, _ string) string {
	return ""
}

// DefaultGRPCSocketAddr returns the loopback TCP gRPC endpoint on Windows because UNIX
// domain sockets are not the default IPC transport there.
func (p Paths) DefaultGRPCSocketAddr() string {
	return DefaultGRPCAddr
}
