//go:build unix

package api

import "os"

// restrictUnixSocketPerms enforces owner-only access to the local gRPC IPC socket.
func restrictUnixSocketPerms(path string) error {
	return os.Chmod(path, 0o600)
}
