//go:build windows

package api

// restrictUnixSocketPerms is a no-op on Windows: AF_UNIX socket files do not carry POSIX
// permission bits, and os.Chmod would fail on a socket path.
func restrictUnixSocketPerms(string) error {
	return nil
}
