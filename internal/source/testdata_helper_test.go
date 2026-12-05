package source

import (
	"bytes"
	"os"
	"path/filepath"
)

func writeTestFile(dir string) error {
	return os.WriteFile(filepath.Join(dir, "track.mp3"), bytes.Repeat([]byte("peerpolis-m18"), 1024), 0o600)
}
