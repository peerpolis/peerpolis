package config

import (
	"fmt"
	"strings"
)

// PatchMediaServerCredentials writes the media-server credential keys of the TOML
// file at path without re-encoding the rest of the document: comments, blank
// lines, key order, and every other table are preserved verbatim.
//
// Only username/password_sealed (and key_file, when non-empty) are touched, so a
// credential rotation can never silently change enabled/bind/dlna semantics.
func PatchMediaServerCredentials(path, username, sealed, keyFile string) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return fmt.Errorf("patch mediaserver config: empty path")
	}
	username = strings.TrimSpace(username)
	if username == "" {
		username = DefaultMediaServerUsername
	}
	sealed = strings.TrimSpace(sealed)
	// Validate the credential fields with every other key at its default, so a bad
	// username is rejected before a single byte of config is rewritten.
	validated := DefaultMediaServerConfig()
	validated.Enabled = true
	validated.Username = username
	validated.PasswordSealed = sealed
	if err := validated.Validate(); err != nil {
		return fmt.Errorf("patch mediaserver config: %w", err)
	}
	preImage, mode, exists, err := readConfigFileForPatch(path)
	if err != nil {
		return err
	}
	desired := [][2]string{
		{"username", quoteTOMLString(username)},
		{"password_sealed", quoteTOMLString(sealed)},
	}
	if trimmedKey := strings.TrimSpace(keyFile); trimmedKey != "" {
		desired = append(desired, [2]string{"key_file", quoteTOMLString(trimmedKey)})
	}
	patched, err := patchTableKeys(splitConfigLines(preImage), "mediaserver", desired)
	if err != nil {
		return err
	}
	return writePatchResult(path, joinConfigLines(patched), preImage, mode, exists)
}
