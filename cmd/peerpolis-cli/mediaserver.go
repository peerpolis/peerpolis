package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/config"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// runMediaServerStatusCommand prints the Core M34 media-server status.
func runMediaServerStatusCommand(client pbv1.DaemonServiceClient, asJSON bool, out io.Writer) error {
	resp, err := client.GetMediaServerInfo(context.Background(), &pbv1.GetMediaServerInfoRequest{})
	if err != nil {
		return fmt.Errorf("mediaserver status: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	st := resp.GetStatus()
	if st == nil || !st.GetEnabled() {
		_, werr := fmt.Fprintln(out, "enabled=false")
		return werr
	}
	lanURLs := "-"
	if len(st.GetLanUrls()) > 0 {
		lanURLs = strings.Join(st.GetLanUrls(), ",")
	}
	if _, werr := fmt.Fprintf(out,
		"enabled=true bind=%s lan_urls=%s dlna=%t subsonic=%t credential_configured=%t username=%s active_streams=%d requests_total=%d bytes_served_total=%d\n",
		st.GetBind(), lanURLs, st.GetDlnaEnabled(), st.GetSubsonicEnabled(),
		st.GetCredentialConfigured(), st.GetUsername(), st.GetActiveStreams(),
		st.GetRequestsTotal(), st.GetBytesServedTotal(),
	); werr != nil {
		return werr
	}
	if len(st.GetLanUrls()) > 0 {
		if _, werr := fmt.Fprintf(out, "subsonic_url=%s/rest\n", st.GetLanUrls()[0]); werr != nil {
			return werr
		}
		if st.GetDlnaEnabled() {
			if _, werr := fmt.Fprintf(out, "description_url=%s/dlna/desc.xml\n", st.GetLanUrls()[0]); werr != nil {
				return werr
			}
		}
	}
	return nil
}

// runMediaServerCredentialCommand implements the offline credential commands.
// They never dial gRPC: the secret never crosses the local control socket.
func runMediaServerCredentialCommand(args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("mediaserver credential: expected init, rotate, show or clear")
	}
	action := args[0]
	fs := flag.NewFlagSet("peerpolis-cli mediaserver credential "+action, flag.ContinueOnError)
	configPath := fs.String("config", "", "Path to config.toml (default: XDG config path)")
	username := fs.String("username", "", "Media server username (default: keep configured / peerpolis)")
	keyFile := fs.String("key-file", "", "Override the AES key file path")
	rotate := fs.Bool("rotate", false, "Replace an existing credential")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	path, err := resolveMediaServerConfigPath(*configPath)
	if err != nil {
		return err
	}
	switch action {
	case "init", "rotate":
		if action == "init" && !*rotate && mediaServerCredentialConfigured(path) {
			return errors.New("mediaserver credential: a credential already exists; pass --rotate to replace it")
		}
		return runMediaServerCredentialInit(path, *username, *keyFile, asJSON, out)
	case "show":
		cfg, cerr := config.Load(path)
		if cerr != nil {
			return fmt.Errorf("mediaserver credential show: %w", cerr)
		}
		name := cfg.MediaServer.Username
		if name == "" {
			name = config.DefaultMediaServerUsername
		}
		if asJSON {
			return writeJSON(out, map[string]any{
				"username":              name,
				"credential_configured": strings.TrimSpace(cfg.MediaServer.PasswordSealed) != "",
			})
		}
		_, werr := fmt.Fprintf(out, "username=%s credential_configured=%t\n",
			name, strings.TrimSpace(cfg.MediaServer.PasswordSealed) != "")
		return werr
	case "clear":
		cfg, cerr := config.Load(path)
		if cerr != nil {
			return fmt.Errorf("mediaserver credential clear: %w", cerr)
		}
		name := cfg.MediaServer.Username
		if name == "" {
			name = config.DefaultMediaServerUsername
		}
		if perr := config.PatchMediaServerCredentials(path, name, "", ""); perr != nil {
			return fmt.Errorf("mediaserver credential clear: %w", perr)
		}
		_, werr := fmt.Fprintln(out, "credential_cleared=true")
		return werr
	default:
		return fmt.Errorf("mediaserver credential: unknown action %q (expected init, rotate, show or clear)", action)
	}
}

// runMediaServerCredentialInit generates a password + key and patches the config.
func runMediaServerCredentialInit(configPath, username, keyFile string, asJSON bool, out io.Writer) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("mediaserver credential init: %w", err)
	}
	name := strings.TrimSpace(username)
	if name == "" {
		name = strings.TrimSpace(cfg.MediaServer.Username)
	}
	if name == "" {
		name = config.DefaultMediaServerUsername
	}
	password, err := api.GenerateMediaServerPassword()
	if err != nil {
		return err
	}
	key, err := api.GenerateMediaServerKey()
	if err != nil {
		return err
	}
	sealed, err := api.SealMediaServerPassword(password, name, key)
	if err != nil {
		return err
	}
	keyPath := strings.TrimSpace(keyFile)
	if keyPath == "" {
		keyPath = strings.TrimSpace(cfg.MediaServer.KeyFile)
	}
	if keyPath == "" {
		keyPath = filepath.Join(filepath.Dir(configPath), api.DefaultMediaServerKeyFileName)
	}
	if err := api.WriteMediaServerKey(keyPath, key); err != nil {
		return err
	}
	if err := config.PatchMediaServerCredentials(configPath, name, sealed, keyPath); err != nil {
		return err
	}
	if asJSON {
		return writeJSON(out, map[string]any{
			"username": name,
			"password": password,
			"key_file": keyPath,
			"note":     "store the password now; it is never shown again",
		})
	}
	if _, werr := fmt.Fprintf(out,
		"username=%s\npassword=%s\nkey_file=%s\nnote=store the password now; it is never shown again; restart peerpolisd to apply\n",
		name, password, keyPath,
	); werr != nil {
		return werr
	}
	return nil
}

// mediaServerCredentialConfigured reports whether config.toml already has a seal.
func mediaServerCredentialConfigured(path string) bool {
	cfg, err := config.Load(path)
	if err != nil {
		return false
	}
	return strings.TrimSpace(cfg.MediaServer.PasswordSealed) != ""
}

// resolveMediaServerConfigPath resolves the config.toml used by the offline commands.
func resolveMediaServerConfigPath(override string) (string, error) {
	if trimmed := strings.TrimSpace(override); trimmed != "" {
		return trimmed, nil
	}
	paths, err := config.ResolvePaths("")
	if err != nil {
		return "", fmt.Errorf("resolve config path: %w", err)
	}
	if strings.TrimSpace(paths.ConfigPath) == "" {
		return "", errors.New("resolve config path: empty config path")
	}
	return paths.ConfigPath, nil
}
