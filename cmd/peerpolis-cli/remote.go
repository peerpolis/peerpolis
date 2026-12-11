package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// runRemoteCommand implements the Core M35 `remote` CLI namespace. Token
// creation is the only place a plaintext secret is ever printed; it is printed
// exactly once and never persisted by the client.
func runRemoteCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("remote: expected 'token', 'info', or 'url'")
	}
	switch args[0] {
	case "token":
		return runRemoteTokenCommand(ctx, client, args[1:], asJSON, out)
	case "info":
		return runRemoteInfoCommand(ctx, client, asJSON, out)
	case "url":
		return runRemoteURLCommand(ctx, client, asJSON, out)
	default:
		return fmt.Errorf("remote: unknown command %q", args[0])
	}
}

func runRemoteTokenCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("remote token: expected 'create', 'list', or 'revoke'")
	}
	switch args[0] {
	case "create":
		return runRemoteTokenCreate(ctx, client, args[1:], asJSON, out)
	case "list":
		return runRemoteTokenList(ctx, client, asJSON, out)
	case "revoke":
		return runRemoteTokenRevoke(ctx, client, args[1:], asJSON, out)
	default:
		return fmt.Errorf("remote token: unknown command %q", args[0])
	}
}

func runRemoteTokenCreate(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("remote token create", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	label := fs.String("label", "", "Token label (1..64 characters)")
	expires := fs.Duration("expires", 0, "Optional lifetime, e.g. 720h (0 = never expires)")
	replace := fs.String("replace", "", "Optional token id to revoke after creating the new token")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*label) == "" {
		return errors.New("remote token create: --label is required")
	}
	var expiresSeconds int64
	if *expires > 0 {
		expiresSeconds = int64(expires.Seconds())
	}
	resp, err := client.CreateRemoteToken(ctx, &pbv1.CreateRemoteTokenRequest{
		Label:          *label,
		ExpiresSeconds: expiresSeconds,
		ReplaceTokenId: *replace,
	})
	if err != nil {
		return fmt.Errorf("create remote token: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	info := resp.GetToken()
	_, _ = fmt.Fprintf(out, "token_id=%s label=%s token=%s\n", info.GetTokenId(), info.GetLabel(), resp.GetSecret())
	_, _ = fmt.Fprintf(out, "WARNING: copy this token now; it cannot be shown again. Revoke it with `peerpolis-cli remote token revoke %s`.\n", info.GetTokenId())
	return nil
}

func runRemoteTokenList(ctx context.Context, client pbv1.DaemonServiceClient, asJSON bool, out io.Writer) error {
	resp, err := client.ListRemoteTokens(ctx, &pbv1.ListRemoteTokensRequest{})
	if err != nil {
		return fmt.Errorf("list remote tokens: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	if len(resp.GetTokens()) == 0 {
		_, err := fmt.Fprintln(out, "no remote tokens (create one with `peerpolis-cli remote token create --label phone`)")
		return err
	}
	for _, token := range resp.GetTokens() {
		status := "active"
		switch {
		case token.GetRevoked():
			status = "revoked"
		case token.GetExpired():
			status = "expired"
		}
		expires := "-"
		if token.GetExpiresAt() > 0 {
			expires = time.Unix(token.GetExpiresAt(), 0).UTC().Format(time.RFC3339)
		}
		lastUsed := "-"
		if token.GetLastUsedAt() > 0 {
			lastUsed = time.Unix(token.GetLastUsedAt(), 0).UTC().Format(time.RFC3339)
		}
		_, _ = fmt.Fprintf(out, "%s label=%s status=%s created=%s last_used=%s expires=%s\n",
			token.GetTokenId(), token.GetLabel(), status,
			time.Unix(token.GetCreatedAt(), 0).UTC().Format(time.RFC3339), lastUsed, expires)
	}
	return nil
}

func runRemoteTokenRevoke(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) != 1 || strings.TrimSpace(args[0]) == "" {
		return errors.New("remote token revoke: expected exactly one token id")
	}
	resp, err := client.RevokeRemoteToken(ctx, &pbv1.RevokeRemoteTokenRequest{TokenId: strings.TrimSpace(args[0])})
	if err != nil {
		return fmt.Errorf("revoke remote token: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	_, err = fmt.Fprintf(out, "revoked=%t already_revoked=%t\n", resp.GetRevoked(), resp.GetAlreadyRevoked())
	return err
}

func runRemoteInfoCommand(ctx context.Context, client pbv1.DaemonServiceClient, asJSON bool, out io.Writer) error {
	resp, err := client.GetRemoteControlInfo(ctx, &pbv1.GetRemoteControlInfoRequest{})
	if err != nil {
		return fmt.Errorf("remote info: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	status := resp.GetStatus()
	if status == nil || !status.GetEnabled() {
		_, err := fmt.Fprintf(out, "enabled=false tokens_active=%d tokens_total=%d\n",
			status.GetTokensActive(), status.GetTokensTotal())
		return err
	}
	_, _ = fmt.Fprintf(out, "enabled=true bind=%s tls=%t lan_exposed=%t\n", status.GetBind(), status.GetTlsEnabled(), status.GetLanExposed())
	_, _ = fmt.Fprintf(out, "urls=[%s] tokens_active=%d tokens_total=%d\n",
		strings.Join(status.GetLanUrls(), " "), status.GetTokensActive(), status.GetTokensTotal())
	_, _ = fmt.Fprintf(out, "requests_total=%d auth_failures_total=%d rate_limited_total=%d ticket_mints_total=%d\n",
		status.GetRequestsTotal(), status.GetAuthFailuresTotal(), status.GetRateLimitedTotal(), status.GetTicketMintsTotal())
	_, _ = fmt.Fprintf(out, "active_streams=%d audit_rows=%d\n", status.GetActiveStreams(), status.GetAuditRows())
	for _, row := range resp.GetRecentActions() {
		_, _ = fmt.Fprintf(out, "recent: %s token=%s label=%s action=%s target=%s result=%s\n",
			time.Unix(row.GetOccurredAt(), 0).UTC().Format(time.RFC3339),
			row.GetTokenId(), row.GetTokenLabel(), row.GetAction(), row.GetTarget(), row.GetResult())
	}
	return nil
}

func runRemoteURLCommand(ctx context.Context, client pbv1.DaemonServiceClient, asJSON bool, out io.Writer) error {
	resp, err := client.GetRemoteControlInfo(ctx, &pbv1.GetRemoteControlInfoRequest{})
	if err != nil {
		return fmt.Errorf("remote url: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp.GetStatus())
	}
	status := resp.GetStatus()
	if status == nil || !status.GetEnabled() {
		_, err := fmt.Fprintln(out, "remote control is disabled")
		return err
	}
	if len(status.GetLanUrls()) == 0 {
		_, err := fmt.Fprintf(out, "%s\n", status.GetBind())
		return err
	}
	for _, url := range status.GetLanUrls() {
		if _, werr := fmt.Fprintln(out, url); werr != nil {
			return werr
		}
	}
	return nil
}
