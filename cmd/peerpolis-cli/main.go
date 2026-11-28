package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "peerpolis-cli: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	defaultAddr := os.Getenv("PEERPOLIS_GRPC_ADDR")
	if defaultAddr == "" {
		defaultAddr = config.DefaultGRPCAddr
	}

	rootFS := flag.NewFlagSet("peerpolis-cli", flag.ContinueOnError)
	var (
		addr    string
		timeout time.Duration
		asJSON  bool
	)
	rootFS.StringVar(&addr, "addr", defaultAddr, "peerpolisd gRPC address (127.0.0.1:17421 or unix:///path/to/sock)")
	rootFS.DurationVar(&timeout, "timeout", 15*time.Second, "RPC timeout")
	rootFS.BoolVar(&asJSON, "json", false, "Emit JSON output")

	if err := rootFS.Parse(args); err != nil {
		return err
	}
	rest := rootFS.Args()
	if len(rest) == 0 {
		printUsage(out)
		return errors.New("missing command")
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	target := addr
	if !strings.HasPrefix(target, "unix://") && !strings.HasPrefix(target, "dns:///") && !strings.HasPrefix(target, "passthrough:///") {
		target = "passthrough:///" + target
	}

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connect to daemon %q: %w", addr, err)
	}
	defer func() { _ = conn.Close() }()

	client := pbv1.NewDaemonServiceClient(conn)

	switch rest[0] {
	case "ping":
		resp, err := client.Ping(ctx, &pbv1.PingRequest{})
		if err != nil {
			return fmt.Errorf("ping: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "version=%s uptime_seconds=%d\n", resp.GetVersion(), resp.GetUptimeSeconds())
		return err

	case "identity":
		resp, err := client.GetIdentity(ctx, &pbv1.GetIdentityRequest{})
		if err != nil {
			return fmt.Errorf("get identity: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if _, err := fmt.Fprintf(out, "user_id: %s\nnode_peer_id: %s\ndevice_name: %s\n",
			resp.GetUserId(), resp.GetNodePeerId(), resp.GetDeviceCertificate().GetDeviceName()); err != nil {
			return err
		}
		for _, a := range resp.GetListenAddrs() {
			if _, err := fmt.Fprintf(out, "listen_addr: %s\n", a); err != nil {
				return err
			}
		}
		return nil

	case "group":
		return runGroupCommand(ctx, client, rest[1:], asJSON, out)

	default:
		printUsage(out)
		return fmt.Errorf("unknown command %q", rest[0])
	}
}

func runGroupCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli group <create|invite|join|list|events|publish> [flags]")
	}

	switch args[0] {
	case "create":
		fs := flag.NewFlagSet("group create", flag.ContinueOnError)
		var (
			name    string
			tierStr string
			poolCap uint64
		)
		fs.StringVar(&name, "name", "", "Group name")
		fs.StringVar(&tierStr, "tier", "private", "Group tier: private, dyadic, self")
		fs.Uint64Var(&poolCap, "pool-cap", 0, "Local donated storage pool cap in bytes")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		tier, err := parseTier(tierStr)
		if err != nil {
			return err
		}
		resp, err := client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
			Name:              name,
			Tier:              tier,
			LocalPoolCapBytes: poolCap,
		})
		if err != nil {
			return fmt.Errorf("group create: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetGroup())
		}
		g := resp.GetGroup()
		_, err = fmt.Fprintf(out, "created group %s (%s) tier=%s epoch=%d\n",
			g.GetGroupId(), g.GetName(), g.GetTier().String(), g.GetKeyEpoch())
		return err

	case "invite":
		fs := flag.NewFlagSet("group invite", flag.ContinueOnError)
		var (
			groupID string
			ttl     time.Duration
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.DurationVar(&ttl, "ttl", 24*time.Hour, "Invite expiration duration (0 for no expiration)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.CreateInvite(ctx, &pbv1.CreateInviteRequest{
			GroupId:    groupID,
			TtlSeconds: int64(ttl.Seconds()),
		})
		if err != nil {
			return fmt.Errorf("group invite: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "%s\n", resp.GetInviteToken())
		return err

	case "join":
		fs := flag.NewFlagSet("group join", flag.ContinueOnError)
		var token string
		fs.StringVar(&token, "token", "", "Signed invite token")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if token == "" && fs.NArg() > 0 {
			token = fs.Arg(0)
		}
		if token == "" {
			return errors.New("invite token is required")
		}
		resp, err := client.JoinGroup(ctx, &pbv1.JoinGroupRequest{InviteToken: token})
		if err != nil {
			return fmt.Errorf("group join: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetGroup())
		}
		g := resp.GetGroup()
		_, err = fmt.Fprintf(out, "joined group %s (%s) tier=%s epoch=%d events=%d\n",
			g.GetGroupId(), g.GetName(), g.GetTier().String(), g.GetKeyEpoch(), g.GetEventCount())
		return err

	case "list":
		resp, err := client.ListGroups(ctx, &pbv1.ListGroupsRequest{})
		if err != nil {
			return fmt.Errorf("group list: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetGroups())
		}
		for _, g := range resp.GetGroups() {
			if _, err := fmt.Fprintf(out, "%s\t%s\ttier=%s\tepoch=%d\tmembers=%d\tevents=%d\tactive_peers=%d\n",
				g.GetGroupId(), g.GetName(), g.GetTier().String(), g.GetKeyEpoch(),
				g.GetMemberCount(), g.GetEventCount(), g.GetActivePeerCount()); err != nil {
				return err
			}
		}
		return nil

	case "events":
		fs := flag.NewFlagSet("group events", flag.ContinueOnError)
		var (
			groupID   string
			headsOnly bool
			limit     uint
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.BoolVar(&headsOnly, "heads-only", false, "Show only current DAG frontier tips (is_head=1)")
		fs.UintVar(&limit, "limit", 0, "Maximum number of events to return")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.ListGroupEvents(ctx, &pbv1.ListGroupEventsRequest{
			GroupId:   groupID,
			HeadsOnly: headsOnly,
			Limit:     uint32(limit),
		})
		if err != nil {
			return fmt.Errorf("group events: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetEvents())
		}
		for _, rec := range resp.GetEvents() {
			ev := rec.GetEvent()
			if _, err := fmt.Fprintf(out, "%s\ttype=%s\tepoch=%d\thead=%t\tparents=%d\tts=%d\tauthor=%s\n",
				ev.GetEventId(), ev.GetEventType(), ev.GetKeyEpoch(), rec.GetIsHead(),
				len(ev.GetParentEventIds()), ev.GetTimestamp(), rec.GetAuthorUserId()); err != nil {
				return err
			}
		}
		return nil

	case "publish":
		fs := flag.NewFlagSet("group publish", flag.ContinueOnError)
		var (
			groupID   string
			eventType string
			payload   string
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.StringVar(&eventType, "type", "", "Event type")
		fs.StringVar(&payload, "payload", "", "Event payload bytes (UTF-8 string)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" || eventType == "" {
			return errors.New("--group and --type are required")
		}
		resp, err := client.PublishGroupEvent(ctx, &pbv1.PublishGroupEventRequest{
			GroupId:   groupID,
			EventType: eventType,
			Payload:   []byte(payload),
		})
		if err != nil {
			return fmt.Errorf("group publish: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetEvent())
		}
		ev := resp.GetEvent()
		_, err = fmt.Fprintf(out, "published event %s type=%s parents=%d\n",
			ev.GetEventId(), ev.GetEventType(), len(ev.GetParentEventIds()))
		return err

	default:
		return fmt.Errorf("unknown group subcommand %q", args[0])
	}
}

func parseTier(s string) (pbv1.GroupTier, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "self", "0":
		return pbv1.GroupTier_GROUP_TIER_SELF, nil
	case "dyadic", "1":
		return pbv1.GroupTier_GROUP_TIER_DYADIC, nil
	case "private", "n", "":
		return pbv1.GroupTier_GROUP_TIER_PRIVATE, nil
	default:
		return pbv1.GroupTier_GROUP_TIER_UNSPECIFIED, fmt.Errorf("invalid tier %q (expected private, dyadic, or self)", s)
	}
}

func writeJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func printUsage(out io.Writer) {
	_, _ = fmt.Fprintln(out, `Usage: peerpolis-cli [--addr ADDR] [--json] <command> [args]

Commands:
  ping
  identity
  group create --name <name> [--tier private|dyadic|self] [--pool-cap <bytes>]
  group invite --group <group_id> [--ttl 24h]
  group join <invite_token>
  group list
  group events --group <group_id> [--heads-only] [--limit N]
  group publish --group <group_id> --type <event_type> [--payload <text>]`)
}
