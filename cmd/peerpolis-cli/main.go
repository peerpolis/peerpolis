package main

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/config"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/version"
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

func resolveDefaultGRPCAddr() string {
	if env := strings.TrimSpace(os.Getenv("PEERPOLIS_GRPC_ADDR")); env != "" {
		return env
	}
	if paths, err := config.ResolvePaths(""); err == nil && paths.GRPCSocketPath != "" {
		if _, serr := os.Stat(paths.GRPCSocketPath); serr == nil {
			return paths.DefaultGRPCSocketAddr()
		}
		if os.Getenv("XDG_RUNTIME_DIR") != "" {
			return paths.DefaultGRPCSocketAddr()
		}
	}
	return config.DefaultGRPCAddr
}

func run(args []string, out io.Writer) error {
	defaultAddr := resolveDefaultGRPCAddr()

	rootFS := flag.NewFlagSet("peerpolis-cli", flag.ContinueOnError)
	var (
		addr        string
		timeout     time.Duration
		asJSON      bool
		showVersion bool
	)
	rootFS.StringVar(&addr, "addr", defaultAddr, "peerpolisd gRPC address (unix:///path/to/sock or 127.0.0.1:17421)")
	rootFS.DurationVar(&timeout, "timeout", 15*time.Second, "RPC timeout")
	rootFS.BoolVar(&asJSON, "json", false, "Emit JSON output")
	rootFS.BoolVar(&showVersion, "version", false, "Print build version and exit")

	if err := rootFS.Parse(args); err != nil {
		return err
	}
	if showVersion {
		_, err := fmt.Fprintf(out, "peerpolis-cli %s\n", version.String())
		return err
	}
	rest := rootFS.Args()
	if len(rest) == 0 {
		printUsage(out)
		return errors.New("missing command")
	}
	if rest[0] == "version" {
		_, err := fmt.Fprintf(out, "peerpolis-cli %s\n", version.String())
		return err
	}
	// `storage reset` edits config.toml offline so a broken storage override can always be fixed.
	if rest[0] == "storage" && len(rest) > 1 && rest[1] == "reset" {
		return runStorageResetCommand(rest[2:], asJSON, out)
	}
	// `mediaserver credential ...` edits config.toml offline too: the media
	// password must never cross the local control socket.
	if rest[0] == "mediaserver" && len(rest) > 1 && rest[1] == "credential" {
		return runMediaServerCredentialCommand(rest[2:], asJSON, out)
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

	case "mediaserver":
		if len(rest) > 1 && rest[1] == "status" {
			return runMediaServerStatusCommand(client, asJSON, out)
		}
		return errors.New("mediaserver: expected 'status' or 'credential'")

	case "remote":
		return runRemoteCommand(ctx, client, rest[1:], asJSON, out)

	case "status":
		resp, err := client.GetNodeStatus(ctx, &pbv1.GetNodeStatusRequest{})
		if err != nil {
			return fmt.Errorf("status: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "version=%s uptime=%ds user_id=%s peer_id=%s device=%s grpc=%s stream=%s groups=%d private_swarms=%d public_swarms=%d\n",
			resp.GetVersion(), resp.GetUptimeSeconds(), resp.GetUserId(), resp.GetNodePeerId(),
			resp.GetDeviceName(), resp.GetGrpcAddr(), resp.GetHttpStreamBaseUrl(),
			resp.GetGroupCount(), resp.GetActivePrivateSwarms(), resp.GetActivePublicSwarms())
		return err

	case "stream-url":
		return runStreamURLCommand(ctx, client, rest[1:], asJSON, out)

	case "events":
		return runEventsCommand(client, rest[1:], asJSON, out)

	case "accounting":
		return runAccountingCommand(ctx, client, rest[1:], asJSON, out)

	case "identity":
		return runIdentityCommand(ctx, client, rest[1:], asJSON, out)

	case "device":
		return runDeviceCommand(ctx, client, rest[1:], asJSON, out)

	case "group":
		return runGroupCommand(ctx, client, rest[1:], asJSON, out)

	case "share":
		return runShareCommand(ctx, client, rest[1:], asJSON, out)

	case "download":
		return runDownloadCommand(ctx, client, rest[1:], asJSON, out)

	case "continuity":
		return runContinuityCommand(ctx, client, rest[1:], asJSON, out)

	case "swarm":
		return runSwarmCommand(ctx, client, rest[1:], asJSON, out)

	case "search":
		return runSearchCommand(ctx, client, rest[1:], asJSON, out)

	case "channel":
		return runChannelCommand(ctx, client, rest[1:], asJSON, out)

	case "contract":
		return runContractCommand(ctx, client, rest[1:], asJSON, out)

	case "pool":
		return runPoolCommand(ctx, client, rest[1:], asJSON, out)

	case "diag":
		return runDiagCommand(ctx, client, rest[1:], asJSON, out)

	case "gc":
		return runGCCommand(ctx, client, rest[1:], asJSON, out)

	case "audit":
		return runAuditCommand(ctx, client, rest[1:], asJSON, out)

	case "bandwidth":
		return runBandwidthCommand(ctx, client, rest[1:], asJSON, out)

	case "network":
		return runNetworkCommand(ctx, client, rest[1:], asJSON, out)

	case "session":
		return runSessionCommand(ctx, client, rest[1:], asJSON, out)

	case "stremio":
		return runStremioCommand(ctx, client, rest[1:], asJSON, out)

	case "transfers":
		return runTransfersCommand(ctx, client, rest[1:], asJSON, out)

	case "global-share":
		return runGlobalShareCommand(ctx, client, rest[1:], asJSON, out)

	case "storage":
		return runStorageCommand(ctx, client, rest[1:], asJSON, out)

	case "library":
		return runLibraryCommand(ctx, client, rest[1:], asJSON, out)

	case "archive":
		return runArchiveCommand(ctx, client, rest[1:], asJSON, out)

	case "youtube":
		return runYouTubeCommand(ctx, client, rest[1:], asJSON, out)

	case "source":
		return runSourceCommand(ctx, client, rest[1:], asJSON, out)

	default:
		printUsage(out)
		return fmt.Errorf("unknown command %q", rest[0])
	}
}

func runGroupCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli group <create|info|members|rotate-key|invite|join|list|events|publish|set-pool-cap> [flags]")
	}

	switch args[0] {
	case "create":
		fs := flag.NewFlagSet("group create", flag.ContinueOnError)
		var (
			name              string
			tierStr           string
			poolCap           uint64
			allowPublicBridge bool
			defaultVisStr     string
		)
		fs.StringVar(&name, "name", "", "Group name")
		fs.StringVar(&tierStr, "tier", "private", "Group tier: private, dyadic, self, public")
		fs.Uint64Var(&poolCap, "pool-cap", 0, "Local donated storage pool cap in bytes")
		fs.BoolVar(&allowPublicBridge, "allow-public-bridge", false, "Allow HYBRID_RECIPROCAL public BitTorrent swarm bridging in group contract")
		fs.StringVar(&defaultVisStr, "default-visibility", "", "Default swarm visibility: isolated, hybrid, public")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		tier, err := parseTier(tierStr)
		if err != nil {
			return err
		}
		defaultVis, err := parseVisibility(defaultVisStr, true)
		if err != nil {
			return err
		}
		resp, err := client.CreateGroup(ctx, &pbv1.CreateGroupRequest{
			Name:                   name,
			Tier:                   tier,
			LocalPoolCapBytes:      poolCap,
			AllowPublicSwarmBridge: allowPublicBridge,
			DefaultSwarmVisibility: defaultVis,
		})
		if err != nil {
			return fmt.Errorf("group create: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetGroup())
		}
		g := resp.GetGroup()
		_, err = fmt.Fprintf(out, "created group %s (%s) tier=%s epoch=%d public_bridge=%t default_visibility=%s\n",
			g.GetGroupId(), g.GetName(), g.GetTier().String(), g.GetKeyEpoch(),
			g.GetAllowPublicSwarmBridge(), g.GetDefaultSwarmVisibility().String())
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
		var (
			token          string
			publicGroup    bool
			bootstrapAddrs stringListFlag
		)
		fs.StringVar(&token, "token", "", "Signed invite token")
		fs.BoolVar(&publicGroup, "public", false, "Opt into the canonical Public Group (GROUP_TIER_PUBLIC)")
		fs.Var(&bootstrapAddrs, "bootstrap", "Bootstrap / Ultrapeer multiaddr for Public Group (repeatable or comma-separated)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if !publicGroup {
			if token == "" && fs.NArg() > 0 {
				token = fs.Arg(0)
			}
			if token == "" {
				return errors.New("invite token is required (or pass --public)")
			}
		}
		resp, err := client.JoinGroup(ctx, &pbv1.JoinGroupRequest{
			InviteToken:    token,
			PublicGroup:    publicGroup,
			BootstrapAddrs: bootstrapAddrs,
		})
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

	case "set-pool-cap":
		fs := flag.NewFlagSet("group set-pool-cap", flag.ContinueOnError)
		var (
			groupID  string
			capBytes uint64
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.Uint64Var(&capBytes, "bytes", 0, "Local donated storage pool cap in bytes")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.SetGroupPoolCap(ctx, &pbv1.SetGroupPoolCapRequest{
			GroupId:           groupID,
			LocalPoolCapBytes: capBytes,
		})
		if err != nil {
			return fmt.Errorf("group set-pool-cap: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		g := resp.GetGroup()
		_, err = fmt.Fprintf(out, "group %s local_pool_cap_bytes=%d reclaimed_bytes=%d\n",
			g.GetGroupId(), g.GetLocalPoolCapBytes(), resp.GetReclaimedBytes())
		return err

	case "info":
		fs := flag.NewFlagSet("group info", flag.ContinueOnError)
		var groupID string
		fs.StringVar(&groupID, "group", "", "Group ID")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" && fs.NArg() > 0 {
			groupID = fs.Arg(0)
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.GetGroup(ctx, &pbv1.GetGroupRequest{GroupId: groupID})
		if err != nil {
			return fmt.Errorf("group info: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		g := resp.GetGroup()
		_, err = fmt.Fprintf(out, "%s (%s) tier=%s epoch=%d pool_cap=%d members=%d active_peers=%d bridge=%t default_vis=%s\n",
			g.GetGroupId(), g.GetName(), g.GetTier().String(), g.GetKeyEpoch(),
			g.GetLocalPoolCapBytes(), g.GetMemberCount(), g.GetActivePeerCount(),
			g.GetAllowPublicSwarmBridge(), g.GetDefaultSwarmVisibility().String())
		return err

	case "members":
		fs := flag.NewFlagSet("group members", flag.ContinueOnError)
		var groupID string
		fs.StringVar(&groupID, "group", "", "Group ID")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" && fs.NArg() > 0 {
			groupID = fs.Arg(0)
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.ListGroupMembers(ctx, &pbv1.ListGroupMembersRequest{GroupId: groupID})
		if err != nil {
			return fmt.Errorf("group members: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetMembers())
		}
		for _, m := range resp.GetMembers() {
			if _, err := fmt.Fprintf(out, "%s\trole=%s\tonline=%t\taccepted=%t\tname=%s\n",
				m.GetUserId(), m.GetRole().String(), m.GetOnline(), m.GetContractAccepted(), m.GetDisplayName()); err != nil {
				return err
			}
		}
		return nil

	case "rotate-key":
		fs := flag.NewFlagSet("group rotate-key", flag.ContinueOnError)
		var (
			groupID       string
			revokedUserID string
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.StringVar(&revokedUserID, "revoke", "", "Optional member UserID to expel during rotation")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.RotateGroupKey(ctx, &pbv1.RotateGroupKeyRequest{
			GroupId:       groupID,
			RevokedUserId: revokedUserID,
		})
		if err != nil {
			return fmt.Errorf("group rotate-key: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "rotated group %s new_epoch=%d recipients_sealed=%d\n",
			resp.GetGroupId(), resp.GetNewKeyEpoch(), resp.GetRecipientsSealed())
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
	case "public", "global", "4":
		return pbv1.GroupTier_GROUP_TIER_PUBLIC, nil
	default:
		return pbv1.GroupTier_GROUP_TIER_UNSPECIFIED, fmt.Errorf("invalid tier %q (expected private, dyadic, self, or public)", s)
	}
}

func parseVisibility(s string, allowEmpty bool) (pbv1.SwarmVisibility, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "":
		if allowEmpty {
			return pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, nil
		}
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, nil
	case "isolated", "private":
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED, nil
	case "hybrid", "hybrid_reciprocal":
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL, nil
	case "public", "public_open":
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN, nil
	default:
		return pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED, fmt.Errorf("invalid visibility %q (expected isolated, hybrid, or public)", s)
	}
}

func runShareCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli share <add|list|remove> [flags]")
	}
	switch args[0] {
	case "add":
		fs := flag.NewFlagSet("share add", flag.ContinueOnError)
		var (
			groupID       string
			localPath     string
			title         string
			visStr        string
			trackersCSV   string
			hybrid        bool
			proactiveSeed bool
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.StringVar(&localPath, "path", "", "Local file or directory path to share (read-only)")
		fs.StringVar(&title, "title", "", "Optional manifest title")
		fs.StringVar(&visStr, "visibility", "", "Swarm visibility: isolated, hybrid, public (defaults to group contract)")
		fs.StringVar(&trackersCSV, "trackers", "", "Comma-separated public tracker URLs (ignored for isolated)")
		fs.BoolVar(&hybrid, "hybrid", false, "Generate v1+v2 hybrid metainfo (only for hybrid/public visibility)")
		fs.BoolVar(&proactiveSeed, "proactive-seed", false, "Mark manifest with request_proactive_seed=true")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" || localPath == "" {
			return errors.New("--group and --path are required")
		}
		vis, err := parseVisibility(visStr, true)
		if err != nil {
			return err
		}
		var trackers []string
		if trackersCSV != "" {
			for _, t := range strings.Split(trackersCSV, ",") {
				if trimmed := strings.TrimSpace(t); trimmed != "" {
					trackers = append(trackers, trimmed)
				}
			}
		}
		resp, err := client.AddShare(ctx, &pbv1.AddShareRequest{
			GroupId:              groupID,
			LocalPath:            localPath,
			Title:                title,
			SwarmVisibility:      vis,
			PublicTrackers:       trackers,
			GenerateHybrid:       hybrid,
			RequestProactiveSeed: proactiveSeed,
		})
		if err != nil {
			return fmt.Errorf("share add: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		m := resp.GetMount()
		_, err = fmt.Fprintf(out, "shared %s -> group=%s visibility=%s info_hash_v2=%s files=%d\n",
			m.GetLocalPath(), m.GetGroupId(), m.GetSwarmVisibility().String(),
			m.GetInfoHashV2Hex(), len(resp.GetManifest().GetFiles()))
		return err

	case "list":
		fs := flag.NewFlagSet("share list", flag.ContinueOnError)
		var groupID string
		fs.StringVar(&groupID, "group", "", "Optional group ID filter")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ListShares(ctx, &pbv1.ListSharesRequest{GroupId: groupID})
		if err != nil {
			return fmt.Errorf("share list: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, m := range resp.GetMounts() {
			if _, err := fmt.Fprintf(out, "mount\t%s\tgroup=%s\tvisibility=%s\tinfo_hash_v2=%s\n",
				m.GetLocalPath(), m.GetGroupId(), m.GetSwarmVisibility().String(), m.GetInfoHashV2Hex()); err != nil {
				return err
			}
		}
		for _, cm := range resp.GetManifests() {
			if _, err := fmt.Fprintf(out, "catalog\t%s\tgroup=%s\tvisibility=%s\tinfo_hash_v2=%s\tfiles=%d\tbytes=%d\n",
				cm.GetManifestId(), cm.GetGroupId(), cm.GetSwarmVisibility().String(),
				cm.GetInfoHashV2Hex(), cm.GetFileCount(), cm.GetTotalSizeBytes()); err != nil {
				return err
			}
		}
		return nil

	case "remove":
		fs := flag.NewFlagSet("share remove", flag.ContinueOnError)
		var (
			groupID        string
			mountID        string
			localPath      string
			revokeManifest bool
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.StringVar(&mountID, "mount", "", "Mount ID")
		fs.StringVar(&localPath, "path", "", "Mounted local path")
		fs.BoolVar(&revokeManifest, "revoke-manifest", false, "Emit MANIFEST_REVOKE to remove from group search index")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" || (mountID == "" && localPath == "") {
			return errors.New("--group and either --mount or --path are required")
		}
		resp, err := client.RemoveShareMount(ctx, &pbv1.RemoveShareMountRequest{
			GroupId:        groupID,
			MountId:        mountID,
			LocalPath:      localPath,
			RevokeManifest: revokeManifest,
		})
		if err != nil {
			return fmt.Errorf("share remove: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		m := resp.GetRemovedMount()
		_, err = fmt.Fprintf(out, "removed mount %s (%s) group=%s manifest_revoked=%t\n",
			m.GetMountId(), m.GetLocalPath(), m.GetGroupId(), resp.GetManifestRevoked())
		return err

	default:
		return fmt.Errorf("unknown share subcommand %q", args[0])
	}
}

func runDownloadCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("download", flag.ContinueOnError)
	var (
		groupID    string
		infoHashV2 string
		destDir    string
		wait       bool
	)
	fs.StringVar(&groupID, "group", "", "Group ID")
	fs.StringVar(&infoHashV2, "info-hash", "", "64-character hex BEP 52 info_hash_v2")
	fs.StringVar(&destDir, "dest", "", "Destination directory")
	fs.BoolVar(&wait, "wait", true, "Wait for download completion")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if groupID == "" || infoHashV2 == "" || destDir == "" {
		return errors.New("--group, --info-hash, and --dest are required")
	}
	resp, err := client.DownloadContent(ctx, &pbv1.DownloadContentRequest{
		GroupId:       groupID,
		InfoHashV2Hex: infoHashV2,
		DestDir:       destDir,
		Wait:          wait,
	})
	if err != nil {
		return fmt.Errorf("download: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp.GetStatus())
	}
	st := resp.GetStatus()
	_, err = fmt.Fprintf(out, "swarm %s plane=%s visibility=%s completed=%d/%d complete=%t\n",
		st.GetInfoHashV2Hex(), st.GetClientPlane(), st.GetSwarmVisibility().String(),
		st.GetCompletedBytes(), st.GetTotalBytes(), st.GetComplete())
	return err
}

func runContinuityCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 || args[0] != "status" {
		return errors.New("usage: peerpolis-cli continuity status [--max-age-days N]")
	}
	fs := flag.NewFlagSet("continuity status", flag.ContinueOnError)
	maxAgeDays := fs.Uint("max-age-days", 30, "Ignore states older than this many days (max 365)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	resp, err := client.GetContinuityState(ctx, &pbv1.GetContinuityStateRequest{MaxAgeDays: uint32(*maxAgeDays)})
	if err != nil {
		return fmt.Errorf("continuity status: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	if len(resp.GetStates()) == 0 {
		_, err = fmt.Fprintln(out, "no device has published a continuity state")
		return err
	}
	for _, state := range resp.GetStates() {
		playing := "paused"
		if state.GetPlaying() {
			playing = "playing"
		}
		_, err = fmt.Fprintf(out, "%s (%s)  %s  %s — %s  %d:%02d\n",
			state.GetDeviceName(), state.GetDeviceId(), playing,
			state.GetArtist(), state.GetTitle(),
			state.GetPositionMs()/60000, (state.GetPositionMs()/1000)%60)
		if err != nil {
			return err
		}
	}
	return nil
}

func runSwarmCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 || (args[0] != "status" && args[0] != "peers") {
		return errors.New("usage: peerpolis-cli swarm <status|peers> --group <group_id> --info-hash <hex> [--limit N]")
	}
	command := args[0]
	fs := flag.NewFlagSet("swarm "+command, flag.ContinueOnError)
	var (
		groupID    string
		infoHashV2 string
		limit      uint
	)
	fs.StringVar(&groupID, "group", "", "Group ID")
	fs.StringVar(&infoHashV2, "info-hash", "", "64-character hex BEP 52 info_hash_v2")
	fs.UintVar(&limit, "limit", 100, "Maximum peers (default 100, max 200)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if groupID == "" || infoHashV2 == "" {
		return errors.New("--group and --info-hash are required")
	}
	if command == "peers" {
		resp, err := client.ListSwarmPeers(ctx, &pbv1.ListSwarmPeersRequest{
			GroupId: groupID, InfoHashV2Hex: infoHashV2, Limit: uint32(limit),
		})
		if err != nil {
			return fmt.Errorf("swarm peers: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "swarm %s plane=%s connected=%d shown=%d\n",
			resp.GetInfoHashV2Hex(), resp.GetClientPlane(), resp.GetConnectedPeers(), len(resp.GetPeers()))
		for _, peer := range resp.GetPeers() {
			_, _ = fmt.Fprintf(out, "%s  %-22s %-12s %5.1f%%  down %8d B/s  up %8d B/s  seeder=%t relay=%t\n",
				peer.GetPeerIdShort(), peer.GetAddr(), peer.GetClient(),
				float64(peer.GetProgressPermille())/10.0, peer.GetDownloadRateBps(), peer.GetUploadRateBps(),
				peer.GetSeeder(), peer.GetRelayed())
		}
		return nil
	}
	resp, err := client.GetSwarmStatus(ctx, &pbv1.GetSwarmStatusRequest{
		GroupId:       groupID,
		InfoHashV2Hex: infoHashV2,
	})
	if err != nil {
		return fmt.Errorf("swarm status: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp.GetStatus())
	}
	st := resp.GetStatus()
	_, err = fmt.Fprintf(out, "swarm %s plane=%s visibility=%s completed=%d/%d peers=%d seeders=%d complete=%t\n",
		st.GetInfoHashV2Hex(), st.GetClientPlane(), st.GetSwarmVisibility().String(),
		st.GetCompletedBytes(), st.GetTotalBytes(), st.GetActivePeers(), st.GetConnectedSeeders(), st.GetComplete())
	return err
}

type stringListFlag []string

func (s *stringListFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringListFlag) Set(val string) error {
	for _, part := range strings.Split(val, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			*s = append(*s, trimmed)
		}
	}
	return nil
}

func runSearchCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("search", flag.ContinueOnError)
	var (
		groups     stringListFlag
		mimePrefix string
		limit      uint
		offset     uint
	)
	fs.Var(&groups, "group", "Filter search to group ID (repeatable or comma-separated)")
	fs.StringVar(&mimePrefix, "mime", "", "Optional MIME type prefix filter (e.g. audio/)")
	fs.UintVar(&limit, "limit", 50, "Maximum number of results")
	fs.UintVar(&offset, "offset", 0, "Result offset for pagination")
	if err := fs.Parse(args); err != nil {
		return err
	}

	query := strings.TrimSpace(strings.Join(fs.Args(), " "))
	if query == "" {
		return errors.New("usage: peerpolis-cli search [--group <group_id>...] [--mime <prefix>] [--limit N] <query>")
	}

	resp, err := client.Search(ctx, &pbv1.SearchRequest{
		Query:          query,
		GroupIds:       groups,
		MimeTypePrefix: mimePrefix,
		Limit:          uint32(limit),
		Offset:         uint32(offset),
	})
	if err != nil {
		return fmt.Errorf("search: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp.GetHits())
	}
	for _, h := range resp.GetHits() {
		tagStr := formatTagsInline(h.GetTags())
		source := "local"
		if h.GetRemote() {
			if h.GetSourcePeerId() != "" {
				source = "ultrapeer:" + h.GetSourcePeerId()
			} else {
				source = "ultrapeer"
			}
		}
		if _, err := fmt.Fprintf(out, "%s\tgroup=%s(%s)\tsource=%s\tvis=%s\tsize=%d\tmime=%s\tinfo_hash_v2=%s\tpieces_root=%s\tstream=%s\ttags=%s\n",
			h.GetRelativePath(), h.GetGroupName(), h.GetGroupId(), source, h.GetSwarmVisibility().String(),
			h.GetSizeBytes(), h.GetMimeType(), h.GetInfoHashV2Hex(), h.GetPiecesRootHex(), h.GetStreamUrl(), tagStr); err != nil {
			return err
		}
	}
	return nil
}

func runChannelCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli channel <create|list|publish|subscribe|releases> [flags]")
	}

	switch args[0] {
	case "create":
		fs := flag.NewFlagSet("channel create", flag.ContinueOnError)
		var (
			name           string
			description    string
			groups         stringListFlag
			maintainersHex stringListFlag
		)
		fs.StringVar(&name, "name", "", "Channel name")
		fs.StringVar(&description, "description", "", "Optional channel description")
		fs.Var(&groups, "group", "Bound group ID (repeatable or comma-separated)")
		fs.Var(&groups, "groups", "Comma-separated bound group IDs")
		fs.Var(&maintainersHex, "maintainer", "Additional co-maintainer Ed25519 user_pub_key hex (repeatable or comma-separated)")
		fs.Var(&maintainersHex, "maintainers", "Comma-separated co-maintainer Ed25519 user_pub_key hex values")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if strings.TrimSpace(name) == "" || len(groups) == 0 {
			return errors.New("--name and at least one --group/--groups are required")
		}
		maintainerKeys := make([][]byte, 0, len(maintainersHex))
		for _, hexKey := range maintainersHex {
			raw, err := hex.DecodeString(strings.TrimSpace(hexKey))
			if err != nil || len(raw) != ed25519.PublicKeySize {
				return fmt.Errorf("invalid maintainer public key hex %q (must be 64 hex chars)", hexKey)
			}
			maintainerKeys = append(maintainerKeys, raw)
		}
		resp, err := client.CreateChannel(ctx, &pbv1.CreateChannelRequest{
			Name:              name,
			Description:       description,
			BoundGroupIds:     groups,
			MaintainerPubKeys: maintainerKeys,
		})
		if err != nil {
			return fmt.Errorf("channel create: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetChannel())
		}
		ci := resp.GetChannel()
		ch := ci.GetChannel()
		_, err = fmt.Fprintf(out, "created channel %s (%s) v%d groups=%s maintainers=%d\n",
			ch.GetChannelId(), ch.GetName(), ch.GetVersion(),
			strings.Join(ch.GetBoundGroupIds(), ","), len(ch.GetMaintainerPubKeys()))
		return err

	case "list":
		fs := flag.NewFlagSet("channel list", flag.ContinueOnError)
		var groupID string
		fs.StringVar(&groupID, "group", "", "Optional group ID filter")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ListChannels(ctx, &pbv1.ListChannelsRequest{GroupId: groupID})
		if err != nil {
			return fmt.Errorf("channel list: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetChannels())
		}
		for _, ci := range resp.GetChannels() {
			ch := ci.GetChannel()
			if _, err := fmt.Fprintf(out, "%s\t%s\tv%d\tgroups=%s\tmaintainers=%d\tsubscribed=%t\tauto_seed=%t\tlatest_seq=%d\n",
				ch.GetChannelId(), ch.GetName(), ch.GetVersion(),
				strings.Join(ch.GetBoundGroupIds(), ","), len(ch.GetMaintainerPubKeys()),
				ci.GetSubscribed(), ci.GetAutoSeed(), ci.GetLatestSequence()); err != nil {
				return err
			}
		}
		return nil

	case "publish":
		fs := flag.NewFlagSet("channel publish", flag.ContinueOnError)
		var (
			channelID     string
			localPath     string
			notes         string
			proactiveSeed bool
			visStr        string
		)
		fs.StringVar(&channelID, "channel", "", "Channel ID")
		fs.StringVar(&localPath, "path", "", "Local file or directory path to publish (read-only)")
		fs.StringVar(&notes, "notes", "", "Optional release notes")
		fs.BoolVar(&proactiveSeed, "proactive-seed", false, "Mark release with request_proactive_seed=true")
		fs.StringVar(&visStr, "visibility", "", "Swarm visibility: isolated, hybrid, public (defaults to strictest bound group)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if channelID == "" || localPath == "" {
			return errors.New("--channel and --path are required")
		}
		vis, err := parseVisibility(visStr, true)
		if err != nil {
			return err
		}
		resp, err := client.PublishChannelRelease(ctx, &pbv1.PublishChannelReleaseRequest{
			ChannelId:            channelID,
			LocalPath:            localPath,
			ReleaseNotes:         notes,
			RequestProactiveSeed: proactiveSeed,
			SwarmVisibility:      vis,
		})
		if err != nil {
			return fmt.Errorf("channel publish: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetRelease())
		}
		rel := resp.GetRelease()
		_, err = fmt.Fprintf(out, "published release %s channel=%s seq=%d visibility=%s info_hash_v2=%s files=%d\n",
			rel.GetReleaseId(), rel.GetChannelId(), rel.GetSequenceNumber(),
			rel.GetManifest().GetSwarmVisibility().String(),
			hex.EncodeToString(rel.GetManifest().GetInfoHashV2()),
			len(rel.GetManifest().GetFiles()))
		return err

	case "subscribe":
		fs := flag.NewFlagSet("channel subscribe", flag.ContinueOnError)
		var (
			channelID   string
			unsubscribe bool
			autoSeed    bool
		)
		fs.StringVar(&channelID, "channel", "", "Channel ID")
		fs.BoolVar(&unsubscribe, "unsubscribe", false, "Unsubscribe from channel (disables auto-seed)")
		fs.BoolVar(&autoSeed, "auto-seed", false, "Automatically download and seed incoming channel releases")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if channelID == "" && fs.NArg() > 0 {
			channelID = fs.Arg(0)
		}
		if channelID == "" {
			return errors.New("--channel is required")
		}
		subscribed := !unsubscribe
		if !subscribed {
			autoSeed = false
		}
		resp, err := client.SetChannelSubscription(ctx, &pbv1.SetChannelSubscriptionRequest{
			ChannelId:  channelID,
			Subscribed: subscribed,
			AutoSeed:   autoSeed,
		})
		if err != nil {
			return fmt.Errorf("channel subscribe: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetChannel())
		}
		ci := resp.GetChannel()
		_, err = fmt.Fprintf(out, "channel %s subscribed=%t auto_seed=%t\n",
			ci.GetChannel().GetChannelId(), ci.GetSubscribed(), ci.GetAutoSeed())
		return err

	case "releases":
		fs := flag.NewFlagSet("channel releases", flag.ContinueOnError)
		var (
			channelID string
			limit     uint
		)
		fs.StringVar(&channelID, "channel", "", "Channel ID")
		fs.UintVar(&limit, "limit", 0, "Maximum number of releases to return")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if channelID == "" && fs.NArg() > 0 {
			channelID = fs.Arg(0)
		}
		if channelID == "" {
			return errors.New("--channel is required")
		}
		resp, err := client.ListChannelReleases(ctx, &pbv1.ListChannelReleasesRequest{
			ChannelId: channelID,
			Limit:     uint32(limit),
		})
		if err != nil {
			return fmt.Errorf("channel releases: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetReleases())
		}
		for _, ri := range resp.GetReleases() {
			rel := ri.GetRelease()
			if _, err := fmt.Fprintf(out, "seq=%d\t%s\tgroup=%s\tvis=%s\tinfo_hash_v2=%s\tpublished=%d\tnotes=%s\n",
				rel.GetSequenceNumber(), rel.GetReleaseId(), ri.GetGroupId(),
				rel.GetManifest().GetSwarmVisibility().String(),
				hex.EncodeToString(rel.GetManifest().GetInfoHashV2()),
				rel.GetPublishedAt(), rel.GetReleaseNotes()); err != nil {
				return err
			}
		}
		return nil

	default:
		return fmt.Errorf("unknown channel subcommand %q", args[0])
	}
}

func runContractCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 || args[0] != "status" {
		return errors.New("usage: peerpolis-cli contract status --group <group_id>")
	}
	fs := flag.NewFlagSet("contract status", flag.ContinueOnError)
	var groupID string
	fs.StringVar(&groupID, "group", "", "Group ID")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if groupID == "" && fs.NArg() > 0 {
		groupID = fs.Arg(0)
	}
	if groupID == "" {
		return errors.New("--group is required")
	}

	resp, err := client.GetContractStatus(ctx, &pbv1.GetContractStatusRequest{GroupId: groupID})
	if err != nil {
		return fmt.Errorf("contract status: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}

	c := resp.GetContract()
	if c != nil {
		if _, err := fmt.Fprintf(out, "group=%s contract=%s v%d ratio=%s proactive_push=%t target=%d redundancy=%d audits=%t pool_used=%d/%d leases=%d\n",
			resp.GetGroupId(), c.GetContractId(), c.GetVersion(), c.GetRatioPolicy().String(),
			c.GetAllowProactivePush(), c.GetProactiveSeedTarget(), c.GetTargetRedundancyFactor(),
			c.GetEnableStorageAudits(), resp.GetPoolUsedBytes(), resp.GetLocalPoolCapBytes(), resp.GetLeaseCount()); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(out, "group=%s contract=none pool_used=%d/%d leases=%d\n",
			resp.GetGroupId(), resp.GetPoolUsedBytes(), resp.GetLocalPoolCapBytes(), resp.GetLeaseCount()); err != nil {
			return err
		}
	}
	for _, p := range resp.GetPeerAccounting() {
		ratioStr := "inf"
		if p.GetEffectiveRatio() >= 0 {
			ratioStr = fmt.Sprintf("%.3f", p.GetEffectiveRatio())
		}
		if _, err := fmt.Fprintf(out, "peer\t%s\tup=%d\tdown=%d\tgb_hours=%.4f\tmissed_audits=%d\trevoked=%t\tratio=%s\tallowed=%t\n",
			p.GetUserId(), p.GetBytesUploaded(), p.GetBytesDownloaded(), p.GetGbHoursSeeded(),
			p.GetMissedAudits(), p.GetCreditRevoked(), ratioStr, p.GetDownloadAllowed()); err != nil {
			return err
		}
	}
	return nil
}

func runPoolCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli pool <list|audit> [flags]")
	}
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("pool list", flag.ContinueOnError)
		var (
			groupID string
			typeStr string
		)
		fs.StringVar(&groupID, "group", "", "Optional group ID filter")
		fs.StringVar(&typeStr, "type", "all", "Lease type filter: all, user_pin, proactive, heal, channel, self")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		leaseType, err := parseLeaseType(typeStr)
		if err != nil {
			return err
		}
		resp, err := client.ListPoolLeases(ctx, &pbv1.ListPoolLeasesRequest{
			GroupId:   groupID,
			LeaseType: leaseType,
		})
		if err != nil {
			return fmt.Errorf("pool list: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, l := range resp.GetLeases() {
			if _, err := fmt.Fprintf(out, "%s\tgroup=%s\ttype=%s\tbytes=%d\tserves=%d\tinfo_hash_v2=%s\tpieces_root=%s\tpath=%s\n",
				l.GetLeaseId(), l.GetGroupId(), formatLeaseType(l.GetLeaseType()), l.GetSizeBytes(),
				l.GetServeCount(), l.GetInfoHashV2Hex(), l.GetPiecesRootHex(), l.GetLocalDiskPath()); err != nil {
				return err
			}
		}
		_, err = fmt.Fprintf(out, "total_leases=%d total_pool_bytes=%d\n", len(resp.GetLeases()), resp.GetTotalPoolBytes())
		return err

	case "audit":
		fs := flag.NewFlagSet("pool audit", flag.ContinueOnError)
		var groupID string
		fs.StringVar(&groupID, "group", "", "Group ID")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" && fs.NArg() > 0 {
			groupID = fs.Arg(0)
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.TriggerPoolAudit(ctx, &pbv1.TriggerPoolAuditRequest{GroupId: groupID})
		if err != nil {
			return fmt.Errorf("pool audit: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "group=%s sent=%d passed=%d failed=%d credits_revoked=%d leases_flagged=%d\n",
			resp.GetGroupId(), resp.GetChallengesSent(), resp.GetChallengesPassed(),
			resp.GetChallengesFailed(), resp.GetCreditsRevoked(), resp.GetLeasesFlagged())
		return err

	default:
		return fmt.Errorf("unknown pool subcommand %q", args[0])
	}
}

func parseLeaseType(s string) (int32, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "all":
		return -1, nil
	case "user_pin", "pin", "0":
		return 0, nil
	case "proactive", "proactive_pool", "1":
		return 1, nil
	case "heal", "redundancy_heal", "2":
		return 2, nil
	case "channel", "channel_auto_seed", "3":
		return 3, nil
	case "self", "self_backup", "4":
		return 4, nil
	default:
		return -1, fmt.Errorf("invalid lease type %q", s)
	}
}

func formatLeaseType(t uint32) string {
	switch t {
	case 0:
		return "USER_PIN"
	case 1:
		return "PROACTIVE_POOL"
	case 2:
		return "REDUNDANCY_HEAL"
	case 3:
		return "CHANNEL_AUTO_SEED"
	case 4:
		return "SELF_BACKUP"
	default:
		return fmt.Sprintf("UNKNOWN(%d)", t)
	}
}

func runStreamURLCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("stream-url", flag.ContinueOnError)
	var (
		groupID       string
		piecesRootHex string
	)
	fs.StringVar(&groupID, "group", "", "Group ID")
	fs.StringVar(&piecesRootHex, "pieces-root", "", "64-character hex BEP 52 pieces_root")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if groupID == "" && fs.NArg() >= 2 {
		groupID = fs.Arg(0)
		piecesRootHex = fs.Arg(1)
	}
	if groupID == "" || piecesRootHex == "" {
		return errors.New("usage: peerpolis-cli stream-url <group_id> <pieces_root_hex>")
	}
	st, err := client.GetNodeStatus(ctx, &pbv1.GetNodeStatusRequest{})
	if err != nil {
		return fmt.Errorf("stream-url: get node status: %w", err)
	}
	baseURL := st.GetHttpStreamBaseUrl()
	if baseURL == "" {
		baseURL = "http://" + config.DefaultHTTPStreamAddr
	}
	streamURL := api.BuildStreamURL(baseURL, groupID, strings.ToLower(strings.TrimSpace(piecesRootHex)))
	if asJSON {
		return writeJSON(out, map[string]string{"stream_url": streamURL})
	}
	_, err = fmt.Fprintln(out, streamURL)
	return err
}

func runEventsCommand(client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 || args[0] != "watch" {
		return errors.New("usage: peerpolis-cli events watch [--group <group_id>...] [--swarm-progress] [--interval-ms N]")
	}
	fs := flag.NewFlagSet("events watch", flag.ContinueOnError)
	var (
		groups        stringListFlag
		swarmProgress bool
		intervalMS    uint
	)
	fs.Var(&groups, "group", "Filter events to group ID (repeatable or comma-separated)")
	fs.BoolVar(&swarmProgress, "swarm-progress", false, "Include live swarm progress updates")
	fs.UintVar(&intervalMS, "interval-ms", 1000, "Swarm progress polling interval in ms")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	watchCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	stream, err := client.WatchEvents(watchCtx, &pbv1.WatchEventsRequest{
		GroupIds:             groups,
		IncludeSwarmProgress: swarmProgress,
		SwarmPollIntervalMs:  uint32(intervalMS),
	})
	if err != nil {
		return fmt.Errorf("events watch: %w", err)
	}
	for {
		ev, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) || watchCtx.Err() != nil {
				return nil
			}
			return fmt.Errorf("events watch recv: %w", err)
		}
		if asJSON {
			if werr := writeJSON(out, ev); werr != nil {
				return werr
			}
			continue
		}
		switch ev.GetKind() {
		case pbv1.WatchEventKind_WATCH_EVENT_KIND_CHANNEL_RELEASE:
			rel := ev.GetChannelRelease().GetRelease()
			_, _ = fmt.Fprintf(out, "[CHANNEL_RELEASE] group=%s channel=%s seq=%d streams=%s\n",
				ev.GetGroupId(), rel.GetChannelId(), rel.GetSequenceNumber(), strings.Join(ev.GetStreamUrls(), ","))
		case pbv1.WatchEventKind_WATCH_EVENT_KIND_SWARM_PROGRESS:
			st := ev.GetSwarmStatus()
			_, _ = fmt.Fprintf(out, "[SWARM_PROGRESS] group=%s info_hash=%s completed=%d/%d peers=%d complete=%t\n",
				ev.GetGroupId(), st.GetInfoHashV2Hex(), st.GetCompletedBytes(), st.GetTotalBytes(),
				st.GetActivePeers(), st.GetComplete())
		default:
			ge := ev.GetGroupEvent().GetEvent()
			_, _ = fmt.Fprintf(out, "[GROUP_EVENT] group=%s type=%s event_id=%s streams=%s\n",
				ev.GetGroupId(), ge.GetEventType(), ge.GetEventId(), strings.Join(ev.GetStreamUrls(), ","))
		}
	}
}

func runAccountingCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("accounting", flag.ContinueOnError)
	var (
		groupID string
		userID  string
	)
	fs.StringVar(&groupID, "group", "", "Group ID")
	fs.StringVar(&userID, "user", "", "Optional UserID filter")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if groupID == "" {
		return errors.New("--group is required")
	}
	resp, err := client.GetPeerAccounting(ctx, &pbv1.GetPeerAccountingRequest{
		GroupId: groupID,
		UserId:  userID,
	})
	if err != nil {
		return fmt.Errorf("accounting: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp.GetRecords())
	}
	for _, p := range resp.GetRecords() {
		ratioStr := "inf"
		if p.GetEffectiveRatio() >= 0 {
			ratioStr = fmt.Sprintf("%.3f", p.GetEffectiveRatio())
		}
		if _, err := fmt.Fprintf(out, "%s\tup=%d\tdown=%d\tgb_hours=%.4f\tmissed_audits=%d\trevoked=%t\tratio=%s\tallowed=%t\n",
			p.GetUserId(), p.GetBytesUploaded(), p.GetBytesDownloaded(), p.GetGbHoursSeeded(),
			p.GetMissedAudits(), p.GetCreditRevoked(), ratioStr, p.GetDownloadAllowed()); err != nil {
			return err
		}
	}
	return nil
}

func formatTagsInline(tags map[string]string) string {
	if len(tags) == 0 {
		return "{}"
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, tags[k]))
	}
	return strings.Join(parts, ",")
}

func writeJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func runDeviceCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli device <pair|join|confirm|list|revoke> [flags]")
	}
	switch args[0] {
	case "pair":
		fs := flag.NewFlagSet("device pair", flag.ContinueOnError)
		var (
			ttl    time.Duration
			name   string
			showQR bool
			wait   bool
		)
		fs.DurationVar(&ttl, "ttl", 5*time.Minute, "Pairing session TTL (e.g. 5m)")
		fs.StringVar(&name, "name", "", "Optional host device display label")
		fs.BoolVar(&showQR, "qr", true, "Print ASCII QR code for pairing URI")
		fs.BoolVar(&wait, "wait", false, "Wait for joining peer and display computed SAS")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.CreatePairingSession(ctx, &pbv1.CreatePairingSessionRequest{
			TtlSeconds: int64(ttl.Seconds()),
			DeviceName: name,
		})
		if err != nil {
			return fmt.Errorf("device pair: %w", err)
		}
		sess := resp.GetSession()
		if !asJSON {
			if _, err := fmt.Fprintf(out, "session_id: %s\npairing_uri: %s\nexpires_at: %d\n",
				sess.GetSessionId(), sess.GetPairingUri(), sess.GetExpiresAt()); err != nil {
				return err
			}
			if showQR && sess.GetQrAscii() != "" {
				if _, err := fmt.Fprintf(out, "%s\n", sess.GetQrAscii()); err != nil {
					return err
				}
			}
		}
		if wait {
			pollTicker := time.NewTicker(200 * time.Millisecond)
			defer pollTicker.Stop()
			for sess.GetState() == pbv1.PairingSessionState_PAIRING_STATE_WAITING_FOR_PEER {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-pollTicker.C:
					cur, gerr := client.GetPairingSession(ctx, &pbv1.GetPairingSessionRequest{SessionId: sess.GetSessionId()})
					if gerr != nil {
						return fmt.Errorf("device pair wait: %w", gerr)
					}
					sess = cur.GetSession()
				}
			}
			if !asJSON {
				_, _ = fmt.Fprintf(out, "state: %s\npeer_device: %s (%s)\nsas_numeric: %s\nsas_words: %s\n",
					sess.GetState().String(), sess.GetPeerDeviceName(), sess.GetPeerDeviceId(),
					sess.GetSasNumeric(), sess.GetSasWords())
			}
		}
		if asJSON {
			return writeJSON(out, sess)
		}
		return nil

	case "join":
		fs := flag.NewFlagSet("device join", flag.ContinueOnError)
		var (
			uri  string
			name string
			wait bool
		)
		fs.StringVar(&uri, "uri", "", "Pairing URI (peerpolis://pair?...)")
		fs.StringVar(&name, "name", "", "Label for this joining device")
		fs.BoolVar(&wait, "wait", false, "Wait until host confirms or rejects pairing")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if uri == "" && fs.NArg() > 0 {
			uri = fs.Arg(0)
		}
		if strings.TrimSpace(uri) == "" {
			return errors.New("usage: peerpolis-cli device join <pairing_uri> [--name <label>] [--wait]")
		}
		resp, err := client.JoinPairingSession(ctx, &pbv1.JoinPairingSessionRequest{
			PairingUri: uri,
			DeviceName: name,
		})
		if err != nil {
			return fmt.Errorf("device join: %w", err)
		}
		sess := resp.GetSession()
		if !asJSON {
			if _, err := fmt.Fprintf(out, "session_id: %s\nhost_device: %s\nstate: %s\nsas_numeric: %s\nsas_words: %s\n",
				sess.GetSessionId(), sess.GetPeerDeviceName(), sess.GetState().String(),
				sess.GetSasNumeric(), sess.GetSasWords()); err != nil {
				return err
			}
		}
		if wait {
			pollTicker := time.NewTicker(200 * time.Millisecond)
			defer pollTicker.Stop()
			for sess.GetState() == pbv1.PairingSessionState_PAIRING_STATE_AWAITING_SAS_CONFIRM {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-pollTicker.C:
					cur, gerr := client.GetPairingSession(ctx, &pbv1.GetPairingSessionRequest{SessionId: sess.GetSessionId()})
					if gerr != nil {
						return fmt.Errorf("device join wait: %w", gerr)
					}
					sess = cur.GetSession()
				}
			}
			if !asJSON {
				_, _ = fmt.Fprintf(out, "final_state: %s\n", sess.GetState().String())
			}
		}
		if asJSON {
			return writeJSON(out, sess)
		}
		return nil

	case "confirm":
		fs := flag.NewFlagSet("device confirm", flag.ContinueOnError)
		var (
			sessionID string
			sasCode   string
			reject    bool
		)
		fs.StringVar(&sessionID, "session", "", "Pairing session ID")
		fs.StringVar(&sasCode, "sas", "", "Optional SAS numeric or word code to cross-check")
		fs.BoolVar(&reject, "reject", false, "Reject SAS and abort pairing")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if sessionID == "" && fs.NArg() > 0 {
			sessionID = fs.Arg(0)
		}
		if sessionID == "" {
			return errors.New("--session is required")
		}
		resp, err := client.ConfirmPairingSAS(ctx, &pbv1.ConfirmPairingSASRequest{
			SessionId:   sessionID,
			Accept:      !reject,
			ExpectedSas: sasCode,
		})
		if err != nil {
			return fmt.Errorf("device confirm: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetSession())
		}
		sess := resp.GetSession()
		_, err = fmt.Fprintf(out, "session=%s state=%s peer_device=%s (%s)\n",
			sess.GetSessionId(), sess.GetState().String(), sess.GetPeerDeviceName(), sess.GetPeerDeviceId())
		return err

	case "list":
		fs := flag.NewFlagSet("device list", flag.ContinueOnError)
		var includeRevoked bool
		fs.BoolVar(&includeRevoked, "all", true, "Include revoked devices")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ListDevices(ctx, &pbv1.ListDevicesRequest{IncludeRevoked: includeRevoked})
		if err != nil {
			return fmt.Errorf("device list: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetDevices())
		}
		for _, d := range resp.GetDevices() {
			if _, err := fmt.Fprintf(out, "%s\tname=%s\tstatus=%s\tissued=%d\trevoked=%d\n",
				d.GetDeviceId(), d.GetDeviceName(), d.GetStatus().String(), d.GetIssuedAt(), d.GetRevokedAt()); err != nil {
				return err
			}
		}
		return nil

	case "revoke":
		fs := flag.NewFlagSet("device revoke", flag.ContinueOnError)
		var (
			deviceID string
			reason   string
		)
		fs.StringVar(&deviceID, "device", "", "Device ID to revoke")
		fs.StringVar(&reason, "reason", "revoked by user", "Revocation reason")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if deviceID == "" && fs.NArg() > 0 {
			deviceID = fs.Arg(0)
		}
		if deviceID == "" {
			return errors.New("--device is required")
		}
		resp, err := client.RevokeDevice(ctx, &pbv1.RevokeDeviceRequest{
			DeviceId: deviceID,
			Reason:   reason,
		})
		if err != nil {
			return fmt.Errorf("device revoke: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "revoked device=%s revocation_id=%s groups_notified=%d groups_rotated=%d\n",
			resp.GetRevocation().GetRevokedDeviceId(), resp.GetRevocation().GetRevocationId(),
			resp.GetGroupsNotified(), resp.GetGroupsRotated())
		return err

	default:
		return fmt.Errorf("unknown device subcommand %q", args[0])
	}
}

func runIdentityCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		resp, err := client.GetIdentity(ctx, &pbv1.GetIdentityRequest{})
		if err != nil {
			return fmt.Errorf("get identity: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if _, err := fmt.Fprintf(out, "user_id: %s\nuser_pub_key: %s\nnode_peer_id: %s\ndevice_name: %s\n",
			resp.GetUserId(),
			hex.EncodeToString(resp.GetDeviceCertificate().GetUserPubKey()),
			resp.GetNodePeerId(),
			resp.GetDeviceCertificate().GetDeviceName()); err != nil {
			return err
		}
		for _, a := range resp.GetListenAddrs() {
			if _, err := fmt.Fprintf(out, "listen_addr: %s\n", a); err != nil {
				return err
			}
		}
		return nil
	}

	switch args[0] {
	case "export-mnemonic":
		resp, err := client.ExportMnemonic(ctx, &pbv1.ExportMnemonicRequest{})
		if err != nil {
			return fmt.Errorf("identity export-mnemonic: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "user_id: %s\nmnemonic: %s\n", resp.GetUserId(), resp.GetMnemonic())
		return err

	case "recover":
		fs := flag.NewFlagSet("identity recover", flag.ContinueOnError)
		var (
			mnemonic   string
			deviceName string
		)
		fs.StringVar(&mnemonic, "mnemonic", "", "24-word BIP-39 recovery mnemonic")
		fs.StringVar(&deviceName, "device-name", "", "Optional device label for recovered certificate")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if strings.TrimSpace(mnemonic) == "" && fs.NArg() > 0 {
			mnemonic = strings.Join(fs.Args(), " ")
		}
		if strings.TrimSpace(mnemonic) == "" {
			return errors.New("--mnemonic is required")
		}
		resp, err := client.RecoverFromMnemonic(ctx, &pbv1.RecoverFromMnemonicRequest{
			Mnemonic:   mnemonic,
			DeviceName: deviceName,
		})
		if err != nil {
			return fmt.Errorf("identity recover: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "recovered user_id=%s device_id=%s\n", resp.GetUserId(), resp.GetDeviceId())
		return err

	case "social-split":
		fs := flag.NewFlagSet("identity social-split", flag.ContinueOnError)
		var (
			threshold  uint
			peers      stringListFlag
			addrs      stringListFlag
			outDir     string
			passphrase string
		)
		fs.UintVar(&threshold, "threshold", 2, "Recovery threshold M (2 <= M <= N)")
		fs.Var(&peers, "peers", "Comma-separated or repeatable Tier 1 custodian UserIDs")
		fs.Var(&addrs, "addrs", "Optional comma-separated or repeatable custodian /p2p/<PeerID> multiaddrs")
		fs.StringVar(&outDir, "out-dir", "", "Optional directory to write sealed custodian share files (0600)")
		fs.StringVar(&passphrase, "passphrase", "", "Optional recovery passphrase commitment")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if len(peers) < int(threshold) || threshold < 2 {
			return errors.New("--threshold (>=2) and at least M --peers are required")
		}
		resp, err := client.CreateSocialRecoveryShares(ctx, &pbv1.CreateSocialRecoverySharesRequest{
			Threshold:          uint32(threshold),
			CustodianUserIds:   peers,
			CustodianAddrs:     addrs,
			RecoveryPassphrase: passphrase,
		})
		if err != nil {
			return fmt.Errorf("identity social-split: %w", err)
		}
		if outDir != "" {
			if err := os.MkdirAll(outDir, 0o700); err != nil {
				return fmt.Errorf("create out-dir %q: %w", outDir, err)
			}
			for _, sh := range resp.GetShares() {
				raw, merr := ppcrypto.MarshalDeterministic(sh)
				if merr != nil {
					return fmt.Errorf("marshal share %d: %w", sh.GetShareIndex(), merr)
				}
				filePath := filepath.Join(outDir, fmt.Sprintf("share-%d-%s.pb", sh.GetShareIndex(), sh.GetRecoveryId()[:min(8, len(sh.GetRecoveryId()))]))
				if werr := os.WriteFile(filePath, raw, 0o600); werr != nil {
					return fmt.Errorf("write share file %q: %w", filePath, werr)
				}
			}
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "recovery_id=%s threshold=%d/%d delivered=%d\n",
			resp.GetRecoveryId(), resp.GetThreshold(), resp.GetTotalShares(), len(resp.GetDeliveredCustodians()))
		return err

	case "social-recover":
		fs := flag.NewFlagSet("identity social-recover", flag.ContinueOnError)
		var (
			shareFiles stringListFlag
			peers      stringListFlag
			ownerUID   string
			recoveryID string
			passphrase string
			deviceName string
		)
		fs.Var(&shareFiles, "shares", "Comma-separated or repeatable recovery share file paths")
		fs.Var(&peers, "peers", "Comma-separated or repeatable Tier 1 custodian /p2p/<PeerID> multiaddrs")
		fs.StringVar(&ownerUID, "owner", "", "Expected original UserID (required when fetching from custodian peers)")
		fs.StringVar(&recoveryID, "recovery-id", "", "Optional recovery_id filter")
		fs.StringVar(&passphrase, "passphrase", "", "Optional recovery passphrase")
		fs.StringVar(&deviceName, "device-name", "", "Optional device label for recovered certificate")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if len(shareFiles) == 0 && len(peers) == 0 {
			return errors.New("at least one of --shares or --peers is required")
		}
		payloads := make([][]byte, 0, len(shareFiles))
		for _, f := range shareFiles {
			data, rerr := os.ReadFile(f)
			if rerr != nil {
				return fmt.Errorf("read share file %q: %w", f, rerr)
			}
			payloads = append(payloads, data)
		}
		resp, err := client.RecoverFromSocialShares(ctx, &pbv1.RecoverFromSocialSharesRequest{
			OwnerUserId:        ownerUID,
			RecoveryId:         recoveryID,
			CustodianAddrs:     peers,
			SharePayloads:      payloads,
			RecoveryPassphrase: passphrase,
			DeviceName:         deviceName,
		})
		if err != nil {
			return fmt.Errorf("identity social-recover: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "recovered user_id=%s device_id=%s shares_used=%d\n",
			resp.GetUserId(), resp.GetDeviceId(), resp.GetSharesUsed())
		return err

	default:
		return fmt.Errorf("unknown identity subcommand %q (expected export-mnemonic, recover, social-split, or social-recover)", args[0])
	}
}

func runDiagTestReachabilityCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("diag test-reachability", flag.ContinueOnError)
	var (
		transportList string
		timeoutMS     int
	)
	fs.StringVar(&transportList, "transport", "", "Comma-separated transports to test (libp2p_tcp,libp2p_quic,public_bt_tcp; empty = all mapped)")
	fs.IntVar(&timeoutMS, "timeout-ms", 0, "Hard timeout in milliseconds (0 = daemon default, clamped to 1000..15000)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var transports []pbv1.PortReachabilityTransport
	for _, raw := range strings.Split(transportList, ",") {
		raw = strings.ToLower(strings.TrimSpace(raw))
		if raw == "" {
			continue
		}
		transport, ok := pbv1.PortReachabilityTransport_value["PORT_REACHABILITY_TRANSPORT_"+strings.ToUpper(raw)]
		if !ok {
			return fmt.Errorf("unknown transport %q (expected libp2p_tcp, libp2p_quic or public_bt_tcp)", raw)
		}
		transports = append(transports, pbv1.PortReachabilityTransport(transport))
	}
	if timeoutMS < 0 {
		return fmt.Errorf("timeout-ms must be >= 0")
	}
	resp, err := client.RunPortReachabilityTest(ctx, &pbv1.RunPortReachabilityTestRequest{
		Transports: transports,
		TimeoutMs:  uint32(timeoutMS),
	})
	if err != nil {
		return fmt.Errorf("diag test-reachability: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	result := resp.GetResult()
	if result == nil {
		return fmt.Errorf("diag test-reachability: daemon returned no result")
	}
	if _, err := fmt.Fprintf(out,
		"reachability_test verdict=%s tested_at=%d valid_until=%d elapsed_ms=%d external_ip=%s prober_peer_id=%s error_code=%s remediation_key=%s retry_after_seconds=%d mapping_state=%s targets_truncated=%t\n",
		enumLabel(result.GetVerdict().String(), "port_reachability_verdict_"),
		result.GetTestedAt(), result.GetValidUntil(), result.GetElapsedMs(), result.GetExternalIp(),
		result.GetProberPeerId(), result.GetErrorCode(), result.GetRemediationKey(),
		result.GetRetryAfterSeconds(), enumLabel(result.GetMappingState().String(), "port_mapping_state_"),
		result.GetTargetsTruncated()); err != nil {
		return err
	}
	for _, target := range result.GetTargets() {
		if _, err := fmt.Fprintf(out,
			"reachability_test_target transport=%s purpose=%s internal_port=%d external_port=%d external_ip=%s state=%s evidence=%s latency_ms=%d error_code=%s mapping_state=%s\n",
			enumLabel(target.GetTransport().String(), "port_reachability_transport_"),
			target.GetPurpose(), target.GetInternalPort(), target.GetExternalPort(), target.GetExternalIp(),
			enumLabel(target.GetState().String(), "port_reachability_target_state_"),
			target.GetEvidence(), target.GetLatencyMs(), target.GetErrorCode(),
			enumLabel(target.GetMappingState().String(), "port_mapping_entry_state_")); err != nil {
			return err
		}
	}
	return nil
}

func runDiagCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) > 0 && args[0] == "test-reachability" {
		return runDiagTestReachabilityCommand(ctx, client, args[1:], asJSON, out)
	}
	fs := flag.NewFlagSet("diag", flag.ContinueOnError)
	var (
		connectionsLimit int
		trackersLimit    int
	)
	fs.IntVar(&connectionsLimit, "connections-limit", 20, "Maximum number of live connections to display")
	fs.IntVar(&trackersLimit, "trackers-limit", 20, "Maximum number of external-swarm trackers to display")
	if err := fs.Parse(args); err != nil {
		return err
	}
	resp, err := client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{
		ConnectionsLimit: uint32(clampDiagnosticsLimit(connectionsLimit, 20, 200)),
		TrackersLimit:    uint32(clampDiagnosticsLimit(trackersLimit, 20, 500)),
	})
	if err != nil {
		return fmt.Errorf("diag: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	if _, err := fmt.Fprintf(out, "nat_reachability=%s active_relays=%d dcutr_upgrades=%d headless_seedbox=%t metrics_addr=%s\n",
		resp.GetNatReachability().String(), len(resp.GetActiveRelayAddrs()), resp.GetDcutrUpgradesTotal(),
		resp.GetHeadlessSeedbox(), resp.GetMetricsAddr()); err != nil {
		return err
	}
	for _, ra := range resp.GetActiveRelayAddrs() {
		if _, err := fmt.Fprintf(out, "relay_addr=%s\n", ra); err != nil {
			return err
		}
	}
	if pm := resp.GetPortMapping(); pm != nil {
		if _, err := fmt.Fprintf(out,
			"port_mapping enabled=%t mode=%s protocol=%s state=%s external_ip=%s mappings=%d renewals_total=%d failures_total=%d attempt_count=%d last_success_at=%d updated_at=%d cgnat_suspected=%t disabled_reason=%s last_error=%s\n",
			pm.GetEnabled(), enumLabel(pm.GetMode().String(), "port_mapping_mode_"),
			enumLabel(pm.GetProtocol().String(), "port_mapping_protocol_"),
			enumLabel(pm.GetState().String(), "port_mapping_state_"),
			pm.GetExternalIp(), len(pm.GetMappings()), pm.GetRenewalsTotal(), pm.GetFailuresTotal(),
			pm.GetAttemptCount(), pm.GetLastSuccessAt(), pm.GetUpdatedAt(), pm.GetCgnatSuspected(),
			pm.GetDisabledReason(), pm.GetLastError()); err != nil {
			return err
		}
		for _, m := range pm.GetMappings() {
			if _, err := fmt.Fprintf(out,
				"mapping purpose=%s transport=%s protocol=%s internal_port=%d external_port=%d external_ip=%s lease_expires_at=%d state=%s attempt_count=%d updated_at=%d last_error=%s\n",
				m.GetPurpose(), m.GetTransport(), enumLabel(m.GetProtocol().String(), "port_mapping_protocol_"),
				m.GetInternalPort(), m.GetExternalPort(), m.GetExternalIp(), m.GetLeaseExpiresAt(),
				enumLabel(m.GetState().String(), "port_mapping_entry_state_"),
				m.GetAttemptCount(), m.GetUpdatedAt(), m.GetLastError()); err != nil {
				return err
			}
		}
	}
	if _, err := fmt.Fprintf(out, "internet_reachability=%s internet_reachable=%t nat_reachability_forced=%t\n",
		enumLabel(resp.GetInternetReachability().String(), "internet_reachability_"),
		resp.GetInternetReachable(), resp.GetNatReachabilityForced()); err != nil {
		return err
	}
	if rt := resp.GetLastReachabilityTest(); rt != nil {
		if _, err := fmt.Fprintf(out, "reachability_test supported=%t last_verdict=%s tested_at=%d valid_until=%d stale=%t error_code=%s remediation_key=%s\n",
			resp.GetReachabilityTestSupported(),
			enumLabel(rt.GetVerdict().String(), "port_reachability_verdict_"),
			rt.GetTestedAt(), rt.GetValidUntil(), rt.GetStale(), rt.GetErrorCode(), rt.GetRemediationKey()); err != nil {
			return err
		}
	} else if _, err := fmt.Fprintf(out, "reachability_test supported=%t last_verdict=never tested_at=0 valid_until=0 stale=false error_code= remediation_key=\n",
		resp.GetReachabilityTestSupported()); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "dht_routing_table_size=%d dht_avg_lookup_ms=%.2f ultrapeer_hit_rate=%.4f\n",
		resp.GetDhtRoutingTableSize(), resp.GetDhtAvgLookupMs(), resp.GetUltrapeerHitRate()); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "storage stream_cache_bytes=%d group_pool_bytes=%d last_gc_at=%d last_gc_reclaimed_bytes=%d\n",
		resp.GetStreamCacheBytes(), resp.GetGroupPoolBytes(), resp.GetLastGcAt(), resp.GetLastGcReclaimedBytes()); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out, "audit last_audit_at=%d corrupted_chunks=%d repaired_chunks=%d\n",
		resp.GetLastAuditAt(), resp.GetLastAuditCorruptedChunks(), resp.GetLastAuditRepairedChunks()); err != nil {
		return err
	}
	if lp := resp.GetLibraryPromotion(); lp != nil {
		if _, err := fmt.Fprintf(out,
			"library_promotion auto_promote=%t max_total_bytes=%d promoted_items=%d promoted_bytes=%d duplicate_items=%d preflight_dedupe_hits=%d preflight_dedupe_bytes=%d skipped=%d deferred=%d failed=%d evictions=%d evicted_bytes=%d library_items=%d library_bytes=%d library_dedupe_hits=%d\n",
			lp.GetAutoPromote(), lp.GetAutoPromoteMaxTotalBytes(),
			lp.GetPromotedItemsTotal(), lp.GetPromotedBytesTotal(), lp.GetDuplicateItemsTotal(),
			lp.GetPreflightDedupeHitsTotal(), lp.GetPreflightDedupeBytesTotal(),
			lp.GetSkippedItemsTotal(), lp.GetDeferredItemsTotal(), lp.GetFailedItemsTotal(),
			lp.GetEvictionsTotal(), lp.GetEvictedBytesTotal(),
			lp.GetLibraryItems(), lp.GetLibraryBytes(), lp.GetLibraryDedupeHits()); err != nil {
			return err
		}
		for _, rc := range lp.GetSkipsByReason() {
			if _, err := fmt.Fprintf(out, "library_promotion_skip reason=%s count=%d\n", rc.GetReason(), rc.GetCount()); err != nil {
				return err
			}
		}
		for _, rc := range lp.GetFailuresByReason() {
			if _, err := fmt.Fprintf(out, "library_promotion_failure reason=%s count=%d\n", rc.GetReason(), rc.GetCount()); err != nil {
				return err
			}
		}
	}
	if pol := resp.GetBandwidthPolicy(); pol != nil {
		if _, err := fmt.Fprintf(out, "bandwidth window=%s effective_upload_bps=%d effective_download_bps=%d global_upload_bps=%d global_download_bps=%d schedules=%d\n",
			pol.GetActiveWindowLabel(), pol.GetEffectiveUploadBps(), pol.GetEffectiveDownloadBps(),
			pol.GetUploadBps(), pol.GetDownloadBps(), len(pol.GetSchedules())); err != nil {
			return err
		}
	}
	for _, sw := range resp.GetActiveSwarms() {
		if _, err := fmt.Fprintf(out, "swarm\t%s\tgroup=%s\tplane=%s\tvis=%s\tpeers=%d\tseeders=%d\tup_bps=%d\tdown_bps=%d\tcompleted=%d/%d\tbottleneck=%s\n",
			sw.GetInfoHashV2Hex(), sw.GetGroupId(), sw.GetClientPlane(), sw.GetSwarmVisibility().String(),
			sw.GetActivePeers(), sw.GetConnectedSeeders(), sw.GetUploadRateBps(), sw.GetDownloadRateBps(),
			sw.GetCompletedBytes(), sw.GetTotalBytes(), sw.GetBottleneck()); err != nil {
			return err
		}
	}
	if err := printDiagnosticsConnections(out, resp.GetConnections(), resp.GetConnectionsTotal()); err != nil {
		return err
	}
	if err := printDiagnosticsTrackers(out, resp.GetTrackers(), resp.GetTrackersTotal()); err != nil {
		return err
	}
	return nil
}

// cliNow is the relative-time seam for tracker last-result rendering (overridden in tests).
var cliNow = time.Now

// clampDiagnosticsLimit normalizes one diag pagination flag: <=0 selects the client default
// and oversized values are clamped to the server-side maximum.
func clampDiagnosticsLimit(value, defaultLimit, maxLimit int) int {
	if value <= 0 {
		return defaultLimit
	}
	if value > maxLimit {
		return maxLimit
	}
	return value
}

// formatDiagnosticsBytes renders a byte count with binary units (B/KiB/MiB/GiB).
func formatDiagnosticsBytes(n uint64) string {
	if n < 1024 {
		return fmt.Sprintf("%d B", n)
	}
	value := float64(n) / 1024
	units := []string{"KiB", "MiB", "GiB"}
	idx := 0
	for value >= 1024 && idx < len(units)-1 {
		value /= 1024
		idx++
	}
	return fmt.Sprintf("%.1f %s", value, units[idx])
}

// diagnosticsPeerShort returns the display peer ID: the explicit short form when present,
// otherwise the first eight characters of the full peer ID.
func diagnosticsPeerShort(conn *pbv1.PeerConnectionInfo) string {
	if short := strings.TrimSpace(conn.GetPeerIdShort()); short != "" {
		return short
	}
	full := conn.GetPeerId()
	if len(full) > 8 {
		return full[:8]
	}
	return full
}

// diagnosticsRelayLabel renders the relayed flag without implying a transport.
func diagnosticsRelayLabel(relayed bool) string {
	if relayed {
		return "yes"
	}
	return "no"
}

// diagnosticsShortInfoHash renders the first eight hex characters plus an ellipsis.
func diagnosticsShortInfoHash(infoHash string) string {
	if len(infoHash) > 8 {
		return infoHash[:8] + "…"
	}
	return infoHash
}

// diagnosticsLastSeen renders the tracker last-result timestamp relative to now.
func diagnosticsLastSeen(lastResultAt int64, now time.Time) string {
	if lastResultAt <= 0 {
		return "never"
	}
	delta := now.Unix() - lastResultAt
	if delta < 0 {
		delta = 0
	}
	switch {
	case delta < 60:
		return fmt.Sprintf("%ds ago", delta)
	case delta < 3600:
		return fmt.Sprintf("%dm ago", delta/60)
	case delta < 86400:
		return fmt.Sprintf("%dh ago", delta/3600)
	default:
		return fmt.Sprintf("%dd ago", delta/86400)
	}
}

// printDiagnosticsConnections renders the bounded connection table.
func printDiagnosticsConnections(out io.Writer, connections []*pbv1.PeerConnectionInfo, total uint32) error {
	if total == 0 && len(connections) == 0 {
		_, err := fmt.Fprintf(out, "CONNECTIONS (0)\n")
		return err
	}
	if _, err := fmt.Fprintf(out, "CONNECTIONS (showing %d of %d)\n", len(connections), total); err != nil {
		return err
	}
	if len(connections) == 0 {
		return nil
	}
	if _, err := fmt.Fprintf(out, "%-10s %-9s %-10s %-6s %-8s %-17s %s\n",
		"PEER", "DIR", "TRANSPORT", "RELAY", "STREAMS", "IN/OUT", "DISCOVERED"); err != nil {
		return err
	}
	for _, conn := range connections {
		if _, err := fmt.Fprintf(out, "%-10s %-9s %-10s %-6s %-8d %-17s %s\n",
			diagnosticsPeerShort(conn),
			enumLabel(conn.GetDirection().String(), "peer_connection_direction_"),
			enumLabel(conn.GetTransport().String(), "peer_transport_"),
			diagnosticsRelayLabel(conn.GetRelayed()),
			conn.GetActiveStreams(),
			formatDiagnosticsBytes(conn.GetBytesIn())+"/"+formatDiagnosticsBytes(conn.GetBytesOut()),
			enumLabel(conn.GetDiscoverySource().String(), "peer_discovery_source_")); err != nil {
			return err
		}
	}
	return nil
}

// printDiagnosticsTrackers renders the bounded tracker table.
func printDiagnosticsTrackers(out io.Writer, trackers []*pbv1.TrackerStatusInfo, total uint32) error {
	if total == 0 && len(trackers) == 0 {
		_, err := fmt.Fprintf(out, "TRACKERS (0)\n")
		return err
	}
	if _, err := fmt.Fprintf(out, "TRACKERS (showing %d of %d)\n", len(trackers), total); err != nil {
		return err
	}
	if len(trackers) == 0 {
		return nil
	}
	if _, err := fmt.Fprintf(out, "%-16s %-29s %-9s %-7s %-10s %s\n",
		"INFO_HASH", "HOST", "ORIGIN", "STATE", "SEED/PEER", "LAST"); err != nil {
		return err
	}
	now := cliNow()
	for _, tracker := range trackers {
		if _, err := fmt.Fprintf(out, "%-16s %-29s %-9s %-7s %-10s %s\n",
			diagnosticsShortInfoHash(tracker.GetInfoHashHex()),
			tracker.GetTrackerHost(),
			enumLabel(tracker.GetOrigin().String(), "tracker_origin_"),
			enumLabel(tracker.GetState().String(), "tracker_state_"),
			fmt.Sprintf("%d/%d", tracker.GetSwarmSeeders(), tracker.GetSwarmPeers()),
			diagnosticsLastSeen(tracker.GetLastResultAt(), now)); err != nil {
			return err
		}
	}
	return nil
}

func runGCCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 || args[0] != "run" {
		return errors.New("usage: peerpolis-cli gc run [--dry-run]")
	}
	fs := flag.NewFlagSet("gc run", flag.ContinueOnError)
	var dryRun bool
	fs.BoolVar(&dryRun, "dry-run", false, "Report reclaimable orphans without deleting files")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	resp, err := client.RunStorageGC(ctx, &pbv1.RunStorageGCRequest{DryRun: dryRun})
	if err != nil {
		return fmt.Errorf("gc run: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	_, err = fmt.Fprintf(out, "gc completed_at=%d dry_run=%t reclaimed_bytes=%d reclaimed_files=%d stream_cache_bytes=%d group_pool_bytes=%d\n",
		resp.GetCompletedAt(), dryRun, resp.GetReclaimedBytes(), resp.GetReclaimedFiles(),
		resp.GetStreamCacheBytes(), resp.GetGroupPoolBytes())
	return err
}

func runAuditCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 || args[0] != "run" {
		return errors.New("usage: peerpolis-cli audit run [--group <group_id>] [--no-repair]")
	}
	fs := flag.NewFlagSet("audit run", flag.ContinueOnError)
	var (
		groupID  string
		noRepair bool
	)
	fs.StringVar(&groupID, "group", "", "Optional group ID filter")
	fs.BoolVar(&noRepair, "no-repair", false, "Detect corrupted chunks without triggering self-heal repair")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	resp, err := client.RunIntegrityAudit(ctx, &pbv1.RunIntegrityAuditRequest{
		GroupId:    groupID,
		SkipRepair: noRepair,
	})
	if err != nil {
		return fmt.Errorf("audit run: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	_, err = fmt.Fprintf(out, "audit completed_at=%d files_checked=%d chunks_checked=%d corrupted_chunks=%d repaired_chunks=%d unrepairable_chunks=%d\n",
		resp.GetCompletedAt(), resp.GetFilesChecked(), resp.GetChunksChecked(),
		resp.GetCorruptedChunks(), resp.GetRepairedChunks(), resp.GetUnrepairableChunks())
	return err
}

type cliBandwidthWindowJSON struct {
	DaysOfWeek  []uint32 `json:"days_of_week"`
	StartMinute uint32   `json:"start_minute"`
	EndMinute   uint32   `json:"end_minute"`
	UseUTC      bool     `json:"use_utc"`
	UploadBps   uint64   `json:"upload_bps"`
	DownloadBps uint64   `json:"download_bps"`
	Label       string   `json:"label"`
}

func parseScheduleJSON(raw string) ([]*pbv1.BandwidthWindow, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	var items []cliBandwidthWindowJSON
	if strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
			return nil, fmt.Errorf("parse --schedule JSON array: %w", err)
		}
	} else {
		var single cliBandwidthWindowJSON
		if err := json.Unmarshal([]byte(trimmed), &single); err != nil {
			return nil, fmt.Errorf("parse --schedule JSON object: %w", err)
		}
		items = []cliBandwidthWindowJSON{single}
	}
	out := make([]*pbv1.BandwidthWindow, 0, len(items))
	for _, w := range items {
		out = append(out, &pbv1.BandwidthWindow{
			DaysOfWeek:  w.DaysOfWeek,
			StartMinute: w.StartMinute,
			EndMinute:   w.EndMinute,
			UseUtc:      w.UseUTC,
			UploadBps:   w.UploadBps,
			DownloadBps: w.DownloadBps,
			Label:       w.Label,
		})
	}
	return out, nil
}

func runBandwidthCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli bandwidth <get|set> [flags]")
	}
	switch args[0] {
	case "get":
		resp, err := client.GetBandwidthPolicy(ctx, &pbv1.GetBandwidthPolicyRequest{})
		if err != nil {
			return fmt.Errorf("bandwidth get: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetPolicy())
		}
		return printBandwidthPolicy(out, resp.GetPolicy())

	case "set":
		fs := flag.NewFlagSet("bandwidth set", flag.ContinueOnError)
		var (
			uploadBps    uint64
			downloadBps  uint64
			scheduleJSON string
		)
		fs.Uint64Var(&uploadBps, "upload-bps", 0, "Global upload cap in bytes/sec (0 = unlimited; non-zero >= 16384)")
		fs.Uint64Var(&downloadBps, "download-bps", 0, "Global download cap in bytes/sec (0 = unlimited)")
		fs.StringVar(&scheduleJSON, "schedule", "", "JSON object or array of BandwidthWindow schedules")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}

		// Preserve unspecified fields from current policy so callers can update upload, download, or schedule independently.
		setFlags := make(map[string]bool)
		fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

		curPolicy := &pbv1.BandwidthPolicy{}
		if curResp, err := client.GetBandwidthPolicy(ctx, &pbv1.GetBandwidthPolicyRequest{}); err == nil && curResp.GetPolicy() != nil {
			curPolicy = curResp.GetPolicy()
		}

		next := &pbv1.BandwidthPolicy{
			UploadBps:   curPolicy.GetUploadBps(),
			DownloadBps: curPolicy.GetDownloadBps(),
			Schedules:   curPolicy.GetSchedules(),
		}
		if setFlags["upload-bps"] {
			next.UploadBps = uploadBps
		}
		if setFlags["download-bps"] {
			next.DownloadBps = downloadBps
		}
		if setFlags["schedule"] {
			windows, err := parseScheduleJSON(scheduleJSON)
			if err != nil {
				return err
			}
			next.Schedules = windows
		}

		resp, err := client.SetBandwidthPolicy(ctx, &pbv1.SetBandwidthPolicyRequest{Policy: next})
		if err != nil {
			return fmt.Errorf("bandwidth set: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetPolicy())
		}
		return printBandwidthPolicy(out, resp.GetPolicy())

	default:
		return fmt.Errorf("unknown bandwidth subcommand %q (expected get or set)", args[0])
	}
}

func printBandwidthPolicy(out io.Writer, pol *pbv1.BandwidthPolicy) error {
	if pol == nil {
		_, err := fmt.Fprintln(out, "global_upload_bps=0 global_download_bps=0 effective_upload_bps=0 effective_download_bps=0 window=global schedules=0")
		return err
	}
	if _, err := fmt.Fprintf(out, "global_upload_bps=%d global_download_bps=%d effective_upload_bps=%d effective_download_bps=%d window=%s schedules=%d\n",
		pol.GetUploadBps(), pol.GetDownloadBps(), pol.GetEffectiveUploadBps(), pol.GetEffectiveDownloadBps(),
		pol.GetActiveWindowLabel(), len(pol.GetSchedules())); err != nil {
		return err
	}
	for i, w := range pol.GetSchedules() {
		tz := "local"
		if w.GetUseUtc() {
			tz = "utc"
		}
		if _, err := fmt.Fprintf(out, "schedule[%d]\tlabel=%s\tdays=%v\twindow=%02d:%02d-%02d:%02d(%s)\tupload_bps=%d\tdownload_bps=%d\n",
			i, w.GetLabel(), w.GetDaysOfWeek(),
			w.GetStartMinute()/60, w.GetStartMinute()%60,
			w.GetEndMinute()/60, w.GetEndMinute()%60,
			tz, w.GetUploadBps(), w.GetDownloadBps()); err != nil {
			return err
		}
	}
	return nil
}

func runSessionCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli session <join|leave|status|cmd|watch> [flags]")
	}
	switch args[0] {
	case "join":
		fs := flag.NewFlagSet("session join", flag.ContinueOnError)
		var (
			groupID     string
			displayName string
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.StringVar(&displayName, "name", "", "Optional display name in session")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" && fs.NArg() > 0 {
			groupID = fs.Arg(0)
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.JoinGroupSession(ctx, &pbv1.JoinGroupSessionRequest{
			GroupId:     groupID,
			DisplayName: displayName,
		})
		if err != nil {
			return fmt.Errorf("session join: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetState())
		}
		return printSessionState(out, resp.GetState())

	case "leave":
		fs := flag.NewFlagSet("session leave", flag.ContinueOnError)
		var groupID string
		fs.StringVar(&groupID, "group", "", "Group ID")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" && fs.NArg() > 0 {
			groupID = fs.Arg(0)
		}
		if groupID == "" {
			return errors.New("--group is required")
		}
		resp, err := client.LeaveGroupSession(ctx, &pbv1.LeaveGroupSessionRequest{GroupId: groupID})
		if err != nil {
			return fmt.Errorf("session leave: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "session group=%s left=%t\n", resp.GetGroupId(), resp.GetLeft())
		return err

	case "status":
		fs := flag.NewFlagSet("session status", flag.ContinueOnError)
		var groupID string
		fs.StringVar(&groupID, "group", "", "Optional Group ID (empty lists all active sessions)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" && fs.NArg() > 0 {
			groupID = fs.Arg(0)
		}
		resp, err := client.GetGroupSession(ctx, &pbv1.GetGroupSessionRequest{GroupId: groupID})
		if err != nil {
			return fmt.Errorf("session status: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if !resp.GetActive() {
			_, err = fmt.Fprintln(out, "active=false")
			return err
		}
		if groupID != "" && resp.GetState() != nil {
			return printSessionState(out, resp.GetState())
		}
		for _, st := range resp.GetActiveSessions() {
			if err := printSessionState(out, st); err != nil {
				return err
			}
		}
		return nil

	case "cmd":
		fs := flag.NewFlagSet("session cmd", flag.ContinueOnError)
		var (
			groupID       string
			cmdTypeStr    string
			posMS         int64
			piecesRootHex string
			manifestID    string
			title         string
			artist        string
			album         string
			durationMS    int64
			recordingMBID string
			queueIdx      uint
			targetIdx     uint
			emoji         string
			text          string
			targetHost    string
		)
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.StringVar(&cmdTypeStr, "type", "", "Command type: play, pause, seek, set-track, queue-add, queue-remove, queue-reorder, queue-next, reaction, transfer-host")
		fs.Int64Var(&posMS, "pos-ms", 0, "Playback position in milliseconds")
		fs.StringVar(&piecesRootHex, "pieces-root", "", "Track 64-char hex pieces_root")
		fs.StringVar(&manifestID, "manifest-id", "", "Track manifest ID")
		fs.StringVar(&title, "title", "", "Track title")
		fs.StringVar(&artist, "artist", "", "Track artist")
		fs.StringVar(&album, "album", "", "Track album")
		fs.Int64Var(&durationMS, "duration-ms", 0, "Track duration in ms")
		fs.StringVar(&recordingMBID, "mbid", "", "Optional MusicBrainz recording ID")
		fs.UintVar(&queueIdx, "index", 0, "Queue index (for queue-remove / queue-reorder)")
		fs.UintVar(&targetIdx, "target-index", 0, "Target queue index (for queue-reorder)")
		fs.StringVar(&emoji, "emoji", "", "Reaction emoji")
		fs.StringVar(&text, "text", "", "Reaction text")
		fs.StringVar(&targetHost, "target-host", "", "Target host libp2p PeerID (for transfer-host)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" || cmdTypeStr == "" {
			return errors.New("--group and --type are required")
		}
		cmdType, err := parseSessionCommandType(cmdTypeStr)
		if err != nil {
			return err
		}
		cmd := &pbv1.SessionCommand{
			Type:             cmdType,
			PositionMs:       posMS,
			QueueIndex:       uint32(queueIdx),
			TargetIndex:      uint32(targetIdx),
			ReactionEmoji:    emoji,
			ReactionText:     text,
			TargetHostPeerId: targetHost,
			IssuedAtMs:       time.Now().UTC().UnixMilli(),
		}
		if cmdType == pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SET_TRACK ||
			cmdType == pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_ADD {
			var rootBytes []byte
			if strings.TrimSpace(piecesRootHex) != "" {
				rootBytes, err = hex.DecodeString(strings.TrimSpace(piecesRootHex))
				if err != nil {
					return fmt.Errorf("invalid --pieces-root hex: %w", err)
				}
			}
			cmd.Track = &pbv1.SessionTrackRef{
				GroupId:       groupID,
				ManifestId:    manifestID,
				PiecesRoot:    rootBytes,
				Title:         title,
				Artist:        artist,
				Album:         album,
				DurationMs:    durationMS,
				RecordingMbid: recordingMBID,
			}
		}
		resp, err := client.SendSessionCommand(ctx, &pbv1.SendSessionCommandRequest{
			GroupId: groupID,
			Command: cmd,
		})
		if err != nil {
			return fmt.Errorf("session cmd: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetState())
		}
		return printSessionState(out, resp.GetState())

	case "watch":
		fs := flag.NewFlagSet("session watch", flag.ContinueOnError)
		var groupID string
		fs.StringVar(&groupID, "group", "", "Optional Group ID (empty watches all active sessions)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if groupID == "" && fs.NArg() > 0 {
			groupID = fs.Arg(0)
		}

		watchCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()

		stream, err := client.WatchGroupSession(watchCtx, &pbv1.WatchGroupSessionRequest{GroupId: groupID})
		if err != nil {
			return fmt.Errorf("session watch: %w", err)
		}
		for {
			ev, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) || watchCtx.Err() != nil {
					return nil
				}
				return fmt.Errorf("session watch recv: %w", err)
			}
			if asJSON {
				if werr := writeJSON(out, ev); werr != nil {
					return werr
				}
				continue
			}
			st := ev.GetState()
			if ev.GetKind() == pbv1.SessionEventKind_SESSION_EVENT_KIND_REACTION {
				_, _ = fmt.Fprintf(out, "[%s] group=%s actor=%s emoji=%s text=%s\n",
					ev.GetKind().String(), ev.GetGroupId(), ev.GetActorPeerId(),
					ev.GetCommand().GetReactionEmoji(), ev.GetCommand().GetReactionText())
				continue
			}
			_, _ = fmt.Fprintf(out, "[%s] group=%s ver=%d host=%s playing=%t pos_ms=%d track=%q queue=%d participants=%d\n",
				ev.GetKind().String(), ev.GetGroupId(), st.GetVersion(), st.GetHostPeerId(),
				st.GetIsPlaying(), st.GetReferencePosMs(), st.GetActiveTrack().GetTitle(),
				len(st.GetQueue()), len(st.GetParticipants()))
		}

	default:
		return fmt.Errorf("unknown session subcommand %q (expected join, leave, status, cmd, or watch)", args[0])
	}
}

func parseSessionCommandType(s string) (pbv1.SessionCommandType, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "play":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PLAY, nil
	case "pause":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_PAUSE, nil
	case "seek":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SEEK, nil
	case "set-track", "set_track":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_SET_TRACK, nil
	case "queue-add", "queue_add":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_ADD, nil
	case "queue-remove", "queue_remove":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_REMOVE, nil
	case "queue-reorder", "queue_reorder":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_REORDER, nil
	case "queue-next", "queue_next":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_QUEUE_NEXT, nil
	case "reaction":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_REACTION, nil
	case "transfer-host", "transfer_host":
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_TRANSFER_HOST, nil
	default:
		return pbv1.SessionCommandType_SESSION_COMMAND_TYPE_UNSPECIFIED, fmt.Errorf("invalid session command type %q", s)
	}
}

func printSessionState(out io.Writer, st *pbv1.SessionState) error {
	if st == nil {
		_, err := fmt.Fprintln(out, "session=none")
		return err
	}
	trackTitle := ""
	if st.GetActiveTrack() != nil {
		trackTitle = st.GetActiveTrack().GetTitle()
	}
	_, err := fmt.Fprintf(out, "session=%s group=%s ver=%d host=%s playing=%t pos_ms=%d track=%q queue=%d participants=%d\n",
		st.GetSessionId(), st.GetGroupId(), st.GetVersion(), st.GetHostPeerId(),
		st.GetIsPlaying(), st.GetReferencePosMs(), trackTitle, len(st.GetQueue()), len(st.GetParticipants()))
	return err
}

func runStremioCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 || args[0] != "url" {
		return errors.New("usage: peerpolis-cli stremio url")
	}
	resp, err := client.GetStremioBridgeInfo(ctx, &pbv1.GetStremioBridgeInfoRequest{})
	if err != nil {
		return fmt.Errorf("stremio url: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	if !resp.GetEnabled() {
		_, err = fmt.Fprintln(out, "stremio_bridge=disabled (start peerpolisd with --enable-stremio-bridge)")
		return err
	}
	_, err = fmt.Fprintln(out, resp.GetManifestUrl())
	return err
}

func runTransfersCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli transfers <list|watch|close> [flags]")
	}
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("transfers list", flag.ContinueOnError)
		var (
			transferID string
			infoHash   string
			piecesRoot string
			kinds      stringListFlag
		)
		fs.StringVar(&transferID, "id", "", "Optional transfer ID filter")
		fs.StringVar(&infoHash, "info-hash", "", "Optional info hash filter (40-char v1 or 64-char v2 hex)")
		fs.StringVar(&piecesRoot, "pieces-root", "", "Optional 64-char hex pieces_root filter")
		fs.Var(&kinds, "kind", "Optional transfer kind filter: debrid, external, group (repeatable or comma-separated)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if _, err := parseTransferKinds(kinds); err != nil {
			return err
		}
		resp, err := client.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{
			TransferId: transferID,
			InfoHash:   infoHash,
			PiecesRoot: piecesRoot,
		})
		if err != nil {
			return fmt.Errorf("transfers list: %w", err)
		}
		filtered := filterTransferStatuses(resp.GetTransfers(), kinds)
		if asJSON {
			return writeJSON(out, filtered)
		}
		if len(filtered) == 0 {
			_, err := fmt.Fprintln(out, "no active transfers")
			return err
		}
		for _, st := range filtered {
			if err := printTransferStatus(out, st); err != nil {
				return err
			}
		}
		return nil

	case "watch":
		fs := flag.NewFlagSet("transfers watch", flag.ContinueOnError)
		var (
			transferID string
			infoHash   string
			piecesRoot string
			kinds      stringListFlag
			intervalMS uint
		)
		fs.StringVar(&transferID, "id", "", "Optional transfer ID filter")
		fs.StringVar(&infoHash, "info-hash", "", "Optional info hash filter")
		fs.StringVar(&piecesRoot, "pieces-root", "", "Optional pieces_root filter")
		fs.Var(&kinds, "kind", "Optional transfer kind filter: debrid, external, group")
		fs.UintVar(&intervalMS, "interval-ms", 250, "Minimum event interval in milliseconds")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		sourceKinds, err := parseTransferKinds(kinds)
		if err != nil {
			return err
		}
		watchCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer stop()
		stream, err := client.WatchTransfers(watchCtx, &pbv1.WatchTransfersRequest{
			TransferId:    transferID,
			InfoHash:      infoHash,
			PiecesRoot:    piecesRoot,
			SourceKinds:   sourceKinds,
			MinIntervalMs: uint32(intervalMS),
		})
		if err != nil {
			return fmt.Errorf("transfers watch: %w", err)
		}
		for {
			ev, err := stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) || watchCtx.Err() != nil {
					return nil
				}
				return fmt.Errorf("transfers watch recv: %w", err)
			}
			if asJSON {
				if werr := writeJSON(out, ev); werr != nil {
					return werr
				}
				continue
			}
			st := ev.GetStatus()
			if st == nil {
				continue
			}
			if _, werr := fmt.Fprintf(out, "[%s] %s\n", ev.GetKind().String(), formatTransferStatusLine(st)); werr != nil {
				return werr
			}
		}

	case "close":
		fs := flag.NewFlagSet("transfers close", flag.ContinueOnError)
		var (
			transferID string
			infoHash   string
			fileIndex  int
			dropCache  bool
			indexSet   bool
		)
		fs.StringVar(&transferID, "transfer-id", "", "Exact transfer ID to close")
		fs.StringVar(&infoHash, "info-hash", "", "40/64-char hex or 32-char base32 info hash (torrent-wide close)")
		fs.IntVar(&fileIndex, "file-index", 0, "Optional file index for a single-file close")
		fs.BoolVar(&dropCache, "drop-cache", false, "Remove stream_cache payload (escalates to a torrent-wide close)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "file-index" {
				indexSet = true
			}
		})
		if (transferID == "") == (infoHash == "") {
			return errors.New("transfers close: exactly one of --transfer-id or --info-hash is required")
		}
		if indexSet && fileIndex < 0 {
			return errors.New("transfers close: --file-index must be non-negative")
		}
		req := &pbv1.CloseTransferRequest{
			TransferId: transferID,
			InfoHash:   infoHash,
			DropCache:  dropCache,
		}
		if indexSet {
			v := int32(fileIndex)
			req.FileIndex = &v
		}
		resp, err := client.CloseTransfer(ctx, req)
		if err != nil {
			return fmt.Errorf("transfers close: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if _, err := fmt.Fprintf(out, "close: info_hash=%s closed_count=%d reclaimed_bytes=%d already_closed=%t\n",
			resp.GetInfoHash(), resp.GetClosedCount(), resp.GetReclaimedBytes(), resp.GetAlreadyClosed()); err != nil {
			return err
		}
		for _, warning := range resp.GetWarnings() {
			if _, err := fmt.Fprintf(out, "warning: %s\n", warning); err != nil {
				return err
			}
		}
		return nil

	default:
		return fmt.Errorf("unknown transfers subcommand %q (expected list, watch, or close)", args[0])
	}
}

func filterTransferStatuses(statuses []*pbv1.TransferStatus, kinds stringListFlag) []*pbv1.TransferStatus {
	if len(kinds) == 0 {
		return statuses
	}
	allowed := make(map[pbv1.TransferSourceKind]struct{}, len(kinds))
	for _, raw := range kinds {
		if kind, err := parseTransferKind(raw); err == nil {
			allowed[kind] = struct{}{}
		}
	}
	out := make([]*pbv1.TransferStatus, 0, len(statuses))
	for _, st := range statuses {
		if _, ok := allowed[st.GetSourceKind()]; ok {
			out = append(out, st)
		}
	}
	return out
}

func parseTransferKinds(kinds stringListFlag) ([]pbv1.TransferSourceKind, error) {
	if len(kinds) == 0 {
		return nil, nil
	}
	out := make([]pbv1.TransferSourceKind, 0, len(kinds))
	seen := make(map[pbv1.TransferSourceKind]struct{}, len(kinds))
	for _, raw := range kinds {
		kind, err := parseTransferKind(raw)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[kind]; ok {
			continue
		}
		seen[kind] = struct{}{}
		out = append(out, kind)
	}
	return out, nil
}

func parseTransferKind(raw string) (pbv1.TransferSourceKind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debrid", "debrid_hybrid", "hybrid":
		return pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_DEBRID_HYBRID, nil
	case "external", "external_torrent", "public":
		return pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_EXTERNAL_TORRENT, nil
	case "group", "peerpolis_group":
		return pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_PEERPOLIS_GROUP, nil
	default:
		return pbv1.TransferSourceKind_TRANSFER_SOURCE_KIND_UNSPECIFIED, fmt.Errorf("invalid transfer kind %q (expected debrid, external, or group)", raw)
	}
}

func printTransferStatus(out io.Writer, st *pbv1.TransferStatus) error {
	_, err := fmt.Fprintln(out, formatTransferStatusLine(st))
	return err
}

func formatTransferStatusLine(st *pbv1.TransferStatus) string {
	if st == nil {
		return "transfer=none"
	}
	pct := 0.0
	if st.GetTotalBytes() > 0 {
		pct = float64(st.GetBytesDownloaded()) / float64(st.GetTotalBytes()) * 100
	}
	return fmt.Sprintf("transfer_id=%s kind=%s state=%s file_index=%d info_hash=%s file=%q bytes=%d/%d (%.1f%%) buffer=%d down_bps=%d up_bps=%d seeders=%d peers=%d error=%q",
		st.GetTransferId(), st.GetSourceKind().String(), st.GetState().String(),
		st.GetFileIndex(), st.GetInfoHash(), st.GetFilePath(),
		st.GetBytesDownloaded(), st.GetTotalBytes(), pct, st.GetBufferReadyBytes(),
		st.GetDownloadBps(), st.GetUploadBps(), st.GetSeeders(), st.GetPeers(), st.GetErrorMessage())
}

func runSourceCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli source <info|status|requests|cancel|request|discovery> [flags]")
	}
	switch args[0] {
	case "info":
		resp, err := client.GetDebridSourceInfo(ctx, &pbv1.GetDebridSourceInfoRequest{})
		if err != nil {
			return fmt.Errorf("source info: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "enabled=%t policy=%s active_fills=%d queued=%d bytes_today=%d/%d fills_today=%d/%d cache=%d/%d\n",
			resp.GetEnabled(), resp.GetPolicy(), resp.GetActiveFills(), resp.GetQueuedRequests(),
			resp.GetBytesFetchedToday(), resp.GetBudgetBytesToday(), resp.GetFillsToday(), resp.GetMaxFillsToday(),
			resp.GetCacheBytes(), resp.GetCacheMaxBytes())
		return err

	case "discovery":
		fs := flag.NewFlagSet("source discovery", flag.ContinueOnError)
		listDiscovered := fs.Bool("discovered", false, "Also list verified discovered source peers")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.GetDebridSourceDiscoveryConfig(ctx, &pbv1.GetDebridSourceDiscoveryConfigRequest{})
		if err != nil {
			return fmt.Errorf("source discovery: %w", err)
		}
		if asJSON {
			if !*listDiscovered {
				return writeJSON(out, resp)
			}
			peers, err := client.ListDiscoveredSourcePeers(ctx, &pbv1.ListDiscoveredSourcePeersRequest{IncludeGrants: true})
			if err != nil {
				return fmt.Errorf("source discovery: list peers: %w", err)
			}
			return writeJSON(out, map[string]any{"config": resp, "peers": peers.GetPeers()})
		}
		if _, err := fmt.Fprintf(out, "discover_global=%t advertise_global=%t discovery_groups=%s advertise_groups=%s\n",
			resp.GetDiscoverGlobal(), resp.GetAdvertiseGlobal(),
			strings.Join(resp.GetDiscoveryGroups(), ","), strings.Join(resp.GetAdvertiseGroups(), ",")); err != nil {
			return err
		}
		for _, ch := range resp.GetGroupChannels() {
			if _, err := fmt.Fprintf(out, "group=%s state=%s reason=%s topic_derived=%t joined=%t advertising=%t last_publish_ms=%d\n",
				ch.GetGroupId(), ch.GetState(), ch.GetReason(), ch.GetTopicDerived(),
				ch.GetTopicJoined(), ch.GetAdvertising(), ch.GetLastPublishMs()); err != nil {
				return err
			}
		}
		if *listDiscovered {
			peers, err := client.ListDiscoveredSourcePeers(ctx, &pbv1.ListDiscoveredSourcePeersRequest{IncludeGrants: true})
			if err != nil {
				return fmt.Errorf("source discovery: list peers: %w", err)
			}
			for _, p := range peers.GetPeers() {
				if _, err := fmt.Fprintf(out, "peer=%s user=%s scope=%s group=%s expires_at_ms=%d verified=%t\n",
					p.GetPeerId(), p.GetUserId(), enumLabel(p.GetScope().String(), "debrid_source_ad_scope_"),
					p.GetGroupId(), p.GetExpiresAtMs(), p.GetVerified()); err != nil {
					return err
				}
			}
		}
		return nil

	case "status":
		fs := flag.NewFlagSet("source status", flag.ContinueOnError)
		id := fs.String("id", "", "Request id")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if strings.TrimSpace(*id) == "" {
			return errors.New("source status: --id is required")
		}
		resp, err := client.GetDebridSourceStatus(ctx, &pbv1.GetDebridSourceStatusRequest{RequestId: strings.TrimSpace(*id)})
		if err != nil {
			return fmt.Errorf("source status: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "request_id=%s state=%s verified_bytes=%d error=%s cancel_outcome=%s updated_at_ms=%d\n",
			resp.GetRequestId(), enumLabel(resp.GetState().String(), "debrid_source_state_"),
			resp.GetVerifiedBytes(), resp.GetErrorCode(), resp.GetCancelOutcome(), resp.GetUpdatedAtMs())
		return err

	case "requests":
		fs := flag.NewFlagSet("source requests", flag.ContinueOnError)
		var (
			role      string
			stateList stringListFlag
			sinceMS   int64
			limit     uint
			pageToken string
		)
		fs.StringVar(&role, "role", "all", "Role filter: requester, owner, or all")
		fs.Var(&stateList, "state", "State filter (repeatable or comma-separated)")
		fs.Int64Var(&sinceMS, "since-ms", 0, "Only rows updated at or after this Unix-ms timestamp")
		fs.UintVar(&limit, "limit", 50, "Page size (max 200)")
		fs.StringVar(&pageToken, "page-token", "", "Opaque page token from a previous response")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		roleEnum, err := parseSourceRole(role)
		if err != nil {
			return err
		}
		states, err := parseSourceStates(stateList)
		if err != nil {
			return err
		}
		resp, err := client.ListDebridSourceRequests(ctx, &pbv1.ListDebridSourceRequestsRequest{
			Role:           roleEnum,
			States:         states,
			UpdatedSinceMs: sinceMS,
			Limit:          uint32(limit),
			PageToken:      pageToken,
		})
		if err != nil {
			return fmt.Errorf("source requests: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if len(resp.GetRequests()) == 0 {
			_, err := fmt.Fprintln(out, "no debrid source requests")
			return err
		}
		for _, rec := range resp.GetRequests() {
			if _, err := fmt.Fprintf(out, "%s\trole=%s\tstate=%s\thash=%s\tfile=%d\tpeer=%s\tverified=%d\terror=%s\tupdated_at_ms=%d\n",
				rec.GetRequestId(), enumLabel(rec.GetRole().String(), "debrid_source_role_"),
				enumLabel(rec.GetState().String(), "debrid_source_state_"), rec.GetInfoHash(), rec.GetFileIndex(),
				rec.GetPeerId(), rec.GetVerifiedBytes(), rec.GetErrorCode(), rec.GetUpdatedAtMs()); err != nil {
				return err
			}
		}
		if resp.GetNextPageToken() != "" {
			_, err := fmt.Fprintf(out, "next_page_token=%s\n", resp.GetNextPageToken())
			return err
		}
		return nil

	case "cancel":
		fs := flag.NewFlagSet("source cancel", flag.ContinueOnError)
		var (
			id   string
			role string
		)
		fs.StringVar(&id, "id", "", "Request id")
		fs.StringVar(&role, "role", "all", "Role filter: requester, owner, or all")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if strings.TrimSpace(id) == "" {
			return errors.New("source cancel: --id is required")
		}
		roleEnum, err := parseSourceRole(role)
		if err != nil {
			return err
		}
		resp, err := client.CancelDebridSource(ctx, &pbv1.CancelDebridSourceRequest{RequestId: strings.TrimSpace(id), Role: roleEnum})
		if err != nil {
			return fmt.Errorf("source cancel: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, out2 := range resp.GetOutcomes() {
			if _, err := fmt.Fprintf(out, "request_id=%s role=%s previous=%s state=%s error=%s already_terminal=%t cancel_confirmed=%t spend_stopped=%t spend_committed=%t owner_may_continue=%t retention_continues=%t\n",
				out2.GetRequestId(), enumLabel(out2.GetRole().String(), "debrid_source_role_"),
				enumLabel(out2.GetPreviousState().String(), "debrid_source_state_"),
				enumLabel(out2.GetState().String(), "debrid_source_state_"),
				out2.GetErrorCode(), out2.GetAlreadyTerminal(), out2.GetCancelConfirmed(),
				out2.GetProviderSpendStopped(), out2.GetProviderSpendAlreadyCommitted(),
				out2.GetOwnerFillMayContinue(), out2.GetRetentionContinues()); err != nil {
				return err
			}
		}
		return nil

	case "request":
		fs := flag.NewFlagSet("source request", flag.ContinueOnError)
		var (
			peerID       string
			multiaddr    string
			infoHash     string
			fileIndex    int
			expectedSize uint64
			metainfoFile string
			timeout      time.Duration
		)
		fs.StringVar(&peerID, "peer-id", "", "Source peer libp2p peer id")
		fs.StringVar(&multiaddr, "multiaddr", "", "Optional source peer multiaddr")
		fs.StringVar(&infoHash, "info-hash", "", "Torrent info hash (40 v1 or 64 v2 hex)")
		fs.IntVar(&fileIndex, "file-index", 0, "File index inside the torrent")
		fs.Uint64Var(&expectedSize, "expected-size", 0, "Optional advisory file size")
		fs.StringVar(&metainfoFile, "metainfo-file", "", "Optional hash-verified metainfo (.torrent) file")
		fs.DurationVar(&timeout, "timeout", 0, "Request timeout (0 = daemon default)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if peerID == "" && multiaddr == "" {
			return errors.New("source request: --peer-id or --multiaddr is required")
		}
		if strings.TrimSpace(infoHash) == "" {
			return errors.New("source request: --info-hash is required")
		}
		var metainfo []byte
		if metainfoFile != "" {
			raw, err := os.ReadFile(metainfoFile)
			if err != nil {
				return fmt.Errorf("source request: read metainfo: %w", err)
			}
			metainfo = raw
		}
		resp, err := client.RequestDebridSource(ctx, &pbv1.RequestDebridSourceRequest{
			PeerId:       peerID,
			Multiaddr:    multiaddr,
			InfoHash:     strings.TrimSpace(infoHash),
			FileIndex:    int32(fileIndex),
			ExpectedSize: expectedSize,
			Metainfo:     metainfo,
			TimeoutMs:    uint32(timeout / time.Millisecond),
		})
		if err != nil {
			return fmt.Errorf("source request: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "request_id=%s state=%s\n", resp.GetRequestId(), enumLabel(resp.GetState().String(), "debrid_source_state_"))
		return err

	default:
		return errors.New("usage: peerpolis-cli source <info|status|requests|cancel|request|discovery> [flags]")
	}
}

func parseSourceRole(raw string) (pbv1.DebridSourceRole, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "all", "any":
		return pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_UNSPECIFIED, nil
	case "requester", "request":
		return pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER, nil
	case "owner", "fill":
		return pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER, nil
	default:
		return pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_UNSPECIFIED, fmt.Errorf("invalid role %q (expected requester, owner, or all)", raw)
	}
}

func parseSourceStates(raw stringListFlag) ([]pbv1.DebridSourceState, error) {
	out := make([]pbv1.DebridSourceState, 0, len(raw))
	for _, item := range raw {
		for _, part := range strings.Split(item, ",") {
			part = strings.ToUpper(strings.TrimSpace(part))
			if part == "" {
				continue
			}
			st, ok := pbv1.DebridSourceState_value["DEBRID_SOURCE_STATE_"+part]
			if !ok {
				return nil, fmt.Errorf("invalid state %q", part)
			}
			out = append(out, pbv1.DebridSourceState(st))
		}
	}
	return out, nil
}

func printUsage(out io.Writer) {
	_, _ = fmt.Fprintln(out, `Usage: peerpolis-cli [--addr ADDR] [--json] <command> [args]

Commands:
  version
  ping
  status
  diag [--connections-limit N] [--trackers-limit N]
  diag test-reachability [--transport libp2p_tcp,libp2p_quic,public_bt_tcp] [--timeout-ms N]
  gc run [--dry-run]
  audit run [--group <group_id>] [--no-repair]
  bandwidth get
  bandwidth set [--upload-bps N] [--download-bps N] [--schedule JSON]
  network show
  network set [--per-transfer-up-bps N] [--per-peer-down-bps N] [--proxy-url URL]
              [--kill-switch=true] [--ip-filter-mode deny --ip-filter-cidr CIDR]
              [--seed-goal-ratio 2.0] [--open-queue-wait 5s]
  network status
  network queue
  network filter reload
  network proxy recover
  network seed resume <info_hash>
  network seed goal <info_hash> [--ratio 2.0] [--time 24h]
  session join --group <group_id> [--name <display_name>]
  session leave --group <group_id>
  session status [--group <group_id>]
  session cmd --group <group_id> --type <play|pause|seek|set-track|queue-add|queue-remove|queue-reorder|queue-next|reaction|transfer-host> [flags]
  session watch [--group <group_id>]
  transfers list [--id <transfer_id>] [--info-hash <hex>] [--pieces-root <hex>] [--kind debrid|external|group]
  transfers watch [--id <transfer_id>] [--info-hash <hex>] [--pieces-root <hex>] [--kind debrid|external|group] [--interval-ms N]
  transfers close (--transfer-id <transfer_id> | --info-hash <hex>) [--file-index N] [--drop-cache]
  global-share add --path <dir> [--title <text>] [--proactive-seed] [--preview] [--yes] [--skip-materialization]
  global-share list [--id <global_share_id>] [--group <group_id>]
  global-share remove [--id <global_share_id> | --path <dir>] [--keep-manifests]
  global-share override --id <global_share_id> --group <group_id> (--enable | --disable | --clear)
  storage get
  storage set [--pool-dir <path>] [--cache-dir <path>] [--reset-pool] [--reset-cache] [--create-if-missing] [--validate-only]
  storage reset --config <config.toml> [--pool-dir <path> | --default-pool] [--cache-dir <path> | --default-cache]
  mediaserver status [--json]
  mediaserver credential init|rotate [--config <config.toml>] [--username <name>] [--key-file <path>]
  mediaserver credential show|clear [--config <config.toml>]
  remote token create --label <name> [--expires 720h] [--replace <token_id>] [--json]
  remote token list [--json]
  remote token revoke <token_id> [--json]
  remote info [--json]
  remote url [--json]
  library config
  library scan [--dry-run]
  library resolve --content-id <sha256:...> | --pieces-root <hex> | --info-hash <hex> [--file-index N]
  library relocate <absolute-path>
  library stats
  library pins [--kind deliberate|auto_cache|prefetch|pool_seed] [--limit N] [--cursor <cursor>]
  library consolidate [--dry-run]
  library verify-refs [--repair]
  library audit [--fix] [--json] [--grace 5m] [--reattach] [--repair-refs]
  library import-legacy <path>... [--artist <text>] [--album-artist <text>] [--album <text>] [--title <text>] [--track N] [--disc N] [--year N] [--scope-type <type>] [--scope-id <id>] [--pin-id <id>]
  stremio url
  identity [export-mnemonic | recover --mnemonic "<24 words>" | social-split --threshold M --peers <uids> | social-recover --shares <files> | --peers <addrs> --owner <uid>]
  device pair [--ttl 5m] [--name <label>] [--qr] [--wait]
  device join <pairing_uri> [--name <label>] [--wait]
  device confirm --session <session_id> [--sas <code>] [--reject]
  device list [--all]
  device revoke --device <device_id> [--reason <text>]
  stream-url <group_id> <pieces_root_hex>
  events watch [--group <group_id>...] [--swarm-progress] [--interval-ms N]
  group create --name <name> [--tier private|dyadic|self|public] [--pool-cap <bytes>] [--allow-public-bridge] [--default-visibility isolated|hybrid|public]
  group info --group <group_id>
  group members --group <group_id>
  group rotate-key --group <group_id> [--revoke <user_id>]
  group invite --group <group_id> [--ttl 24h]
  group join <invite_token> | --public [--bootstrap <multiaddr>,...]
  group list
  group events --group <group_id> [--heads-only] [--limit N]
  group publish --group <group_id> --type <event_type> [--payload <text>]
  group set-pool-cap --group <group_id> --bytes <bytes>
  share add --group <group_id> --path <path> [--visibility isolated|hybrid|public] [--hybrid] [--trackers <csv>]
  share list [--group <group_id>]
  share remove --group <group_id> [--mount <mount_id> | --path <path>] [--revoke-manifest]
  download --group <group_id> --info-hash <hex> --dest <dir> [--wait]
  swarm status --group <group_id> --info-hash <hex>
  search [--group <group_id>...] [--mime <prefix>] [--limit N] <query>
  channel create --name <name> [--description <text>] --groups <gid1,gid2> [--maintainers <hex_pub1,hex_pub2>]
  channel list [--group <group_id>]
  channel publish --channel <channel_id> --path <path> [--notes <text>] [--proactive-seed] [--visibility isolated|hybrid|public]
  channel subscribe --channel <channel_id> [--unsubscribe] [--auto-seed]
  channel releases --channel <channel_id> [--limit N]
  contract status --group <group_id>
  accounting --group <group_id> [--user <user_id>]
  pool list [--group <group_id>] [--type all|user_pin|proactive|heal|channel|self]
  pool audit --group <group_id>
  source info
  source status --id <request_id>
  source requests [--role requester|owner|all] [--state QUEUED,FETCHING,...] [--since-ms N] [--limit N] [--page-token <token>]
  source cancel [--id <request_id>] [--role requester|owner|all]
  source request (--peer-id <peer_id> | --multiaddr <maddr>) --info-hash <hex> --file-index N [--expected-size N] [--metainfo-file <path>] [--timeout 45m]`)
}

// runLibraryCommand implements `peerpolis-cli library ...` (Milestone 19 / 19.3).
func runLibraryCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli library <config|set-policy|scan|resolve|relocate|stats|pins|consolidate|verify-refs|audit|import-legacy|edit|artwork|merge|export|import> [flags]")
	}
	switch args[0] {
	case "config":
		resp, err := client.GetLibraryConfig(ctx, &pbv1.GetLibraryConfigRequest{})
		if err != nil {
			return fmt.Errorf("library config: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if _, err := fmt.Fprintf(out, "library_dir=%s active_library_dir=%s free_bytes=%d restart_required=%t marker_state=%s\n",
			resp.GetLibraryDir(), resp.GetActiveLibraryDir(), resp.GetFreeBytes(),
			resp.GetRestartRequired(), resp.GetMarkerState()); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "auto_promote=%t origins=%s max_file_bytes=%d max_album_bytes=%d max_total_bytes=%d min_free_bytes=%d min_free_percent=%d pin_kind=%s auto_cache_max_total_bytes=%d authority=%s policy_restart_required=%t\n",
			resp.GetAutoPromote(), strings.Join(resp.GetAutoPromoteOrigins(), ","),
			resp.GetAutoPromoteMaxFileBytes(), resp.GetAutoPromoteMaxAlbumBytes(),
			resp.GetAutoPromoteMaxTotalBytes(), resp.GetAutoPromoteMinFreeBytes(),
			resp.GetAutoPromoteMinFreePercent(), resp.GetAutoPromotePinKind(),
			resp.GetAutoCacheMaxTotalBytes(), resp.GetAutoCacheBudgetAuthority(), resp.GetPolicyRestartRequired())
		return err

	case "set-policy":
		fs := flag.NewFlagSet("library set-policy", flag.ContinueOnError)
		var (
			autoPromote    bool
			originsCSV     string
			maxFileBytes   uint64
			maxAlbumBytes  uint64
			maxTotalBytes  uint64
			minFreeBytes   uint64
			minFreePercent uint64
			pinKind        string
		)
		fs.BoolVar(&autoPromote, "auto-promote", true, "Enable verified-fill auto-promotion")
		fs.StringVar(&originsCSV, "origins", "", "Comma-separated auto-promote origins (debrid,external)")
		fs.Uint64Var(&maxFileBytes, "max-file-bytes", 0, "Maximum single promoted fill size in bytes")
		fs.Uint64Var(&maxAlbumBytes, "max-album-bytes", 0, "Maximum promoted bytes per release")
		fs.Uint64Var(&maxTotalBytes, "max-total-bytes", 0, "Unified auto_cache total budget in bytes")
		fs.Uint64Var(&minFreeBytes, "min-free-bytes", 0, "Minimum free bytes to preserve on library volume")
		fs.Uint64Var(&minFreePercent, "min-free-percent", 0, "Minimum free percentage (<= 50) to preserve")
		fs.StringVar(&pinKind, "pin-kind", "", "Library pin kind for promoted fills (auto_cache)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		visited := make(map[string]bool)
		fs.Visit(func(f *flag.Flag) {
			visited[f.Name] = true
		})
		if len(visited) == 0 {
			return errors.New("usage: peerpolis-cli library set-policy [--auto-promote=true|false] [--origins debrid,external] [--max-file-bytes N] [--max-album-bytes N] [--max-total-bytes N] [--min-free-bytes N] [--min-free-percent N] [--pin-kind auto_cache]")
		}
		def := config.DefaultLibraryConfig()
		policy := &pbv1.LibraryPromotionPolicy{
			AutoPromote:               def.AutoPromote,
			AutoPromoteOrigins:        append([]string(nil), def.AutoPromoteOrigins...),
			AutoPromoteMaxFileBytes:   def.AutoPromoteMaxFileBytes,
			AutoPromoteMaxAlbumBytes:  def.AutoPromoteMaxAlbumBytes,
			AutoPromoteMaxTotalBytes:  def.AutoPromoteMaxTotalBytes,
			AutoPromoteMinFreeBytes:   def.AutoPromoteMinFreeBytes,
			AutoPromoteMinFreePercent: def.AutoPromoteMinFreePercent,
			AutoPromotePinKind:        def.AutoPromotePinKind,
		}
		if cur, gerr := client.GetLibraryConfig(ctx, &pbv1.GetLibraryConfigRequest{}); gerr == nil && cur.GetAutoPromoteMaxTotalBytes() > 0 {
			policy.AutoPromote = cur.GetAutoPromote()
			if len(cur.GetAutoPromoteOrigins()) > 0 {
				policy.AutoPromoteOrigins = append([]string(nil), cur.GetAutoPromoteOrigins()...)
			}
			policy.AutoPromoteMaxFileBytes = cur.GetAutoPromoteMaxFileBytes()
			policy.AutoPromoteMaxAlbumBytes = cur.GetAutoPromoteMaxAlbumBytes()
			policy.AutoPromoteMaxTotalBytes = cur.GetAutoPromoteMaxTotalBytes()
			policy.AutoPromoteMinFreeBytes = cur.GetAutoPromoteMinFreeBytes()
			policy.AutoPromoteMinFreePercent = cur.GetAutoPromoteMinFreePercent()
			if strings.TrimSpace(cur.GetAutoPromotePinKind()) != "" {
				policy.AutoPromotePinKind = cur.GetAutoPromotePinKind()
			}
		}
		if visited["auto-promote"] {
			policy.AutoPromote = autoPromote
		}
		if visited["origins"] {
			var origins []string
			for _, part := range strings.Split(originsCSV, ",") {
				if trimmed := strings.TrimSpace(part); trimmed != "" {
					origins = append(origins, trimmed)
				}
			}
			policy.AutoPromoteOrigins = origins
		}
		if visited["max-file-bytes"] {
			policy.AutoPromoteMaxFileBytes = maxFileBytes
		}
		if visited["max-album-bytes"] {
			policy.AutoPromoteMaxAlbumBytes = maxAlbumBytes
		}
		if visited["max-total-bytes"] {
			policy.AutoPromoteMaxTotalBytes = maxTotalBytes
		}
		if visited["min-free-bytes"] {
			policy.AutoPromoteMinFreeBytes = minFreeBytes
		}
		if visited["min-free-percent"] {
			policy.AutoPromoteMinFreePercent = minFreePercent
		}
		if visited["pin-kind"] {
			policy.AutoPromotePinKind = pinKind
		}
		resp, err := client.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{Policy: policy})
		if err != nil {
			return fmt.Errorf("library set-policy: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		cfgResp := resp.GetConfig()
		if _, err := fmt.Fprintf(out, "persisted=%t auto_promote=%t origins=%s max_file_bytes=%d max_album_bytes=%d max_total_bytes=%d min_free_bytes=%d min_free_percent=%d pin_kind=%s auto_cache_max_total_bytes=%d authority=%s policy_restart_required=%t\n",
			resp.GetPersisted(), cfgResp.GetAutoPromote(), strings.Join(cfgResp.GetAutoPromoteOrigins(), ","),
			cfgResp.GetAutoPromoteMaxFileBytes(), cfgResp.GetAutoPromoteMaxAlbumBytes(),
			cfgResp.GetAutoPromoteMaxTotalBytes(), cfgResp.GetAutoPromoteMinFreeBytes(),
			cfgResp.GetAutoPromoteMinFreePercent(), cfgResp.GetAutoPromotePinKind(),
			cfgResp.GetAutoCacheMaxTotalBytes(), cfgResp.GetAutoCacheBudgetAuthority(), cfgResp.GetPolicyRestartRequired()); err != nil {
			return err
		}
		for _, warning := range resp.GetWarnings() {
			if _, err := fmt.Fprintf(out, "warning: %s\n", warning); err != nil {
				return err
			}
		}
		return nil

	case "scan":
		fs := flag.NewFlagSet("library scan", flag.ContinueOnError)
		var dryRun bool
		fs.BoolVar(&dryRun, "dry-run", false, "Report changes without modifying the index or disk")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ScanLibraryRoot(ctx, &pbv1.ScanLibraryRootRequest{DryRun: dryRun})
		if err != nil {
			return fmt.Errorf("library scan: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if _, err := fmt.Fprintf(out, "library scan: scanned=%d reattached=%d missing=%d orphans=%d\n",
			resp.GetScanned(), resp.GetReattached(), resp.GetMissing(), resp.GetOrphans()); err != nil {
			return err
		}
		for _, warning := range resp.GetWarnings() {
			if _, err := fmt.Fprintf(out, "warning: %s\n", warning); err != nil {
				return err
			}
		}
		return nil

	case "resolve":
		fs := flag.NewFlagSet("library resolve", flag.ContinueOnError)
		var (
			contentID string
			piecesHex string
			infoHash  string
			fileIndex int64
		)
		fs.StringVar(&contentID, "content-id", "", "Content id (sha256:<hex>)")
		fs.StringVar(&piecesHex, "pieces-root", "", "BEP 52 pieces_root as 64 hex characters")
		fs.StringVar(&infoHash, "info-hash", "", "BEP 52 torrent info hash as 64 hex characters")
		fs.Int64Var(&fileIndex, "file-index", 0, "File index within the torrent when --info-hash is used")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		key := &pbv1.LibraryKey{
			ContentId: strings.TrimSpace(contentID),
			InfoHash:  strings.TrimSpace(infoHash),
			FileIndex: int32(fileIndex),
		}
		if raw := strings.TrimPrefix(strings.TrimSpace(piecesHex), "0x"); raw != "" {
			decoded, derr := hex.DecodeString(raw)
			if derr != nil {
				return fmt.Errorf("library resolve: invalid --pieces-root: %w", derr)
			}
			key.PiecesRoot = decoded
		}
		if key.GetContentId() == "" && len(key.GetPiecesRoot()) == 0 && key.GetInfoHash() == "" {
			return errors.New("usage: peerpolis-cli library resolve --content-id <id> | --pieces-root <hex> | --info-hash <hex> [--file-index N]")
		}
		resp, err := client.ResolveLibraryPath(ctx, &pbv1.ResolveLibraryPathRequest{Key: key})
		if err != nil {
			return fmt.Errorf("library resolve: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if resp.GetItem() == nil {
			_, err = fmt.Fprintf(out, "found=%t\n", resp.GetFound())
			return err
		}
		_, err = fmt.Fprintf(out, "found=%t abs_path=%s content_id=%s state=%s rel_path=%s\n",
			resp.GetFound(), resp.GetAbsPath(), resp.GetItem().GetContentId(),
			resp.GetItem().GetState(), resp.GetItem().GetRelPath())
		return err

	case "relocate":
		fs := flag.NewFlagSet("library relocate", flag.ContinueOnError)
		var dir string
		fs.StringVar(&dir, "dir", "", "New absolute library root (persisted; requires a restart)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if dir == "" && fs.NArg() > 0 {
			dir = fs.Arg(0)
		}
		if strings.TrimSpace(dir) == "" {
			return errors.New("usage: peerpolis-cli library relocate <absolute-path>")
		}
		resp, err := client.SetLibraryConfig(ctx, &pbv1.SetLibraryConfigRequest{
			LibraryDir:       dir,
			AcceptRelocation: true,
		})
		if err != nil {
			return fmt.Errorf("library relocate: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if _, err := fmt.Fprintf(out, "library_dir=%s active_library_dir=%s persisted=%t restart_required=%t marker_state=%s\n",
			resp.GetConfig().GetLibraryDir(), resp.GetConfig().GetActiveLibraryDir(), resp.GetPersisted(),
			resp.GetConfig().GetRestartRequired(), resp.GetConfig().GetMarkerState()); err != nil {
			return err
		}
		for _, warning := range resp.GetWarnings() {
			if _, err := fmt.Fprintf(out, "warning: %s\n", warning); err != nil {
				return err
			}
		}
		return nil

	case "stats":
		resp, err := client.GetLibraryStats(ctx, &pbv1.GetLibraryStatsRequest{})
		if err != nil {
			return fmt.Errorf("library stats: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "library_dir=%s items=%d bytes=%d dedupe_hits=%d duplicates_prevented_bytes=%d missing=%d pins_deliberate=%d pins_auto_cache=%d pins_prefetch=%d reference_leases=%d\n",
			resp.GetLibraryDir(), resp.GetItems(), resp.GetBytes(), resp.GetDedupeHits(),
			resp.GetDuplicatesPreventedBytes(), resp.GetMissing(), resp.GetPinsDeliberate(),
			resp.GetPinsAutoCache(), resp.GetPinsPrefetch(), resp.GetReferenceLeases())
		return err

	case "pins":
		fs := flag.NewFlagSet("library pins", flag.ContinueOnError)
		var (
			kind   string
			limit  uint
			cursor string
		)
		fs.StringVar(&kind, "kind", "", "Pin kind filter: deliberate, auto_cache, prefetch, pool_seed")
		fs.UintVar(&limit, "limit", 0, "Page size (0 = daemon default)")
		fs.StringVar(&cursor, "cursor", "", "Opaque keyset cursor from a previous page")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ListLibraryPins(ctx, &pbv1.ListLibraryPinsRequest{
			PinKind: kind,
			Cursor:  cursor,
			Limit:   uint32(limit),
		})
		if err != nil {
			return fmt.Errorf("library pins: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, pin := range resp.GetPins() {
			shared := false
			relPath := ""
			if pin.GetItem() != nil {
				shared = pin.GetItem().GetShared()
				relPath = pin.GetItem().GetRelPath()
			}
			if _, err := fmt.Fprintf(out, "pin\t%s\tkind=%s\tcontent=%s\tscope=%s/%s\texpires=%d\tshared=%t\trel=%s\n",
				pin.GetPinId(), pin.GetPinKind(), pin.GetContentId(), pin.GetScopeType(), pin.GetScopeId(),
				pin.GetExpiresAt(), shared, relPath); err != nil {
				return err
			}
		}
		if resp.GetNextCursor() != "" {
			_, err := fmt.Fprintf(out, "next_cursor=%s\n", resp.GetNextCursor())
			return err
		}
		return nil

	case "consolidate":
		fs := flag.NewFlagSet("library consolidate", flag.ContinueOnError)
		var dryRun bool
		fs.BoolVar(&dryRun, "dry-run", false, "Report what would be consolidated without changing anything")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ConsolidateLibrary(ctx, &pbv1.ConsolidateLibraryRequest{DryRun: dryRun})
		if err != nil {
			return fmt.Errorf("library consolidate: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if _, err := fmt.Fprintf(out, "library consolidate: scanned=%d converted=%d imported=%d deleted=%d skipped=%d\n",
			resp.GetScanned(), resp.GetConverted(), resp.GetImported(), resp.GetDeleted(), resp.GetSkipped()); err != nil {
			return err
		}
		for _, warning := range resp.GetWarnings() {
			if _, err := fmt.Fprintf(out, "warning: %s\n", warning); err != nil {
				return err
			}
		}
		return nil

	case "verify-refs":
		fs := flag.NewFlagSet("library verify-refs", flag.ContinueOnError)
		var repair bool
		fs.BoolVar(&repair, "repair", false, "Repair drifted reference rows")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.VerifyLibraryRefs(ctx, &pbv1.VerifyLibraryRefsRequest{Repair: repair})
		if err != nil {
			return fmt.Errorf("library verify-refs: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if _, err := fmt.Fprintf(out, "library verify-refs: checked=%d drift=%d repaired=%d\n",
			resp.GetChecked(), resp.GetDrift(), resp.GetRepaired()); err != nil {
			return err
		}
		for _, detail := range resp.GetDetails() {
			if _, err := fmt.Fprintf(out, "drift: %s\n", detail); err != nil {
				return err
			}
		}
		return nil

	case "audit":
		fs := flag.NewFlagSet("library audit", flag.ContinueOnError)
		var (
			fix        bool
			grace      time.Duration
			jsonFlag   bool
			reattach   bool
			repairRefs bool
		)
		fs.BoolVar(&fix, "fix", false, "Delete classified orphaned staging temporaries")
		fs.DurationVar(&grace, "grace", 5*time.Minute, "Grace period protecting freshly created temporaries")
		fs.BoolVar(&jsonFlag, "json", false, "Emit JSON output")
		fs.BoolVar(&reattach, "reattach", false, "Reattach moved library items by content identity")
		fs.BoolVar(&repairRefs, "repair-refs", false, "Repair pin/reference drift when --fix is also set")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() > 0 {
			return errors.New("usage: peerpolis-cli library audit [--fix] [--json] [--grace 5m] [--reattach] [--repair-refs]")
		}
		if grace < 0 {
			return errors.New("library audit: --grace must not be negative")
		}
		resp, err := client.AuditLibrary(ctx, &pbv1.AuditLibraryRequest{
			Fix:          fix,
			GraceSeconds: uint64(grace / time.Second),
			Reattach:     reattach,
			RepairRefs:   repairRefs,
		})
		if err != nil {
			return fmt.Errorf("library audit: %w", err)
		}
		if asJSON || jsonFlag {
			return writeJSON(out, resp)
		}
		type classSampleTotals struct {
			files uint64
			bytes uint64
		}
		byClass := make(map[string]classSampleTotals)
		for _, sample := range resp.GetSamples() {
			total := byClass[sample.GetOwnerClass()]
			total.files++
			total.bytes += sample.GetBytes()
			byClass[sample.GetOwnerClass()] = total
		}
		classes := make([]string, 0, len(byClass))
		for class := range byClass {
			classes = append(classes, class)
		}
		sort.Strings(classes)
		for _, class := range classes {
			total := byClass[class]
			if _, err := fmt.Fprintf(out, "library audit: owner_class=%s sampled_files=%d sampled_bytes=%d\n",
				class, total.files, total.bytes); err != nil {
				return err
			}
		}
		for _, class := range resp.GetProtected() {
			if _, err := fmt.Fprintf(out, "library audit: protected_owner_class=%s skipped\n", class); err != nil {
				return err
			}
		}
		marker := "dry-run"
		if resp.GetFixed() {
			marker = "fixed"
		}
		_, err = fmt.Fprintf(out, "library audit: scanned_files=%d orphan_files=%d orphan_bytes=%d reclaimed_files=%d reclaimed_bytes=%d %s\n",
			resp.GetScannedFiles(), resp.GetOrphanFiles(), resp.GetOrphanBytes(),
			resp.GetReclaimedFiles(), resp.GetReclaimedBytes(), marker)
		if reattach || repairRefs || resp.GetLibraryScannedFiles() > 0 || resp.GetRefsChecked() > 0 || resp.GetTruncated() {
			if _, err := fmt.Fprintf(out, "library audit: library_scanned_files=%d reattached_items=%d missing_items=%d duplicate_files=%d hashed_files=%d hashed_bytes=%d truncated=%t\n",
				resp.GetLibraryScannedFiles(), resp.GetReattachedItems(), resp.GetMissingItems(),
				resp.GetDuplicateFiles(), resp.GetHashedFiles(), resp.GetHashedBytes(), resp.GetTruncated()); err != nil {
				return err
			}
			if _, err := fmt.Fprintf(out, "library audit: refs_checked=%d refs_drift=%d refs_repaired=%d dangling_pins=%d expired_pins=%d missing_bytes_pins=%d\n",
				resp.GetRefsChecked(), resp.GetRefsDrift(), resp.GetRefsRepaired(),
				resp.GetDanglingPins(), resp.GetExpiredPins(), resp.GetMissingBytesPins()); err != nil {
				return err
			}
		}
		for _, warning := range resp.GetWarnings() {
			if _, err := fmt.Fprintf(out, "library audit: warning=%s\n", warning); err != nil {
				return err
			}
		}
		return err

	case "edit":
		return runLibraryEdit(ctx, client, args, asJSON, out)

	case "artwork":
		return runLibraryArtwork(ctx, client, args, asJSON, out)

	case "merge":
		return runLibraryMerge(ctx, client, args, asJSON, out)

	case "export":
		return runLibraryExport(ctx, client, args, asJSON, out)

	case "import":
		return runLibraryImport(ctx, client, args, asJSON, out)

	case "import-legacy":
		fs := flag.NewFlagSet("library import-legacy", flag.ContinueOnError)
		var (
			artist      string
			albumArtist string
			album       string
			title       string
			trackNo     int
			discNo      int
			year        int
			scopeType   string
			scopeID     string
			pinID       string
		)
		fs.StringVar(&artist, "artist", "", "Artist tag applied to every imported file")
		fs.StringVar(&albumArtist, "album-artist", "", "Album artist tag")
		fs.StringVar(&album, "album", "", "Album tag")
		fs.StringVar(&title, "title", "", "Title tag (single file only)")
		fs.IntVar(&trackNo, "track", 0, "First track number (incremented per file)")
		fs.IntVar(&discNo, "disc", 0, "Disc number")
		fs.IntVar(&year, "year", 0, "Release year")
		fs.StringVar(&scopeType, "scope-type", "", "Pin scope type")
		fs.StringVar(&scopeID, "scope-id", "", "Pin scope id")
		fs.StringVar(&pinID, "pin-id", "", "Client-side idempotency key (single file only)")
		// The documented shape is `import-legacy <path>... [flags]`, so flags may appear
		// after the paths even though the standard flag package stops at the first
		// positional argument.
		flagArgs, pathArgs := splitTrailingLibraryFlags(args[1:])
		if err := fs.Parse(flagArgs); err != nil {
			return err
		}
		paths := pathArgs
		if len(paths) == 0 {
			return errors.New("usage: peerpolis-cli library import-legacy <absolute-path>... [flags]")
		}
		if pinID != "" && len(paths) > 1 {
			return errors.New("library import-legacy: --pin-id may only be used with a single path")
		}
		entries := make([]*pbv1.ImportLibraryLegacyEntry, 0, len(paths))
		for i, rawPath := range paths {
			absPath, absErr := filepath.Abs(rawPath)
			if absErr != nil {
				return fmt.Errorf("library import-legacy: resolve %q: %w", rawPath, absErr)
			}
			entry := &pbv1.ImportLibraryLegacyEntry{
				Path:        absPath,
				Artist:      artist,
				AlbumArtist: albumArtist,
				Album:       album,
				Title:       title,
				DiscNo:      uint32(max(discNo, 0)),
				Year:        uint32(max(year, 0)),
				ScopeType:   scopeType,
				ScopeId:     scopeID,
				PinId:       pinID,
			}
			if trackNo > 0 {
				entry.TrackNo = uint32(trackNo + i)
			}
			entries = append(entries, entry)
		}
		resp, err := client.ImportLibraryLegacy(ctx, &pbv1.ImportLibraryLegacyRequest{Entries: entries})
		if err != nil {
			return fmt.Errorf("library import-legacy: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, result := range resp.GetResults() {
			relPath := ""
			if result.GetItem() != nil {
				relPath = result.GetItem().GetRelPath()
			}
			if _, err := fmt.Fprintf(out, "import\t%s\tstatus=%s\tpin=%s\titem=%s\terror=%s\n",
				result.GetAbsPath(), result.GetStatus(), result.GetPinId(), relPath, result.GetError()); err != nil {
				return err
			}
		}
		return nil

	default:
		return fmt.Errorf("unknown library subcommand %q (expected config, set-policy, scan, resolve, relocate, stats, pins, consolidate, verify-refs, audit, import-legacy, edit, artwork, merge, export, or import)", args[0])
	}
}

// splitTrailingLibraryFlags separates `library import-legacy` flags from positional paths so
// flags may appear before or after the paths. Every import-legacy flag takes a value.
func splitTrailingLibraryFlags(args []string) (flagArgs, pathArgs []string) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			pathArgs = append(pathArgs, args[i+1:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && arg != "-" {
			flagArgs = append(flagArgs, arg)
			if !strings.Contains(arg, "=") && i+1 < len(args) {
				i++
				flagArgs = append(flagArgs, args[i])
			}
			continue
		}
		pathArgs = append(pathArgs, arg)
	}
	return flagArgs, pathArgs
}

// runGlobalShareCommand implements `peerpolis-cli global-share ...` (Milestone 12).
func runGlobalShareCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli global-share <add|list|remove|override> [flags]")
	}
	switch args[0] {
	case "add":
		fs := flag.NewFlagSet("global-share add", flag.ContinueOnError)
		var (
			localPath    string
			title        string
			proactive    bool
			preview      bool
			confirmed    bool
			skipMaterial bool
		)
		fs.StringVar(&localPath, "path", "", "Local directory to share into every eligible group (read-only)")
		fs.StringVar(&title, "title", "", "Optional manifest title")
		fs.BoolVar(&proactive, "proactive-seed", false, "Mark manifests with request_proactive_seed=true")
		fs.BoolVar(&preview, "preview", false, "Show planned per-group visibility without persisting anything")
		fs.BoolVar(&confirmed, "yes", false, "Proceed when a share would be published to a public swarm")
		fs.BoolVar(&skipMaterial, "skip-materialization", false, "Register without materializing immediately")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if localPath == "" {
			return errors.New("--path is required")
		}
		req := &pbv1.AddGlobalShareMountRequest{
			LocalPath:            localPath,
			Title:                title,
			RequestProactiveSeed: proactive,
			SkipMaterialization:  skipMaterial,
		}
		if preview {
			req.PreviewOnly = true
			resp, err := client.AddGlobalShareMount(ctx, req)
			if err != nil {
				return fmt.Errorf("global-share add: %w", err)
			}
			if asJSON {
				return writeJSON(out, resp)
			}
			return printGlobalShareGroups(out, resp.GetShare(), resp.GetGroups(), resp.GetWarnings(), "preview")
		}
		if !confirmed {
			req.PreviewOnly = true
			planned, err := client.AddGlobalShareMount(ctx, req)
			if err != nil {
				return fmt.Errorf("global-share add: %w", err)
			}
			var publicGroups []string
			for _, g := range planned.GetGroups() {
				if !g.GetEnabled() {
					continue
				}
				if g.GetEffectiveVisibility() != pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED {
					publicGroups = append(publicGroups, g.GetGroupId())
				}
			}
			if len(publicGroups) > 0 {
				return fmt.Errorf("refusing to publish this share to a public BitTorrent swarm in %s; re-run with --yes",
					strings.Join(publicGroups, ", "))
			}
			req.PreviewOnly = false
		}
		resp, err := client.AddGlobalShareMount(ctx, req)
		if err != nil {
			return fmt.Errorf("global-share add: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		return printGlobalShareGroups(out, resp.GetShare(), resp.GetGroups(), resp.GetWarnings(), "shared")

	case "list":
		fs := flag.NewFlagSet("global-share list", flag.ContinueOnError)
		var (
			globalShareID string
			groupID       string
		)
		fs.StringVar(&globalShareID, "id", "", "Optional global share ID filter")
		fs.StringVar(&groupID, "group", "", "Optional group ID filter")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ListGlobalShareMounts(ctx, &pbv1.ListGlobalShareMountsRequest{
			GlobalShareId: globalShareID,
			GroupId:       groupID,
		})
		if err != nil {
			return fmt.Errorf("global-share list: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, share := range resp.GetShares() {
			if _, err := fmt.Fprintf(out, "global-share\t%s\t%s\tactive=%d\tpending=%d\terror=%d\texcluded=%d\n",
				share.GetGlobalShareId(), share.GetLocalPath(), share.GetActiveGroupCount(),
				share.GetPendingGroupCount(), share.GetErrorGroupCount(), share.GetExcludedGroupCount()); err != nil {
				return err
			}
		}
		for _, g := range resp.GetGroups() {
			if _, err := fmt.Fprintf(out, "group\t%s\t%s\ttier=%s\tenabled=%t\tstate=%s\tvisibility=%s\tmanifest=%s\terror=%s\n",
				g.GetGlobalShareId(), g.GetGroupId(), g.GetTier().String(), g.GetEnabled(),
				g.GetState().String(), g.GetEffectiveVisibility().String(), g.GetManifestId(), g.GetLastError()); err != nil {
				return err
			}
			if g.GetWarning() != "" {
				if _, err := fmt.Fprintf(out, "warning\t%s\t%s\n", g.GetGroupId(), g.GetWarning()); err != nil {
					return err
				}
			}
		}
		return nil

	case "remove":
		fs := flag.NewFlagSet("global-share remove", flag.ContinueOnError)
		var (
			globalShareID string
			localPath     string
			keepManifests bool
		)
		fs.StringVar(&globalShareID, "id", "", "Global share ID")
		fs.StringVar(&localPath, "path", "", "Registered local path")
		fs.BoolVar(&keepManifests, "keep-manifests", false, "Do not emit MANIFEST_REVOKE for affected groups")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if globalShareID == "" && localPath == "" {
			return errors.New("--id or --path is required")
		}
		resp, err := client.RemoveGlobalShareMount(ctx, &pbv1.RemoveGlobalShareMountRequest{
			GlobalShareId: globalShareID,
			LocalPath:     localPath,
			KeepManifests: keepManifests,
		})
		if err != nil {
			return fmt.Errorf("global-share remove: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, err = fmt.Fprintf(out, "removed global share %s (%s) revoked_groups=%d\n",
			resp.GetRemovedShare().GetGlobalShareId(), resp.GetRemovedShare().GetLocalPath(),
			resp.GetRevokedGroupCount())
		return err

	case "override":
		fs := flag.NewFlagSet("global-share override", flag.ContinueOnError)
		var (
			globalShareID string
			groupID       string
			enable        bool
			disable       bool
			clear         bool
		)
		fs.StringVar(&globalShareID, "id", "", "Global share ID")
		fs.StringVar(&groupID, "group", "", "Group ID")
		fs.BoolVar(&enable, "enable", false, "Enable the share for this group")
		fs.BoolVar(&disable, "disable", false, "Disable the share for this group")
		fs.BoolVar(&clear, "clear", false, "Remove the override and return to the default")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if globalShareID == "" || groupID == "" {
			return errors.New("--id and --group are required")
		}
		action := pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_UNSPECIFIED
		switch {
		case enable && !disable && !clear:
			action = pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_ENABLE
		case disable && !enable && !clear:
			action = pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_DISABLE
		case clear && !enable && !disable:
			action = pbv1.GroupShareOverrideAction_GROUP_SHARE_OVERRIDE_ACTION_CLEAR
		default:
			return errors.New("exactly one of --enable, --disable, --clear is required")
		}
		resp, err := client.SetGroupShareOverride(ctx, &pbv1.SetGroupShareOverrideRequest{
			GlobalShareId: globalShareID,
			GroupId:       groupID,
			Action:        action,
		})
		if err != nil {
			return fmt.Errorf("global-share override: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		g := resp.GetGroup()
		_, err = fmt.Fprintf(out, "group=%s state=%s enabled=%t visibility=%s revoked=%t published=%t\n",
			g.GetGroupId(), g.GetState().String(), g.GetEnabled(), g.GetEffectiveVisibility().String(),
			resp.GetManifestRevoked(), resp.GetManifestPublished())
		return err

	default:
		return fmt.Errorf("unknown global-share subcommand %q", args[0])
	}
}

func printGlobalShareGroups(out io.Writer, share *pbv1.GlobalShareMountInfo, groups []*pbv1.GlobalShareGroupState, warnings []string, verb string) error {
	if _, err := fmt.Fprintf(out, "%s %s -> %s (active=%d pending=%d error=%d excluded=%d)\n",
		verb, share.GetGlobalShareId(), share.GetLocalPath(), share.GetActiveGroupCount(),
		share.GetPendingGroupCount(), share.GetErrorGroupCount(), share.GetExcludedGroupCount()); err != nil {
		return err
	}
	for _, g := range groups {
		if _, err := fmt.Fprintf(out, "group\t%s\ttier=%s\tenabled=%t\tstate=%s\tvisibility=%s\tmanifest=%s\n",
			g.GetGroupId(), g.GetTier().String(), g.GetEnabled(), g.GetState().String(),
			g.GetEffectiveVisibility().String(), g.GetManifestId()); err != nil {
			return err
		}
		if g.GetWarning() != "" {
			if _, err := fmt.Fprintf(out, "warning\t%s\t%s\n", g.GetGroupId(), g.GetWarning()); err != nil {
				return err
			}
		}
	}
	for _, w := range warnings {
		if _, err := fmt.Fprintf(out, "warning\t%s\n", w); err != nil {
			return err
		}
	}
	return nil
}

// runStorageCommand implements `peerpolis-cli storage get|set` (Milestone 12).
func runStorageCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli storage <get|set|reset> [flags]")
	}
	switch args[0] {
	case "get":
		resp, err := client.GetStorageConfig(ctx, &pbv1.GetStorageConfigRequest{})
		if err != nil {
			return fmt.Errorf("storage get: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		return printStorageConfig(out, resp)

	case "set":
		fs := flag.NewFlagSet("storage set", flag.ContinueOnError)
		var (
			poolDir      string
			cacheDir     string
			resetPool    bool
			resetCache   bool
			createIfMiss bool
			validateOnly bool
		)
		fs.StringVar(&poolDir, "pool-dir", "", "Absolute pool directory override")
		fs.StringVar(&cacheDir, "cache-dir", "", "Absolute cache directory override")
		fs.BoolVar(&resetPool, "reset-pool", false, "Restore the default pool directory")
		fs.BoolVar(&resetCache, "reset-cache", false, "Restore the default cache directory")
		fs.BoolVar(&createIfMiss, "create-if-missing", false, "Create the target directory when missing")
		fs.BoolVar(&validateOnly, "validate-only", false, "Validate without persisting")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.SetStorageConfig(ctx, &pbv1.SetStorageConfigRequest{
			PoolDir:         poolDir,
			CacheDir:        cacheDir,
			ResetPoolDir:    resetPool,
			ResetCacheDir:   resetCache,
			CreateIfMissing: createIfMiss,
			ValidateOnly:    validateOnly,
		})
		if err != nil {
			return fmt.Errorf("storage set: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		if err := printStorageConfig(out, resp.GetConfig()); err != nil {
			return err
		}
		_, err = fmt.Fprintf(out, "persisted=%t restart_required=%t\n", resp.GetPersisted(), resp.GetConfig().GetRestartRequired())
		return err

	default:
		return fmt.Errorf("unknown storage subcommand %q", args[0])
	}
}

func printStorageConfig(out io.Writer, resp *pbv1.GetStorageConfigResponse) error {
	paths := []*pbv1.StoragePathInfo{resp.GetData(), resp.GetPool(), resp.GetCache(), resp.GetManifests()}
	for _, p := range paths {
		if p == nil {
			continue
		}
		if _, err := fmt.Fprintf(out, "%s\tpath=%s\tdefault=%s\texists=%t\twritable=%t\tfree=%d\ttotal=%d\ttracked=%d\tmanaged=%t\terror=%s\n",
			p.GetKind().String(), p.GetPath(), p.GetDefaultPath(), p.GetExists(), p.GetWritable(),
			p.GetFreeBytes(), p.GetTotalBytes(), p.GetTrackedBytes(), p.GetManaged(), p.GetError()); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(out, "config_path=%s\nactive_pool=%s\nactive_cache=%s\nconfigured_pool=%s\nconfigured_cache=%s\nrestart_required=%t\tdetached_lease_bytes=%d\tstore_uuid=%s\n",
		resp.GetConfigPath(), resp.GetActivePoolDir(), resp.GetActiveCacheDir(),
		resp.GetConfiguredPoolDir(), resp.GetConfiguredCacheDir(), resp.GetRestartRequired(),
		resp.GetDetachedLeaseBytes(), resp.GetStoreUuid()); err != nil {
		return err
	}
	for _, w := range resp.GetWarnings() {
		if _, err := fmt.Fprintf(out, "warning\t%s\n", w); err != nil {
			return err
		}
	}
	return nil
}

// runStorageResetCommand edits config.toml offline (no daemon required).
func runStorageResetCommand(args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("storage reset", flag.ContinueOnError)
	var (
		configPath string
		dataDir    string
		poolDir    string
		cacheDir   string
		defPool    bool
		defCache   bool
	)
	fs.StringVar(&configPath, "config", "", "Path to config.toml")
	fs.StringVar(&dataDir, "data-dir", "", "PeerPolis data directory (used to resolve config.toml)")
	fs.StringVar(&poolDir, "pool-dir", "", "New absolute pool directory")
	fs.StringVar(&cacheDir, "cache-dir", "", "New absolute cache directory")
	fs.BoolVar(&defPool, "default-pool", false, "Reset pool to the default")
	fs.BoolVar(&defCache, "default-cache", false, "Reset cache to the default")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if configPath == "" {
		paths, err := config.ResolvePaths(dataDir)
		if err != nil {
			return fmt.Errorf("resolve config path: %w", err)
		}
		configPath = paths.ConfigPath
	}
	patch := config.StoragePathPatch{}
	if defPool {
		empty := ""
		patch.PoolDir = &empty
	} else if poolDir != "" {
		patch.PoolDir = &poolDir
	}
	if defCache {
		empty := ""
		patch.CacheDir = &empty
	} else if cacheDir != "" {
		patch.CacheDir = &cacheDir
	}
	if patch.PoolDir == nil && patch.CacheDir == nil {
		empty := ""
		patch.PoolDir = &empty
		patch.CacheDir = &empty
	}
	if err := config.PatchStoragePathsFile(configPath, patch); err != nil {
		return fmt.Errorf("storage reset: %w", err)
	}
	overrides, err := config.ReadStoragePathsFile(configPath)
	if err != nil {
		return fmt.Errorf("storage reset: verify: %w", err)
	}
	if asJSON {
		return writeJSON(out, overrides)
	}
	_, err = fmt.Fprintf(out, "config=%s pool_dir=%q cache_dir=%q\n", configPath, overrides.GroupPoolDir, overrides.StreamCacheDir)
	return err
}

// enumLabel converts generated protobuf enum names (e.g.
// PORT_MAPPING_STATE_ACTIVE) into stable lowercase diagnostics labels.
func enumLabel(name, prefix string) string {
	lower := strings.ToLower(name)
	lower = strings.TrimPrefix(lower, prefix)
	if lower == "" {
		return "unspecified"
	}
	return lower
}
