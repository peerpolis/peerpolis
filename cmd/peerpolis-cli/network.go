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

// runNetworkCommand implements the Core M33 `network` command family. The proxy
// URL printed by `show`/`status` is always the redacted form; credentials are
// never returned by the daemon.
func runNetworkCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli network <show|set|status|queue|filter|proxy|seed> [flags]")
	}
	switch args[0] {
	case "show":
		return runNetworkShow(ctx, client, args[1:], asJSON, out)
	case "set":
		return runNetworkSet(ctx, client, args[1:], asJSON, out)
	case "status":
		return runNetworkStatus(ctx, client, asJSON, out)
	case "queue":
		return runNetworkQueue(ctx, client, asJSON, out)
	case "filter":
		return runNetworkFilter(ctx, client, args[1:], asJSON, out)
	case "proxy":
		return runNetworkProxy(ctx, client, args[1:], asJSON, out)
	case "seed":
		return runNetworkSeed(ctx, client, args[1:], asJSON, out)
	default:
		return fmt.Errorf("unknown network subcommand %q (expected show, set, status, queue, filter, proxy, or seed)", args[0])
	}
}

func runNetworkShow(ctx context.Context, client pbv1.DaemonServiceClient, _ []string, asJSON bool, out io.Writer) error {
	resp, err := client.GetNetworkPolicy(ctx, &pbv1.GetNetworkPolicyRequest{})
	if err != nil {
		return fmt.Errorf("network show: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp.GetPolicy())
	}
	return printNetworkPolicy(out, resp.GetPolicy())
}

func printNetworkPolicy(out io.Writer, policy *pbv1.NetworkPolicy) error {
	if policy == nil {
		_, err := fmt.Fprintln(out, "network policy: unavailable")
		return err
	}
	bw := policy.GetBandwidth()
	proxy := policy.GetProxy()
	filter := policy.GetIpFilter()
	goals := policy.GetSeedGoals()
	queue := policy.GetOpenQueue()

	if _, err := fmt.Fprintf(out,
		"limits global_up=%d global_down=%d per_transfer_up=%d per_transfer_down=%d per_peer_up=%d per_peer_down=%d effective_up=%d effective_down=%d window=%s\n",
		bw.GetUploadBps(), bw.GetDownloadBps(),
		bw.GetPerTransferUploadBps(), bw.GetPerTransferDownloadBps(),
		bw.GetPerPeerUploadBps(), bw.GetPerPeerDownloadBps(),
		policy.GetEffectiveUploadBps(), policy.GetEffectiveDownloadBps(), policy.GetActiveWindowLabel(),
	); err != nil {
		return err
	}
	for _, plane := range policy.GetPlanes() {
		if _, err := fmt.Fprintf(out, "plane %s up=%d down=%d\n",
			plane.GetPlane(), plane.GetUploadBps(), plane.GetDownloadBps()); err != nil {
			return err
		}
	}
	maskedURL := proxy.GetUrl()
	if maskedURL == "" {
		maskedURL = "-"
	}
	if _, err := fmt.Fprintf(out,
		"proxy enabled=%t url=%s state=%s credentials_configured=%t kill_switch=%t auto_recover=%t disable_ipv6_targets=%t allow_inbound=%t\n",
		proxy.GetEnabled(), maskedURL, proxy.GetState(), proxy.GetCredentialsConfigured(),
		proxy.GetKillSwitch(), proxy.GetAutoRecover(), proxy.GetDisableIpv6Targets(), proxy.GetAllowInbound(),
	); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out,
		"ip_preference=%s fallback=%t listen_families=%s announce_families=%s\n",
		policy.GetIpPreference(), policy.GetIpFallback(),
		strings.Join(policy.GetListenFamilies(), ","), strings.Join(policy.GetAnnounceFamilies(), ","),
	); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out,
		"filter mode=%s entries=%d file=%q applies_to=%s last_error=%q\n",
		filter.GetMode(), filter.GetLoadedEntries(), filter.GetFile(), filter.GetAppliesTo(), filter.GetLastError(),
	); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out,
		"seed_goals enabled=%t mode=%s ratio=%g time_seconds=%d\n",
		goals.GetEnabled(), goals.GetMode(), goals.GetRatio(), goals.GetTimeSeconds(),
	); err != nil {
		return err
	}
	_, err := fmt.Fprintf(out, "open_queue max_wait_ms=%d max_depth=%d\n",
		queue.GetMaxWaitMs(), queue.GetMaxDepth())
	return err
}

func runNetworkSet(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	fs := flag.NewFlagSet("network set", flag.ContinueOnError)
	var (
		perTransferUp   uint64
		perTransferDown uint64
		perPeerUp       uint64
		perPeerDown     uint64
		privateUp       uint64
		privateDown     uint64
		publicUp        uint64
		publicDown      uint64
		proxyURL        string
		proxyUsername   string
		proxyPassword   string
		killSwitch      bool
		autoRecover     bool
		disableIPv6     bool
		filterMode      string
		filterFile      string
		seedGoalRatio   float64
		seedGoalTime    time.Duration
		seedGoalMode    string
		openQueueWait   time.Duration
		openQueueDepth  int
		ipPreference    string
	)
	fs.Uint64Var(&perTransferUp, "per-transfer-up-bps", 0, "Per-transfer upload cap (0 = unlimited; non-zero >= 16384)")
	fs.Uint64Var(&perTransferDown, "per-transfer-down-bps", 0, "Per-transfer download cap")
	fs.Uint64Var(&perPeerUp, "per-peer-up-bps", 0, "Per-peer upload cap")
	fs.Uint64Var(&perPeerDown, "per-peer-down-bps", 0, "Per-peer download cap")
	fs.Uint64Var(&privateUp, "private-up-bps", 0, "Private-plane upload cap")
	fs.Uint64Var(&privateDown, "private-down-bps", 0, "Private-plane download cap")
	fs.Uint64Var(&publicUp, "public-up-bps", 0, "Public-plane upload cap")
	fs.Uint64Var(&publicDown, "public-down-bps", 0, "Public-plane download cap")
	fs.StringVar(&proxyURL, "proxy-url", "", "Proxy URL: socks5://, socks5h:// or http:// (no inline credentials)")
	fs.StringVar(&proxyUsername, "proxy-username", "", "Proxy account name (not a secret)")
	fs.StringVar(&proxyPassword, "proxy-password", "", "Proxy password (kept in memory for this session only)")
	fs.BoolVar(&killSwitch, "kill-switch", false, "Fail closed when the proxy is unavailable")
	fs.BoolVar(&autoRecover, "auto-recover", true, "Re-arm automatically after a successful probe")
	fs.BoolVar(&disableIPv6, "disable-ipv6-targets", true, "Refuse IPv6 peer targets")
	fs.StringVar(&filterMode, "ip-filter-mode", "", "IP filter mode: off, deny, or allow")
	fs.StringVar(&filterFile, "ip-filter-file", "", "CIDR file path")
	fs.Float64Var(&seedGoalRatio, "seed-goal-ratio", 0, "Ratio goal (0 = none)")
	fs.DurationVar(&seedGoalTime, "seed-goal-time", 0, "Time goal (e.g. 24h; 0 = none)")
	fs.StringVar(&seedGoalMode, "seed-goal-mode", "", "Goal mode: ratio, time, either, or both")
	fs.DurationVar(&openQueueWait, "open-queue-wait", 0, "Bounded wait for a per-swarm open slot (0 = never wait)")
	fs.IntVar(&openQueueDepth, "open-queue-depth", 0, "Per-swarm open queue depth")
	fs.StringVar(&ipPreference, "ip-preference", "", "Address family: auto, ipv4 or ipv6 (restart required)")
	var cidrs stringList
	fs.Var(&cidrs, "ip-filter-cidr", "CIDR to add to the filter (repeatable)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	cur, err := client.GetNetworkPolicy(ctx, &pbv1.GetNetworkPolicyRequest{})
	if err != nil {
		return fmt.Errorf("network set: %w", err)
	}
	next := cloneNetworkPolicy(cur.GetPolicy())

	if setFlags["per-transfer-up-bps"] || setFlags["per-transfer-down-bps"] {
		next.Bandwidth.PerTransferUploadBps = perTransferUp
		next.Bandwidth.PerTransferDownloadBps = perTransferDown
	}
	if setFlags["per-peer-up-bps"] || setFlags["per-peer-down-bps"] {
		next.Bandwidth.PerPeerUploadBps = perPeerUp
		next.Bandwidth.PerPeerDownloadBps = perPeerDown
	}
	if setFlags["private-up-bps"] || setFlags["private-down-bps"] {
		setPlaneBandwidth(next, "private", privateUp, privateDown)
	}
	if setFlags["public-up-bps"] || setFlags["public-down-bps"] {
		setPlaneBandwidth(next, "public", publicUp, publicDown)
	}
	if setFlags["proxy-url"] {
		next.Proxy.Url = proxyURL
	}
	if setFlags["proxy-username"] {
		next.Proxy.Username = &proxyUsername
	}
	if setFlags["proxy-password"] {
		next.Proxy.Password = &proxyPassword
	}
	if setFlags["kill-switch"] {
		next.Proxy.KillSwitch = killSwitch
	}
	if setFlags["auto-recover"] {
		next.Proxy.AutoRecover = autoRecover
	}
	if setFlags["disable-ipv6-targets"] {
		next.Proxy.DisableIpv6Targets = disableIPv6
	}
	if setFlags["ip-filter-mode"] {
		next.IpFilter.Mode = filterMode
	}
	if setFlags["ip-filter-file"] {
		next.IpFilter.File = filterFile
	}
	if setFlags["ip-filter-cidr"] {
		next.IpFilter.Cidrs = append(next.IpFilter.Cidrs, cidrs...)
	}
	if setFlags["seed-goal-ratio"] || setFlags["seed-goal-time"] || setFlags["seed-goal-mode"] {
		next.SeedGoals.Enabled = true
		next.SeedGoals.Ratio = seedGoalRatio
		next.SeedGoals.TimeSeconds = uint64(seedGoalTime / time.Second)
		if seedGoalMode != "" {
			next.SeedGoals.Mode = seedGoalMode
		}
	}
	if setFlags["ip-preference"] {
		next.IpPreference = ipPreference
	}
	if setFlags["open-queue-wait"] || setFlags["open-queue-depth"] {
		next.OpenQueue.MaxWaitMs = uint32(openQueueWait / time.Millisecond)
		next.OpenQueue.MaxDepth = uint32(openQueueDepth)
	}

	resp, err := client.SetNetworkPolicy(ctx, &pbv1.SetNetworkPolicyRequest{Policy: next})
	if err != nil {
		return fmt.Errorf("network set: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp)
	}
	if err := printNetworkPolicy(out, resp.GetPolicy()); err != nil {
		return err
	}
	if resp.GetRestartRequired() {
		_, err := fmt.Fprintln(out, "restart_required: restart peerpolisd to apply ip_preference")
		return err
	}
	return nil
}

func runNetworkStatus(ctx context.Context, client pbv1.DaemonServiceClient, asJSON bool, out io.Writer) error {
	resp, err := client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{ConnectionsLimit: 1, TrackersLimit: 1})
	if err != nil {
		return fmt.Errorf("network status: %w", err)
	}
	status := resp.GetNetworkStatus()
	if asJSON {
		return writeJSON(out, status)
	}
	if status == nil {
		_, err := fmt.Fprintln(out, "network status: unavailable")
		return err
	}
	if _, err := fmt.Fprintf(out,
		"proxy state=%s last_probe_at=%d consecutive_failures=%d dials=%d dial_failures=%d kill_switch_blocks=%d\n",
		status.GetProxyState(), status.GetProxyLastProbeAt(), status.GetProxyConsecutiveFailures(),
		status.GetProxyDialsTotal(), status.GetProxyDialFailuresTotal(), status.GetKillSwitchBlocksTotal(),
	); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out,
		"filter filtered_inbound=%d filtered_outbound=%d\n",
		status.GetFilteredInboundTotal(), status.GetFilteredOutboundTotal(),
	); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(out,
		"queue depth=%d waiting=%d seed_goal_hits=%d paused_swarms=%d per_transfer_enforced_public=%t\n",
		status.GetOpenQueueDepth(), status.GetOpenQueueWaiters(), status.GetSeedGoalHitsTotal(),
		status.GetPausedSwarms(), status.GetPerTransferEnforcedOnPublicPlane(),
	); err != nil {
		return err
	}
	if len(status.GetUnsupportedTransportsDisabled()) > 0 {
		_, err := fmt.Fprintf(out, "disabled_transports %s\n", strings.Join(status.GetUnsupportedTransportsDisabled(), ","))
		return err
	}
	return nil
}

func runNetworkQueue(ctx context.Context, client pbv1.DaemonServiceClient, asJSON bool, out io.Writer) error {
	resp, err := client.GetDiagnostics(ctx, &pbv1.GetDiagnosticsRequest{ConnectionsLimit: 1, TrackersLimit: 1})
	if err != nil {
		return fmt.Errorf("network queue: %w", err)
	}
	queue := resp.GetNetworkStatus().GetQueue()
	if asJSON {
		return writeJSON(out, queue)
	}
	if len(queue) == 0 {
		_, err := fmt.Fprintln(out, "open queue: empty")
		return err
	}
	for _, entry := range queue {
		if _, err := fmt.Fprintf(out, "%s open=%d pending=%d waiting=%d limit=%d oldest_wait_ms=%d\n",
			entry.GetInfoHash(), entry.GetOpen(), entry.GetPending(), entry.GetWaiting(),
			entry.GetLimit(), entry.GetOldestWaitMs()); err != nil {
			return err
		}
	}
	return nil
}

func runNetworkFilter(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 || args[0] != "reload" {
		return errors.New("usage: peerpolis-cli network filter reload")
	}
	resp, err := client.ReloadNetworkFilter(ctx, &pbv1.ReloadNetworkFilterRequest{})
	if err != nil {
		return fmt.Errorf("network filter reload: %w", err)
	}
	if asJSON {
		return writeJSON(out, resp.GetIpFilter())
	}
	_, err = fmt.Fprintf(out, "filter mode=%s entries=%d last_error=%q\n",
		resp.GetIpFilter().GetMode(), resp.GetIpFilter().GetLoadedEntries(), resp.GetIpFilter().GetLastError())
	return err
}

func runNetworkProxy(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli network proxy <status|recover>")
	}
	switch args[0] {
	case "status":
		return runNetworkStatus(ctx, client, asJSON, out)
	case "recover":
		cur, err := client.GetNetworkPolicy(ctx, &pbv1.GetNetworkPolicyRequest{})
		if err != nil {
			return fmt.Errorf("network proxy recover: %w", err)
		}
		next := cloneNetworkPolicy(cur.GetPolicy())
		next.Proxy.AutoRecover = true
		resp, err := client.SetNetworkPolicy(ctx, &pbv1.SetNetworkPolicyRequest{Policy: next})
		if err != nil {
			return fmt.Errorf("network proxy recover: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp.GetPolicy())
		}
		return printNetworkPolicy(out, resp.GetPolicy())
	default:
		return fmt.Errorf("unknown network proxy subcommand %q (expected status or recover)", args[0])
	}
}

func runNetworkSeed(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli network seed <resume|goal> <info_hash> [flags]")
	}
	sub := args[0]
	if len(args) < 2 {
		return errors.New("usage: peerpolis-cli network seed <resume|goal> <info_hash> [flags]")
	}
	infoHash := strings.ToLower(strings.TrimSpace(args[1]))
	req := &pbv1.SetSwarmSeedGoalRequest{InfoHash: infoHash}
	switch sub {
	case "resume":
		req.Resume = true
		req.ClearOverride = true
	case "goal":
		fs := flag.NewFlagSet("network seed goal", flag.ContinueOnError)
		ratio := fs.Float64("ratio", 0, "Ratio goal (0 = none)")
		timeout := fs.Duration("time", 0, "Time goal (e.g. 24h)")
		mode := fs.String("mode", "", "Goal mode: ratio, time, either, both")
		clear := fs.Bool("clear", false, "Clear the per-swarm override")
		if err := fs.Parse(args[2:]); err != nil {
			return err
		}
		req.ClearOverride = *clear
		if !*clear {
			req.Ratio = ratio
			seconds := uint64(*timeout / time.Second)
			req.TimeSeconds = &seconds
			if *mode != "" {
				req.Mode = mode
			}
		}
	default:
		return fmt.Errorf("unknown network seed subcommand %q (expected resume or goal)", sub)
	}
	resp, err := client.SetSwarmSeedGoal(ctx, req)
	if err != nil {
		return fmt.Errorf("network seed %s: %w", sub, err)
	}
	if asJSON {
		return writeJSON(out, resp.GetPolicy())
	}
	return printNetworkPolicy(out, resp.GetPolicy())
}

// cloneNetworkPolicy deep-copies the writable parts of a policy so a `set`
// invocation never drops a field the caller did not mention.
func cloneNetworkPolicy(policy *pbv1.NetworkPolicy) *pbv1.NetworkPolicy {
	if policy == nil {
		return &pbv1.NetworkPolicy{
			Bandwidth: &pbv1.BandwidthPolicy{},
			Proxy:     &pbv1.ProxyPolicy{},
			IpFilter:  &pbv1.IPFilterPolicy{},
			SeedGoals: &pbv1.SeedGoalPolicy{},
			OpenQueue: &pbv1.OpenQueuePolicy{},
		}
	}
	out := &pbv1.NetworkPolicy{
		Bandwidth: &pbv1.BandwidthPolicy{
			UploadBps:              policy.GetBandwidth().GetUploadBps(),
			DownloadBps:            policy.GetBandwidth().GetDownloadBps(),
			Schedules:              policy.GetBandwidth().GetSchedules(),
			PerTransferUploadBps:   policy.GetBandwidth().GetPerTransferUploadBps(),
			PerTransferDownloadBps: policy.GetBandwidth().GetPerTransferDownloadBps(),
			PerPeerUploadBps:       policy.GetBandwidth().GetPerPeerUploadBps(),
			PerPeerDownloadBps:     policy.GetBandwidth().GetPerPeerDownloadBps(),
		},
		Proxy: &pbv1.ProxyPolicy{
			Enabled:            policy.GetProxy().GetEnabled(),
			Url:                policy.GetProxy().GetUrl(),
			KillSwitch:         policy.GetProxy().GetKillSwitch(),
			AutoRecover:        policy.GetProxy().GetAutoRecover(),
			DisableIpv6Targets: policy.GetProxy().GetDisableIpv6Targets(),
			AllowInbound:       policy.GetProxy().GetAllowInbound(),
		},
		IpFilter: &pbv1.IPFilterPolicy{
			Mode:          policy.GetIpFilter().GetMode(),
			Cidrs:         append([]string(nil), policy.GetIpFilter().GetCidrs()...),
			File:          policy.GetIpFilter().GetFile(),
			ReloadSeconds: policy.GetIpFilter().GetReloadSeconds(),
		},
		SeedGoals: &pbv1.SeedGoalPolicy{
			Enabled:     policy.GetSeedGoals().GetEnabled(),
			Mode:        policy.GetSeedGoals().GetMode(),
			Ratio:       policy.GetSeedGoals().GetRatio(),
			TimeSeconds: policy.GetSeedGoals().GetTimeSeconds(),
		},
		OpenQueue: &pbv1.OpenQueuePolicy{
			MaxWaitMs: policy.GetOpenQueue().GetMaxWaitMs(),
			MaxDepth:  policy.GetOpenQueue().GetMaxDepth(),
		},
	}
	out.Planes = append(out.Planes, policy.GetPlanes()...)
	return out
}

// setPlaneBandwidth upserts one plane entry.
func setPlaneBandwidth(policy *pbv1.NetworkPolicy, plane string, up, down uint64) {
	for _, entry := range policy.Planes {
		if entry.GetPlane() == plane {
			entry.UploadBps = up
			entry.DownloadBps = down
			return
		}
	}
	policy.Planes = append(policy.Planes, &pbv1.PlaneBandwidth{Plane: plane, UploadBps: up, DownloadBps: down})
}

// stringList is a repeatable string flag.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(value string) error {
	*s = append(*s, strings.TrimSpace(value))
	return nil
}
