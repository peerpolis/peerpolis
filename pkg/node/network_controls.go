package node

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/data"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
)

// networkControls owns the Core M33 egress controls and their background loops.
//
// A daemon whose [network.proxy].enabled and [network.filter].mode are off gets
// nil-valued proxy/filter handles, which keeps every pre-M33 code path intact.
type networkControls struct {
	proxy    *ppnet.Proxy
	filter   *ppnet.Filter
	limits   *ppnet.Limits
	counters *ppnet.Counters

	proxyConfig    config.ProxyConfig
	filterConfig   config.IPFilterConfig
	transferConfig config.TransferConfig

	mu     sync.Mutex
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// readProxyPassword loads the at-rest proxy credential. It is the only place the
// password is read, and it is never logged.
func readProxyPassword(cfg config.ProxyConfig) (string, error) {
	if strings.TrimSpace(cfg.PasswordFile) == "" {
		return "", nil
	}
	raw, err := os.ReadFile(cfg.PasswordFile)
	if err != nil {
		return "", fmt.Errorf("read network.proxy.password_file: %w", err)
	}
	// First line only; tolerate a trailing newline from an editor.
	line := string(raw)
	if idx := strings.IndexAny(line, "\r\n"); idx >= 0 {
		line = line[:idx]
	}
	return line, nil
}

// buildNetworkControls validates and constructs the M33 controls from config.
func buildNetworkControls(fileCfg config.Config, gov *ppnet.BandwidthGovernor, logger *slog.Logger) (*networkControls, error) {
	nc := &networkControls{
		proxyConfig:    fileCfg.Network.Proxy,
		filterConfig:   fileCfg.Network.Filter,
		transferConfig: fileCfg.Transfer,
		counters:       &ppnet.Counters{},
	}
	password, err := readProxyPassword(fileCfg.Network.Proxy)
	if err != nil {
		return nil, err
	}
	proxy, err := ppnet.NewProxy(ppnet.ProxyConfig{
		Enabled:            fileCfg.Network.Proxy.Enabled,
		URL:                fileCfg.Network.Proxy.URL,
		Username:           fileCfg.Network.Proxy.Username,
		Password:           password,
		KillSwitch:         fileCfg.Network.Proxy.KillSwitch,
		AutoRecover:        fileCfg.Network.Proxy.AutoRecover,
		DisableIPv6Targets: fileCfg.Network.Proxy.DisableIPv6Targets,
		FailureThreshold:   int(fileCfg.Network.Proxy.FailureThreshold),
		HealthInterval:     time.Duration(fileCfg.Network.Proxy.HealthIntervalSeconds) * time.Second,
		HealthTimeout:      time.Duration(fileCfg.Network.Proxy.HealthTimeoutSeconds) * time.Second,
		RecoverBackoffMax:  time.Duration(fileCfg.Network.Proxy.RecoverBackoffMaxSeconds) * time.Second,
		ProbeTarget:        fileCfg.Network.Proxy.ProbeTarget,
		Logger:             logger,
	})
	if err != nil {
		return nil, fmt.Errorf("init network proxy: %w", err)
	}
	nc.proxy = proxy

	mode, err := ppnet.ParseFilterMode(fileCfg.Network.Filter.Mode)
	if err != nil {
		return nil, fmt.Errorf("init ip filter: %w", err)
	}
	prefixes, err := ppnet.ParseCIDRs(fileCfg.Network.Filter.CIDRs)
	if err != nil {
		return nil, fmt.Errorf("init ip filter: %w", err)
	}
	source := "config"
	if fileCfg.Network.Filter.File != "" {
		filePrefixes, ferr := ppnet.LoadCIDRFile(fileCfg.Network.Filter.File)
		if ferr != nil {
			return nil, fmt.Errorf("init ip filter: %w", ferr)
		}
		prefixes = append(prefixes, filePrefixes...)
		source = fileCfg.Network.Filter.File
	}
	filter, err := ppnet.NewFilter(mode, prefixes, source, nil)
	if err != nil {
		return nil, fmt.Errorf("init ip filter: %w", err)
	}
	nc.filter = filter

	if gov != nil {
		policy := transferLimitPolicy(fileCfg.Transfer)
		limits := ppnet.NewLimits(gov, policy, logger)
		if err := limits.SetPolicy(policy); err != nil {
			return nil, fmt.Errorf("init transfer limits: %w", err)
		}
		nc.limits = limits
	}
	return nc, nil
}

// transferLimitPolicy converts [transfer.limits] into the composition policy.
func transferLimitPolicy(cfg config.TransferConfig) ppnet.Policy {
	return ppnet.Policy{
		Planes: map[string]ppnet.Spec{
			ppnet.PlanePrivate: {
				UploadBps:   cfg.Limits.PrivateUploadBps,
				DownloadBps: cfg.Limits.PrivateDownloadBps,
			},
			ppnet.PlanePublic: {
				UploadBps:   cfg.Limits.PublicUploadBps,
				DownloadBps: cfg.Limits.PublicDownloadBps,
			},
		},
		PerTransfer: ppnet.Spec{
			UploadBps:   cfg.Limits.PerTransferUploadBps,
			DownloadBps: cfg.Limits.PerTransferDownloadBps,
		},
		PerPeer: ppnet.Spec{
			UploadBps:   cfg.Limits.PerPeerUploadBps,
			DownloadBps: cfg.Limits.PerPeerDownloadBps,
		},
	}
}

// proxyActive reports whether the data/control planes were built proxy-only.
func (nc *networkControls) proxyActive() bool {
	return nc != nil && nc.proxy != nil && nc.proxy.Enabled()
}

// startupProbe runs one bounded probe before any plane gets a dialer, so no
// swarm work can start while the proxy state is unknown. A failure is not fatal:
// the kill switch (when armed) refuses dials and `network status` explains why.
func (nc *networkControls) startupProbe(ctx context.Context, logger *slog.Logger) {
	if nc == nil || !nc.proxyActive() {
		return
	}
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := nc.proxy.ProbeOnce(probeCtx); err != nil {
		logger.Warn("proxy startup probe failed; new network work will fail closed",
			"proxy_host", nc.proxy.Address(),
			"proxy_kind", string(nc.proxy.Kind()),
			"proxy_state", nc.proxy.State(),
			"error_category", ppnet.CategorizeProxyError(err),
		)
		return
	}
	logger.Info("proxy startup probe succeeded",
		"proxy_host", nc.proxy.Address(),
		"proxy_kind", string(nc.proxy.Kind()),
		"kill_switch", nc.proxy.KillSwitch(),
	)
}

// start launches the health probe loop and the optional CIDR file reloader.
func (nc *networkControls) start(ctx context.Context, logger *slog.Logger) {
	if nc == nil {
		return
	}
	nc.mu.Lock()
	runCtx, cancel := context.WithCancel(ctx)
	nc.cancel = cancel
	nc.mu.Unlock()

	if nc.proxyActive() {
		nc.wg.Add(1)
		go func() {
			defer nc.wg.Done()
			if err := nc.proxy.Run(runCtx); err != nil {
				logger.Warn("proxy health loop stopped", "err", err)
			}
		}()
	}
	if nc.filterConfig.File != "" && nc.filterConfig.ReloadSeconds > 0 {
		nc.wg.Add(1)
		go func() {
			defer nc.wg.Done()
			ticker := time.NewTicker(time.Duration(nc.filterConfig.ReloadSeconds) * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					prefixes, err := ppnet.LoadCIDRFile(nc.filterConfig.File)
					if err != nil {
						// Keep the last good snapshot; surface the error in diagnostics.
						_ = nc.filter.Replace(nc.filter.Mode(), nc.filter.Snapshot().Entries, nc.filterConfig.File)
						logger.Warn("ip filter reload failed; keeping previous snapshot", "err", err)
						continue
					}
					if err := nc.filter.Replace(nc.filter.Mode(), prefixes, nc.filterConfig.File); err != nil {
						logger.Warn("ip filter reload rejected", "err", err)
						continue
					}
					logger.Info("ip filter reloaded", "entries", len(prefixes))
				}
			}
		}()
	}
}

// close stops the background loops.
func (nc *networkControls) close() {
	if nc == nil {
		return
	}
	nc.mu.Lock()
	cancel := nc.cancel
	nc.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	nc.wg.Wait()
}

// apiControls adapts the runtime controls for the gRPC API.
func (nc *networkControls) apiControls(engine *data.SwarmEngine) *api.NetworkControls {
	if nc == nil {
		return nil
	}
	maxWait, maxDepth := engine.OpenQueuePolicy()
	return &api.NetworkControls{
		Proxy:             nc.proxy,
		Filter:            nc.filter,
		Limits:            nc.limits,
		Swarm:             engine,
		Counters:          nc.counters,
		OpenQueueMaxWait:  maxWait,
		OpenQueueMaxDepth: maxDepth,
		FilterFile:        nc.filterConfig.File,
		FilterReloadSecs:  nc.filterConfig.ReloadSeconds,
		ProxyAllowInbound: nc.proxyConfig.AllowInbound,
		ProxyConfigured:   nc.proxyActive(),
		ProxyUsername:     nc.proxyConfig.Username,
	}
}

// seedGoalPolicy converts config into the engine policy.
func seedGoalPolicy(cfg config.SeedGoalsConfig) data.SeedGoalPolicy {
	return data.SeedGoalPolicy{
		Enabled:     cfg.Enabled,
		Mode:        cfg.Mode,
		Ratio:       cfg.Ratio,
		TimeSeconds: cfg.TimeSeconds,
	}
}

// openQueuePolicy converts config into engine durations.
func openQueuePolicy(cfg config.TransferConfig) (time.Duration, int) {
	return time.Duration(cfg.OpenQueue.MaxWaitMS) * time.Millisecond, int(cfg.OpenQueue.MaxDepth)
}

// openQueueWait is the configured bounded wait.
func openQueueWait(cfg config.TransferConfig) time.Duration {
	wait, _ := openQueuePolicy(cfg)
	return wait
}

// openQueueDepth is the configured per-swarm queue depth.
func openQueueDepth(cfg config.TransferConfig) int {
	_, depth := openQueuePolicy(cfg)
	return depth
}
