package api

import (
	"context"
	"strings"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/source"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GetDebridSourceConfig returns the RUNNING [source] configuration. It reflects
// what the daemon is enforcing right now; a value written by SetDebridSourceConfig
// only becomes effective after a restart (restart_required=true there).
func (s *GRPCServer) GetDebridSourceConfig(ctx context.Context, _ *pbv1.GetDebridSourceConfigRequest) (*pbv1.GetDebridSourceConfigResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	cfg := sourceConfigFromService(s.debridSource.PublicConfig())
	return &pbv1.GetDebridSourceConfigResponse{
		Config:     sourceConfigToProto(cfg),
		ConfigPath: strings.TrimSpace(s.debridSourceConfigPath),
	}, nil
}

// SetDebridSourceConfig validates the requested policy and patches the [source]
// table of the daemon TOML file atomically, preserving comments and other
// tables. The role reads its policy at start, so every write requires a daemon
// restart to take effect.
func (s *GRPCServer) SetDebridSourceConfig(ctx context.Context, req *pbv1.SetDebridSourceConfigRequest) (*pbv1.SetDebridSourceConfigResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	path := strings.TrimSpace(s.debridSourceConfigPath)
	if path == "" {
		return nil, status.Error(codes.FailedPrecondition, "debrid source config path is unavailable")
	}
	if req.GetConfig() == nil {
		return nil, status.Error(codes.InvalidArgument, "set debrid source config: config is required")
	}
	cfg := sourceConfigFromProto(req.GetConfig())
	cfg.Normalize()
	if err := cfg.Validate(); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "set debrid source config: %v", err)
	}
	if err := config.PatchSourceConfigFile(path, cfg); err != nil {
		return nil, status.Errorf(codes.Internal, "set debrid source config: %v", err)
	}
	return &pbv1.SetDebridSourceConfigResponse{
		Config:          sourceConfigToProto(cfg),
		RestartRequired: true,
		Warnings:        []string{"restart peerpolisd to apply the new [source] configuration"},
	}, nil
}

func sourceConfigFromService(in source.Config) config.SourceConfig {
	return config.SourceConfig{
		Enabled:                  in.Enabled,
		Policy:                   in.Policy,
		Allowlist:                append([]string(nil), in.Allowlist...),
		MaxFileBytes:             in.MaxFileBytes,
		MaxConcurrentFills:       in.MaxConcurrentFills,
		QueueSize:                in.QueueSize,
		RequestsPerMinute:        in.RequestsPerMinute,
		MaxRequestsPerDay:        in.MaxRequestsPerDay,
		DailyBudgetBytes:         in.DailyBudgetBytes,
		DailyMaxFills:            in.DailyMaxFills,
		RetentionSeconds:         in.RetentionSeconds,
		MaxCacheBytes:            in.MaxCacheBytes,
		FillTimeoutSeconds:       in.FillTimeoutSeconds,
		VerificationGraceSeconds: in.VerificationGraceSeconds,
		HistoryRetentionSeconds:  in.HistoryRetentionSeconds,
		HistoryMaxEntries:        in.HistoryMaxEntries,
		DiscoverGlobal:           in.DiscoverGlobal,
		AdvertiseGlobal:          in.AdvertiseGlobal,
		DiscoveryGroups:          append([]string(nil), in.DiscoveryGroups...),
		AdvertiseGroups:          append([]string(nil), in.AdvertiseGroups...),
	}
}

func sourceConfigToProto(cfg config.SourceConfig) *pbv1.DebridSourceConfig {
	return &pbv1.DebridSourceConfig{
		Enabled:                  cfg.Enabled,
		Policy:                   cfg.Policy,
		Allowlist:                append([]string(nil), cfg.Allowlist...),
		MaxFileBytes:             cfg.MaxFileBytes,
		MaxConcurrentFills:       uint32(cfg.MaxConcurrentFills),
		QueueSize:                uint32(cfg.QueueSize),
		RequestsPerMinute:        uint32(cfg.RequestsPerMinute),
		MaxRequestsPerDay:        uint32(cfg.MaxRequestsPerDay),
		DailyBudgetBytes:         cfg.DailyBudgetBytes,
		DailyMaxFills:            uint32(cfg.DailyMaxFills),
		RetentionSeconds:         cfg.RetentionSeconds,
		MaxCacheBytes:            cfg.MaxCacheBytes,
		FillTimeoutSeconds:       uint32(cfg.FillTimeoutSeconds),
		VerificationGraceSeconds: cfg.VerificationGraceSeconds,
		HistoryRetentionSeconds:  cfg.HistoryRetentionSeconds,
		HistoryMaxEntries:        uint32(cfg.HistoryMaxEntries),
		DiscoverGlobal:           cfg.DiscoverGlobal,
		AdvertiseGlobal:          cfg.AdvertiseGlobal,
		DiscoveryGroups:          append([]string(nil), cfg.DiscoveryGroups...),
		AdvertiseGroups:          append([]string(nil), cfg.AdvertiseGroups...),
	}
}

func sourceConfigFromProto(in *pbv1.DebridSourceConfig) config.SourceConfig {
	allowlist := make([]string, 0, len(in.GetAllowlist()))
	for _, id := range in.GetAllowlist() {
		if trimmed := strings.TrimSpace(id); trimmed != "" {
			allowlist = append(allowlist, trimmed)
		}
	}
	return config.SourceConfig{
		Enabled:                  in.GetEnabled(),
		Policy:                   strings.ToLower(strings.TrimSpace(in.GetPolicy())),
		Allowlist:                allowlist,
		MaxFileBytes:             in.GetMaxFileBytes(),
		MaxConcurrentFills:       int(in.GetMaxConcurrentFills()),
		QueueSize:                int(in.GetQueueSize()),
		RequestsPerMinute:        int(in.GetRequestsPerMinute()),
		MaxRequestsPerDay:        int(in.GetMaxRequestsPerDay()),
		DailyBudgetBytes:         in.GetDailyBudgetBytes(),
		DailyMaxFills:            int(in.GetDailyMaxFills()),
		RetentionSeconds:         in.GetRetentionSeconds(),
		MaxCacheBytes:            in.GetMaxCacheBytes(),
		FillTimeoutSeconds:       uint64(in.GetFillTimeoutSeconds()),
		VerificationGraceSeconds: in.GetVerificationGraceSeconds(),
		HistoryRetentionSeconds:  in.GetHistoryRetentionSeconds(),
		HistoryMaxEntries:        int(in.GetHistoryMaxEntries()),
		DiscoverGlobal:           in.GetDiscoverGlobal(),
		AdvertiseGlobal:          in.GetAdvertiseGlobal(),
		DiscoveryGroups:          append([]string(nil), in.GetDiscoveryGroups()...),
		AdvertiseGroups:          append([]string(nil), in.GetAdvertiseGroups()...),
	}
}
