package api

import (
	"context"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/source"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func discoveryWarnings(discover, advertise bool) []string {
	warnings := make([]string, 0, 2)
	if advertise {
		warnings = append(warnings,
			"global discovery advertises this peer as a Debrid source peer (peer ID, UserID, public IP/addresses); it never includes provider, account, budget or policy data")
	}
	if discover {
		warnings = append(warnings,
			"subscribing to the global discovery topic reveals your IP to other participants")
	}
	return warnings
}

func groupChannelsToProto(channels []source.GroupDiscoveryChannel) []*pbv1.DebridSourceGroupChannel {
	out := make([]*pbv1.DebridSourceGroupChannel, 0, len(channels))
	for _, ch := range channels {
		var lastPublishMS int64
		if !ch.LastPublish.IsZero() {
			if ms := ch.LastPublish.UnixMilli(); ms > 0 {
				lastPublishMS = ms
			}
		}
		out = append(out, &pbv1.DebridSourceGroupChannel{
			GroupId:       ch.GroupID,
			TopicDerived:  ch.TopicDerived,
			TopicJoined:   ch.TopicJoined,
			Advertising:   ch.Advertising,
			LastPublishMs: lastPublishMS,
			State:         ch.State,
			Reason:        ch.Reason,
		})
	}
	return out
}

// GetDebridSourceDiscoveryConfig returns the live signed-discovery preferences.
func (s *GRPCServer) GetDebridSourceDiscoveryConfig(ctx context.Context, _ *pbv1.GetDebridSourceDiscoveryConfigRequest) (*pbv1.GetDebridSourceDiscoveryConfigResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	cfg := s.debridSource.DiscoveryConfig()
	return &pbv1.GetDebridSourceDiscoveryConfigResponse{
		DiscoverGlobal:  cfg.DiscoverGlobal,
		AdvertiseGlobal: cfg.AdvertiseGlobal,
		DiscoveryGroups: append([]string(nil), cfg.DiscoveryGroups...),
		AdvertiseGroups: append([]string(nil), cfg.AdvertiseGroups...),
		GroupChannels:   groupChannelsToProto(s.debridSource.GroupDiscoveryChannels(ctx)),
		Warnings:        discoveryWarnings(cfg.DiscoverGlobal, cfg.AdvertiseGlobal),
	}, nil
}

// SetDebridSourceDiscoveryConfig applies the preferences live and persists them
// to the [source] TOML table when the config path is available.
func (s *GRPCServer) SetDebridSourceDiscoveryConfig(ctx context.Context, req *pbv1.SetDebridSourceDiscoveryConfigRequest) (*pbv1.SetDebridSourceDiscoveryConfigResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	applied := s.debridSource.SetDiscoveryConfig(req.GetDiscoverGlobal(), req.GetAdvertiseGlobal(),
		append([]string(nil), req.GetDiscoveryGroups()...), append([]string(nil), req.GetAdvertiseGroups()...))
	warnings := discoveryWarnings(applied.DiscoverGlobal, applied.AdvertiseGlobal)
	if path := strings.TrimSpace(s.debridSourceConfigPath); path != "" {
		// Core M18.4.1: patch only the discovery keys. Re-rendering the whole
		// [source] table from the RUNNING config would revert a pending
		// SetDebridSourceConfig change that is waiting for a daemon restart.
		settings := config.SourceDiscoverySettings{
			DiscoverGlobal:  applied.DiscoverGlobal,
			AdvertiseGlobal: applied.AdvertiseGlobal,
			DiscoveryGroups: append([]string(nil), applied.DiscoveryGroups...),
			AdvertiseGroups: append([]string(nil), applied.AdvertiseGroups...),
		}
		if err := config.PatchSourceDiscoveryConfigFile(path, settings); err != nil {
			warnings = append(warnings, "the discovery preference is active for this process but could not be persisted: restart will revert it")
		}
	} else {
		warnings = append(warnings, "no config path is available; the discovery preference will not survive a restart")
	}
	return &pbv1.SetDebridSourceDiscoveryConfigResponse{
		DiscoverGlobal:  applied.DiscoverGlobal,
		AdvertiseGlobal: applied.AdvertiseGlobal,
		DiscoveryGroups: append([]string(nil), applied.DiscoveryGroups...),
		AdvertiseGroups: append([]string(nil), applied.AdvertiseGroups...),
		GroupChannels:   groupChannelsToProto(s.debridSource.GroupDiscoveryChannels(ctx)),
		Warnings:        warnings,
	}, nil
}

// ListDiscoveredSourcePeers returns verified, unexpired signed advertisements.
func (s *GRPCServer) ListDiscoveredSourcePeers(ctx context.Context, req *pbv1.ListDiscoveredSourcePeersRequest) (*pbv1.ListDiscoveredSourcePeersResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	peers := s.debridSource.ListDiscoveredSourcePeers(req.GetIncludeGrants())
	return &pbv1.ListDiscoveredSourcePeersResponse{Peers: peers}, nil
}

// CreateSourcePeerGrant signs an out-of-band discovery grant for this daemon.
func (s *GRPCServer) CreateSourcePeerGrant(ctx context.Context, req *pbv1.CreateSourcePeerGrantRequest) (*pbv1.CreateSourcePeerGrantResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	ttl := time.Duration(req.GetTtlSeconds()) * time.Second
	grant, expiresAt, err := s.debridSource.CreateSourcePeerGrant(ttl)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create source peer grant: %v", err)
	}
	return &pbv1.CreateSourcePeerGrantResponse{Grant: grant, ExpiresAtMs: expiresAt}, nil
}

// ImportSourcePeerGrant verifies an out-of-band grant and adds it to the
// verified discovered-peer list.
func (s *GRPCServer) ImportSourcePeerGrant(ctx context.Context, req *pbv1.ImportSourcePeerGrantRequest) (*pbv1.ImportSourcePeerGrantResponse, error) {
	if s.debridSource == nil {
		return nil, status.Error(codes.FailedPrecondition, "debrid source role is not configured")
	}
	peer, err := s.debridSource.ImportSourcePeerGrant(req.GetGrant())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "import source peer grant: %v", err)
	}
	return &pbv1.ImportSourcePeerGrantResponse{Peer: peer}, nil
}
