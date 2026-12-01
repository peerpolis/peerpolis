package main

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type mockEventStream struct {
	mu     sync.Mutex
	events []*pbv1.WatchEvent
	idx    int
}

func (s *mockEventStream) Recv() (*pbv1.WatchEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx >= len(s.events) {
		return nil, io.EOF
	}
	ev := s.events[s.idx]
	s.idx++
	return ev, nil
}

type mockDaemonClient struct {
	mu          sync.Mutex
	err         error
	gcCalls     int
	auditCalls  int
	statusCalls int

	status      *pbv1.GetNodeStatusResponse
	diag        *pbv1.GetDiagnosticsResponse
	bandwidth   *pbv1.BandwidthPolicy
	groups      []*pbv1.GroupSummary
	contracts   map[string]*pbv1.GetContractStatusResponse
	accounting  map[string][]*pbv1.PeerAccountingInfo
	sessions    []*pbv1.SessionState
	watchEvents []*pbv1.WatchEvent
}

func (m *mockDaemonClient) GetNodeStatus(_ context.Context) (*pbv1.GetNodeStatusResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statusCalls++
	if m.err != nil {
		return nil, m.err
	}
	return m.status, nil
}

func (m *mockDaemonClient) GetDiagnostics(_ context.Context) (*pbv1.GetDiagnosticsResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	return m.diag, nil
}

func (m *mockDaemonClient) GetBandwidthPolicy(_ context.Context) (*pbv1.BandwidthPolicy, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	return m.bandwidth, nil
}

func (m *mockDaemonClient) ListGroups(_ context.Context) ([]*pbv1.GroupSummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	return m.groups, nil
}

func (m *mockDaemonClient) GetContractStatus(_ context.Context, groupID string) (*pbv1.GetContractStatusResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	return m.contracts[groupID], nil
}

func (m *mockDaemonClient) GetPeerAccounting(_ context.Context, groupID string) ([]*pbv1.PeerAccountingInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	return m.accounting[groupID], nil
}

func (m *mockDaemonClient) GetGroupSessions(_ context.Context) ([]*pbv1.SessionState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	return m.sessions, nil
}

func (m *mockDaemonClient) RunStorageGC(_ context.Context, _ bool) (*pbv1.RunStorageGCResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gcCalls++
	if m.err != nil {
		return nil, m.err
	}
	return &pbv1.RunStorageGCResponse{
		CompletedAt:      time.Now().Unix(),
		ReclaimedBytes:   2 << 20,
		ReclaimedFiles:   4,
		StreamCacheBytes: 10 << 20,
		GroupPoolBytes:   50 << 20,
	}, nil
}

func (m *mockDaemonClient) RunIntegrityAudit(_ context.Context, _ string) (*pbv1.RunIntegrityAuditResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.auditCalls++
	if m.err != nil {
		return nil, m.err
	}
	return &pbv1.RunIntegrityAuditResponse{
		CompletedAt:     time.Now().Unix(),
		FilesChecked:    12,
		ChunksChecked:   320,
		CorruptedChunks: 1,
		RepairedChunks:  1,
	}, nil
}

func (m *mockDaemonClient) WatchEvents(_ context.Context) (EventStream, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return nil, m.err
	}
	return &mockEventStream{events: m.watchEvents}, nil
}

func (m *mockDaemonClient) Close() error { return nil }

func newRichMockClient() *mockDaemonClient {
	return &mockDaemonClient{
		status: &pbv1.GetNodeStatusResponse{
			Version:             "0.9.0-m9",
			UptimeSeconds:       3600,
			UserId:              "1220userabcdef",
			NodePeerId:          "12D3KooWNodeSeedbox",
			DeviceName:          "nas-seedbox",
			GrpcAddr:            "unix:///run/peerpolis.sock",
			HttpStreamBaseUrl:   "http://127.0.0.1:17420",
			GroupCount:          1,
			ActivePrivateSwarms: 1,
		},
		diag: &pbv1.GetDiagnosticsResponse{
			NatReachability:          pbv1.NATReachability_NAT_REACHABILITY_RELAYED,
			ActiveRelayAddrs:         []string{"/ip4/198.51.100.10/tcp/4001/p2p/12D3KooWRelay"},
			DcutrUpgradesTotal:       7,
			DhtRoutingTableSize:      48,
			DhtAvgLookupMs:           18.5,
			UltrapeerHitRate:         0.75,
			StreamCacheBytes:         16 << 20,
			GroupPoolBytes:           512 << 20,
			LastGcAt:                 1700000000,
			LastGcReclaimedBytes:     4 << 20,
			LastAuditAt:              1700000100,
			LastAuditCorruptedChunks: 1,
			LastAuditRepairedChunks:  1,
			HeadlessSeedbox:          true,
			ActiveSwarms: []*pbv1.SwarmBottleneckSummary{
				{
					GroupId:          "grp-jazz-club",
					InfoHashV2Hex:    "abcdef0123456789abcdef",
					SwarmVisibility:  pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED,
					ClientPlane:      "private",
					ActivePeers:      5,
					ConnectedSeeders: 3,
					UploadRateBps:    512 << 10,
					DownloadRateBps:  128 << 10,
					TotalBytes:       100 << 20,
					CompletedBytes:   75 << 20,
					Bottleneck:       "healthy",
				},
			},
		},
		bandwidth: &pbv1.BandwidthPolicy{
			UploadBps:            1 << 20,
			DownloadBps:          2 << 20,
			EffectiveUploadBps:   512 << 10,
			EffectiveDownloadBps: 1 << 20,
			ActiveWindowLabel:    "work-hours",
		},
		groups: []*pbv1.GroupSummary{
			{
				GroupId:                "grp-jazz-club",
				Name:                   "Jazz Club",
				Tier:                   pbv1.GroupTier_GROUP_TIER_PRIVATE,
				KeyEpoch:               3,
				LocalPoolCapBytes:      1 << 30,
				MemberCount:            6,
				AllowPublicSwarmBridge: false,
			},
		},
		contracts: map[string]*pbv1.GetContractStatusResponse{
			"grp-jazz-club": {
				GroupId:           "grp-jazz-club",
				LocalPoolCapBytes: 1 << 30,
				PoolUsedBytes:     512 << 20,
				LeaseCount:        8,
				Contract: &pbv1.GroupContract{
					AllowPublicSwarmBridge: false,
					TargetRedundancyFactor: 3,
					RatioPolicy:            pbv1.RatioPolicy_RATIO_POLICY_SOFT_RECIPROCITY,
				},
			},
		},
		accounting: map[string][]*pbv1.PeerAccountingInfo{
			"grp-jazz-club": {
				{
					GroupId:         "grp-jazz-club",
					UserId:          "1220member123456",
					BytesUploaded:   200 << 20,
					BytesDownloaded: 100 << 20,
					GbHoursSeeded:   12.5,
					EffectiveRatio:  2.0,
					DownloadAllowed: true,
				},
			},
		},
		sessions: []*pbv1.SessionState{
			{
				SessionId:      "session:grp-jazz-club",
				GroupId:        "grp-jazz-club",
				HostPeerId:     "12D3KooWHostDJ",
				Version:        5,
				IsPlaying:      true,
				ReferencePosMs: 45000,
				ActiveTrack: &pbv1.SessionTrackRef{
					Title:  "So What",
					Artist: "Miles Davis",
				},
				Queue: []*pbv1.SessionTrackRef{{Title: "Freddie Freeloader"}},
				Participants: []*pbv1.SessionParticipant{
					{PeerId: "12D3KooWHostDJ"},
					{PeerId: "12D3KooWPeer2"},
				},
			},
		},
		watchEvents: []*pbv1.WatchEvent{
			{
				Kind:      pbv1.WatchEventKind_WATCH_EVENT_KIND_GROUP_EVENT,
				GroupId:   "grp-jazz-club",
				Timestamp: 1700000200,
				GroupEvent: &pbv1.GroupEventRecord{
					Event: &pbv1.GroupEvent{
						EventId:   "ev-1234567890ab",
						EventType: "MANIFEST_PUBLISH",
					},
				},
			},
		},
	}
}

func TestModel_TabsRenderingActionsDisconnectAndQuit(t *testing.T) {
	mock := newRichMockClient()
	m := NewModel(mock, "127.0.0.1:17421", time.Second)

	// Load initial snapshot headlessly via fetchSnapshotCmd().
	snap := m.fetchSnapshotCmd()()
	updated, _ := m.Update(snap)
	m = updated.(Model)

	// Load one WatchEvents frame headlessly.
	ws := m.startWatchCmd()()
	updated, nextCmd := m.Update(ws)
	m = updated.(Model)
	if nextCmd != nil {
		evMsg := nextCmd()
		updated, _ = m.Update(evMsg)
		m = updated.(Model)
	}

	// 1. Overview & Diagnostics tab rendering.
	viewOverview := m.View()
	for _, want := range []string{"nas-seedbox", "NAT_REACHABILITY_RELAYED", "DCUtR Upgrades: 7", "75.0%", "group_pool=512.00MiB"} {
		if !strings.Contains(viewOverview, want) {
			t.Errorf("Overview view missing %q:\n%s", want, viewOverview)
		}
	}

	// 2. Switch to Swarms & Bandwidth tab ('2') and verify table, window, and ASCII sparkline.
	updated, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'2'}})
	m = updated.(Model)
	if m.activeTab != TabSwarms {
		t.Fatalf("expected TabSwarms, got %v", m.activeTab)
	}
	viewSwarms := m.View()
	for _, want := range []string{"work-hours", "ISOLATED", "healthy", "75.0%", "UP", "DOWN"} {
		if !strings.Contains(viewSwarms, want) {
			t.Errorf("Swarms view missing %q:\n%s", want, viewSwarms)
		}
	}

	// 3. Switch to Groups, Contracts & Pool tab (Tab key) and verify contract/pool/accounting.
	updated, _ = m.Update(tea.KeyMsg{Type: tea.KeyTab})
	m = updated.(Model)
	if m.activeTab != TabGroups {
		t.Fatalf("expected TabGroups, got %v", m.activeTab)
	}
	viewGroups := m.View()
	for _, want := range []string{"Jazz Club", "allow_public_swarm_bridge=false", "redundancy=3", "512.00MiB / 1.00GiB", "12.500", "2.00"} {
		if !strings.Contains(viewGroups, want) {
			t.Errorf("Groups view missing %q:\n%s", want, viewGroups)
		}
	}

	// 4. Switch to Live Events & Sessions tab ('4') and verify WatchEvents tail + Listening Party.
	updated, _ = m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'4'}})
	m = updated.(Model)
	if m.activeTab != TabEvents {
		t.Fatalf("expected TabEvents, got %v", m.activeTab)
	}
	viewEvents := m.View()
	for _, want := range []string{"Miles Davis - So What", "PLAYING", "MANIFEST_PUBLISH"} {
		if !strings.Contains(viewEvents, want) {
			t.Errorf("Events & Sessions view missing %q:\n%s", want, viewEvents)
		}
	}

	// 5. Action keybinds: 'g' triggers GC, 'a' triggers Audit, 'r' triggers Refresh.
	updated, cmdGC := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'g'}})
	m = updated.(Model)
	if cmdGC == nil {
		t.Fatal("expected GC command from 'g' key")
	}
	updated, _ = m.Update(cmdGC())
	m = updated.(Model)
	if mock.gcCalls != 1 || !strings.Contains(m.View(), "GC complete: reclaimed 2.00MiB") {
		t.Fatalf("GC action did not execute/render properly: calls=%d banner=%q", mock.gcCalls, m.actionBanner)
	}

	updated, cmdAudit := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'a'}})
	m = updated.(Model)
	if cmdAudit == nil {
		t.Fatal("expected Audit command from 'a' key")
	}
	updated, _ = m.Update(cmdAudit())
	m = updated.(Model)
	if mock.auditCalls != 1 || !strings.Contains(m.View(), "Audit complete: files=12") {
		t.Fatalf("Audit action did not execute/render properly: calls=%d banner=%q", mock.auditCalls, m.actionBanner)
	}

	prevStatusCalls := mock.statusCalls
	updated, cmdRefresh := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'r'}})
	m = updated.(Model)
	if cmdRefresh == nil {
		t.Fatal("expected Refresh command from 'r' key")
	}
	updated, _ = m.Update(cmdRefresh())
	m = updated.(Model)
	if mock.statusCalls != prevStatusCalls+1 {
		t.Fatalf("expected refresh to increment statusCalls, got %d -> %d", prevStatusCalls, mock.statusCalls)
	}

	// 6. Graceful disconnect banner when daemon becomes unreachable.
	mock.mu.Lock()
	mock.err = errors.New("connection refused")
	mock.mu.Unlock()
	updated, _ = m.Update(m.fetchSnapshotCmd()())
	m = updated.(Model)
	if m.connected {
		t.Fatal("expected connected=false after RPC error")
	}
	if !strings.Contains(m.View(), "DISCONNECTED from 127.0.0.1:17421") {
		t.Fatalf("expected graceful disconnect banner, got:\n%s", m.View())
	}

	// 7. Clean termination on 'q'.
	_, quitCmd := m.Update(tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'q'}})
	if quitCmd == nil {
		t.Fatal("expected tea.Quit command on 'q'")
	}
	if _, ok := quitCmd().(tea.QuitMsg); !ok {
		t.Fatalf("expected tea.QuitMsg from 'q', got %T", quitCmd())
	}
}
