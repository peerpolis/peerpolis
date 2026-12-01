package main

import (
	"context"
	"fmt"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// TabID identifies the active dashboard tab in peerpolis-tui.
type TabID int

const (
	TabOverview TabID = iota
	TabSwarms
	TabGroups
	TabEvents
	tabCount
)

const (
	defaultRefreshInterval = 2 * time.Second
	maxThroughputSamples   = 28
	maxEventTail           = 64
	rpcTimeout             = 5 * time.Second
)

// GroupDetail bundles a group's contract status, pool usage, and peer accounting summary.
type GroupDetail struct {
	Contract   *pbv1.GetContractStatusResponse
	Accounting []*pbv1.PeerAccountingInfo
}

// EventLogEntry captures a single formatted WatchEvents line in the live tail.
type EventLogEntry struct {
	Timestamp int64
	Kind      string
	GroupID   string
	Summary   string
}

type tickMsg time.Time

type snapshotMsg struct {
	status       *pbv1.GetNodeStatusResponse
	diag         *pbv1.GetDiagnosticsResponse
	bandwidth    *pbv1.BandwidthPolicy
	groups       []*pbv1.GroupSummary
	groupDetails map[string]GroupDetail
	sessions     []*pbv1.SessionState
	err          error
	fetchedAt    time.Time
}

type actionResultMsg struct {
	banner string
	err    error
}

type watchStartedMsg struct {
	stream EventStream
	cancel context.CancelFunc
	err    error
}

type watchEventMsg struct {
	event  *pbv1.WatchEvent
	stream EventStream
	err    error
}

// Model is the Bubble Tea state container for peerpolis-tui.
type Model struct {
	client          DaemonClient
	addr            string
	refreshInterval time.Duration

	activeTab     TabID
	selectedGroup int
	width         int
	height        int

	connected    bool
	lastErr      string
	actionBanner string
	lastUpdated  time.Time

	status       *pbv1.GetNodeStatusResponse
	diag         *pbv1.GetDiagnosticsResponse
	bandwidth    *pbv1.BandwidthPolicy
	groups       []*pbv1.GroupSummary
	groupDetails map[string]GroupDetail
	sessions     []*pbv1.SessionState

	uploadHistory   []uint64
	downloadHistory []uint64
	events          []EventLogEntry

	watchActive bool
	watchCancel context.CancelFunc
}

// NewModel constructs a peerpolis-tui Bubble Tea model backed by client.
func NewModel(client DaemonClient, addr string, refresh time.Duration) Model {
	if refresh <= 0 {
		refresh = defaultRefreshInterval
	}
	return Model{
		client:          client,
		addr:            addr,
		refreshInterval: refresh,
		activeTab:       TabOverview,
		width:           100,
		height:          32,
		groupDetails:    make(map[string]GroupDetail),
	}
}

// Init kicks off the initial telemetry fetch, WatchEvents stream, and periodic refresh ticker.
func (m Model) Init() tea.Cmd {
	return tea.Batch(
		m.fetchSnapshotCmd(),
		m.startWatchCmd(),
		m.tickCmd(),
	)
}

// Update processes keyboard navigation, action triggers, periodic snapshots, and WatchEvents frames.
func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		return m, nil

	case tea.KeyMsg:
		switch msg.String() {
		case "q", "ctrl+c":
			if m.watchCancel != nil {
				m.watchCancel()
				m.watchCancel = nil
			}
			return m, tea.Quit

		case "1":
			m.activeTab = TabOverview
			return m, nil
		case "2":
			m.activeTab = TabSwarms
			return m, nil
		case "3":
			m.activeTab = TabGroups
			return m, nil
		case "4":
			m.activeTab = TabEvents
			return m, nil

		case "tab", "right", "l":
			m.activeTab = (m.activeTab + 1) % tabCount
			return m, nil
		case "shift+tab", "left", "h":
			m.activeTab = (m.activeTab - 1 + tabCount) % tabCount
			return m, nil

		case "down", "j":
			if m.activeTab == TabGroups && len(m.groups) > 0 && m.selectedGroup < len(m.groups)-1 {
				m.selectedGroup++
			}
			return m, nil
		case "up", "k":
			if m.activeTab == TabGroups && m.selectedGroup > 0 {
				m.selectedGroup--
			}
			return m, nil

		case "r":
			m.actionBanner = "Refreshing telemetry..."
			return m, m.fetchSnapshotCmd()
		case "g":
			m.actionBanner = "Running storage GC..."
			return m, m.runGCCmd()
		case "a":
			m.actionBanner = "Running integrity audit..."
			return m, m.runAuditCmd()
		}

	case tickMsg:
		cmds := []tea.Cmd{m.fetchSnapshotCmd(), m.tickCmd()}
		if !m.watchActive {
			cmds = append(cmds, m.startWatchCmd())
		}
		return m, tea.Batch(cmds...)

	case snapshotMsg:
		if msg.err != nil {
			m.connected = false
			m.lastErr = msg.err.Error()
			return m, nil
		}
		m.connected = true
		m.lastErr = ""
		m.lastUpdated = msg.fetchedAt
		m.status = msg.status
		m.diag = msg.diag
		m.bandwidth = msg.bandwidth
		m.groups = msg.groups
		if msg.groupDetails != nil {
			m.groupDetails = msg.groupDetails
		}
		m.sessions = msg.sessions
		if m.selectedGroup >= len(m.groups) && len(m.groups) > 0 {
			m.selectedGroup = len(m.groups) - 1
		}

		// Record aggregate swarm throughput sample for ASCII bar / sparkline.
		var totalUp, totalDown uint64
		if m.diag != nil {
			for _, sw := range m.diag.GetActiveSwarms() {
				totalUp += sw.GetUploadRateBps()
				totalDown += sw.GetDownloadRateBps()
			}
		}
		m.uploadHistory = appendSample(m.uploadHistory, totalUp, maxThroughputSamples)
		m.downloadHistory = appendSample(m.downloadHistory, totalDown, maxThroughputSamples)
		return m, nil

	case actionResultMsg:
		if msg.err != nil {
			m.actionBanner = fmt.Sprintf("Action failed: %v", msg.err)
			return m, nil
		}
		m.actionBanner = msg.banner
		return m, m.fetchSnapshotCmd()

	case watchStartedMsg:
		if msg.err != nil {
			m.watchActive = false
			return m, nil
		}
		if m.watchCancel != nil {
			m.watchCancel()
		}
		m.watchActive = true
		m.watchCancel = msg.cancel
		return m, readNextEventCmd(msg.stream)

	case watchEventMsg:
		if msg.err != nil {
			m.watchActive = false
			if m.watchCancel != nil {
				m.watchCancel()
				m.watchCancel = nil
			}
			return m, nil
		}
		if msg.event != nil {
			m.events = appendEvent(m.events, formatWatchEvent(msg.event), maxEventTail)
		}
		return m, readNextEventCmd(msg.stream)
	}

	return m, nil
}

func (m Model) tickCmd() tea.Cmd {
	interval := m.refreshInterval
	return tea.Tick(interval, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func (m Model) fetchSnapshotCmd() tea.Cmd {
	client := m.client
	return func() tea.Msg {
		if client == nil {
			return snapshotMsg{err: fmt.Errorf("no daemon client configured")}
		}
		ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
		defer cancel()

		st, err := client.GetNodeStatus(ctx)
		if err != nil {
			return snapshotMsg{err: err}
		}
		diagResp, err := client.GetDiagnostics(ctx)
		if err != nil {
			return snapshotMsg{err: err}
		}
		bwPolicy, _ := client.GetBandwidthPolicy(ctx)
		if bwPolicy == nil && diagResp != nil {
			bwPolicy = diagResp.GetBandwidthPolicy()
		}
		groups, _ := client.ListGroups(ctx)
		details := make(map[string]GroupDetail, len(groups))
		for _, g := range groups {
			gid := g.GetGroupId()
			cs, _ := client.GetContractStatus(ctx, gid)
			acct, _ := client.GetPeerAccounting(ctx, gid)
			details[gid] = GroupDetail{
				Contract:   cs,
				Accounting: acct,
			}
		}
		sessions, _ := client.GetGroupSessions(ctx)

		return snapshotMsg{
			status:       st,
			diag:         diagResp,
			bandwidth:    bwPolicy,
			groups:       groups,
			groupDetails: details,
			sessions:     sessions,
			fetchedAt:    time.Now().UTC(),
		}
	}
}

func (m Model) runGCCmd() tea.Cmd {
	client := m.client
	return func() tea.Msg {
		if client == nil {
			return actionResultMsg{err: fmt.Errorf("no daemon client configured")}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		resp, err := client.RunStorageGC(ctx, false)
		if err != nil {
			return actionResultMsg{err: err}
		}
		return actionResultMsg{
			banner: fmt.Sprintf("GC complete: reclaimed %s (%d files)", formatBytes(resp.GetReclaimedBytes()), resp.GetReclaimedFiles()),
		}
	}
}

func (m Model) runAuditCmd() tea.Cmd {
	client := m.client
	return func() tea.Msg {
		if client == nil {
			return actionResultMsg{err: fmt.Errorf("no daemon client configured")}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		resp, err := client.RunIntegrityAudit(ctx, "")
		if err != nil {
			return actionResultMsg{err: err}
		}
		return actionResultMsg{
			banner: fmt.Sprintf("Audit complete: files=%d chunks=%d corrupted=%d repaired=%d",
				resp.GetFilesChecked(), resp.GetChunksChecked(), resp.GetCorruptedChunks(), resp.GetRepairedChunks()),
		}
	}
}

func (m Model) startWatchCmd() tea.Cmd {
	client := m.client
	return func() tea.Msg {
		if client == nil {
			return watchStartedMsg{err: fmt.Errorf("no daemon client configured")}
		}
		watchCtx, cancel := context.WithCancel(context.Background())
		stream, err := client.WatchEvents(watchCtx)
		if err != nil {
			cancel()
			return watchStartedMsg{err: err}
		}
		return watchStartedMsg{stream: stream, cancel: cancel}
	}
}

func readNextEventCmd(stream EventStream) tea.Cmd {
	return func() tea.Msg {
		if stream == nil {
			return watchEventMsg{err: fmt.Errorf("nil event stream")}
		}
		ev, err := stream.Recv()
		if err != nil {
			return watchEventMsg{err: err}
		}
		return watchEventMsg{event: ev, stream: stream}
	}
}

func appendSample(hist []uint64, sample uint64, maxLen int) []uint64 {
	out := append(hist, sample)
	if len(out) > maxLen {
		out = out[len(out)-maxLen:]
	}
	return out
}

func appendEvent(list []EventLogEntry, entry EventLogEntry, maxLen int) []EventLogEntry {
	out := append(list, entry)
	if len(out) > maxLen {
		out = out[len(out)-maxLen:]
	}
	return out
}

func formatWatchEvent(ev *pbv1.WatchEvent) EventLogEntry {
	entry := EventLogEntry{
		Timestamp: ev.GetTimestamp(),
		Kind:      ev.GetKind().String(),
		GroupID:   shortID(ev.GetGroupId(), 12),
	}
	switch ev.GetKind() {
	case pbv1.WatchEventKind_WATCH_EVENT_KIND_CHANNEL_RELEASE:
		rel := ev.GetChannelRelease().GetRelease()
		entry.Kind = "CHANNEL_RELEASE"
		entry.Summary = fmt.Sprintf("channel=%s seq=%d notes=%q", shortID(rel.GetChannelId(), 10), rel.GetSequenceNumber(), rel.GetReleaseNotes())
	case pbv1.WatchEventKind_WATCH_EVENT_KIND_SWARM_PROGRESS:
		sw := ev.GetSwarmStatus()
		entry.Kind = "SWARM_PROGRESS"
		entry.Summary = fmt.Sprintf("hash=%s %s/%s peers=%d complete=%t",
			shortID(sw.GetInfoHashV2Hex(), 10), formatBytes(sw.GetCompletedBytes()), formatBytes(sw.GetTotalBytes()),
			sw.GetActivePeers(), sw.GetComplete())
	default:
		ge := ev.GetGroupEvent().GetEvent()
		entry.Kind = "GROUP_EVENT"
		entry.Summary = fmt.Sprintf("type=%s id=%s", ge.GetEventType(), shortID(ge.GetEventId(), 12))
	}
	return entry
}
