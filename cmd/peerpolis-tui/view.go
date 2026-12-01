package main

import (
	"fmt"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

var (
	titleStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("205")).
			Padding(0, 1)

	activeTabStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("230")).
			Background(lipgloss.Color("62")).
			Padding(0, 2)

	inactiveTabStyle = lipgloss.NewStyle().
				Foreground(lipgloss.Color("245")).
				Padding(0, 2)

	sectionStyle = lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("63")).
			Padding(0, 1)

	errorBannerStyle = lipgloss.NewStyle().
				Bold(true).
				Foreground(lipgloss.Color("230")).
				Background(lipgloss.Color("160")).
				Padding(0, 1)

	infoBannerStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("229")).
			Background(lipgloss.Color("24")).
			Padding(0, 1)

	footerStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("244")).
			Padding(0, 1)
)

var tabTitles = []string{
	"1:Overview & Diagnostics",
	"2:Swarms & Bandwidth",
	"3:Groups, Contracts & Pool",
	"4:Live Events & Sessions",
}

// View renders the active dashboard tab using Lip Gloss styles.
func (m Model) View() string {
	var b strings.Builder

	header := titleStyle.Render("PeerPolis Terminal Monitor") + "  " + fmt.Sprintf("[%s]", m.addr)
	if !m.lastUpdated.IsZero() {
		header += fmt.Sprintf("  updated %s", m.lastUpdated.Format("15:04:05"))
	}
	b.WriteString(header + "\n")

	var tabs []string
	for i, name := range tabTitles {
		if TabID(i) == m.activeTab {
			tabs = append(tabs, activeTabStyle.Render(name))
		} else {
			tabs = append(tabs, inactiveTabStyle.Render(name))
		}
	}
	b.WriteString(lipgloss.JoinHorizontal(lipgloss.Top, tabs...) + "\n")

	if !m.connected && m.lastErr != "" {
		b.WriteString(errorBannerStyle.Render(fmt.Sprintf("DISCONNECTED from %s — %s (retrying...)", m.addr, m.lastErr)) + "\n")
	} else if m.actionBanner != "" {
		b.WriteString(infoBannerStyle.Render(m.actionBanner) + "\n")
	}

	switch m.activeTab {
	case TabOverview:
		b.WriteString(m.renderOverviewTab())
	case TabSwarms:
		b.WriteString(m.renderSwarmsTab())
	case TabGroups:
		b.WriteString(m.renderGroupsTab())
	case TabEvents:
		b.WriteString(m.renderEventsTab())
	}

	b.WriteString("\n" + footerStyle.Render("Keys: [1-4/Tab] Switch Tabs  [j/k] Select  [g] Storage GC  [a] Integrity Audit  [r] Refresh  [q] Quit") + "\n")
	return b.String()
}

func (m Model) renderOverviewTab() string {
	var idLines []string
	if m.status != nil {
		idLines = append(idLines,
			fmt.Sprintf("Version:       %s   Uptime: %ds   Device: %s", m.status.GetVersion(), m.status.GetUptimeSeconds(), m.status.GetDeviceName()),
			fmt.Sprintf("User ID:       %s", m.status.GetUserId()),
			fmt.Sprintf("Peer ID:       %s", m.status.GetNodePeerId()),
			fmt.Sprintf("gRPC IPC:      %s   HTTP Stream: %s", m.status.GetGrpcAddr(), m.status.GetHttpStreamBaseUrl()),
			fmt.Sprintf("Groups:        %d   Private Swarms: %d   Public Swarms: %d",
				m.status.GetGroupCount(), m.status.GetActivePrivateSwarms(), m.status.GetActivePublicSwarms()),
		)
	} else {
		idLines = append(idLines, "Waiting for node status...")
	}

	var diagLines []string
	if m.diag != nil {
		diagLines = append(diagLines,
			fmt.Sprintf("NAT Reachability: %s   Active Relays: %d   DCUtR Upgrades: %d   Seedbox: %t",
				m.diag.GetNatReachability().String(), len(m.diag.GetActiveRelayAddrs()), m.diag.GetDcutrUpgradesTotal(), m.diag.GetHeadlessSeedbox()),
			fmt.Sprintf("DHT Table Size:   %d   DHT Avg Lookup: %.2f ms   Ultrapeer Hit Rate: %.1f%%",
				m.diag.GetDhtRoutingTableSize(), m.diag.GetDhtAvgLookupMs(), m.diag.GetUltrapeerHitRate()*100),
			fmt.Sprintf("Storage Usage:    stream_cache=%s   group_pool=%s",
				formatBytes(m.diag.GetStreamCacheBytes()), formatBytes(m.diag.GetGroupPoolBytes())),
			fmt.Sprintf("Last Storage GC:  %s   reclaimed=%s",
				formatUnixTime(m.diag.GetLastGcAt()), formatBytes(m.diag.GetLastGcReclaimedBytes())),
			fmt.Sprintf("Last Audit:       %s   corrupted=%d   repaired=%d",
				formatUnixTime(m.diag.GetLastAuditAt()), m.diag.GetLastAuditCorruptedChunks(), m.diag.GetLastAuditRepairedChunks()),
		)
		for _, r := range m.diag.GetActiveRelayAddrs() {
			diagLines = append(diagLines, "  Relay: "+r)
		}
	} else {
		diagLines = append(diagLines, "Waiting for diagnostics...")
	}

	return sectionStyle.Render("Node Identity\n"+strings.Join(idLines, "\n")) + "\n" +
		sectionStyle.Render("Diagnostics & Storage Hygiene\n"+strings.Join(diagLines, "\n"))
}

func (m Model) renderSwarmsTab() string {
	var bwLines []string
	if m.bandwidth != nil {
		bwLines = append(bwLines,
			fmt.Sprintf("Active Window: %s   Effective Cap: UP %s/s | DOWN %s/s   Global Cap: UP %s/s | DOWN %s/s",
				m.bandwidth.GetActiveWindowLabel(),
				formatCap(m.bandwidth.GetEffectiveUploadBps()),
				formatCap(m.bandwidth.GetEffectiveDownloadBps()),
				formatCap(m.bandwidth.GetUploadBps()),
				formatCap(m.bandwidth.GetDownloadBps()),
			),
		)
	} else {
		bwLines = append(bwLines, "Bandwidth policy: unavailable")
	}

	var curUp, curDown uint64
	if len(m.uploadHistory) > 0 {
		curUp = m.uploadHistory[len(m.uploadHistory)-1]
	}
	if len(m.downloadHistory) > 0 {
		curDown = m.downloadHistory[len(m.downloadHistory)-1]
	}
	bwLines = append(bwLines,
		fmt.Sprintf("UP   %10s/s  %s  [%s]", formatBytes(curUp), renderASCIIBar(curUp, maxOf(m.uploadHistory), 16), renderASCIISparkline(m.uploadHistory)),
		fmt.Sprintf("DOWN %10s/s  %s  [%s]", formatBytes(curDown), renderASCIIBar(curDown, maxOf(m.downloadHistory), 16), renderASCIISparkline(m.downloadHistory)),
	)

	var swLines []string
	swLines = append(swLines, fmt.Sprintf("%-14s %-12s %-10s %-7s %-6s %-8s %-12s %-12s %s",
		"GROUP", "INFO_HASH", "VISIBILITY", "PLANE", "PEERS", "PROGR", "UP/s", "DOWN/s", "BOTTLENECK"))
	if m.diag != nil && len(m.diag.GetActiveSwarms()) > 0 {
		for _, sw := range m.diag.GetActiveSwarms() {
			pct := 0.0
			if sw.GetTotalBytes() > 0 {
				pct = float64(sw.GetCompletedBytes()) * 100.0 / float64(sw.GetTotalBytes())
			}
			swLines = append(swLines, fmt.Sprintf("%-14s %-12s %-10s %-7s %2d/%-3d %6.1f%% %-12s %-12s %s",
				shortID(sw.GetGroupId(), 14),
				shortID(sw.GetInfoHashV2Hex(), 12),
				shortVisibility(sw.GetSwarmVisibility()),
				sw.GetClientPlane(),
				sw.GetConnectedSeeders(),
				sw.GetActivePeers(),
				pct,
				formatBytes(sw.GetUploadRateBps()),
				formatBytes(sw.GetDownloadRateBps()),
				sw.GetBottleneck(),
			))
		}
	} else {
		swLines = append(swLines, "  (no active swarms)")
	}

	return sectionStyle.Render("Bandwidth Governance & Live Throughput\n"+strings.Join(bwLines, "\n")) + "\n" +
		sectionStyle.Render("Active Swarms\n"+strings.Join(swLines, "\n"))
}

func (m Model) renderGroupsTab() string {
	var grpLines []string
	grpLines = append(grpLines, fmt.Sprintf("  %-18s %-10s %-5s %-7s %-7s %-10s %s",
		"NAME", "TIER", "EPOCH", "MEMBERS", "BRIDGE", "POOL_CAP", "GROUP_ID"))

	if len(m.groups) == 0 {
		grpLines = append(grpLines, "  (no joined groups)")
	} else {
		for i, g := range m.groups {
			cursor := " "
			if i == m.selectedGroup {
				cursor = ">"
			}
			grpLines = append(grpLines, fmt.Sprintf("%s %-18s %-10s %-5d %-7d %-7t %-10s %s",
				cursor,
				shortID(g.GetName(), 18),
				shortTier(g.GetTier()),
				g.GetKeyEpoch(),
				g.GetMemberCount(),
				g.GetAllowPublicSwarmBridge(),
				formatBytes(g.GetLocalPoolCapBytes()),
				shortID(g.GetGroupId(), 16),
			))
		}
	}

	var detailLines []string
	if len(m.groups) > 0 && m.selectedGroup < len(m.groups) {
		sel := m.groups[m.selectedGroup]
		det := m.groupDetails[sel.GetGroupId()]
		detailLines = append(detailLines, fmt.Sprintf("Selected Group: %s (%s)", sel.GetName(), shortID(sel.GetGroupId(), 18)))
		if cs := det.Contract; cs != nil {
			c := cs.GetContract()
			var bridge bool
			var red uint32
			ratioPol := "NONE"
			if c != nil {
				bridge = c.GetAllowPublicSwarmBridge()
				red = c.GetTargetRedundancyFactor()
				ratioPol = c.GetRatioPolicy().String()
			}
			detailLines = append(detailLines,
				fmt.Sprintf("Contract: allow_public_swarm_bridge=%t   redundancy=%d   ratio_policy=%s", bridge, red, ratioPol),
				fmt.Sprintf("Collective Pool: %s / %s  %s  (leases=%d)",
					formatBytes(cs.GetPoolUsedBytes()),
					formatBytes(cs.GetLocalPoolCapBytes()),
					renderASCIIBar(cs.GetPoolUsedBytes(), cs.GetLocalPoolCapBytes(), 20),
					cs.GetLeaseCount(),
				),
			)
		} else {
			detailLines = append(detailLines, "Contract & Pool status: unavailable")
		}

		detailLines = append(detailLines, "Peer Accounting:")
		if len(det.Accounting) == 0 {
			detailLines = append(detailLines, "  (no peer_accounting records)")
		} else {
			detailLines = append(detailLines, fmt.Sprintf("  %-16s %-10s %-10s %-10s %-8s %-7s %s",
				"USER_ID", "UPLOADED", "DOWNLOADED", "GB_HOURS", "RATIO", "AUDITS", "ALLOWED"))
			for _, a := range det.Accounting {
				ratioStr := "inf"
				if a.GetEffectiveRatio() >= 0 {
					ratioStr = fmt.Sprintf("%.2f", a.GetEffectiveRatio())
				}
				detailLines = append(detailLines, fmt.Sprintf("  %-16s %-10s %-10s %-10.3f %-8s %-7d %t",
					shortID(a.GetUserId(), 16),
					formatBytes(a.GetBytesUploaded()),
					formatBytes(a.GetBytesDownloaded()),
					a.GetGbHoursSeeded(),
					ratioStr,
					a.GetMissedAudits(),
					a.GetDownloadAllowed(),
				))
			}
		}
	} else {
		detailLines = append(detailLines, "Select a group to inspect contract health, pool usage, and peer_accounting.")
	}

	return sectionStyle.Render("Joined Groups\n"+strings.Join(grpLines, "\n")) + "\n" +
		sectionStyle.Render("Contract, Collective Pool & Accounting\n"+strings.Join(detailLines, "\n"))
}

func (m Model) renderEventsTab() string {
	var sessLines []string
	if len(m.sessions) == 0 {
		sessLines = append(sessLines, "  (no active group Listening Parties)")
	} else {
		sessLines = append(sessLines, fmt.Sprintf("%-14s %-14s %-6s %-8s %-10s %-6s %-6s %s",
			"GROUP", "HOST", "VER", "STATE", "POS_MS", "QUEUE", "PEERS", "ACTIVE_TRACK"))
		for _, s := range m.sessions {
			playStr := "PAUSED"
			if s.GetIsPlaying() {
				playStr = "PLAYING"
			}
			track := "(none)"
			if t := s.GetActiveTrack(); t != nil && t.GetTitle() != "" {
				track = t.GetTitle()
				if t.GetArtist() != "" {
					track = t.GetArtist() + " - " + track
				}
			}
			sessLines = append(sessLines, fmt.Sprintf("%-14s %-14s %-6d %-8s %-10d %-6d %-6d %s",
				shortID(s.GetGroupId(), 14),
				shortID(s.GetHostPeerId(), 14),
				s.GetVersion(),
				playStr,
				s.GetReferencePosMs(),
				len(s.GetQueue()),
				len(s.GetParticipants()),
				track,
			))
		}
	}

	var evLines []string
	if len(m.events) == 0 {
		evLines = append(evLines, "  (waiting for live WatchEvents stream...)")
	} else {
		start := 0
		if len(m.events) > 12 {
			start = len(m.events) - 12
		}
		for _, e := range m.events[start:] {
			evLines = append(evLines, fmt.Sprintf("[%s] %-15s group=%-12s %s",
				formatUnixTime(e.Timestamp), e.Kind, e.GroupID, e.Summary))
		}
	}

	return sectionStyle.Render("Active Group Listening Parties\n"+strings.Join(sessLines, "\n")) + "\n" +
		sectionStyle.Render("Live WatchEvents Tail\n"+strings.Join(evLines, "\n"))
}

// renderASCIISparkline renders a pure-ASCII sparkline over samples (works cleanly on any SSH terminal).
func renderASCIISparkline(samples []uint64) string {
	if len(samples) == 0 {
		return "(no samples)"
	}
	const levels = "._-:=+*#"
	peak := maxOf(samples)
	var b strings.Builder
	b.Grow(len(samples))
	for _, s := range samples {
		if peak == 0 || s == 0 {
			b.WriteByte(levels[0])
			continue
		}
		idx := int((s * uint64(len(levels)-1)) / peak)
		if idx >= len(levels) {
			idx = len(levels) - 1
		}
		b.WriteByte(levels[idx])
	}
	return b.String()
}

// renderASCIIBar renders a bounded ASCII progress/throughput bar [######..........].
func renderASCIIBar(val, maxVal uint64, width int) string {
	if width <= 0 {
		width = 16
	}
	filled := 0
	if maxVal > 0 && val > 0 {
		filled = int((val * uint64(width)) / maxVal)
		if filled > width {
			filled = width
		}
		if filled == 0 {
			filled = 1
		}
	}
	return "[" + strings.Repeat("#", filled) + strings.Repeat(".", width-filled) + "]"
}

func maxOf(samples []uint64) uint64 {
	var m uint64
	for _, s := range samples {
		if s > m {
			m = s
		}
	}
	return m
}

func shortID(s string, maxLen int) string {
	if len(s) <= maxLen || maxLen <= 3 {
		return s
	}
	return s[:maxLen-1] + "~"
}

func shortTier(t pbv1.GroupTier) string {
	return strings.TrimPrefix(t.String(), "GROUP_TIER_")
}

func shortVisibility(v pbv1.SwarmVisibility) string {
	switch v {
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_ISOLATED:
		return "ISOLATED"
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_HYBRID_RECIPROCAL:
		return "HYBRID"
	case pbv1.SwarmVisibility_SWARM_VISIBILITY_PUBLIC_OPEN:
		return "PUBLIC"
	default:
		return "UNSPEC"
	}
}

func formatCap(bps uint64) string {
	if bps == 0 {
		return "unlimited"
	}
	return formatBytes(bps)
}

func formatBytes(b uint64) string {
	const (
		kib = 1024
		mib = 1024 * kib
		gib = 1024 * mib
	)
	switch {
	case b >= gib:
		return fmt.Sprintf("%.2fGiB", float64(b)/float64(gib))
	case b >= mib:
		return fmt.Sprintf("%.2fMiB", float64(b)/float64(mib))
	case b >= kib:
		return fmt.Sprintf("%.1fKiB", float64(b)/float64(kib))
	default:
		return fmt.Sprintf("%dB", b)
	}
}

func formatUnixTime(ts int64) string {
	if ts <= 0 {
		return "never"
	}
	return time.Unix(ts, 0).UTC().Format("15:04:05")
}
