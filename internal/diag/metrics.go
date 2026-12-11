package diag

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
	ppnet "github.com/peerpolis/peerpolis/internal/network"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	defaultMetricsShutdownTimeout = 5 * time.Second
	prometheusContentType         = "text/plain; version=0.0.4; charset=utf-8"
)

// MetricsRenderer produces Prometheus text exposition payload lines for GET /metrics.
type MetricsRenderer func(ctx context.Context) (string, error)

// MetricsConfig configures the optional loopback-only Prometheus /metrics HTTP server.
type MetricsConfig struct {
	ListenAddr      string
	Renderer        MetricsRenderer
	ShutdownTimeout time.Duration
	Logger          *slog.Logger
}

// MetricsServer exposes a pure-Go (CGO_ENABLED=0) Prometheus text exposition endpoint
// strictly bound to loopback (127.0.0.1, ::1, or localhost).
type MetricsServer struct {
	renderer        MetricsRenderer
	server          *http.Server
	listener        net.Listener
	shutdownTimeout time.Duration
	logger          *slog.Logger
}

// ValidateLoopbackAddr strictly enforces loopback-only binding for /metrics
// (127.0.0.1, ::1, or localhost only; rejects wildcard and non-loopback addresses).
func ValidateLoopbackAddr(addr string) error {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return errors.New("empty listen address")
	}
	host, _, err := net.SplitHostPort(trimmed)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if host == "" {
		return fmt.Errorf("non-loopback wildcard listen address %q is forbidden (must bind to 127.0.0.1, ::1, or localhost)", addr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("non-loopback listen address %q is forbidden (must bind to 127.0.0.1, ::1, or localhost)", addr)
	}
	return nil
}

// NewMetricsServer validates loopback binding, binds the TCP listener, and initializes /metrics and /healthz.
func NewMetricsServer(cfg MetricsConfig) (*MetricsServer, error) {
	if cfg.Renderer == nil {
		return nil, errors.New("new metrics server: renderer is required")
	}
	if err := ValidateLoopbackAddr(cfg.ListenAddr); err != nil {
		return nil, fmt.Errorf("new metrics server: %w", err)
	}

	lis, err := net.Listen("tcp", strings.TrimSpace(cfg.ListenAddr))
	if err != nil {
		return nil, fmt.Errorf("listen metrics %q: %w", cfg.ListenAddr, err)
	}

	shutdownTimeout := cfg.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultMetricsShutdownTimeout
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	s := &MetricsServer{
		renderer:        cfg.Renderer,
		listener:        lis,
		shutdownTimeout: shutdownTimeout,
		logger:          logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/healthz", s.handleHealthz)

	s.server = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s, nil
}

// Addr returns the bound loopback TCP address (e.g. 127.0.0.1:41234).
func (s *MetricsServer) Addr() string {
	if s == nil || s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// URL returns the full loopback metrics URL (e.g. http://127.0.0.1:41234/metrics).
func (s *MetricsServer) URL() string {
	if a := s.Addr(); a != "" {
		return "http://" + a + "/metrics"
	}
	return ""
}

// Serve serves HTTP requests until ctx is canceled, then shuts down gracefully.
func (s *MetricsServer) Serve(ctx context.Context) error {
	s.server.BaseContext = func(net.Listener) context.Context {
		return ctx
	}
	errCh := make(chan error, 1)
	go func() {
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
		defer cancel()
		return s.Shutdown(shutCtx)
	case err := <-errCh:
		return err
	}
}

// Shutdown gracefully drains active HTTP scrapes within ctx, falling back to Close on timeout.
func (s *MetricsServer) Shutdown(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}
	err := s.server.Shutdown(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		_ = s.server.Close()
		return nil
	}
	return err
}

func (s *MetricsServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := s.renderer(r.Context())
	if err != nil {
		s.logger.Warn("render prometheus metrics failed", "err", err)
		http.Error(w, "failed to render metrics", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", prometheusContentType)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = w.Write([]byte(body))
	}
}

func (s *MetricsServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = w.Write([]byte("ok\n"))
	}
}

// RenderNodeMetrics renders a DiagnosticsSnapshot in Prometheus text exposition format 0.0.4.
func RenderNodeMetrics(snap *DiagnosticsSnapshot) string {
	if snap == nil {
		snap = &DiagnosticsSnapshot{}
	}
	var b strings.Builder

	reachStates := []struct {
		label string
		val   pbv1.NATReachability
	}{
		{"unknown", pbv1.NATReachability_NAT_REACHABILITY_UNKNOWN},
		{"public", pbv1.NATReachability_NAT_REACHABILITY_PUBLIC},
		{"private", pbv1.NATReachability_NAT_REACHABILITY_PRIVATE},
		{"relayed", pbv1.NATReachability_NAT_REACHABILITY_RELAYED},
	}
	portMappingStates := []struct {
		label string
		val   pbv1.PortMappingState
	}{
		{"unknown", pbv1.PortMappingState_PORT_MAPPING_STATE_UNKNOWN},
		{"disabled", pbv1.PortMappingState_PORT_MAPPING_STATE_DISABLED},
		{"discovering", pbv1.PortMappingState_PORT_MAPPING_STATE_DISCOVERING},
		{"active", pbv1.PortMappingState_PORT_MAPPING_STATE_ACTIVE},
		{"partial", pbv1.PortMappingState_PORT_MAPPING_STATE_PARTIAL},
		{"unavailable", pbv1.PortMappingState_PORT_MAPPING_STATE_UNAVAILABLE},
		{"error", pbv1.PortMappingState_PORT_MAPPING_STATE_ERROR},
	}
	internetReachabilityStates := []struct {
		label string
		val   pbv1.InternetReachability
	}{
		{"unknown", pbv1.InternetReachability_INTERNET_REACHABILITY_UNKNOWN},
		{"mapped_unverified", pbv1.InternetReachability_INTERNET_REACHABILITY_MAPPED_UNVERIFIED},
		{"reachable_direct", pbv1.InternetReachability_INTERNET_REACHABILITY_REACHABLE_DIRECT},
		{"relayed_only", pbv1.InternetReachability_INTERNET_REACHABILITY_RELAYED_ONLY},
		{"cgnat_suspected", pbv1.InternetReachability_INTERNET_REACHABILITY_CGNAT_SUSPECTED},
	}
	b.WriteString("# HELP peerpolis_nat_reachability Current NAT reachability state (1 for active state).\n")
	b.WriteString("# TYPE peerpolis_nat_reachability gauge\n")
	for _, st := range reachStates {
		v := 0
		if snap.NATReachability == st.val {
			v = 1
		}
		fmt.Fprintf(&b, "peerpolis_nat_reachability{state=%q} %d\n", st.label, v)
	}

	b.WriteString("# HELP peerpolis_port_mapping_state Current port-mapping supervisor state (1 for active state).\n")
	b.WriteString("# TYPE peerpolis_port_mapping_state gauge\n")
	for _, st := range portMappingStates {
		v := 0
		if snap.PortMapping != nil && snap.PortMapping.GetState() == st.val {
			v = 1
		}
		fmt.Fprintf(&b, "peerpolis_port_mapping_state{state=%q} %d\n", st.label, v)
	}

	activeMappings := 0
	for _, m := range snap.PortMapping.GetMappings() {
		if m.GetState() == pbv1.PortMappingEntryState_PORT_MAPPING_ENTRY_STATE_ACTIVE {
			activeMappings++
		}
	}
	b.WriteString("# HELP peerpolis_port_mapping_active_mappings Number of active port mappings.\n")
	b.WriteString("# TYPE peerpolis_port_mapping_active_mappings gauge\n")
	fmt.Fprintf(&b, "peerpolis_port_mapping_active_mappings %d\n", activeMappings)

	b.WriteString("# HELP peerpolis_port_mapping_failures_total Total port-mapping failures since start.\n")
	b.WriteString("# TYPE peerpolis_port_mapping_failures_total counter\n")
	fmt.Fprintf(&b, "peerpolis_port_mapping_failures_total %d\n", snap.PortMapping.GetFailuresTotal())

	b.WriteString("# HELP peerpolis_internet_reachable Conservative direct inbound reachability verdict (1 = AutoNAT-confirmed).\n")
	b.WriteString("# TYPE peerpolis_internet_reachable gauge\n")
	v := 0
	if snap.InternetReachable {
		v = 1
	}
	fmt.Fprintf(&b, "peerpolis_internet_reachable %d\n", v)

	b.WriteString("# HELP peerpolis_internet_reachability Current internet reachability verdict (1 for active verdict).\n")
	b.WriteString("# TYPE peerpolis_internet_reachability gauge\n")
	for _, rv := range internetReachabilityStates {
		v := 0
		if snap.InternetReachability == rv.val {
			v = 1
		}
		fmt.Fprintf(&b, "peerpolis_internet_reachability{verdict=%q} %d\n", rv.label, v)
	}

	renderReachabilityProbeMetrics(&b, snap)

	b.WriteString("# HELP peerpolis_active_relays Number of active Circuit Relay v2 addresses.\n")
	b.WriteString("# TYPE peerpolis_active_relays gauge\n")
	fmt.Fprintf(&b, "peerpolis_active_relays %d\n", len(snap.ActiveRelayAddrs))

	b.WriteString("# HELP peerpolis_dcutr_upgrades_total Total successful DCUtR direct connection upgrades.\n")
	b.WriteString("# TYPE peerpolis_dcutr_upgrades_total counter\n")
	fmt.Fprintf(&b, "peerpolis_dcutr_upgrades_total %d\n", snap.DCUtRUpgradesTotal)

	b.WriteString("# HELP peerpolis_dht_routing_table_size Current Kademlia DHT routing table peer count.\n")
	b.WriteString("# TYPE peerpolis_dht_routing_table_size gauge\n")
	fmt.Fprintf(&b, "peerpolis_dht_routing_table_size %d\n", snap.DHTRoutingTableSize)

	b.WriteString("# HELP peerpolis_dht_avg_lookup_ms Rolling average Kademlia DHT lookup latency in milliseconds.\n")
	b.WriteString("# TYPE peerpolis_dht_avg_lookup_ms gauge\n")
	fmt.Fprintf(&b, "peerpolis_dht_avg_lookup_ms %.6g\n", snap.DHTAvgLookupMS)

	b.WriteString("# HELP peerpolis_ultrapeer_hit_rate Federated Ultrapeer search hit rate in [0, 1].\n")
	b.WriteString("# TYPE peerpolis_ultrapeer_hit_rate gauge\n")
	fmt.Fprintf(&b, "peerpolis_ultrapeer_hit_rate %.6g\n", snap.UltrapeerHitRate)

	var effUp, effDown uint64
	if snap.BandwidthPolicy != nil {
		effUp = snap.BandwidthPolicy.EffectiveUploadBps
		effDown = snap.BandwidthPolicy.EffectiveDownloadBps
	}
	b.WriteString("# HELP peerpolis_bandwidth_cap_upload_bps Active upload bandwidth cap in bytes/sec (0 = unlimited).\n")
	b.WriteString("# TYPE peerpolis_bandwidth_cap_upload_bps gauge\n")
	fmt.Fprintf(&b, "peerpolis_bandwidth_cap_upload_bps %d\n", effUp)

	b.WriteString("# HELP peerpolis_bandwidth_cap_download_bps Active download bandwidth cap in bytes/sec (0 = unlimited).\n")
	b.WriteString("# TYPE peerpolis_bandwidth_cap_download_bps gauge\n")
	fmt.Fprintf(&b, "peerpolis_bandwidth_cap_download_bps %d\n", effDown)

	b.WriteString("# HELP peerpolis_storage_stream_cache_bytes Current disk usage of storage/stream_cache/ in bytes (allocated, so sparse Debrid spill files are not inflated).\n")
	b.WriteString("# TYPE peerpolis_storage_stream_cache_bytes gauge\n")
	fmt.Fprintf(&b, "peerpolis_storage_stream_cache_bytes %d\n", snap.StreamCacheBytes)

	b.WriteString("# HELP peerpolis_storage_debrid_spill_bytes Allocated bytes of Debrid per-torrent sparse spill files (subset of stream_cache_bytes).\n")
	b.WriteString("# TYPE peerpolis_storage_debrid_spill_bytes gauge\n")
	fmt.Fprintf(&b, "peerpolis_storage_debrid_spill_bytes %d\n", snap.DebridSpillBytes)

	b.WriteString("# HELP peerpolis_storage_group_pool_bytes Current disk usage of storage/group_pool/ in bytes.\n")
	b.WriteString("# TYPE peerpolis_storage_group_pool_bytes gauge\n")
	fmt.Fprintf(&b, "peerpolis_storage_group_pool_bytes %d\n", snap.GroupPoolBytes)

	b.WriteString("# HELP peerpolis_storage_gc_last_timestamp_seconds Unix timestamp of last storage GC run.\n")
	b.WriteString("# TYPE peerpolis_storage_gc_last_timestamp_seconds gauge\n")
	fmt.Fprintf(&b, "peerpolis_storage_gc_last_timestamp_seconds %d\n", snap.LastGCAt)

	b.WriteString("# HELP peerpolis_storage_gc_last_reclaimed_bytes Bytes reclaimed during the last storage GC run.\n")
	b.WriteString("# TYPE peerpolis_storage_gc_last_reclaimed_bytes gauge\n")
	fmt.Fprintf(&b, "peerpolis_storage_gc_last_reclaimed_bytes %d\n", snap.LastGCReclaimedBytes)

	b.WriteString("# HELP peerpolis_storage_audit_last_timestamp_seconds Unix timestamp of last integrity audit run.\n")
	b.WriteString("# TYPE peerpolis_storage_audit_last_timestamp_seconds gauge\n")
	fmt.Fprintf(&b, "peerpolis_storage_audit_last_timestamp_seconds %d\n", snap.LastAuditAt)

	b.WriteString("# HELP peerpolis_storage_audit_last_corrupted_chunks Corrupted chunks detected in the last integrity audit.\n")
	b.WriteString("# TYPE peerpolis_storage_audit_last_corrupted_chunks gauge\n")
	fmt.Fprintf(&b, "peerpolis_storage_audit_last_corrupted_chunks %d\n", snap.LastAuditCorruptedChunks)

	b.WriteString("# HELP peerpolis_storage_audit_last_repaired_chunks Corrupted chunks self-healed in the last integrity audit.\n")
	b.WriteString("# TYPE peerpolis_storage_audit_last_repaired_chunks gauge\n")
	fmt.Fprintf(&b, "peerpolis_storage_audit_last_repaired_chunks %d\n", snap.LastAuditRepairedChunks)

	b.WriteString("# HELP peerpolis_library_audit_last_timestamp_seconds Unix timestamp of the last staging/temporary-file audit run.\n")
	b.WriteString("# TYPE peerpolis_library_audit_last_timestamp_seconds gauge\n")
	fmt.Fprintf(&b, "peerpolis_library_audit_last_timestamp_seconds %d\n", snap.LibraryAuditAt)

	b.WriteString("# HELP peerpolis_library_audit_orphan_files Orphaned staging temporaries found by the last audit.\n")
	b.WriteString("# TYPE peerpolis_library_audit_orphan_files gauge\n")
	fmt.Fprintf(&b, "peerpolis_library_audit_orphan_files %d\n", snap.LibraryAuditOrphanFiles)

	b.WriteString("# HELP peerpolis_library_audit_orphan_bytes Bytes occupied by orphaned staging temporaries found by the last audit.\n")
	b.WriteString("# TYPE peerpolis_library_audit_orphan_bytes gauge\n")
	fmt.Fprintf(&b, "peerpolis_library_audit_orphan_bytes %d\n", snap.LibraryAuditOrphanBytes)

	var privSwarms, pubSwarms int
	var totalUpBytes, totalDownBytes uint64
	for _, sw := range snap.ActiveSwarms {
		if sw.GetClientPlane() == "private" {
			privSwarms++
		} else {
			pubSwarms++
		}
		totalUpBytes += sw.GetBytesUploaded()
		totalDownBytes += sw.GetBytesDownloaded()
	}

	b.WriteString("# HELP peerpolis_active_swarms Active BitTorrent v2 swarms grouped by data plane.\n")
	b.WriteString("# TYPE peerpolis_active_swarms gauge\n")
	fmt.Fprintf(&b, "peerpolis_active_swarms{plane=\"private\"} %d\n", privSwarms)
	fmt.Fprintf(&b, "peerpolis_active_swarms{plane=\"public\"} %d\n", pubSwarms)

	b.WriteString("# HELP peerpolis_swarm_upload_bytes_total Cumulative data bytes uploaded across active swarms.\n")
	b.WriteString("# TYPE peerpolis_swarm_upload_bytes_total counter\n")
	fmt.Fprintf(&b, "peerpolis_swarm_upload_bytes_total %d\n", totalUpBytes)

	b.WriteString("# HELP peerpolis_swarm_download_bytes_total Cumulative data bytes downloaded across active swarms.\n")
	b.WriteString("# TYPE peerpolis_swarm_download_bytes_total counter\n")
	fmt.Fprintf(&b, "peerpolis_swarm_download_bytes_total %d\n", totalDownBytes)

	// Milestone 17 connection/tracker telemetry. Label cardinality is bounded to low-entropy
	// dimensions: never peer_id, tracker_host, info_hash, or group_id.
	type connLabelKey struct {
		direction string
		transport string
		relayed   bool
	}
	connCounts := make(map[connLabelKey]uint32)
	protocolCounts := make(map[string]uint32)
	for _, conn := range snap.Connections {
		direction := strings.ToLower(strings.TrimSpace(conn.Direction))
		if direction == "" {
			direction = "unspecified"
		}
		transport := strings.ToLower(strings.TrimSpace(conn.Transport))
		if transport == "" {
			transport = "unspecified"
		}
		connCounts[connLabelKey{direction: direction, transport: transport, relayed: conn.Relayed}]++
		for _, protocolID := range conn.Protocols {
			protocolID = strings.TrimSpace(protocolID)
			if protocolID == "" {
				continue
			}
			protocolCounts[protocolID]++
		}
	}

	b.WriteString("# HELP peerpolis_libp2p_connections Live libp2p connections grouped by direction, transport, and relay use.\n")
	b.WriteString("# TYPE peerpolis_libp2p_connections gauge\n")
	connKeys := make([]connLabelKey, 0, len(connCounts))
	for key := range connCounts {
		connKeys = append(connKeys, key)
	}
	sort.Slice(connKeys, func(i, j int) bool {
		if connKeys[i].direction != connKeys[j].direction {
			return connKeys[i].direction < connKeys[j].direction
		}
		if connKeys[i].transport != connKeys[j].transport {
			return connKeys[i].transport < connKeys[j].transport
		}
		return !connKeys[i].relayed && connKeys[j].relayed
	})
	for _, key := range connKeys {
		fmt.Fprintf(&b, "peerpolis_libp2p_connections{direction=%q,transport=%q,relayed=%q} %d\n",
			key.direction, key.transport, strconv.FormatBool(key.relayed), connCounts[key])
	}

	b.WriteString("# HELP peerpolis_libp2p_streams Live libp2p connections carrying each open-stream protocol.\n")
	b.WriteString("# TYPE peerpolis_libp2p_streams gauge\n")
	protocols := make([]string, 0, len(protocolCounts))
	for protocolID := range protocolCounts {
		protocols = append(protocols, protocolID)
	}
	sort.Strings(protocols)
	for _, protocolID := range protocols {
		fmt.Fprintf(&b, "peerpolis_libp2p_streams{protocol=%q} %d\n", protocolID, protocolCounts[protocolID])
	}

	b.WriteString("# HELP peerpolis_libp2p_bytes_total Cumulative libp2p transport bytes across the connection inventory.\n")
	b.WriteString("# TYPE peerpolis_libp2p_bytes_total counter\n")
	fmt.Fprintf(&b, "peerpolis_libp2p_bytes_total{direction=%q} %d\n", "in", snap.ConnectionSummary.GetBytesInTotal())
	fmt.Fprintf(&b, "peerpolis_libp2p_bytes_total{direction=%q} %d\n", "out", snap.ConnectionSummary.GetBytesOutTotal())

	b.WriteString("# HELP peerpolis_trackers Configured external-swarm trackers grouped by sanitized state.\n")
	b.WriteString("# TYPE peerpolis_trackers gauge\n")
	trackerStateCounts := make(map[string]uint32, len(snap.TrackerStates))
	for _, counter := range snap.TrackerStates {
		state := strings.ToLower(strings.TrimSpace(counter.State))
		if state == "" {
			continue
		}
		trackerStateCounts[state] += counter.Count
	}
	for _, state := range []string{"active", "idle", "error", "disabled"} {
		if count, ok := trackerStateCounts[state]; ok {
			fmt.Fprintf(&b, "peerpolis_trackers{state=%q} %d\n", state, count)
		}
	}

	seedboxVal := 0
	if snap.HeadlessSeedbox {
		seedboxVal = 1
	}
	b.WriteString("# HELP peerpolis_headless_seedbox Whether the node is running in headless seedbox mode.\n")
	b.WriteString("# TYPE peerpolis_headless_seedbox gauge\n")
	fmt.Fprintf(&b, "peerpolis_headless_seedbox %d\n", seedboxVal)

	renderLibraryPromotionMetrics(&b, snap.LibraryPromotion)
	renderYouTubeMetrics(&b, snap.YouTube)
	renderNetworkControlMetrics(&b, snap)
	renderMediaServerMetrics(&b, snap.MediaServer)
	renderRemoteControlMetrics(&b, snap.RemoteControl)

	return b.String()
}

// renderRemoteControlMetrics renders the Core M35 remote-control families. No
// label ever carries a token, ticket, item id, IP or filesystem path.
func renderRemoteControlMetrics(b *strings.Builder, rc *RemoteControlTelemetrySnapshot) {
	up := 0
	if rc != nil && rc.Enabled {
		up = 1
	}
	b.WriteString("# HELP peerpolis_remote_control_up Whether the opt-in remote-control console is listening (1) or not (0).\n")
	b.WriteString("# TYPE peerpolis_remote_control_up gauge\n")
	fmt.Fprintf(b, "peerpolis_remote_control_up %d\n", up)

	writeGauge := func(name, help string, value uint64) {
		fmt.Fprintf(b, "# HELP %s %s\n", name, help)
		fmt.Fprintf(b, "# TYPE %s gauge\n", name)
		fmt.Fprintf(b, "%s %d\n", name, value)
	}
	writeCounter := func(name, help string, value uint64) {
		fmt.Fprintf(b, "# HELP %s %s\n", name, help)
		fmt.Fprintf(b, "# TYPE %s counter\n", name)
		fmt.Fprintf(b, "%s %d\n", name, value)
	}

	var tokensActive, activeStreams, auditRows uint64
	var requests, authFailures, rateLimited, tickets uint64
	var playersOnline, queueDepth, playerCommands, playerRejected, playerExpired uint64
	if rc != nil {
		tokensActive = uint64(rc.TokensActive)
		activeStreams = uint64(rc.ActiveStreams)
		auditRows = uint64(rc.AuditRows)
		requests = rc.RequestsTotal
		authFailures = rc.AuthFailuresTotal
		rateLimited = rc.RateLimitedTotal
		tickets = rc.TicketMintsTotal
		playersOnline = uint64(rc.PlayersOnline)
		queueDepth = uint64(rc.PlayerQueueDepth)
		playerCommands = rc.PlayerCommandsTotal
		playerRejected = rc.PlayerCommandsRejected
		playerExpired = rc.PlayerCommandsExpired
	}
	writeGauge("peerpolis_remote_tokens_active", "Usable remote-control tokens.", tokensActive)
	writeGauge("peerpolis_remote_active_streams", "Audio streams currently served by the console.", activeStreams)
	writeGauge("peerpolis_remote_audit_rows", "Retained remote-control audit rows.", auditRows)
	writeCounter("peerpolis_remote_requests_total", "Remote-control requests by face.", requests)
	writeCounter("peerpolis_remote_auth_failures_total", "Rejected remote-control authentication attempts.", authFailures)
	writeCounter("peerpolis_remote_rate_limited_total", "Remote-control requests refused by a rate limit.", rateLimited)
	writeCounter("peerpolis_remote_ticket_mints_total", "Short-lived stream tickets minted.", tickets)
	writeGauge("peerpolis_remote_players_online", "Connected remote players registered with the console.", playersOnline)
	writeGauge("peerpolis_remote_player_queue_depth", "Queued remote player commands waiting for a reconnect.", queueDepth)
	writeCounter("peerpolis_remote_player_commands_total", "Remote player commands accepted for delivery.", playerCommands)
	writeCounter("peerpolis_remote_player_commands_rejected_total", "Remote player commands refused or rejected.", playerRejected)
	writeCounter("peerpolis_remote_player_commands_expired_total", "Remote player commands dropped by their TTL.", playerExpired)
}

// renderMediaServerMetrics renders the Core M34 media-server families. No label
// ever carries an item id, filename, IP or filesystem path.
func renderMediaServerMetrics(b *strings.Builder, ms *MediaServerTelemetrySnapshot) {
	up := 0
	if ms != nil && ms.Enabled {
		up = 1
	}
	b.WriteString("# HELP peerpolis_mediaserver_up Whether the opt-in media server is listening (1) or not (0).\n")
	b.WriteString("# TYPE peerpolis_mediaserver_up gauge\n")
	fmt.Fprintf(b, "peerpolis_mediaserver_up %d\n", up)

	b.WriteString("# HELP peerpolis_mediaserver_active_streams Media streams currently being served.\n")
	b.WriteString("# TYPE peerpolis_mediaserver_active_streams gauge\n")
	active := uint32(0)
	if ms != nil {
		active = ms.ActiveStreams
	}
	fmt.Fprintf(b, "peerpolis_mediaserver_active_streams %d\n", active)

	b.WriteString("# HELP peerpolis_mediaserver_requests_total Media-server requests by protocol face.\n")
	b.WriteString("# TYPE peerpolis_mediaserver_requests_total counter\n")
	dlna, subsonic := uint64(0), uint64(0)
	if ms != nil {
		// The aggregate is exposed; per-face split is not tracked separately yet.
		subsonic = ms.RequestsTotal
	}
	fmt.Fprintf(b, "peerpolis_mediaserver_requests_total{kind=%q} %d\n", "dlna", dlna)
	fmt.Fprintf(b, "peerpolis_mediaserver_requests_total{kind=%q} %d\n", "subsonic", subsonic)

	b.WriteString("# HELP peerpolis_mediaserver_bytes_served_total Bytes served from the library file path.\n")
	b.WriteString("# TYPE peerpolis_mediaserver_bytes_served_total counter\n")
	bytesServed := uint64(0)
	if ms != nil {
		bytesServed = ms.BytesServedTotal
	}
	fmt.Fprintf(b, "peerpolis_mediaserver_bytes_served_total{kind=%q} %d\n", "media", bytesServed)

	b.WriteString("# HELP peerpolis_mediaserver_auth_failures_total Subsonic authentication failures.\n")
	b.WriteString("# TYPE peerpolis_mediaserver_auth_failures_total counter\n")
	authFailures := uint64(0)
	if ms != nil {
		authFailures = ms.AuthFailuresTotal
	}
	fmt.Fprintf(b, "peerpolis_mediaserver_auth_failures_total{result=%q} %d\n", "failure", authFailures)

	b.WriteString("# HELP peerpolis_mediaserver_ssdp_packets_total SSDP datagrams received and sent.\n")
	b.WriteString("# TYPE peerpolis_mediaserver_ssdp_packets_total counter\n")
	ssdp := uint64(0)
	if ms != nil {
		ssdp = ms.SSDPPacketsTotal
	}
	fmt.Fprintf(b, "peerpolis_mediaserver_ssdp_packets_total{direction=%q,kind=%q} %d\n", "in", "msearch", ssdp)
}

// renderNetworkControlMetrics renders the Core M33 proxy/filter/queue/seed-goal
// counters. Every label is a fixed vocabulary: no URL, host, credential,
// info_hash or peer ID ever reaches a label value.
func renderNetworkControlMetrics(b *strings.Builder, snap *DiagnosticsSnapshot) {
	state := "unconfigured"
	if snap.NetworkStatus != nil && snap.NetworkStatus.GetProxyState() != "" {
		state = snap.NetworkStatus.GetProxyState()
	}
	b.WriteString("# HELP peerpolis_network_proxy_state Proxy health state (1 for the active state).\n")
	b.WriteString("# TYPE peerpolis_network_proxy_state gauge\n")
	for _, candidate := range []string{"unconfigured", "starting", "healthy", "degraded", "down", "bypass"} {
		value := 0
		if state == candidate {
			value = 1
		}
		fmt.Fprintf(b, "peerpolis_network_proxy_state{state=%q} %d\n", candidate, value)
	}

	status := snap.NetworkStatus
	if status == nil {
		status = &pbv1.NetworkStatus{}
	}
	b.WriteString("# HELP peerpolis_network_proxy_dials_total Proxy tunnel dials by result.\n")
	b.WriteString("# TYPE peerpolis_network_proxy_dials_total counter\n")
	okDials := uint64(0)
	if status.GetProxyDialsTotal() > status.GetProxyDialFailuresTotal() {
		okDials = status.GetProxyDialsTotal() - status.GetProxyDialFailuresTotal()
	}
	fmt.Fprintf(b, "peerpolis_network_proxy_dials_total{result=\"ok\"} %d\n", okDials)
	fmt.Fprintf(b, "peerpolis_network_proxy_dials_total{result=\"failed\"} %d\n", status.GetProxyDialFailuresTotal())
	fmt.Fprintf(b, "peerpolis_network_proxy_dials_total{result=\"refused\"} %d\n", status.GetKillSwitchBlocksTotal())

	b.WriteString("# HELP peerpolis_network_filtered_peers_total Peer connection decisions refused by direction and kind.\n")
	b.WriteString("# TYPE peerpolis_network_filtered_peers_total counter\n")
	fmt.Fprintf(b, "peerpolis_network_filtered_peers_total{direction=\"inbound\",kind=\"filter\"} %d\n", status.GetFilteredInboundTotal())
	fmt.Fprintf(b, "peerpolis_network_filtered_peers_total{direction=\"outbound\",kind=\"filter\"} %d\n", status.GetFilteredOutboundTotal())
	fmt.Fprintf(b, "peerpolis_network_filtered_peers_total{direction=\"outbound\",kind=\"kill_switch\"} %d\n", status.GetKillSwitchBlocksTotal())

	b.WriteString("# HELP peerpolis_network_open_queue_waiting Callers currently waiting for a per-swarm open slot.\n")
	b.WriteString("# TYPE peerpolis_network_open_queue_waiting gauge\n")
	fmt.Fprintf(b, "peerpolis_network_open_queue_waiting %d\n", status.GetOpenQueueWaiters())
	b.WriteString("# HELP peerpolis_network_open_queue_depth Swarms with at least one tracked open slot.\n")
	b.WriteString("# TYPE peerpolis_network_open_queue_depth gauge\n")
	fmt.Fprintf(b, "peerpolis_network_open_queue_depth %d\n", status.GetOpenQueueDepth())

	b.WriteString("# HELP peerpolis_network_seed_goal_hits_total Swarm upload pauses triggered by a seed goal.\n")
	b.WriteString("# TYPE peerpolis_network_seed_goal_hits_total counter\n")
	fmt.Fprintf(b, "peerpolis_network_seed_goal_hits_total %d\n", status.GetSeedGoalHitsTotal())
	b.WriteString("# HELP peerpolis_network_paused_swarms Swarms currently paused by a seed goal.\n")
	b.WriteString("# TYPE peerpolis_network_paused_swarms gauge\n")
	fmt.Fprintf(b, "peerpolis_network_paused_swarms %d\n", status.GetPausedSwarms())

	b.WriteString("# HELP peerpolis_network_per_transfer_enforced Whether a per-transfer speed cap is enforceable on the plane.\n")
	b.WriteString("# TYPE peerpolis_network_per_transfer_enforced gauge\n")
	privateEnforced := 1
	if snap.NetworkPolicy == nil || snap.NetworkPolicy.GetBandwidth().GetPerTransferUploadBps() == 0 && snap.NetworkPolicy.GetBandwidth().GetPerTransferDownloadBps() == 0 {
		privateEnforced = 0
	}
	publicEnforced := 0
	if status.GetPerTransferEnforcedOnPublicPlane() {
		publicEnforced = 1
	}
	fmt.Fprintf(b, "peerpolis_network_per_transfer_enforced{plane=\"private\"} %d\n", privateEnforced)
	fmt.Fprintf(b, "peerpolis_network_per_transfer_enforced{plane=\"public\"} %d\n", publicEnforced)
}

// RenderRelayMetrics renders RelayServerStats in Prometheus text exposition format 0.0.4.
func RenderRelayMetrics(st ppnet.RelayServerStats) string {
	var b strings.Builder

	b.WriteString("# HELP peerpolis_relay_connected_peers Number of peers currently connected to peerpolis-relay.\n")
	b.WriteString("# TYPE peerpolis_relay_connected_peers gauge\n")
	fmt.Fprintf(&b, "peerpolis_relay_connected_peers %d\n", st.ConnectedPeers)

	b.WriteString("# HELP peerpolis_relay_dht_routing_table_size Kademlia DHT routing table size on peerpolis-relay.\n")
	b.WriteString("# TYPE peerpolis_relay_dht_routing_table_size gauge\n")
	fmt.Fprintf(&b, "peerpolis_relay_dht_routing_table_size %d\n", st.DHTRoutingTableSize)

	b.WriteString("# HELP peerpolis_relay_reservations_active Current active Circuit Relay v2 reservations.\n")
	b.WriteString("# TYPE peerpolis_relay_reservations_active gauge\n")
	fmt.Fprintf(&b, "peerpolis_relay_reservations_active %d\n", st.ActiveReservations)

	b.WriteString("# HELP peerpolis_relay_reservations_total Total Circuit Relay v2 reservations granted.\n")
	b.WriteString("# TYPE peerpolis_relay_reservations_total counter\n")
	fmt.Fprintf(&b, "peerpolis_relay_reservations_total %d\n", st.TotalReservations)

	b.WriteString("# HELP peerpolis_relay_reservations_rejected_total Total Circuit Relay v2 reservations rejected.\n")
	b.WriteString("# TYPE peerpolis_relay_reservations_rejected_total counter\n")
	fmt.Fprintf(&b, "peerpolis_relay_reservations_rejected_total %d\n", st.RejectedReservations)

	b.WriteString("# HELP peerpolis_relay_circuits_active Current active relayed circuits.\n")
	b.WriteString("# TYPE peerpolis_relay_circuits_active gauge\n")
	fmt.Fprintf(&b, "peerpolis_relay_circuits_active %d\n", st.ActiveCircuits)

	b.WriteString("# HELP peerpolis_relay_circuits_total Total relayed circuits opened.\n")
	b.WriteString("# TYPE peerpolis_relay_circuits_total counter\n")
	fmt.Fprintf(&b, "peerpolis_relay_circuits_total %d\n", st.TotalCircuits)

	b.WriteString("# HELP peerpolis_relay_circuits_rejected_total Total relayed circuit requests rejected.\n")
	b.WriteString("# TYPE peerpolis_relay_circuits_rejected_total counter\n")
	fmt.Fprintf(&b, "peerpolis_relay_circuits_rejected_total %d\n", st.RejectedCircuits)

	b.WriteString("# HELP peerpolis_relay_bytes_transferred_total Total bytes relayed across circuits.\n")
	b.WriteString("# TYPE peerpolis_relay_bytes_transferred_total counter\n")
	fmt.Fprintf(&b, "peerpolis_relay_bytes_transferred_total %d\n", st.BytesRelayedTotal)

	return b.String()
}

// renderReachabilityProbeMetrics renders the Milestone 16.1 bounded families.
// Labels are limited to the fixed verdict/prober vocabularies; no port, IP or
// peer labels exist.
func renderReachabilityProbeMetrics(b *strings.Builder, snap *DiagnosticsSnapshot) {
	verdicts := []string{
		"open", "closed", "cgnat", "timeout", "no_peer", "cooldown", "disabled", "no_mapping", "unsupported",
	}
	b.WriteString("# HELP peerpolis_port_reachability_test_total Port reachability self-test results by verdict.\n")
	b.WriteString("# TYPE peerpolis_port_reachability_test_total counter\n")
	for _, verdict := range verdicts {
		fmt.Fprintf(b, "peerpolis_port_reachability_test_total{verdict=%q} %d\n", verdict, snap.ReachabilityMetrics.VerdictTotals[verdict])
	}
	lastTestAt := int64(0)
	if snap.ReachabilityTest != nil {
		lastTestAt = snap.ReachabilityTest.TestedAt.Unix()
	}
	b.WriteString("# HELP peerpolis_port_reachability_last_test_timestamp_seconds Unix time of the last executed reachability self-test (0 = never).\n")
	b.WriteString("# TYPE peerpolis_port_reachability_last_test_timestamp_seconds gauge\n")
	fmt.Fprintf(b, "peerpolis_port_reachability_last_test_timestamp_seconds %d\n", lastTestAt)

	b.WriteString("# HELP peerpolis_port_reachability_test_duration_seconds Duration of executed reachability self-tests in seconds.\n")
	b.WriteString("# TYPE peerpolis_port_reachability_test_duration_seconds histogram\n")
	cumulative := uint64(0)
	for i, bound := range ppnet.ReachabilityDurationBucketBounds {
		if i < len(snap.ReachabilityMetrics.DurationBucketCounts) {
			cumulative += snap.ReachabilityMetrics.DurationBucketCounts[i]
		}
		fmt.Fprintf(b, "peerpolis_port_reachability_test_duration_seconds_bucket{le=%q} %d\n", strconv.FormatFloat(bound, 'g', -1, 64), cumulative)
	}
	infCount := snap.ReachabilityMetrics.DurationCount
	fmt.Fprintf(b, "peerpolis_port_reachability_test_duration_seconds_bucket{le=\"+Inf\"} %d\n", infCount)
	fmt.Fprintf(b, "peerpolis_port_reachability_test_duration_seconds_sum %g\n", snap.ReachabilityMetrics.DurationSumSeconds)
	fmt.Fprintf(b, "peerpolis_port_reachability_test_duration_seconds_count %d\n", snap.ReachabilityMetrics.DurationCount)

	b.WriteString("# HELP peerpolis_port_reachability_prober_requests_total Requests served by this daemon as a reachability prober.\n")
	b.WriteString("# TYPE peerpolis_port_reachability_prober_requests_total counter\n")
	for _, result := range []string{"served", "rejected", "rate_limited"} {
		fmt.Fprintf(b, "peerpolis_port_reachability_prober_requests_total{result=%q} %d\n", result, snap.ReachabilityMetrics.ProberRequestTotals[result])
	}
}

// renderLibraryPromotionMetrics renders Milestone 19.4 library and fill-promotion
// telemetry using strictly bounded, sorted labels (no item/hash/path dimensions).
func renderLibraryPromotionMetrics(b *strings.Builder, lt *LibraryTelemetrySnapshot) {
	if lt == nil {
		return
	}
	autoPromoteVal := 0
	if lt.AutoPromote {
		autoPromoteVal = 1
	}
	b.WriteString("# HELP peerpolis_library_auto_promote Whether verified-fill auto-promotion is enabled (1 = enabled).\n")
	b.WriteString("# TYPE peerpolis_library_auto_promote gauge\n")
	fmt.Fprintf(b, "peerpolis_library_auto_promote %d\n", autoPromoteVal)

	b.WriteString("# HELP peerpolis_library_auto_cache_budget_bytes Configured unified auto_cache total budget in bytes.\n")
	b.WriteString("# TYPE peerpolis_library_auto_cache_budget_bytes gauge\n")
	fmt.Fprintf(b, "peerpolis_library_auto_cache_budget_bytes %d\n", lt.AutoPromoteMaxTotalBytes)

	b.WriteString("# HELP peerpolis_library_items Total indexed items in the unified content library.\n")
	b.WriteString("# TYPE peerpolis_library_items gauge\n")
	fmt.Fprintf(b, "peerpolis_library_items %d\n", lt.LibraryItems)

	b.WriteString("# HELP peerpolis_library_bytes Total logical content bytes in the unified content library.\n")
	b.WriteString("# TYPE peerpolis_library_bytes gauge\n")
	fmt.Fprintf(b, "peerpolis_library_bytes %d\n", lt.LibraryBytes)

	b.WriteString("# HELP peerpolis_library_auto_cache_pins Active auto_cache pins in the unified content library.\n")
	b.WriteString("# TYPE peerpolis_library_auto_cache_pins gauge\n")
	fmt.Fprintf(b, "peerpolis_library_auto_cache_pins %d\n", lt.LibraryAutoCachePins)

	b.WriteString("# HELP peerpolis_library_dedupe_hits_total Cumulative persisted library deduplication hits.\n")
	b.WriteString("# TYPE peerpolis_library_dedupe_hits_total counter\n")
	fmt.Fprintf(b, "peerpolis_library_dedupe_hits_total %d\n", lt.LibraryDedupeHits)

	b.WriteString("# HELP peerpolis_library_duplicates_prevented_bytes_total Cumulative duplicate bytes avoided in the unified library.\n")
	b.WriteString("# TYPE peerpolis_library_duplicates_prevented_bytes_total counter\n")
	fmt.Fprintf(b, "peerpolis_library_duplicates_prevented_bytes_total %d\n", lt.LibraryDuplicatesPreventedBytes)

	b.WriteString("# HELP peerpolis_library_fill_promotions_total Verified-fill promotion outcomes grouped by status.\n")
	b.WriteString("# TYPE peerpolis_library_fill_promotions_total counter\n")
	statuses := []struct {
		name  string
		count uint64
	}{
		{"imported", lt.Counters.PromotedItemsTotal},
		{"duplicate", lt.Counters.DuplicateItemsTotal},
		{"skipped", lt.Counters.SkippedItemsTotal},
		{"deferred", lt.Counters.DeferredItemsTotal},
		{"failed", lt.Counters.FailedItemsTotal},
	}
	for _, st := range statuses {
		fmt.Fprintf(b, "peerpolis_library_fill_promotions_total{status=%q} %d\n", st.name, st.count)
	}

	b.WriteString("# HELP peerpolis_library_fill_promoted_bytes_total Cumulative bytes promoted into the library from verified fills.\n")
	b.WriteString("# TYPE peerpolis_library_fill_promoted_bytes_total counter\n")
	fmt.Fprintf(b, "peerpolis_library_fill_promoted_bytes_total %d\n", lt.Counters.PromotedBytesTotal)

	b.WriteString("# HELP peerpolis_library_fill_promotion_skips_total Skipped fill promotions grouped by bounded reason.\n")
	b.WriteString("# TYPE peerpolis_library_fill_promotion_skips_total counter\n")
	for _, rc := range normalizeBoundedReasonCounts(lt.Counters.SkipsByReason, library.NormalizeSkipReason) {
		fmt.Fprintf(b, "peerpolis_library_fill_promotion_skips_total{reason=%q} %d\n", rc.Reason, rc.Count)
	}

	b.WriteString("# HELP peerpolis_library_fill_promotion_failures_total Failed fill promotions grouped by bounded reason.\n")
	b.WriteString("# TYPE peerpolis_library_fill_promotion_failures_total counter\n")
	for _, rc := range normalizeBoundedReasonCounts(lt.Counters.FailuresByReason, library.NormalizeFailureReason) {
		fmt.Fprintf(b, "peerpolis_library_fill_promotion_failures_total{reason=%q} %d\n", rc.Reason, rc.Count)
	}

	b.WriteString("# HELP peerpolis_library_preflight_dedupe_hits_total Pre-flight library dedupe hits before provider or swarm work.\n")
	b.WriteString("# TYPE peerpolis_library_preflight_dedupe_hits_total counter\n")
	fmt.Fprintf(b, "peerpolis_library_preflight_dedupe_hits_total %d\n", lt.Counters.PreflightDedupeHitsTotal)

	b.WriteString("# HELP peerpolis_library_preflight_dedupe_bytes_total Bytes avoided via pre-flight library dedupe.\n")
	b.WriteString("# TYPE peerpolis_library_preflight_dedupe_bytes_total counter\n")
	fmt.Fprintf(b, "peerpolis_library_preflight_dedupe_bytes_total %d\n", lt.Counters.PreflightDedupeBytesTotal)

	b.WriteString("# HELP peerpolis_library_auto_cache_evictions_total Auto-cache pins evicted to respect the unified library budget.\n")
	b.WriteString("# TYPE peerpolis_library_auto_cache_evictions_total counter\n")
	fmt.Fprintf(b, "peerpolis_library_auto_cache_evictions_total %d\n", lt.Counters.EvictionsTotal)

	b.WriteString("# HELP peerpolis_library_auto_cache_evicted_bytes_total Bytes reclaimed by auto_cache pin evictions.\n")
	b.WriteString("# TYPE peerpolis_library_auto_cache_evicted_bytes_total counter\n")
	fmt.Fprintf(b, "peerpolis_library_auto_cache_evicted_bytes_total %d\n", lt.Counters.EvictedBytesTotal)
}

// renderYouTubeMetrics renders Milestone 20.3 YouTube Music telemetry using
// strictly bounded labels (zero queries, URLs, or track titles).
func renderYouTubeMetrics(b *strings.Builder, yt *YouTubeTelemetrySnapshot) {
	if yt == nil {
		return
	}
	enabled := 0
	if yt.Enabled {
		enabled = 1
	}
	b.WriteString("# HELP peerpolis_youtube_enabled Whether the YouTube Music source engine is enabled (1 = enabled).\n")
	b.WriteString("# TYPE peerpolis_youtube_enabled gauge\n")
	fmt.Fprintf(b, "peerpolis_youtube_enabled %d\n", enabled)

	b.WriteString("# HELP peerpolis_youtube_active_jobs Currently running YouTube Music download jobs.\n")
	b.WriteString("# TYPE peerpolis_youtube_active_jobs gauge\n")
	fmt.Fprintf(b, "peerpolis_youtube_active_jobs %d\n", yt.ActiveJobs)

	b.WriteString("# HELP peerpolis_youtube_queued_jobs Queued YouTube Music download jobs.\n")
	b.WriteString("# TYPE peerpolis_youtube_queued_jobs gauge\n")
	fmt.Fprintf(b, "peerpolis_youtube_queued_jobs %d\n", yt.QueuedJobs)

	b.WriteString("# HELP peerpolis_youtube_searches_total Total YouTube Music searches by outcome.\n")
	b.WriteString("# TYPE peerpolis_youtube_searches_total counter\n")
	succeededSearches := uint64(0)
	if yt.SearchesTotal >= yt.SearchFailuresTotal {
		succeededSearches = yt.SearchesTotal - yt.SearchFailuresTotal
	}
	fmt.Fprintf(b, "peerpolis_youtube_searches_total{outcome=\"ok\"} %d\n", succeededSearches)
	fmt.Fprintf(b, "peerpolis_youtube_searches_total{outcome=\"error\"} %d\n", yt.SearchFailuresTotal)

	b.WriteString("# HELP peerpolis_youtube_downloads_total Total YouTube Music download jobs by outcome.\n")
	b.WriteString("# TYPE peerpolis_youtube_downloads_total counter\n")
	fmt.Fprintf(b, "peerpolis_youtube_downloads_total{outcome=\"ready\"} %d\n", yt.DownloadsReadyTotal)
	fmt.Fprintf(b, "peerpolis_youtube_downloads_total{outcome=\"error\"} %d\n", yt.DownloadsErrorTotal)

	b.WriteString("# HELP peerpolis_youtube_bytes_downloaded_total Cumulative bytes downloaded by the YouTube Music source engine.\n")
	b.WriteString("# TYPE peerpolis_youtube_bytes_downloaded_total counter\n")
	fmt.Fprintf(b, "peerpolis_youtube_bytes_downloaded_total %d\n", yt.BytesDownloaded)

	b.WriteString("# HELP peerpolis_youtube_rate_limited_total Total YouTube Music upstream rate-limit occurrences.\n")
	b.WriteString("# TYPE peerpolis_youtube_rate_limited_total counter\n")
	fmt.Fprintf(b, "peerpolis_youtube_rate_limited_total %d\n", yt.RateLimitedTotal)

	b.WriteString("# HELP peerpolis_youtube_stream_refreshes_total Total transparent stream URL refreshes performed.\n")
	b.WriteString("# TYPE peerpolis_youtube_stream_refreshes_total counter\n")
	fmt.Fprintf(b, "peerpolis_youtube_stream_refreshes_total %d\n", yt.StreamRefreshesTotal)
}

func normalizeBoundedReasonCounts(in []library.ReasonCount, normalize func(string) string) []library.ReasonCount {
	if len(in) == 0 {
		return nil
	}
	merged := make(map[string]uint64, len(in))
	for _, rc := range in {
		merged[normalize(rc.Reason)] += rc.Count
	}
	out := make([]library.ReasonCount, 0, len(merged))
	for reason, count := range merged {
		out = append(out, library.ReasonCount{Reason: reason, Count: count})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Reason < out[j].Reason
	})
	return out
}
