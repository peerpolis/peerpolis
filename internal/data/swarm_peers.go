package data

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"sort"
	"strings"

	"github.com/anacrolix/torrent"
)

// Core M32: read-only per-swarm peer detail for the client Transfers view.
// The list is best-effort (sampled on request), capped and sanitized: no raw
// remote IPs and no full peer identifiers leave the daemon.

const (
	// SwarmPeersDefaultLimit is the page size when the caller does not ask for one.
	SwarmPeersDefaultLimit = 100
	// SwarmPeersMaxLimit bounds one response.
	SwarmPeersMaxLimit = 200
)

// SwarmPeer is one connected peer of an active swarm.
type SwarmPeer struct {
	PeerIDShort      string
	Addr             string
	Client           string
	ProgressPermille uint32
	DownloadRateBps  uint64
	UploadRateBps    uint64
	DownloadedBytes  uint64
	UploadedBytes    uint64
	Seeder           bool
	Relayed          bool
	Encrypted        bool
	ConnectedAt      int64
}

// SwarmPeersSnapshot is one page of peers plus the untruncated count.
type SwarmPeersSnapshot struct {
	GroupID       string
	InfoHashV2Hex string
	ClientPlane   string
	Peers         []SwarmPeer
	Connected     uint32
}

// SwarmPeers returns a bounded, sanitized peer list for an active group swarm.
// An unknown swarm yields an empty list, not an error (the Transfers view polls
// swarms that may have just completed).
func (e *SwarmEngine) SwarmPeers(ctx context.Context, groupID string, infoHashV2 []byte, limit int) (SwarmPeersSnapshot, error) {
	if e == nil {
		return SwarmPeersSnapshot{}, fmt.Errorf("swarm peers: engine is nil")
	}
	if err := ctx.Err(); err != nil {
		return SwarmPeersSnapshot{}, err
	}
	hashHex := hex.EncodeToString(infoHashV2)
	if len(infoHashV2) != 32 {
		return SwarmPeersSnapshot{}, fmt.Errorf("swarm peers: info_hash_v2 must be 32 bytes")
	}
	key := swarmKey(groupID, infoHashV2)
	e.mu.RLock()
	as, ok := e.swarms[key]
	e.mu.RUnlock()
	out := SwarmPeersSnapshot{GroupID: groupID, InfoHashV2Hex: hashHex}
	if !ok || as == nil || as.torrent == nil {
		return out, nil
	}
	out.ClientPlane = as.clientPlane
	out.Peers = mapSwarmPeers(as.torrent, limit, &out.Connected)
	return out, nil
}

// mapSwarmPeers samples the torrent's peer connections and returns the capped,
// sorted list. Connected always receives the untruncated count.
func mapSwarmPeers(t *torrent.Torrent, limit int, connected *uint32) []SwarmPeer {
	if t == nil {
		return nil
	}
	totalPieces := t.NumPieces()
	conns := t.PeerConns()
	samples := make([]peerSample, 0, len(conns))
	for _, pc := range conns {
		if pc == nil {
			continue
		}
		stats := pc.Peer.Stats()
		samples = append(samples, peerSample{
			PeerIDShort:     shortPeerID(pc.PeerID),
			Addr:            peerAddress(pc),
			Client:          peerClientName(pc),
			Pieces:          pc.PeerPieces().GetCardinality(),
			DownloadRateBps: rateToUint(pc.DownloadRate()),
			UploadRateBps:   rateToUint(stats.LastWriteUploadRate),
			DownloadedBytes: uint64(stats.BytesRead.Int64()),
			UploadedBytes:   uint64(stats.BytesWritten.Int64()),
			Encrypted:       pc.PeerPrefersEncryption,
		})
	}
	return mapPeerSamples(samples, totalPieces, limit, connected)
}

// peerSample is the raw per-peer observation used by mapPeerSamples.
type peerSample struct {
	PeerIDShort     string
	Addr            string
	Client          string
	Pieces          uint64
	DownloadRateBps uint64
	UploadRateBps   uint64
	DownloadedBytes uint64
	UploadedBytes   uint64
	Encrypted       bool
}

// mapPeerSamples sanitizes, bounds and sorts peer observations. It is pure so the
// ordering/cap/privacy rules are testable without a live swarm.
func mapPeerSamples(samples []peerSample, totalPieces int, limit int, connected *uint32) []SwarmPeer {
	if limit <= 0 {
		limit = SwarmPeersDefaultLimit
	}
	if limit > SwarmPeersMaxLimit {
		limit = SwarmPeersMaxLimit
	}
	peers := make([]SwarmPeer, 0, len(samples))
	for _, sample := range samples {
		peer := SwarmPeer{
			PeerIDShort:     sample.PeerIDShort,
			Addr:            sanitizePeerAddr(sample.Addr),
			Client:          sample.Client,
			DownloadRateBps: sample.DownloadRateBps,
			UploadRateBps:   sample.UploadRateBps,
			DownloadedBytes: sample.DownloadedBytes,
			UploadedBytes:   sample.UploadedBytes,
			Encrypted:       sample.Encrypted,
		}
		if totalPieces > 0 {
			peer.ProgressPermille = uint32(sample.Pieces * 1000 / uint64(totalPieces))
			peer.Seeder = sample.Pieces == uint64(totalPieces)
		}
		peers = append(peers, peer)
	}
	if connected != nil {
		*connected = uint32(len(peers))
	}
	sort.SliceStable(peers, func(i, j int) bool {
		if peers[i].DownloadRateBps != peers[j].DownloadRateBps {
			return peers[i].DownloadRateBps > peers[j].DownloadRateBps
		}
		if peers[i].Addr != peers[j].Addr {
			return peers[i].Addr < peers[j].Addr
		}
		return peers[i].PeerIDShort < peers[j].PeerIDShort
	})
	if len(peers) > limit {
		peers = peers[:limit]
	}
	return peers
}

func peerAddress(pc *torrent.PeerConn) string {
	if pc.RemoteAddr == nil {
		return ""
	}
	return pc.RemoteAddr.String()
}

func peerClientName(pc *torrent.PeerConn) string {
	if pc.PeerClientName.Load() == nil {
		return ""
	}
	name, _ := pc.PeerClientName.Load().(string)
	return strings.TrimSpace(name)
}

func shortPeerID(id torrent.PeerID) string {
	return hex.EncodeToString(id[:4])
}

func rateToUint(v float64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

// sanitizePeerAddr keeps the family and port but masks the host: IPv4 keeps the
// first three octets, IPv6 keeps the first four groups, hostnames keep their
// first label plus a stable suffix. Empty input stays empty.
func sanitizePeerAddr(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		host, port = addr, ""
	}
	switch {
	case host == "":
		return addr
	case net.ParseIP(host) != nil && strings.Contains(host, "."):
		parts := strings.Split(host, ".")
		if len(parts) == 4 {
			parts[3] = "x"
			host = strings.Join(parts, ".")
		}
	case net.ParseIP(host) != nil:
		groups := strings.Split(strings.Trim(host, "[]"), ":")
		if len(groups) > 4 {
			groups = groups[:4]
		}
		host = strings.Join(groups, ":") + "::x"
	default:
		if idx := strings.IndexByte(host, '.'); idx > 0 {
			host = host[:idx] + ".x"
		}
	}
	if port == "" {
		return host
	}
	return net.JoinHostPort(host, port)
}
