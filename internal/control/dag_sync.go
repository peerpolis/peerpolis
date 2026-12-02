package control

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/identity"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	maxSyncFrameBytes = 4 * 1024 * 1024 // 4 MiB safety cap per sync frame
	syncStreamTimeout = 30 * time.Second

	syncKindHello = "hello"
	syncKindEvent = "event"
	syncKindDone  = "done"
)

// syncMessage is serialized inside EncryptedGroupEnvelope.Ciphertext on /peerpolis/sync/1.0.0.
type syncMessage struct {
	Kind          string   `json:"k"`
	DeviceCert    []byte   `json:"cert,omitempty"`
	HeadEventIDs  []string `json:"heads,omitempty"`
	KnownEventIDs []string `json:"known,omitempty"`
	EventBytes    []byte   `json:"ev,omitempty"`
}

func writeEnvelopeFrame(w io.Writer, env *pbv1.EncryptedGroupEnvelope) error {
	raw, err := ppcrypto.MarshalDeterministic(env)
	if err != nil {
		return fmt.Errorf("marshal envelope frame: %w", err)
	}
	if len(raw) > maxSyncFrameBytes {
		return fmt.Errorf("envelope frame too large: %d bytes", len(raw))
	}
	var lenBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(lenBuf[:], uint64(len(raw)))
	if _, err := w.Write(lenBuf[:n]); err != nil {
		return fmt.Errorf("write frame length: %w", err)
	}
	if _, err := w.Write(raw); err != nil {
		return fmt.Errorf("write frame body: %w", err)
	}
	return nil
}

func readEnvelopeFrame(r *bufio.Reader) (*pbv1.EncryptedGroupEnvelope, error) {
	length, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, fmt.Errorf("read frame length: %w", err)
	}
	if length == 0 || length > maxSyncFrameBytes {
		return nil, fmt.Errorf("invalid sync frame length %d", length)
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, fmt.Errorf("read frame body: %w", err)
	}
	var env pbv1.EncryptedGroupEnvelope
	if err := proto.Unmarshal(buf, &env); err != nil {
		return nil, fmt.Errorf("unmarshal envelope frame: %w", err)
	}
	return &env, nil
}

func writeSealedSyncMessage(w io.Writer, group *storage.GroupRecord, msg syncMessage) error {
	plaintext, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal sync message: %w", err)
	}
	env, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, plaintext)
	if err != nil {
		return fmt.Errorf("seal sync message: %w", err)
	}
	return writeEnvelopeFrame(w, env)
}

func readSealedSyncMessage(r *bufio.Reader, group *storage.GroupRecord) (*syncMessage, error) {
	env, err := readEnvelopeFrame(r)
	if err != nil {
		return nil, err
	}
	return openSyncEnvelope(env, group)
}

func openSyncEnvelope(env *pbv1.EncryptedGroupEnvelope, group *storage.GroupRecord) (*syncMessage, error) {
	if env == nil {
		return nil, errors.New("sync envelope: nil envelope")
	}
	if env.GroupId != group.GroupID {
		return nil, fmt.Errorf("sync envelope: group_id mismatch (got %q, want %q)", env.GroupId, group.GroupID)
	}
	if env.KeyEpoch != group.KeyEpoch {
		return nil, fmt.Errorf("sync envelope: key_epoch mismatch (got %d, want %d)", env.KeyEpoch, group.KeyEpoch)
	}
	plaintext, err := ppcrypto.OpenGroupEnvelope(env, group.GroupSecret)
	if err != nil {
		return nil, fmt.Errorf("sync envelope: decrypt failed: %w", err)
	}
	var msg syncMessage
	if err := json.Unmarshal(plaintext, &msg); err != nil {
		return nil, fmt.Errorf("sync envelope: unmarshal sync message: %w", err)
	}
	return &msg, nil
}

func (gm *GroupManager) buildSyncHello(ctx context.Context, groupID string) (syncMessage, error) {
	heads, err := gm.repo.GetGroupHeadEventIDs(ctx, groupID)
	if err != nil {
		return syncMessage{}, err
	}
	known, err := gm.repo.GetGroupEventIDs(ctx, groupID)
	if err != nil {
		return syncMessage{}, err
	}
	certBytes, err := ppcrypto.MarshalDeterministic(gm.identity.DeviceCertificate())
	if err != nil {
		return syncMessage{}, fmt.Errorf("marshal local device cert: %w", err)
	}
	return syncMessage{
		Kind:          syncKindHello,
		DeviceCert:    certBytes,
		HeadEventIDs:  heads,
		KnownEventIDs: known,
	}, nil
}

func (gm *GroupManager) verifyRemoteHello(ctx context.Context, group *storage.GroupRecord, hello *syncMessage, remotePeer peer.ID) error {
	if hello.Kind != syncKindHello {
		return fmt.Errorf("expected sync hello, got %q", hello.Kind)
	}
	var cert pbv1.DeviceCertificate
	if err := proto.Unmarshal(hello.DeviceCert, &cert); err != nil {
		return fmt.Errorf("unmarshal remote device cert: %w", err)
	}
	now := gm.clock()
	if err := VerifyDeviceCertMatchesPeer(&cert, remotePeer, now); err != nil {
		return err
	}

	// Reject revoked devices at the sync handshake boundary.
	if devID, derr := ppcrypto.EffectiveDeviceID(&cert); derr == nil {
		if rev, rerr := gm.repo.IsDeviceRevoked(ctx, devID); rerr == nil && rev {
			return fmt.Errorf("sync hello rejected: %w", identity.ErrDeviceRevoked)
		}
	}
	if rev, rerr := gm.repo.IsDevicePubKeyRevoked(ctx, cert.NodePubKey); rerr == nil && rev {
		return fmt.Errorf("sync hello rejected: %w", identity.ErrDeviceRevoked)
	}
	if rev, rerr := gm.repo.IsDevicePubKeyRevoked(ctx, ppcrypto.EffectiveDevicePubKey(&cert)); rerr == nil && rev {
		return fmt.Errorf("sync hello rejected: %w", identity.ErrDeviceRevoked)
	}

	// Tier 0 (Self-Group) strictly requires the same master UserKey on both devices.
	if group.Tier == pbv1.GroupTier_GROUP_TIER_SELF {
		if !bytes.Equal(cert.UserPubKey, gm.identity.UserPublicKey()) {
			return errors.New("tier 0 self-group rejected peer with different user_pub_key")
		}
	}

	remoteUserID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(cert.UserPubKey))
	if err != nil {
		return fmt.Errorf("derive remote user_id: %w", err)
	}
	nowUnix := now.UTC().Unix()
	if err := gm.repo.UpsertPeer(ctx, storage.PeerRecord{
		UserID:      remoteUserID,
		UserPubKey:  cert.UserPubKey,
		DisplayName: cert.DeviceName,
		FirstSeenAt: nowUnix,
		LastSeenAt:  nowUnix,
	}); err != nil {
		return fmt.Errorf("record authenticated sync peer: %w", err)
	}
	gm.recordAuthenticatedPeer(group.GroupID, remotePeer, remoteUserID, cert.UserPubKey, cert.DeviceName)
	return nil
}

// handleSyncStream serves inbound /peerpolis/sync/1.0.0 Merkle-DAG delta sync requests.
func (gm *GroupManager) handleSyncStream(s network.Stream) {
	defer func() { _ = s.Close() }()

	ctx, cancel := context.WithTimeout(gm.ctx, syncStreamTimeout)
	defer cancel()
	_ = s.SetDeadline(time.Now().Add(syncStreamTimeout))

	remotePeer := s.Conn().RemotePeer()
	reader := bufio.NewReader(s)

	// Frame 1: Initiator hello wrapped in EncryptedGroupEnvelope.
	firstEnv, err := readEnvelopeFrame(reader)
	if err != nil {
		gm.logger.Debug("sync inbound: failed reading hello frame", "peer_id", remotePeer.String(), "err", err)
		_ = s.Reset()
		return
	}

	group, err := gm.repo.GetGroup(ctx, firstEnv.GroupId)
	if err != nil {
		gm.logger.Debug("sync inbound: unknown group", "group_id", firstEnv.GroupId, "peer_id", remotePeer.String())
		_ = s.Reset()
		return
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		gm.logger.Debug("sync inbound: ignoring DAG sync for public group", "group_id", group.GroupID, "peer_id", remotePeer.String())
		_ = s.Reset()
		return
	}

	remoteHello, err := openSyncEnvelope(firstEnv, group)
	if err != nil {
		gm.logger.Warn("sync inbound: rejected invalid/tampered hello envelope", "group_id", group.GroupID, "peer_id", remotePeer.String(), "err", err)
		_ = s.Reset()
		return
	}
	if err := gm.verifyRemoteHello(ctx, group, remoteHello, remotePeer); err != nil {
		gm.logger.Warn("sync inbound: rejected remote peer cert", "group_id", group.GroupID, "peer_id", remotePeer.String(), "err", err)
		_ = s.Reset()
		return
	}

	// Send our sealed hello + all missing events in topological order + done.
	localHello, err := gm.buildSyncHello(ctx, group.GroupID)
	if err != nil {
		gm.logger.Warn("sync inbound: build local hello failed", "group_id", group.GroupID, "err", err)
		_ = s.Reset()
		return
	}
	if err := writeSealedSyncMessage(s, group, localHello); err != nil {
		_ = s.Reset()
		return
	}

	remoteKnown := make(map[string]struct{}, len(remoteHello.KnownEventIDs))
	for _, id := range remoteHello.KnownEventIDs {
		remoteKnown[id] = struct{}{}
	}
	missingForRemote, err := gm.repo.GetMissingEvents(ctx, group.GroupID, remoteKnown)
	if err != nil {
		gm.logger.Warn("sync inbound: compute missing events failed", "group_id", group.GroupID, "err", err)
		_ = s.Reset()
		return
	}
	if err := gm.sendSyncEvents(s, group, missingForRemote); err != nil {
		_ = s.Reset()
		return
	}

	// Receive initiator's delta events until done.
	if err := gm.receiveSyncEvents(ctx, reader, group, remotePeer); err != nil {
		gm.logger.Warn("sync inbound: receive events failed", "group_id", group.GroupID, "peer_id", remotePeer.String(), "err", err)
		_ = s.Reset()
		return
	}
	// Signal clean completion so initiator knows all pushed events were processed before closing.
	_ = s.CloseWrite()
}

// SyncGroupWithPeer initiates a bidirectional Merkle-DAG delta sync over /peerpolis/sync/1.0.0.
func (gm *GroupManager) SyncGroupWithPeer(ctx context.Context, groupID string, remotePeer peer.ID) error {
	if remotePeer == "" || remotePeer == gm.host.PeerID() {
		return nil
	}

	flightKey := groupID + "|" + remotePeer.String()
	gm.mu.Lock()
	if _, busy := gm.syncInFlight[flightKey]; busy {
		gm.mu.Unlock()
		return nil
	}
	gm.syncInFlight[flightKey] = struct{}{}
	gm.mu.Unlock()
	defer func() {
		gm.mu.Lock()
		delete(gm.syncInFlight, flightKey)
		gm.mu.Unlock()
	}()

	group, err := gm.repo.GetGroup(ctx, groupID)
	if err != nil {
		return fmt.Errorf("sync group %s: load group: %w", groupID, err)
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		return nil
	}

	syncCtx, cancel := context.WithTimeout(ctx, syncStreamTimeout)
	defer cancel()

	// Permit Circuit Relay v2 limited connections so Merkle-DAG sync works for symmetric-NAT peers.
	// Using the allow-limited context directly (rather than a failed-then-retry dance) also avoids
	// blocking on NewStream's connection selection when only a limited relayed connection exists.
	streamCtx := network.WithAllowLimitedConn(syncCtx, "peerpolis-sync")
	s, err := gm.host.Raw().NewStream(streamCtx, remotePeer, SyncProtocolID)
	if err != nil {
		return fmt.Errorf("sync group %s with %s: open stream: %w", groupID, remotePeer.String(), err)
	}
	defer func() { _ = s.Close() }()
	_ = s.SetDeadline(time.Now().Add(syncStreamTimeout))

	localHello, err := gm.buildSyncHello(syncCtx, groupID)
	if err != nil {
		_ = s.Reset()
		return fmt.Errorf("sync group %s: build hello: %w", groupID, err)
	}
	if err := writeSealedSyncMessage(s, group, localHello); err != nil {
		_ = s.Reset()
		return fmt.Errorf("sync group %s: send hello: %w", groupID, err)
	}

	reader := bufio.NewReader(s)
	remoteHello, err := readSealedSyncMessage(reader, group)
	if err != nil {
		_ = s.Reset()
		return fmt.Errorf("sync group %s: read remote hello: %w", groupID, err)
	}
	if err := gm.verifyRemoteHello(syncCtx, group, remoteHello, remotePeer); err != nil {
		_ = s.Reset()
		return fmt.Errorf("sync group %s: verify remote hello: %w", groupID, err)
	}

	// Ingest responder's missing events first.
	if err := gm.receiveSyncEvents(syncCtx, reader, group, remotePeer); err != nil {
		_ = s.Reset()
		return fmt.Errorf("sync group %s: receive remote events: %w", groupID, err)
	}

	// Push any events we hold that responder is missing.
	remoteKnown := make(map[string]struct{}, len(remoteHello.KnownEventIDs))
	for _, id := range remoteHello.KnownEventIDs {
		remoteKnown[id] = struct{}{}
	}
	missingForRemote, err := gm.repo.GetMissingEvents(syncCtx, groupID, remoteKnown)
	if err != nil {
		_ = s.Reset()
		return fmt.Errorf("sync group %s: compute local delta: %w", groupID, err)
	}
	if err := gm.sendSyncEvents(s, group, missingForRemote); err != nil {
		_ = s.Reset()
		return fmt.Errorf("sync group %s: send local events: %w", groupID, err)
	}
	// Close our write side and wait for responder EOF so all pushed events are delivered without stream reset.
	_ = s.CloseWrite()
	_, _ = io.Copy(io.Discard, reader)
	return nil
}

func (gm *GroupManager) sendSyncEvents(w io.Writer, group *storage.GroupRecord, events []*pbv1.GroupEvent) error {
	for _, ev := range events {
		raw, err := ppcrypto.MarshalDeterministic(ev)
		if err != nil {
			return fmt.Errorf("marshal event %s: %w", ev.EventId, err)
		}
		if err := writeSealedSyncMessage(w, group, syncMessage{
			Kind:       syncKindEvent,
			EventBytes: raw,
		}); err != nil {
			return err
		}
	}
	return writeSealedSyncMessage(w, group, syncMessage{Kind: syncKindDone})
}

func (gm *GroupManager) receiveSyncEvents(ctx context.Context, r *bufio.Reader, group *storage.GroupRecord, remotePeer peer.ID) error {
	var pendingRotations []*pbv1.GroupKeyRotationPayload
	for {
		msg, err := readSealedSyncMessage(r, group)
		if err != nil {
			return err
		}
		switch msg.Kind {
		case syncKindDone:
			for _, rot := range pendingRotations {
				if aerr := gm.applyInboundKeyRotation(ctx, rot); aerr != nil {
					gm.logger.Warn("sync: apply inbound key rotation failed", "group_id", group.GroupID, "err", aerr)
				}
			}
			return nil
		case syncKindEvent:
			var ev pbv1.GroupEvent
			if err := proto.Unmarshal(msg.EventBytes, &ev); err != nil {
				return fmt.Errorf("unmarshal synced group event: %w", err)
			}
			inserted, rot, err := gm.validateAndPersistEvent(ctx, group, &ev)
			if err != nil {
				return fmt.Errorf("ingest synced event from %s: %w", remotePeer.String(), err)
			}
			if inserted && rot != nil {
				pendingRotations = append(pendingRotations, rot)
			}
		default:
			return fmt.Errorf("unexpected sync message kind %q", msg.Kind)
		}
	}
}
