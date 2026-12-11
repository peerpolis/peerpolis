package control

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Core M37.1: durable cross-device continuity.
//
// A device publishes a bounded, sanitized CONTINUITY_STATE event into its Tier 0
// self-group (same UserKey). Other devices read the latest state per device and
// offer "continue on this device". Nothing here starts playback remotely, and the
// payload never carries URLs, tokens, paths, group ids or secrets.

const (
	// ContinuityEventType is the group event type carrying a ContinuityStateV1.
	ContinuityEventType = "CONTINUITY_STATE"

	continuityMaxQueueItems   = 200
	continuityMaxPayloadBytes = 256 << 10
	continuityThrottle        = 60 * time.Second
	continuityMaxPositionMS   = 86_400_000
	continuityMaxTextBytes    = 256
	continuityMaxQueueCount   = 10_000
	continuityMaxPiecesRoot   = 32
	continuityDefaultMaxAge   = 30 * 24 * time.Hour
	continuityMaxMaxAge       = 365 * 24 * time.Hour
)

// ErrContinuityInvalid marks a rejected continuity payload (mapped to
// codes.InvalidArgument by the API).
var ErrContinuityInvalid = errors.New("continuity: invalid state")

type continuityPublishState struct {
	last          time.Time
	revision      uint64
	lastContentID string
}

// PublishContinuityState validates, throttles and publishes this device's state
// into the self-group. It returns throttled=true when a playing state was
// suppressed because the previous one is recent and unchanged.
func (gm *GroupManager) PublishContinuityState(ctx context.Context, in *pbv1.ContinuityStateV1) (bool, *pbv1.ContinuityStateV1, error) {
	if gm == nil || gm.identity == nil || gm.repo == nil {
		return false, nil, errors.New("continuity: group manager is not initialized")
	}
	state := proto.Clone(in).(*pbv1.ContinuityStateV1)
	if err := ValidateContinuityState(state); err != nil {
		return false, nil, err
	}
	deviceID := gm.identity.DeviceID()
	deviceName := gm.identity.DeviceName()
	now := gm.clock()
	if now.IsZero() {
		now = time.Now()
	}
	groupID, err := gm.EnsureSelfGroup(ctx)
	if err != nil {
		return false, nil, fmt.Errorf("continuity: self group: %w", err)
	}

	state.DeviceId = deviceID
	state.DeviceName = deviceName
	state.UpdatedAtMs = now.UnixMilli()

	gm.continuityMu.Lock()
	if gm.continuity == nil {
		gm.continuity = make(map[string]*continuityPublishState)
	}
	entry := gm.continuity[deviceID]
	if entry == nil {
		entry = &continuityPublishState{}
		gm.continuity[deviceID] = entry
	}
	if entry.revision == 0 {
		if stored, _ := gm.latestStoredContinuity(ctx, groupID, deviceID); stored != nil {
			entry.revision = stored.GetRevision()
			if stored.GetUpdatedAtMs() > 0 && entry.last.IsZero() {
				entry.last = time.UnixMilli(stored.GetUpdatedAtMs())
				entry.lastContentID = stored.GetContentId()
			}
		}
	}
	if state.GetPlaying() && !entry.last.IsZero() &&
		now.Sub(entry.last) < continuityThrottle && state.GetContentId() == entry.lastContentID {
		revision := entry.revision
		last := entry.last
		gm.continuityMu.Unlock()
		throttledState := proto.Clone(state).(*pbv1.ContinuityStateV1)
		throttledState.Revision = revision
		throttledState.UpdatedAtMs = last.UnixMilli()
		return true, throttledState, nil
	}
	entry.revision++
	state.Revision = entry.revision
	entry.last = now
	entry.lastContentID = state.GetContentId()
	gm.continuityMu.Unlock()

	payload, err := proto.Marshal(state)
	if err != nil {
		return false, nil, fmt.Errorf("continuity: marshal: %w", err)
	}
	if len(payload) > continuityMaxPayloadBytes {
		return false, nil, fmt.Errorf("%w: payload exceeds %d bytes", ErrContinuityInvalid, continuityMaxPayloadBytes)
	}
	if _, err := gm.PublishEvent(ctx, groupID, ContinuityEventType, payload); err != nil {
		return false, nil, fmt.Errorf("continuity: publish: %w", err)
	}
	return false, state, nil
}

// ListContinuityStates returns the latest state per device, newest first, with
// states older than maxAge discarded and revoked devices omitted.
func (gm *GroupManager) ListContinuityStates(ctx context.Context, maxAge time.Duration) ([]*pbv1.ContinuityStateV1, error) {
	if gm == nil || gm.repo == nil {
		return nil, errors.New("continuity: repository is not initialized")
	}
	if maxAge <= 0 {
		maxAge = continuityDefaultMaxAge
	}
	if maxAge > continuityMaxMaxAge {
		maxAge = continuityMaxMaxAge
	}
	groupID, err := gm.EnsureSelfGroup(ctx)
	if err != nil {
		return nil, fmt.Errorf("continuity: self group: %w", err)
	}
	records, err := gm.repo.ListGroupEvents(ctx, groupID, false, 0)
	if err != nil {
		return nil, fmt.Errorf("continuity: list events: %w", err)
	}
	states := make([]*pbv1.ContinuityStateV1, 0, len(records))
	for _, rec := range records {
		if rec.Event == nil || rec.Event.GetEventType() != ContinuityEventType {
			continue
		}
		var state pbv1.ContinuityStateV1
		if err := proto.Unmarshal(rec.Event.GetPayload(), &state); err != nil {
			continue
		}
		if strings.TrimSpace(state.GetDeviceId()) == "" {
			continue
		}
		states = append(states, &state)
	}
	revoked := make(map[string]bool)
	for _, state := range states {
		deviceID := state.GetDeviceId()
		if _, known := revoked[deviceID]; known {
			continue
		}
		isRevoked, rerr := gm.repo.IsDeviceRevoked(ctx, deviceID)
		if rerr == nil && isRevoked {
			revoked[deviceID] = true
		}
	}
	now := gm.clock()
	if now.IsZero() {
		now = time.Now()
	}
	return SelectLatestContinuityStates(states, revoked, now, maxAge), nil
}

func (gm *GroupManager) latestStoredContinuity(ctx context.Context, groupID, deviceID string) (*pbv1.ContinuityStateV1, error) {
	records, err := gm.repo.ListGroupEvents(ctx, groupID, false, 0)
	if err != nil {
		return nil, err
	}
	var latest *pbv1.ContinuityStateV1
	for _, rec := range records {
		if rec.Event == nil || rec.Event.GetEventType() != ContinuityEventType {
			continue
		}
		var state pbv1.ContinuityStateV1
		if err := proto.Unmarshal(rec.Event.GetPayload(), &state); err != nil {
			continue
		}
		if state.GetDeviceId() != deviceID {
			continue
		}
		if latest == nil || state.GetUpdatedAtMs() > latest.GetUpdatedAtMs() ||
			(state.GetUpdatedAtMs() == latest.GetUpdatedAtMs() && state.GetRevision() > latest.GetRevision()) {
			// state is per-iteration (Go 1.22 semantics); keep its pointer instead of
			// copying a protobuf message that embeds a mutex.
			latest = &state
		}
	}
	return latest, nil
}

// ValidateContinuityState bounds and sanitizes a state before it is published.
// Device identity fields are ignored (the daemon owns them).
func ValidateContinuityState(state *pbv1.ContinuityStateV1) error {
	if state == nil {
		return fmt.Errorf("%w: state is required", ErrContinuityInvalid)
	}
	if state.GetPositionMs() < 0 || state.GetPositionMs() > continuityMaxPositionMS {
		return fmt.Errorf("%w: position_ms out of range", ErrContinuityInvalid)
	}
	if len(state.GetQueue()) > continuityMaxQueueItems {
		return fmt.Errorf("%w: queue exceeds %d items", ErrContinuityInvalid, continuityMaxQueueItems)
	}
	if state.GetContextCount() > continuityMaxQueueCount || state.GetContextIndex() > state.GetContextCount() {
		return fmt.Errorf("%w: context index/count out of range", ErrContinuityInvalid)
	}
	switch strings.ToLower(strings.TrimSpace(state.GetQueueKind())) {
	case "", "context", "radio":
	default:
		return fmt.Errorf("%w: queue_kind", ErrContinuityInvalid)
	}
	if err := validateContinuityContentID(state.GetContentId()); err != nil {
		return err
	}
	if n := len(state.GetPiecesRoot()); n != 0 && n != continuityMaxPiecesRoot {
		return fmt.Errorf("%w: pieces_root must be 32 bytes", ErrContinuityInvalid)
	}
	if err := validateContinuityText(state.GetTitle()); err != nil {
		return err
	}
	if err := validateContinuityText(state.GetArtist()); err != nil {
		return err
	}
	if err := validateContinuityText(state.GetRecordingMbid()); err != nil {
		return err
	}
	for _, item := range state.GetQueue() {
		if item == nil {
			continue
		}
		if item.GetDurationMs() < 0 || item.GetDurationMs() > continuityMaxPositionMS {
			return fmt.Errorf("%w: queue item duration", ErrContinuityInvalid)
		}
		if err := validateContinuityContentID(item.GetContentId()); err != nil {
			return err
		}
		if n := len(item.GetPiecesRoot()); n != 0 && n != continuityMaxPiecesRoot {
			return fmt.Errorf("%w: queue item pieces_root", ErrContinuityInvalid)
		}
		for _, text := range []string{item.GetTitle(), item.GetArtist(), item.GetAlbum(), item.GetRecordingMbid()} {
			if err := validateContinuityText(text); err != nil {
				return err
			}
		}
	}
	if proto.Size(state) > continuityMaxPayloadBytes {
		return fmt.Errorf("%w: payload exceeds %d bytes", ErrContinuityInvalid, continuityMaxPayloadBytes)
	}
	return nil
}

func validateContinuityContentID(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	if !strings.HasPrefix(id, "sha256:") {
		return fmt.Errorf("%w: content_id must be sha256:<hex>", ErrContinuityInvalid)
	}
	raw := strings.TrimPrefix(id, "sha256:")
	if len(raw) != 64 {
		return fmt.Errorf("%w: content_id length", ErrContinuityInvalid)
	}
	if _, err := hex.DecodeString(raw); err != nil {
		return fmt.Errorf("%w: content_id hex", ErrContinuityInvalid)
	}
	return nil
}

// validateContinuityText bounds a display string and rejects anything that could
// smuggle a URL or filesystem path into the event log.
func validateContinuityText(text string) error {
	if len(text) > continuityMaxTextBytes {
		return fmt.Errorf("%w: text exceeds %d bytes", ErrContinuityInvalid, continuityMaxTextBytes)
	}
	for _, r := range text {
		if r == 0 || r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: control character", ErrContinuityInvalid)
		}
	}
	lower := strings.ToLower(strings.TrimSpace(text))
	if strings.Contains(lower, "://") || strings.HasPrefix(lower, "/") || strings.HasPrefix(lower, "\\\\") {
		return fmt.Errorf("%w: text carries a URL or path", ErrContinuityInvalid)
	}
	return nil
}

// SelectLatestContinuityStates keeps the newest state per device, drops expired
// entries, omits revoked devices and sorts newest first. Pure for tests.
func SelectLatestContinuityStates(states []*pbv1.ContinuityStateV1, revoked map[string]bool, now time.Time, maxAge time.Duration) []*pbv1.ContinuityStateV1 {
	if maxAge <= 0 {
		maxAge = continuityDefaultMaxAge
	}
	latest := make(map[string]*pbv1.ContinuityStateV1, len(states))
	for _, state := range states {
		if state == nil {
			continue
		}
		deviceID := strings.TrimSpace(state.GetDeviceId())
		if deviceID == "" || revoked[deviceID] {
			continue
		}
		if state.GetUpdatedAtMs() <= 0 {
			continue
		}
		cutoff := now.Add(-maxAge).UnixMilli()
		if state.GetUpdatedAtMs() < cutoff {
			continue
		}
		current := latest[deviceID]
		if current == nil || newerContinuity(state, current) {
			latest[deviceID] = state
		}
	}
	out := make([]*pbv1.ContinuityStateV1, 0, len(latest))
	for _, state := range latest {
		out = append(out, state)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].GetUpdatedAtMs() != out[j].GetUpdatedAtMs() {
			return out[i].GetUpdatedAtMs() > out[j].GetUpdatedAtMs()
		}
		return out[i].GetDeviceId() < out[j].GetDeviceId()
	})
	return out
}

func newerContinuity(a, b *pbv1.ContinuityStateV1) bool {
	if a.GetUpdatedAtMs() != b.GetUpdatedAtMs() {
		return a.GetUpdatedAtMs() > b.GetUpdatedAtMs()
	}
	return a.GetRevision() > b.GetRevision()
}
