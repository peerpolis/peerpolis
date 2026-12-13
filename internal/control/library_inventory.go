package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// Core M42: bounded cross-device library inventory.
//
// A device publishes what it has verified as available offline into its Tier 0
// self-group (same UserKey). Other devices read the latest inventory per device.
// Nothing here downloads, starts playback or decides availability: it only
// transports a sanitized snapshot so a client can show what another device of
// the same user actually reports.
//
// The payload never carries a filesystem path, stream URL, magnet, tracker,
// token, info hash or pieces root; content ids are optional sha256 digests that
// the publishing client already shows in its own library.

const (
	// LibraryInventoryEventType is the group event type carrying a
	// LibraryInventoryStateV1 payload.
	LibraryInventoryEventType = "LIBRARY_INVENTORY_STATE"

	libraryInventoryMaxEntries     = 2000
	libraryInventoryMaxPayload     = 512 << 10
	libraryInventoryMaxTextBytes   = 256
	libraryInventoryMaxTrackKey    = 512
	libraryInventoryMaxCodec       = 32
	libraryInventoryMaxVersions    = 1000
	libraryInventoryMaxRate        = 1_000_000
	libraryInventoryMaxChannels    = 64
	libraryInventoryMaxDurationHrs = 24 * 30
	libraryInventoryThrottle       = 30 * time.Second
	libraryInventoryDefaultMaxAge  = 30 * 24 * time.Hour
	libraryInventoryMaxMaxAge      = 365 * 24 * time.Hour
)

// ErrLibraryInventoryInvalid marks a rejected inventory payload (mapped to
// codes.InvalidArgument by the API).
var ErrLibraryInventoryInvalid = errors.New("library inventory: invalid state")

type libraryInventoryPublishState struct {
	last         time.Time
	revision     uint64
	lastChecksum [32]byte
}

// PublishLibraryInventoryState validates, throttles and publishes this device's
// inventory into the self-group. Device identity fields are set by the daemon and
// never trusted from the caller.
func (gm *GroupManager) PublishLibraryInventoryState(ctx context.Context, in *pbv1.LibraryInventoryStateV1) (bool, *pbv1.LibraryInventoryStateV1, error) {
	if gm == nil || gm.identity == nil || gm.repo == nil {
		return false, nil, errors.New("library inventory: group manager is not initialized")
	}
	state := proto.Clone(in).(*pbv1.LibraryInventoryStateV1)
	if err := ValidateLibraryInventoryState(state); err != nil {
		return false, nil, err
	}
	now := gm.clock()
	if now.IsZero() {
		now = time.Now()
	}
	deviceID := gm.identity.DeviceID()

	// Device identity is owned by the daemon.
	state.DeviceId = deviceID
	state.DeviceName = gm.identity.DeviceName()
	state.UpdatedAtMs = now.UnixMilli()

	checksum := libraryInventoryChecksum(state)
	gm.inventoryMu.Lock()
	if gm.inventory == nil {
		gm.inventory = make(map[string]*libraryInventoryPublishState)
	}
	entry := gm.inventory[deviceID]
	if entry == nil {
		entry = &libraryInventoryPublishState{}
		gm.inventory[deviceID] = entry
	}
	if !entry.last.IsZero() && now.Sub(entry.last) < libraryInventoryThrottle && entry.lastChecksum == checksum {
		revision := entry.revision
		last := entry.last
		gm.inventoryMu.Unlock()
		throttled := proto.Clone(state).(*pbv1.LibraryInventoryStateV1)
		throttled.Revision = revision
		throttled.UpdatedAtMs = last.UnixMilli()
		return true, throttled, nil
	}
	entry.revision++
	state.Revision = entry.revision
	entry.last = now
	entry.lastChecksum = checksum
	gm.inventoryMu.Unlock()

	groupID, err := gm.EnsureSelfGroup(ctx)
	if err != nil {
		return false, nil, fmt.Errorf("library inventory: self group: %w", err)
	}
	payload, err := proto.Marshal(state)
	if err != nil {
		return false, nil, fmt.Errorf("library inventory: marshal: %w", err)
	}
	if len(payload) > libraryInventoryMaxPayload {
		return false, nil, fmt.Errorf("%w: payload exceeds %d bytes", ErrLibraryInventoryInvalid, libraryInventoryMaxPayload)
	}
	if _, err := gm.PublishEvent(ctx, groupID, LibraryInventoryEventType, payload); err != nil {
		return false, nil, fmt.Errorf("library inventory: publish: %w", err)
	}
	return false, state, nil
}

// ListLibraryInventoryStates returns the latest inventory per device, newest
// first, with states older than maxAge discarded and revoked devices omitted.
func (gm *GroupManager) ListLibraryInventoryStates(ctx context.Context, maxAge time.Duration) ([]*pbv1.LibraryInventoryStateV1, error) {
	if gm == nil || gm.repo == nil {
		return nil, errors.New("library inventory: repository is not initialized")
	}
	if maxAge <= 0 {
		maxAge = libraryInventoryDefaultMaxAge
	}
	if maxAge > libraryInventoryMaxMaxAge {
		maxAge = libraryInventoryMaxMaxAge
	}
	groupID, err := gm.EnsureSelfGroup(ctx)
	if err != nil {
		return nil, fmt.Errorf("library inventory: self group: %w", err)
	}
	records, err := gm.repo.ListGroupEvents(ctx, groupID, false, 0)
	if err != nil {
		return nil, fmt.Errorf("library inventory: list events: %w", err)
	}
	states := make([]*pbv1.LibraryInventoryStateV1, 0, len(records))
	for _, rec := range records {
		if rec.Event == nil || rec.Event.GetEventType() != LibraryInventoryEventType {
			continue
		}
		var state pbv1.LibraryInventoryStateV1
		if err := proto.Unmarshal(rec.Event.GetPayload(), &state); err != nil {
			continue
		}
		if strings.TrimSpace(state.GetDeviceId()) == "" {
			continue
		}
		// Re-validate on read: a payload written by an older/other build must not
		// surface an unbounded or path-bearing entry.
		if err := ValidateLibraryInventoryState(&state); err != nil {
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
	return SelectLatestLibraryInventoryStates(states, revoked, now, maxAge), nil
}

// ValidateLibraryInventoryState bounds and sanitizes an inventory snapshot. The
// device identity and revision fields are ignored (the daemon owns them).
func ValidateLibraryInventoryState(state *pbv1.LibraryInventoryStateV1) error {
	if state == nil {
		return fmt.Errorf("%w: state is required", ErrLibraryInventoryInvalid)
	}
	if len(state.GetEntries()) > libraryInventoryMaxEntries {
		return fmt.Errorf("%w: entries exceed %d", ErrLibraryInventoryInvalid, libraryInventoryMaxEntries)
	}
	if state.GetTotalTracks() > libraryInventoryMaxEntries*100 {
		return fmt.Errorf("%w: total_tracks out of range", ErrLibraryInventoryInvalid)
	}
	if state.GetTotalBytes() > 1<<62 {
		return fmt.Errorf("%w: total_bytes out of range", ErrLibraryInventoryInvalid)
	}
	seen := make(map[string]bool, len(state.GetEntries()))
	for _, entry := range state.GetEntries() {
		if entry == nil {
			return fmt.Errorf("%w: nil entry", ErrLibraryInventoryInvalid)
		}
		trackKey := strings.TrimSpace(entry.GetTrackKey())
		if trackKey == "" {
			return fmt.Errorf("%w: track_key is required", ErrLibraryInventoryInvalid)
		}
		if len(trackKey) > libraryInventoryMaxTrackKey {
			return fmt.Errorf("%w: track_key exceeds %d bytes", ErrLibraryInventoryInvalid, libraryInventoryMaxTrackKey)
		}
		if err := validateInventoryText(trackKey, libraryInventoryMaxTrackKey); err != nil {
			return err
		}
		if seen[trackKey] {
			return fmt.Errorf("%w: duplicate track_key", ErrLibraryInventoryInvalid)
		}
		seen[trackKey] = true
		for _, text := range []string{entry.GetRecordingMbid(), entry.GetTitle(), entry.GetArtist(), entry.GetAlbum()} {
			if err := validateInventoryText(text, libraryInventoryMaxTextBytes); err != nil {
				return err
			}
		}
		if err := validateInventoryText(entry.GetCodec(), libraryInventoryMaxCodec); err != nil {
			return err
		}
		if err := validateInventoryContentID(entry.GetContentId()); err != nil {
			return err
		}
		if entry.GetBitrateKbps() > libraryInventoryMaxRate ||
			entry.GetSampleRateHz() > libraryInventoryMaxRate ||
			entry.GetBitDepth() > 64 ||
			entry.GetChannels() > libraryInventoryMaxChannels {
			return fmt.Errorf("%w: audio quality out of range", ErrLibraryInventoryInvalid)
		}
		if entry.GetVersionCount() > libraryInventoryMaxVersions {
			return fmt.Errorf("%w: version_count out of range", ErrLibraryInventoryInvalid)
		}
		if entry.GetSizeBytes() > 1<<50 || entry.GetVerifiedAtUnix() < 0 {
			return fmt.Errorf("%w: entry size/timestamp out of range", ErrLibraryInventoryInvalid)
		}
		switch strings.ToLower(strings.TrimSpace(entry.GetPinKind())) {
		case "", "deliberate", "auto_cache", "prefetch":
		default:
			return fmt.Errorf("%w: pin_kind", ErrLibraryInventoryInvalid)
		}
	}
	if proto.Size(state) > libraryInventoryMaxPayload {
		return fmt.Errorf("%w: payload exceeds %d bytes", ErrLibraryInventoryInvalid, libraryInventoryMaxPayload)
	}
	return nil
}

// SelectLatestLibraryInventoryStates keeps the newest inventory per device,
// drops expired entries, omits revoked devices and sorts newest first. Pure.
func SelectLatestLibraryInventoryStates(states []*pbv1.LibraryInventoryStateV1, revoked map[string]bool, now time.Time, maxAge time.Duration) []*pbv1.LibraryInventoryStateV1 {
	if maxAge <= 0 {
		maxAge = libraryInventoryDefaultMaxAge
	}
	if maxAge > libraryInventoryMaxMaxAge {
		maxAge = libraryInventoryMaxMaxAge
	}
	cutoff := now.Add(-maxAge).UnixMilli()
	latest := make(map[string]*pbv1.LibraryInventoryStateV1, len(states))
	for _, state := range states {
		if state == nil {
			continue
		}
		deviceID := strings.TrimSpace(state.GetDeviceId())
		if deviceID == "" || revoked[deviceID] {
			continue
		}
		if state.GetUpdatedAtMs() <= 0 || state.GetUpdatedAtMs() < cutoff {
			continue
		}
		current := latest[deviceID]
		if current == nil || newerLibraryInventory(state, current) {
			latest[deviceID] = state
		}
	}
	out := make([]*pbv1.LibraryInventoryStateV1, 0, len(latest))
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

func newerLibraryInventory(candidate, current *pbv1.LibraryInventoryStateV1) bool {
	if candidate.GetUpdatedAtMs() != current.GetUpdatedAtMs() {
		return candidate.GetUpdatedAtMs() > current.GetUpdatedAtMs()
	}
	return candidate.GetRevision() > current.GetRevision()
}

// validateInventoryText bounds a display string and rejects control characters,
// URLs and filesystem paths.
func validateInventoryText(text string, max int) error {
	if len(text) > max {
		return fmt.Errorf("%w: text exceeds %d bytes", ErrLibraryInventoryInvalid, max)
	}
	for _, r := range text {
		if r == 0 || r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: control character", ErrLibraryInventoryInvalid)
		}
	}
	lower := strings.ToLower(strings.TrimSpace(text))
	if strings.Contains(lower, "://") || strings.HasPrefix(lower, "/") ||
		strings.HasPrefix(lower, "\\\\") || strings.HasPrefix(lower, "file:") ||
		strings.Contains(lower, "magnet:") {
		return fmt.Errorf("%w: text carries a URL or path", ErrLibraryInventoryInvalid)
	}
	return nil
}

func validateInventoryContentID(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	if !strings.HasPrefix(id, "sha256:") {
		return fmt.Errorf("%w: content_id must be sha256:<hex>", ErrLibraryInventoryInvalid)
	}
	raw := strings.TrimPrefix(id, "sha256:")
	if len(raw) != 64 {
		return fmt.Errorf("%w: content_id length", ErrLibraryInventoryInvalid)
	}
	if _, err := hex.DecodeString(raw); err != nil {
		return fmt.Errorf("%w: content_id hex", ErrLibraryInventoryInvalid)
	}
	return nil
}

func libraryInventoryChecksum(state *pbv1.LibraryInventoryStateV1) [32]byte {
	clone := proto.Clone(state).(*pbv1.LibraryInventoryStateV1)
	clone.DeviceId = ""
	clone.DeviceName = ""
	clone.Revision = 0
	clone.UpdatedAtMs = 0
	payload, _ := proto.Marshal(clone)
	return sha256.Sum256(payload)
}
