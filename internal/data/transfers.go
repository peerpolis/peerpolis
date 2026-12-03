package data

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"log/slog"

	"github.com/anacrolix/torrent"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultTransferEmitInterval is the default minimum interval between progress events
	// delivered to a single WatchTransfers subscriber.
	DefaultTransferEmitInterval = 250 * time.Millisecond
	// MinTransferEmitInterval clamps subscriber-requested throttling.
	MinTransferEmitInterval = 50 * time.Millisecond
	// MaxTransferEmitInterval clamps subscriber-requested throttling.
	MaxTransferEmitInterval = 5 * time.Second
	// DefaultTransferRetention keeps terminal transfer snapshots available to GetTransferStatus.
	DefaultTransferRetention = 10 * time.Minute
	// transferRateAlpha is the EWMA smoothing factor for rolling byte-rate estimates.
	transferRateAlpha = 0.5
)

// TransferFilter selects the transfers returned by Snapshot and published by Subscribe.
// An empty filter matches every active or recently finished transfer.
type TransferFilter struct {
	TransferID      string
	InfoHashAliases []string
	PiecesRootHex   string
	SourceKinds     []pbv1.TransferSourceKind
}

// TransferRegistration describes a newly started transfer.
type TransferRegistration struct {
	TransferID      string
	GroupID         string
	PiecesRootHex   string
	InfoHash        string
	InfoHashAliases []string
	FileIndex       int
	FilePath        string
	SourceKind      pbv1.TransferSourceKind
	TotalBytes      uint64
}

// transferBinding links a tracked transfer to its live swarm/torrent objects for telemetry sampling.
type transferBinding struct {
	transferID string
	kind       pbv1.TransferSourceKind
	groupID    string
	torrent    *torrent.Torrent
	file       *torrent.File
	debrid     *debridStream
	external   *externalSwarm
	active     *activeSwarm
}

type transferRateSample struct {
	at    time.Time
	bytes uint64
}

type transferEntry struct {
	status       *pbv1.TransferStatus
	hashKeys     map[string]struct{}
	readOffset   int64
	lastDownload transferRateSample
	lastUpload   transferRateSample
	// endedPublished guarantees at most one ENDED event per transfer entry, even
	// when Complete/Fail/Cancel race each other.
	endedPublished bool
}

func (e *transferEntry) cloneStatus() *pbv1.TransferStatus {
	if e == nil || e.status == nil {
		return nil
	}
	return proto.Clone(e.status).(*pbv1.TransferStatus)
}

type pendingTransferEvent struct {
	kind   pbv1.TransferEventKind
	status *pbv1.TransferStatus
	at     time.Time
}

type transferSub struct {
	id          uint64
	filter      TransferFilter
	minInterval time.Duration
	ctx         context.Context
	ch          chan *pbv1.TransferStatusEvent
	wake        chan struct{}

	mu       sync.Mutex
	pending  map[string]*pendingTransferEvent
	lastSent map[string]time.Time
}

// TransferTracker is a thread-safe registry of live and recently finished transfers plus a
// throttled publish/subscribe broker used by the WatchTransfers gRPC stream.
type TransferTracker struct {
	mu      sync.RWMutex
	closed  bool
	entries map[string]*transferEntry
	subs    map[uint64]*transferSub
	nextSub uint64

	clock     func() time.Time
	logger    *slog.Logger
	retention time.Duration
	closeOnce sync.Once
	closedCh  chan struct{}
}

// NewTransferTracker creates a tracker retaining terminal snapshots for retention.
func NewTransferTracker(retention time.Duration, clock func() time.Time, logger *slog.Logger) *TransferTracker {
	if retention <= 0 {
		retention = DefaultTransferRetention
	}
	if clock == nil {
		clock = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &TransferTracker{
		entries:   make(map[string]*transferEntry),
		subs:      make(map[uint64]*transferSub),
		clock:     clock,
		logger:    logger,
		retention: retention,
		closedCh:  make(chan struct{}),
	}
}

// Register creates or refreshes a transfer entry. Re-registering an existing transfer ID keeps
// its live status/rates and only refreshes immutable metadata.
func (t *TransferTracker) Register(reg TransferRegistration) *pbv1.TransferStatus {
	if t == nil {
		return nil
	}
	now := t.clock().UTC()
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil
	}
	t.purgeExpiredLocked(now)

	entry, ok := t.entries[reg.TransferID]
	if ok && entry.status != nil && isCanceledState(entry.status.State) {
		// Transfer IDs are deterministic (torrent hash + file index), so a re-open
		// after CloseTransfer must start a fresh generation instead of staying
		// frozen in CANCELED for the retention window.
		entry = nil
		ok = false
	}
	if !ok {
		entry = &transferEntry{
			status: &pbv1.TransferStatus{
				TransferId:  reg.TransferID,
				State:       pbv1.TransferState_TRANSFER_STATE_BUFFERING,
				UpdatedAtMs: now.UnixMilli(),
			},
			hashKeys: make(map[string]struct{}),
		}
		t.entries[reg.TransferID] = entry
	}
	entry.status.GroupId = reg.GroupID
	entry.status.PiecesRoot = strings.ToLower(strings.TrimSpace(reg.PiecesRootHex))
	entry.status.InfoHash = canonicalTransferHash(reg.InfoHash)
	entry.status.FileIndex = int32(reg.FileIndex)
	entry.status.FilePath = reg.FilePath
	entry.status.SourceKind = reg.SourceKind
	if reg.TotalBytes > 0 {
		entry.status.TotalBytes = reg.TotalBytes
	}
	addTransferHashKey(entry.hashKeys, reg.InfoHash)
	for _, alias := range reg.InfoHashAliases {
		addTransferHashKey(entry.hashKeys, alias)
	}
	if entry.status.InfoHash != "" {
		entry.hashKeys[entry.status.InfoHash] = struct{}{}
	}
	return entry.cloneStatus()
}

// Update applies a mutation to a registered transfer and publishes it to matching subscribers.
// It reports whether the transfer exists.
func (t *TransferTracker) Update(id string, fn func(*pbv1.TransferStatus)) bool {
	if t == nil || fn == nil {
		return false
	}
	now := t.clock().UTC()
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	entry, ok := t.entries[id]
	if !ok {
		t.mu.Unlock()
		return false
	}
	if isCanceledState(entry.status.State) {
		t.mu.Unlock()
		return false
	}
	fn(entry.status)
	entry.status.UpdatedAtMs = now.UnixMilli()
	subs := t.matchingSubsLocked(entry)
	status := entry.cloneStatus()
	t.mu.Unlock()
	t.publish(subs, status, pbv1.TransferEventKind_TRANSFER_EVENT_KIND_PROGRESS)
	return true
}

// UpdateProgress atomically publishes byte progress without disturbing byte-rate estimators.
func (t *TransferTracker) UpdateProgress(id string, downloaded, bufferReady, total uint64) bool {
	return t.Update(id, func(s *pbv1.TransferStatus) {
		if downloaded > s.BytesDownloaded {
			s.BytesDownloaded = downloaded
		}
		s.BufferReadyBytes = bufferReady
		if total > 0 {
			s.TotalBytes = total
		}
	})
}

// Get returns a snapshot of a single transfer, or nil when unknown.
func (t *TransferTracker) Get(id string) *pbv1.TransferStatus {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	entry, ok := t.entries[id]
	if !ok {
		return nil
	}
	return entry.cloneStatus()
}

// SetState transitions a transfer to state. Invalid transitions are ignored (except ERROR and the
// COMPLETED -> SEEDING upgrade used when metadata arrives after an HTTPS-only completion).
func (t *TransferTracker) SetState(id string, state pbv1.TransferState, errMessage string) bool {
	if t == nil {
		return false
	}
	now := t.clock().UTC()
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	entry, ok := t.entries[id]
	if !ok {
		t.mu.Unlock()
		return false
	}
	from := entry.status.State
	if from == state {
		t.mu.Unlock()
		return true
	}
	if !validTransferTransition(from, state) {
		t.mu.Unlock()
		return false
	}
	entry.status.State = state
	entry.status.UpdatedAtMs = now.UnixMilli()
	if state == pbv1.TransferState_TRANSFER_STATE_ERROR {
		entry.status.ErrorMessage = sanitizeTransferError(errMessage)
	} else {
		entry.status.ErrorMessage = ""
	}
	kind := pbv1.TransferEventKind_TRANSFER_EVENT_KIND_STATE_CHANGED
	subs := t.matchingSubsLocked(entry)
	status := entry.cloneStatus()
	t.mu.Unlock()
	t.publish(subs, status, kind)
	return true
}

// ObserveDownloadBytes feeds the cumulative downloaded byte counter and updates the rolling EWMA
// download rate. Counters are monotonic; smaller observations are ignored.
func (t *TransferTracker) ObserveDownloadBytes(id string, bytes uint64) bool {
	return t.observeBytes(id, bytes, true)
}

// ObserveUploadBytes feeds the cumulative uploaded byte counter and updates the rolling EWMA
// upload rate (bytes uploaded are not exposed as a TransferStatus field).
func (t *TransferTracker) ObserveUploadBytes(id string, bytes uint64) bool {
	return t.observeBytes(id, bytes, false)
}

func (t *TransferTracker) observeBytes(id string, bytes uint64, download bool) bool {
	if t == nil {
		return false
	}
	now := t.clock().UTC()
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	entry, ok := t.entries[id]
	if !ok {
		t.mu.Unlock()
		return false
	}
	if isCanceledState(entry.status.State) {
		t.mu.Unlock()
		return false
	}
	if download {
		prev := entry.lastDownload
		if prev.at.IsZero() {
			entry.lastDownload = transferRateSample{at: now, bytes: bytes}
			if bytes > entry.status.BytesDownloaded {
				entry.status.BytesDownloaded = bytes
			}
		} else {
			if bytes < prev.bytes {
				bytes = prev.bytes
			}
			elapsed := now.Sub(prev.at).Seconds()
			if elapsed > 0 {
				instant := float64(bytes-prev.bytes) / elapsed
				smoothed := transferRateAlpha*instant + (1-transferRateAlpha)*float64(entry.status.DownloadBps)
				entry.status.DownloadBps = uint64(maxFloat(smoothed, 0))
				entry.lastDownload = transferRateSample{at: now, bytes: bytes}
			}
			if bytes > entry.status.BytesDownloaded {
				entry.status.BytesDownloaded = bytes
			}
		}
	} else {
		prev := entry.lastUpload
		if prev.at.IsZero() {
			entry.lastUpload = transferRateSample{at: now, bytes: bytes}
		} else {
			if bytes < prev.bytes {
				bytes = prev.bytes
			}
			elapsed := now.Sub(prev.at).Seconds()
			if elapsed > 0 {
				instant := float64(bytes-prev.bytes) / elapsed
				smoothed := transferRateAlpha*instant + (1-transferRateAlpha)*float64(entry.status.UploadBps)
				entry.status.UploadBps = uint64(maxFloat(smoothed, 0))
				entry.lastUpload = transferRateSample{at: now, bytes: bytes}
			}
		}
	}
	entry.status.UpdatedAtMs = now.UnixMilli()
	subs := t.matchingSubsLocked(entry)
	status := entry.cloneStatus()
	t.mu.Unlock()
	t.publish(subs, status, pbv1.TransferEventKind_TRANSFER_EVENT_KIND_PROGRESS)
	return true
}

// SetBufferReady publishes the contiguous buffered byte count ahead of the current read offset.
func (t *TransferTracker) SetBufferReady(id string, bytes uint64, readOffset int64) bool {
	return t.Update(id, func(s *pbv1.TransferStatus) {
		s.BufferReadyBytes = bytes
	})
}

// SetSwarmMetrics publishes live seed/peer counts.
func (t *TransferTracker) SetSwarmMetrics(id string, seeders, peers uint32) bool {
	return t.Update(id, func(s *pbv1.TransferStatus) {
		s.Seeders = seeders
		s.Peers = peers
	})
}

// SetMetadata refreshes resolved metadata (canonical info hash, file path/size, pieces root).
func (t *TransferTracker) SetMetadata(id, infoHash, piecesRootHex, filePath string, totalBytes uint64) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return false
	}
	entry, ok := t.entries[id]
	if !ok {
		t.mu.Unlock()
		return false
	}
	if isCanceledState(entry.status.State) {
		t.mu.Unlock()
		return false
	}
	if infoHash != "" {
		entry.status.InfoHash = canonicalTransferHash(infoHash)
		addTransferHashKey(entry.hashKeys, infoHash)
	}
	if piecesRootHex != "" {
		entry.status.PiecesRoot = strings.ToLower(strings.TrimSpace(piecesRootHex))
	}
	if filePath != "" {
		entry.status.FilePath = filePath
	}
	if totalBytes > 0 {
		entry.status.TotalBytes = totalBytes
	}
	entry.status.UpdatedAtMs = t.clock().UTC().UnixMilli()
	subs := t.matchingSubsLocked(entry)
	status := entry.cloneStatus()
	t.mu.Unlock()
	t.publish(subs, status, pbv1.TransferEventKind_TRANSFER_EVENT_KIND_PROGRESS)
	return true
}

// SetReadOffset records the latest playback read offset for buffer telemetry consumers.
func (t *TransferTracker) SetReadOffset(id string, offset int64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	entry, ok := t.entries[id]
	if ok && !isCanceledState(entry.status.State) {
		entry.readOffset = offset
	}
	t.mu.Unlock()
}

// ReadOffset returns the last recorded playback read offset for a transfer.
func (t *TransferTracker) ReadOffset(id string) int64 {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if entry, ok := t.entries[id]; ok {
		return entry.readOffset
	}
	return 0
}

// Complete marks a transfer COMPLETED and retains it for the retention window.
func (t *TransferTracker) Complete(id string) bool {
	if !t.SetState(id, pbv1.TransferState_TRANSFER_STATE_COMPLETED, "") {
		return false
	}
	t.publishEnded(id)
	return true
}

// Fail marks a transfer ERROR with a sanitized message and retains it for the retention window.
func (t *TransferTracker) Fail(id, errMessage string) bool {
	if !t.SetState(id, pbv1.TransferState_TRANSFER_STATE_ERROR, errMessage) {
		return false
	}
	t.publishEnded(id)
	return true
}

// Cancel transitions a live transfer to CANCELED, freezes its snapshot for the
// retention window, and publishes exactly one ENDED event. A second call is a
// no-op. ERROR keeps its terminal state and sanitized error message (Cancel
// refuses it); COMPLETED may still be canceled while its swarm is alive.
func (t *TransferTracker) Cancel(id string) (*pbv1.TransferStatus, bool) {
	if t == nil {
		return nil, false
	}
	now := t.clock().UTC()
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, false
	}
	entry, ok := t.entries[id]
	if !ok {
		t.mu.Unlock()
		return nil, false
	}
	from := entry.status.State
	if from == pbv1.TransferState_TRANSFER_STATE_CANCELED ||
		!validTransferTransition(from, pbv1.TransferState_TRANSFER_STATE_CANCELED) {
		status := entry.cloneStatus()
		t.mu.Unlock()
		return status, false
	}
	entry.status.State = pbv1.TransferState_TRANSFER_STATE_CANCELED
	entry.status.ErrorMessage = ""
	entry.status.UpdatedAtMs = now.UnixMilli()
	// The final snapshot must be quiescent: no residual rate or peer metrics.
	entry.status.DownloadBps = 0
	entry.status.UploadBps = 0
	entry.status.Seeders = 0
	entry.status.Peers = 0
	status := entry.cloneStatus()
	t.mu.Unlock()
	t.publishEnded(id)
	return status, true
}

// Remove deletes a transfer and publishes a final ENDED event.
func (t *TransferTracker) Remove(id string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	entry, ok := t.entries[id]
	if !ok {
		t.mu.Unlock()
		return
	}
	subs := t.matchingSubsLocked(entry)
	status := entry.cloneStatus()
	alreadyEnded := entry.endedPublished
	entry.endedPublished = true
	delete(t.entries, id)
	t.mu.Unlock()
	if alreadyEnded {
		return
	}
	now := t.clock().UTC()
	for _, sub := range subs {
		sub.enqueue(&pendingTransferEvent{
			kind:   pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED,
			status: status,
			at:     now,
		})
	}
}

// Snapshot returns active/recent transfers matching filter, most recently updated first.
func (t *TransferTracker) Snapshot(filter TransferFilter) []*pbv1.TransferStatus {
	if t == nil {
		return nil
	}
	now := t.clock().UTC()
	t.mu.Lock()
	t.purgeExpiredLocked(now)
	out := make([]*pbv1.TransferStatus, 0, len(t.entries))
	aliases := normalizedTransferHashSet(filter.InfoHashAliases)
	for _, entry := range t.entries {
		if !filter.matches(entry, aliases) {
			continue
		}
		out = append(out, entry.cloneStatus())
	}
	t.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].GetUpdatedAtMs() != out[j].GetUpdatedAtMs() {
			return out[i].GetUpdatedAtMs() > out[j].GetUpdatedAtMs()
		}
		return out[i].GetTransferId() < out[j].GetTransferId()
	})
	return out
}

// Subscribe registers a throttled stream of transfer events. The returned channel is closed when
// ctx is canceled or the tracker is closed. An initial SNAPSHOT event is emitted for each matching
// existing transfer.
func (t *TransferTracker) Subscribe(ctx context.Context, filter TransferFilter, minInterval time.Duration) <-chan *pbv1.TransferStatusEvent {
	ch := make(chan *pbv1.TransferStatusEvent, 16)
	if t == nil {
		close(ch)
		return ch
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if minInterval <= 0 {
		minInterval = DefaultTransferEmitInterval
	}
	if minInterval < MinTransferEmitInterval {
		minInterval = MinTransferEmitInterval
	}
	if minInterval > MaxTransferEmitInterval {
		minInterval = MaxTransferEmitInterval
	}

	now := t.clock().UTC()
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		close(ch)
		return ch
	}
	t.nextSub++
	sub := &transferSub{
		id:          t.nextSub,
		filter:      filter,
		minInterval: minInterval,
		ctx:         ctx,
		ch:          ch,
		wake:        make(chan struct{}, 1),
		pending:     make(map[string]*pendingTransferEvent),
		lastSent:    make(map[string]time.Time),
	}
	t.subs[sub.id] = sub
	aliases := normalizedTransferHashSet(filter.InfoHashAliases)
	for _, entry := range t.entries {
		if filter.matches(entry, aliases) {
			sub.pending[entry.status.TransferId] = &pendingTransferEvent{
				kind:   pbv1.TransferEventKind_TRANSFER_EVENT_KIND_SNAPSHOT,
				status: entry.cloneStatus(),
				at:     now,
			}
		}
	}
	t.mu.Unlock()

	sub.signal()
	go t.runSub(sub)
	return ch
}

// Close cancels all subscriptions and rejects new registrations. It is safe to call multiple times.
func (t *TransferTracker) Close() {
	if t == nil {
		return
	}
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		subs := make([]*transferSub, 0, len(t.subs))
		for _, sub := range t.subs {
			subs = append(subs, sub)
		}
		t.subs = make(map[uint64]*transferSub)
		t.mu.Unlock()
		close(t.closedCh)
		for _, sub := range subs {
			sub.signal()
		}
	})
}

func (t *TransferTracker) runSub(sub *transferSub) {
	defer func() {
		t.mu.Lock()
		if t.subs[sub.id] == sub {
			delete(t.subs, sub.id)
		}
		t.mu.Unlock()
		close(sub.ch)
	}()
	ticker := time.NewTicker(minDuration(sub.minInterval/2, 15*time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-t.closedCh:
			return
		case <-sub.ctx.Done():
			return
		case <-sub.wake:
		case <-ticker.C:
		}
		if !t.dispatchSub(sub) {
			return
		}
	}
}

func (t *TransferTracker) dispatchSub(sub *transferSub) bool {
	now := t.clock().UTC()
	sub.mu.Lock()
	events := make([]*pendingTransferEvent, 0, len(sub.pending))
	for _, ev := range sub.pending {
		if ev.status == nil {
			continue
		}
		if ev.kind == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_SNAPSHOT ||
			ev.kind == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_STATE_CHANGED ||
			ev.kind == pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED ||
			now.Sub(sub.lastSent[ev.status.TransferId]) >= sub.minInterval ||
			sub.lastSent[ev.status.TransferId].IsZero() {
			events = append(events, ev)
		}
	}
	sub.mu.Unlock()

	sort.Slice(events, func(i, j int) bool { return events[i].at.Before(events[j].at) })
	for _, ev := range events {
		select {
		case <-sub.ctx.Done():
			return false
		default:
		}
		select {
		case sub.ch <- &pbv1.TransferStatusEvent{
			Kind:        ev.kind,
			Status:      ev.status,
			TimestampMs: now.UnixMilli(),
		}:
			sub.mu.Lock()
			if cur, ok := sub.pending[ev.status.TransferId]; ok && cur == ev {
				delete(sub.pending, ev.status.TransferId)
			}
			sub.lastSent[ev.status.TransferId] = now
			sub.mu.Unlock()
		case <-sub.ctx.Done():
			return false
		default:
			// Consumer is slow; keep the latest pending snapshot and retry on the next tick.
			return true
		}
	}
	return true
}

func (t *TransferTracker) publish(subs []*transferSub, status *pbv1.TransferStatus, kind pbv1.TransferEventKind) {
	if len(subs) == 0 || status == nil {
		return
	}
	now := t.clock().UTC()
	for _, sub := range subs {
		sub.enqueue(&pendingTransferEvent{kind: kind, status: status, at: now})
	}
}

func (t *TransferTracker) publishEnded(id string) {
	t.mu.Lock()
	entry, ok := t.entries[id]
	if !ok {
		t.mu.Unlock()
		return
	}
	if entry.endedPublished {
		t.mu.Unlock()
		return
	}
	entry.endedPublished = true
	subs := t.matchingSubsLocked(entry)
	status := entry.cloneStatus()
	t.mu.Unlock()
	now := t.clock().UTC()
	for _, sub := range subs {
		sub.enqueue(&pendingTransferEvent{
			kind:   pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED,
			status: status,
			at:     now,
		})
	}
}

func (t *TransferTracker) matchingSubsLocked(entry *transferEntry) []*transferSub {
	if len(t.subs) == 0 {
		return nil
	}
	out := make([]*transferSub, 0, len(t.subs))
	for _, sub := range t.subs {
		if sub.filter.matches(entry, normalizedTransferHashSet(sub.filter.InfoHashAliases)) {
			out = append(out, sub)
		}
	}
	return out
}

func (t *TransferTracker) purgeExpiredLocked(now time.Time) {
	for id, entry := range t.entries {
		state := entry.status.State
		if state != pbv1.TransferState_TRANSFER_STATE_COMPLETED &&
			state != pbv1.TransferState_TRANSFER_STATE_ERROR &&
			state != pbv1.TransferState_TRANSFER_STATE_CANCELED {
			continue
		}
		if now.Sub(time.UnixMilli(entry.status.UpdatedAtMs)) >= t.retention {
			delete(t.entries, id)
		}
	}
}

func (s *transferSub) enqueue(ev *pendingTransferEvent) {
	if s == nil || ev == nil || ev.status == nil {
		return
	}
	s.mu.Lock()
	existing, ok := s.pending[ev.status.TransferId]
	if !ok || eventPriority(ev.kind) >= eventPriority(existing.kind) {
		s.pending[ev.status.TransferId] = ev
	}
	s.mu.Unlock()
	s.signal()
}

func (s *transferSub) signal() {
	if s == nil {
		return
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (f TransferFilter) matches(entry *transferEntry, aliases map[string]struct{}) bool {
	if entry == nil || entry.status == nil {
		return false
	}
	if f.TransferID != "" && entry.status.TransferId != f.TransferID {
		return false
	}
	piecesRoot := strings.ToLower(strings.TrimSpace(f.PiecesRootHex))
	if piecesRoot != "" && entry.status.PiecesRoot != piecesRoot {
		return false
	}
	if len(f.SourceKinds) > 0 {
		matched := false
		for _, kind := range f.SourceKinds {
			if entry.status.SourceKind == kind {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	if len(aliases) > 0 {
		for alias := range aliases {
			if _, ok := entry.hashKeys[alias]; ok {
				return true
			}
		}
		return false
	}
	return true
}

func validTransferTransition(from, to pbv1.TransferState) bool {
	if from == pbv1.TransferState_TRANSFER_STATE_CANCELED {
		return false
	}
	if to == pbv1.TransferState_TRANSFER_STATE_CANCELED {
		switch from {
		case pbv1.TransferState_TRANSFER_STATE_UNSPECIFIED,
			pbv1.TransferState_TRANSFER_STATE_BUFFERING,
			pbv1.TransferState_TRANSFER_STATE_STREAMING,
			pbv1.TransferState_TRANSFER_STATE_DOWNLOADING,
			pbv1.TransferState_TRANSFER_STATE_SEEDING,
			pbv1.TransferState_TRANSFER_STATE_COMPLETED:
			return true
		default:
			return false
		}
	}
	if to == pbv1.TransferState_TRANSFER_STATE_ERROR {
		return from != pbv1.TransferState_TRANSFER_STATE_ERROR
	}
	if from == pbv1.TransferState_TRANSFER_STATE_ERROR {
		return false
	}
	switch from {
	case pbv1.TransferState_TRANSFER_STATE_UNSPECIFIED:
		return to == pbv1.TransferState_TRANSFER_STATE_BUFFERING ||
			to == pbv1.TransferState_TRANSFER_STATE_STREAMING ||
			to == pbv1.TransferState_TRANSFER_STATE_DOWNLOADING ||
			to == pbv1.TransferState_TRANSFER_STATE_SEEDING ||
			to == pbv1.TransferState_TRANSFER_STATE_COMPLETED
	case pbv1.TransferState_TRANSFER_STATE_BUFFERING:
		return to == pbv1.TransferState_TRANSFER_STATE_STREAMING ||
			to == pbv1.TransferState_TRANSFER_STATE_DOWNLOADING ||
			to == pbv1.TransferState_TRANSFER_STATE_SEEDING ||
			to == pbv1.TransferState_TRANSFER_STATE_COMPLETED
	case pbv1.TransferState_TRANSFER_STATE_STREAMING:
		return to == pbv1.TransferState_TRANSFER_STATE_DOWNLOADING ||
			to == pbv1.TransferState_TRANSFER_STATE_SEEDING ||
			to == pbv1.TransferState_TRANSFER_STATE_COMPLETED
	case pbv1.TransferState_TRANSFER_STATE_DOWNLOADING:
		return to == pbv1.TransferState_TRANSFER_STATE_STREAMING ||
			to == pbv1.TransferState_TRANSFER_STATE_SEEDING ||
			to == pbv1.TransferState_TRANSFER_STATE_COMPLETED
	case pbv1.TransferState_TRANSFER_STATE_SEEDING:
		return to == pbv1.TransferState_TRANSFER_STATE_COMPLETED ||
			to == pbv1.TransferState_TRANSFER_STATE_STREAMING ||
			to == pbv1.TransferState_TRANSFER_STATE_DOWNLOADING
	case pbv1.TransferState_TRANSFER_STATE_COMPLETED:
		// Metadata may arrive after an HTTPS-only completion and upgrade the transfer into seeding.
		return to == pbv1.TransferState_TRANSFER_STATE_SEEDING ||
			to == pbv1.TransferState_TRANSFER_STATE_DOWNLOADING
	default:
		return false
	}
}

// isCanceledState reports whether a transfer is in the hard terminal CANCELED
// state whose entry is frozen against further updates.
func isCanceledState(state pbv1.TransferState) bool {
	return state == pbv1.TransferState_TRANSFER_STATE_CANCELED
}

func eventPriority(kind pbv1.TransferEventKind) int {
	switch kind {
	case pbv1.TransferEventKind_TRANSFER_EVENT_KIND_ENDED:
		return 4
	case pbv1.TransferEventKind_TRANSFER_EVENT_KIND_STATE_CHANGED:
		return 3
	case pbv1.TransferEventKind_TRANSFER_EVENT_KIND_SNAPSHOT:
		return 2
	default:
		return 1
	}
}

func canonicalTransferHash(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func addTransferHashKey(set map[string]struct{}, raw string) {
	h := canonicalTransferHash(raw)
	if h == "" {
		return
	}
	set[h] = struct{}{}
}

func normalizedTransferHashSet(aliases []string) map[string]struct{} {
	if len(aliases) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(aliases))
	for _, alias := range aliases {
		if h := canonicalTransferHash(alias); h != "" {
			out[h] = struct{}{}
		}
	}
	return out
}

// sanitizeTransferError keeps only short, non-secret diagnostic text. Callers must pre-resolve any
// URLs/headers into a safe description; this helper additionally strips control characters.
func sanitizeTransferError(msg string) string {
	msg = strings.TrimSpace(strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return ' '
		}
		if r < 0x20 {
			return -1
		}
		return r
	}, msg))
	if len(msg) > 512 {
		msg = msg[:512]
	}
	return msg
}

func maxFloat(v float64, min float64) float64 {
	if v < min {
		return min
	}
	return v
}

func minDuration(a, b time.Duration) time.Duration {
	if a <= 0 {
		return b
	}
	if a < b {
		return a
	}
	return b
}
