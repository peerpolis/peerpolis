package source

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/peerpolis/peerpolis/internal/control"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

// fillState is one owner-side materialisation request.
type fillState struct {
	mu sync.Mutex

	requestID       string
	key             string
	infoHash        string
	fileIndex       int32
	expectedSize    uint64
	metainfo        []byte
	requesterUserID string
	requesterPeerID string
	createdAt       time.Time
	updatedAt       time.Time

	state         string
	verifiedBytes uint64
	errorCode     string
	transferID    string
	terminal      bool

	// Milestone 18.1: daemon-resolved file identity and lifecycle bookkeeping.
	filePath       string
	fileSize       uint64
	mimeType       string
	metadataSource pbv1.DebridSourceMetadataSource
	files          []*pbv1.DebridSourceFile
	filesTruncated bool

	cancelRequested bool
	cancelSource    string
	cancelledCh     chan struct{}
	cancelledOnce   sync.Once
	bytesFetched    uint64
	charged         bool
	// librarySatisfied marks a fill answered from the owner's unified library, so it
	// never charges provider budget (Milestone 19.1).
	librarySatisfied bool
	counted          bool
	queuedCounted    bool
	retainedUntil    time.Time

	sessions      map[*ownerSession]struct{}
	observedCh    chan struct{}
	observedOnce  sync.Once
	declinedCh    chan struct{}
	declinedOnce  sync.Once
	declineReason string
}

func fillKey(hash string, fileIndex int32) string {
	return strings.ToLower(strings.TrimSpace(hash)) + "|" + fmt.Sprintf("%d", fileIndex)
}

func newFillState(requestID, hash string, fileIndex int32, expectedSize uint64, metainfo []byte, userID, peerID string, now time.Time, meta fillMeta) *fillState {
	return &fillState{
		requestID:       requestID,
		key:             fillKey(hash, fileIndex),
		infoHash:        hash,
		fileIndex:       fileIndex,
		expectedSize:    expectedSize,
		metainfo:        append([]byte(nil), metainfo...),
		requesterUserID: userID,
		requesterPeerID: peerID,
		createdAt:       now,
		updatedAt:       now,
		state:           stateQueued,
		filePath:        meta.FilePath,
		fileSize:        meta.FileSize,
		mimeType:        meta.MimeType,
		metadataSource:  meta.Source,
		files:           meta.Files,
		filesTruncated:  meta.FilesTruncated,
		sessions:        make(map[*ownerSession]struct{}),
		observedCh:      make(chan struct{}),
		declinedCh:      make(chan struct{}),
		cancelledCh:     make(chan struct{}),
	}
}

// applyMeta upgrades a deduped fill with metainfo resolved from a later
// requester, so a hash-only first request does not pin the fill to "no
// metadata" when another requester supplies it.
func (f *fillState) applyMeta(meta fillMeta) {
	if meta.Source == pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_NONE {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.terminal || f.metadataSource != pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_NONE {
		return
	}
	f.filePath = meta.FilePath
	f.fileSize = meta.FileSize
	f.mimeType = meta.MimeType
	f.metadataSource = meta.Source
	f.files = meta.Files
	f.filesTruncated = meta.FilesTruncated
}

func (f *fillState) isCancelled() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancelRequested
}

func (f *fillState) isTerminal() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.terminal
}

func (f *fillState) requestCancel(source string) bool {
	f.mu.Lock()
	if f.terminal || f.cancelRequested {
		f.mu.Unlock()
		return false
	}
	f.cancelRequested = true
	if f.cancelSource == "" {
		f.cancelSource = source
	}
	f.mu.Unlock()
	f.cancelledOnce.Do(func() { close(f.cancelledCh) })
	return true
}

func (f *fillState) snapshotBytes() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bytesFetched
}

func (f *fillState) addSession(sess *ownerSession) {
	f.mu.Lock()
	f.sessions[sess] = struct{}{}
	f.mu.Unlock()
}

func (f *fillState) removeSession(sess *ownerSession) {
	f.mu.Lock()
	delete(f.sessions, sess)
	f.mu.Unlock()
}

func (f *fillState) sessionCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sessions)
}

func (f *fillState) observe(transferID string) bool {
	f.mu.Lock()
	if f.terminal {
		f.mu.Unlock()
		return false
	}
	if f.transferID == "" {
		f.transferID = transferID
	}
	f.mu.Unlock()
	f.observedOnce.Do(func() { close(f.observedCh) })
	return true
}

func (f *fillState) decline(reason string) {
	f.mu.Lock()
	f.declineReason = reason
	f.mu.Unlock()
	f.declinedOnce.Do(func() { close(f.declinedCh) })
}

func (f *fillState) isServingOrActive() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.terminal
}

func (f *fillState) snapshot() (state string, verified uint64, errCode, transferID string, metainfo []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state, f.verifiedBytes, f.errorCode, f.transferID, append([]byte(nil), f.metainfo...)
}

func (f *fillState) setState(state string, verified uint64, errCode string) {
	f.mu.Lock()
	f.state = state
	if verified > f.verifiedBytes {
		f.verifiedBytes = verified
	}
	f.errorCode = errCode
	f.updatedAt = time.Now().UTC()
	f.mu.Unlock()
}

func (f *fillState) closeSessions() {
	f.mu.Lock()
	sessions := make([]*ownerSession, 0, len(f.sessions))
	for sess := range f.sessions {
		sessions = append(sessions, sess)
	}
	f.sessions = make(map[*ownerSession]struct{})
	f.mu.Unlock()
	for _, sess := range sessions {
		sess.close()
	}
}

// ownerSession is one requester connection to this source peer.
type ownerSession struct {
	stream network.Stream
	userID string
	peerID string
	// requestID is the id the client supplied; fillRequestID is the deduped fill
	// that actually serves it (they differ for attached duplicate requests).
	requestID     string
	fillRequestID string
	capabilities  []string

	mu     sync.Mutex
	closed bool
}

func (o *ownerSession) supports(capability string) bool {
	if o == nil {
		return false
	}
	for _, c := range o.capabilities {
		if c == capability {
			return true
		}
	}
	return false
}

func (o *ownerSession) send(typ string, payload any) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return errors.New("source session closed")
	}
	_ = o.stream.SetWriteDeadline(time.Now().Add(statusWriteLimit))
	if err := writeFrame(o.stream, typ, payload); err != nil {
		o.closed = true
		return err
	}
	return nil
}

func (o *ownerSession) close() {
	o.mu.Lock()
	o.closed = true
	o.mu.Unlock()
	_ = o.stream.Close()
}

func (s *Service) handleStream(st network.Stream) {
	if !s.cfg.Enabled {
		_ = st.Reset()
		return
	}
	remote := st.Conn().RemotePeer()
	br := bufio.NewReader(st)
	_ = st.SetDeadline(time.Now().Add(handshakeTimeout))

	typ, payload, err := readFrame(br, maxFrameBytes)
	if err != nil || typ != wireTypeHello {
		s.rejectStream(st, "", errUnauthorized)
		return
	}
	hello, err := decodePayload[wireHello](payload)
	if err != nil || len(hello.DeviceCert) == 0 {
		s.rejectStream(st, "", errUnauthorized)
		return
	}
	cert := &pbv1.DeviceCertificate{}
	if err := proto.Unmarshal(hello.DeviceCert, cert); err != nil {
		s.rejectStream(st, "", errUnauthorized)
		return
	}
	now := s.clock().UTC()
	if err := control.VerifyDeviceCertMatchesPeer(cert, remote, now); err != nil {
		s.rejectStream(st, "", errUnauthorized)
		return
	}
	if hello.IssuedAtMS <= 0 || absDuration(now.Sub(time.UnixMilli(hello.IssuedAtMS))) > 10*time.Minute {
		s.rejectStream(st, "", errUnauthorized)
		return
	}
	userID, err := s.requesterUserID(cert)
	if err != nil {
		s.rejectStream(st, "", errUnauthorized)
		return
	}
	if !s.allowlisted(userID) {
		s.rejectStream(st, "", errPolicyDenied)
		return
	}
	ack := wireHelloAck{
		Version:              protocolVersion,
		SessionID:            randomID(),
		PeerID:               s.deps.Host.PeerID().String(),
		ServerNonce:          mustRandom(16),
		MaxFileBytes:         s.cfg.MaxFileBytes,
		MaxConcurrent:        uint32(s.cfg.MaxConcurrentFills),
		MaxRequestsPerMinute: uint32(s.cfg.RequestsPerMinute),
		PeerAddrs:            s.publicPeerAddrs(),
		Capabilities:         []string{capabilityCancelFillV1},
	}
	if err := writeFrame(st, wireTypeHelloAck, ack); err != nil {
		_ = st.Reset()
		return
	}

	_ = st.SetDeadline(time.Now().Add(requestTimeout))
	typ, payload, err = readFrame(br, maxFrameBytes)
	if err != nil || typ != wireTypeRequest {
		s.rejectStream(st, "", errInternal)
		return
	}
	req, err := decodePayload[wireRequest](payload)
	if err != nil {
		s.rejectStream(st, "", errInternal)
		return
	}
	_ = st.SetDeadline(time.Time{})

	hash, verr := NormalizeInfoHash(req.InfoHash)
	if verr != nil {
		s.rejectStream(st, req.RequestID, errInvalidHash)
		return
	}
	if req.FileIndex < 0 {
		s.rejectStream(st, req.RequestID, errInternal)
		return
	}
	if req.ExpectedSize > s.cfg.MaxFileBytes {
		s.rejectStream(st, req.RequestID, errFileTooLarge)
		return
	}
	if err := VerifyMetainfo(req.Metainfo, hash); err != nil {
		s.rejectStream(st, req.RequestID, errInvalidMetainfo)
		return
	}
	meta, merr := s.resolveFillMeta(hash, req.FileIndex, req.Metainfo)
	if merr != nil {
		s.rejectStream(st, req.RequestID, errInvalidMetainfo)
		return
	}
	if meta.Source != pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_NONE &&
		req.ExpectedSize > 0 && meta.FileSize > 0 && req.ExpectedSize != meta.FileSize {
		s.rejectStream(st, req.RequestID, errInvalidMetainfo)
		return
	}
	requestID := strings.TrimSpace(req.RequestID)
	if requestID == "" {
		requestID = randomID()
	}
	session := &ownerSession{
		stream:       st,
		userID:       userID,
		peerID:       remote.String(),
		requestID:    requestID,
		capabilities: append([]string(nil), hello.Capabilities...),
	}
	f := s.acceptRequest(session, requestID, hash, req.FileIndex, req.ExpectedSize, req.Metainfo, userID, remote, meta)
	if f == nil {
		return
	}
	session.fillRequestID = f.requestID
	defer func() {
		s.detachSession(session.fillRequestID, session)
		_ = st.Close()
	}()
	for {
		typ, payload, err := readFrame(br, maxFrameBytes)
		if err != nil {
			// A dropped session loses interest: cancel the fill if nobody else wants it.
			s.sessionLostInterest(session)
			return
		}
		switch typ {
		case wireTypeCancel:
			cancel, derr := decodePayload[wireCancel](payload)
			if derr != nil || !s.cancelTargetsSession(session, cancel.RequestID) {
				s.sessionLostInterest(session)
				return
			}
			s.handleRequesterCancel(session)
			return
		case wireTypeHello:
			s.sessionLostInterest(session)
			return
		}
	}
}

func (s *Service) allowlisted(userID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.allowlistedLocked(userID)
}

func (s *Service) acceptRequest(session *ownerSession, requestID, hash string, fileIndex int32, expectedSize uint64, metainfo []byte, userID string, remote peer.ID, meta fillMeta) *fillState {
	now := s.clock().UTC()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.rejectStream(session.stream, requestID, errInternal)
		return nil
	}
	s.resetBudgetLocked(now)
	if s.cfg.DailyMaxFills > 0 && s.budget.fills >= s.cfg.DailyMaxFills {
		s.mu.Unlock()
		s.rejectStream(session.stream, requestID, errBudgetExhausted)
		return nil
	}
	if s.cfg.DailyBudgetBytes > 0 && s.budget.bytes >= s.cfg.DailyBudgetBytes {
		s.mu.Unlock()
		s.rejectStream(session.stream, requestID, errBudgetExhausted)
		return nil
	}
	if err := s.checkRequesterUsageLocked(now, userID); err != nil {
		s.mu.Unlock()
		s.rejectStream(session.stream, requestID, errQuotaExceeded)
		return nil
	}
	key := fillKey(hash, fileIndex)
	if existing := s.fills[key]; existing != nil && existing.isServingOrActive() {
		existing.addSession(session)
		existing.applyMeta(meta)
		s.recordRequesterUsageLocked(now, userID)
		s.mu.Unlock()
		s.persistFill(existing)
		session.fillRequestID = existing.requestID
		_ = session.send(wireTypeAccepted, wireAccepted{RequestID: existing.requestID})
		s.pushStatusTo(existing, session)
		return existing
	}
	if s.queued >= s.cfg.QueueSize {
		s.mu.Unlock()
		s.rejectStream(session.stream, requestID, errQueueFull)
		return nil
	}
	f := newFillState(requestID, hash, fileIndex, expectedSize, metainfo, userID, remote.String(), now, meta)
	f.addSession(session)
	s.fills[key] = f
	s.byRequest[requestID] = f
	s.queued++
	f.queuedCounted = true
	s.recordRequesterUsageLocked(now, userID)
	s.mu.Unlock()

	session.fillRequestID = requestID
	if err := session.send(wireTypeAccepted, wireAccepted{RequestID: requestID}); err != nil {
		s.finishFill(f, stateCancelled, errCancelled, 0)
		return nil
	}
	s.persistFill(f)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runFill(f)
	}()
	return f
}

func (s *Service) rejectStream(st network.Stream, requestID, reason string) {
	_ = st.SetWriteDeadline(time.Now().Add(statusWriteLimit))
	_ = writeFrame(st, wireTypeRejected, wireRejected{RequestID: requestID, Reason: reason})
	_ = st.Close()
}

func (s *Service) detachSession(requestID string, sess *ownerSession) {
	s.mu.Lock()
	f := s.byRequest[requestID]
	s.mu.Unlock()
	if f != nil {
		f.removeSession(sess)
	}
}

func (s *Service) runFill(f *fillState) {
	if !s.cfg.Enabled || f.isTerminal() || f.isCancelled() || f.sessionCount() == 0 {
		if !f.isTerminal() {
			s.finishFill(f, stateCancelled, errCancelled, f.snapshotBytes())
		}
		return
	}
	select {
	case s.sem <- struct{}{}:
	case <-s.ctx.Done():
		s.finishFill(f, stateCancelled, errCancelled, f.snapshotBytes())
		return
	}
	defer func() { <-s.sem }()

	s.mu.Lock()
	s.takeQueuedSlotLocked(f)
	s.active++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if s.active > 0 {
			s.active--
		}
		s.mu.Unlock()
	}()
	if f.isTerminal() || f.isCancelled() {
		return
	}

	// Persist hash-verified metainfo BEFORE dispatching the fill so a fast owner
	// client calling OpenDebridPublicStream always finds the offline metadata.
	if err := s.persistMetainfo(f); err != nil {
		s.logger.Warn("debrid source metainfo persistence failed", "request_id", f.requestID, "err", err)
	}

	// Milestone 19.1: when the owner's unified library already holds the requested
	// file, satisfy the fill from the library without spending provider quota.
	if s.librarySatisfiesFill(f) {
		return
	}

	if !s.dispatchToOwner(f) {
		if f.isCancelled() {
			return
		}
		s.finishFill(f, stateFailed, errOwnerOffline, 0)
		return
	}
	if f.isCancelled() {
		return
	}

	timeout := time.Duration(s.cfg.FillTimeoutSeconds) * time.Second
	select {
	case <-f.observedCh:
		s.monitorTransfer(f, timeout)
	case <-f.declinedCh:
		f.mu.Lock()
		reason := f.declineReason
		f.mu.Unlock()
		s.finishFill(f, stateFailed, sanitizeReason(reason), f.snapshotBytes())
	case <-f.cancelledCh:
		return
	case <-time.After(timeout):
		s.finishFill(f, stateFailed, errTimeout, f.snapshotBytes())
	case <-s.ctx.Done():
		s.finishFill(f, stateCancelled, errCancelled, f.snapshotBytes())
	}
}

// takeQueuedSlotLocked releases the queue slot held by a fill (idempotent).
func (s *Service) takeQueuedSlotLocked(f *fillState) {
	if f == nil || !f.queuedCounted {
		return
	}
	f.queuedCounted = false
	if s.queued > 0 {
		s.queued--
	}
}

// dispatchToOwner waits briefly for the local client to subscribe to fill
// events, then delivers the event. If no client is connected the fill fails
// with SOURCE_OWNER_OFFLINE rather than silently consuming provider budget.
func (s *Service) dispatchToOwner(f *fillState) bool {
	if s.dispatchFill(f) {
		return true
	}
	deadline := time.NewTimer(ownerReadyWait)
	defer deadline.Stop()
	for {
		select {
		case <-s.subNotify:
			if s.dispatchFill(f) {
				return true
			}
		case <-deadline.C:
			return false
		case <-s.ctx.Done():
			return false
		case <-f.cancelledCh:
			return false
		case <-f.declinedCh:
			return true
		}
	}
}

// monitorTransfer follows the daemon-owned transfer. Only SEEDING proves full
// cryptographic verification; COMPLETED means the HTTPS ingest finished but
// piece verification has not, so it is bounded by the verification grace period
// and never reported as VERIFIED.
func (s *Service) monitorTransfer(f *fillState, timeout time.Duration) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(ownerPollInterval)
	defer ticker.Stop()
	f.mu.Lock()
	transferID := f.transferID
	f.mu.Unlock()
	grace := time.Duration(s.cfg.VerificationGraceSeconds) * time.Second
	if grace <= 0 {
		grace = timeout
	}
	var completedAt time.Time
	for {
		select {
		case <-s.ctx.Done():
			s.finishFill(f, stateCancelled, errCancelled, f.snapshotBytes())
			return
		case <-f.cancelledCh:
			// Cancellation path already finalized the fill.
			return
		case <-deadline.C:
			s.finishFill(f, stateFailed, errTimeout, f.snapshotBytes())
			return
		case <-ticker.C:
			status := s.deps.Transfers.Get(transferID)
			if status == nil {
				continue
			}
			verified := status.GetBytesDownloaded()
			s.trackFillBytes(f, verified)
			switch status.GetState() {
			case pbv1.TransferState_TRANSFER_STATE_ERROR:
				s.finishFill(f, stateFailed, errProviderUnavail, verified)
				return
			case pbv1.TransferState_TRANSFER_STATE_CANCELED:
				s.finishFill(f, stateCancelled, errCancelled, verified)
				return
			case pbv1.TransferState_TRANSFER_STATE_SEEDING:
				if verified == 0 {
					verified = status.GetTotalBytes()
				}
				s.finishFill(f, stateVerified, "", verified)
				return
			case pbv1.TransferState_TRANSFER_STATE_COMPLETED:
				// Ingest complete, verification not proven yet. Wait for SEEDING
				// within the grace window, then fail honestly.
				if completedAt.IsZero() {
					completedAt = s.clock().UTC()
				}
				if s.clock().UTC().Sub(completedAt) >= grace {
					s.finishFill(f, stateFailed, errUnverified, verified)
					return
				}
				s.updateFillStatus(f, stateFetching, verified, "")
			default:
				s.updateFillStatus(f, stateFetching, verified, "")
			}
		}
	}
}

func (s *Service) trackFillBytes(f *fillState, bytes uint64) {
	f.mu.Lock()
	if bytes > f.bytesFetched {
		f.bytesFetched = bytes
	}
	f.mu.Unlock()
}

func (s *Service) updateFillStatus(f *fillState, state string, verified uint64, errCode string) {
	f.setState(state, verified, errCode)
	s.pushStatus(f)
	s.persistFill(f)
}

// finishFill moves a fill to a terminal state exactly once, updates budgets and
// retention, and notifies attached sessions. A VERIFIED fill is not terminal:
// it keeps serving until the retention deadline or cancellation.
func (s *Service) finishFill(f *fillState, state, errCode string, verified uint64) {
	now := s.clock().UTC()
	f.mu.Lock()
	if f.terminal {
		f.mu.Unlock()
		return
	}
	f.state = state
	if verified > f.verifiedBytes {
		f.verifiedBytes = verified
	}
	if verified > f.bytesFetched {
		f.bytesFetched = verified
	}
	f.errorCode = errCode
	f.updatedAt = now
	terminal := isTerminalState(state)
	f.terminal = terminal
	charge := verified
	chargeBytes := !f.charged && !f.librarySatisfied && (f.transferID != "" || verified > 0)
	if chargeBytes {
		f.charged = true
	}
	var retainedUntil time.Time
	if state == stateVerified {
		retainedUntil = now.Add(time.Duration(s.cfg.RetentionSeconds) * time.Second)
	}
	f.retainedUntil = retainedUntil
	f.mu.Unlock()

	s.mu.Lock()
	// Provider spend is charged with the bytes actually fetched on EVERY
	// disposition (verified, failed, timed out, cancelled). Never refunded.
	if chargeBytes && charge > 0 {
		s.budget.bytes += charge
	}
	if state == stateVerified {
		s.retention[f.key] = retainedUntil
		s.retainedBytes[f.key] = verified
		s.retainedTotal += verified
	}
	if terminal {
		s.takeQueuedSlotLocked(f)
		delete(s.fills, f.key)
		delete(s.byRequest, f.requestID)
		s.dropRetainedAccountingLocked(f.key)
	}
	s.mu.Unlock()

	if state == stateVerified {
		if err := s.deps.Retention.RetainDebridSource(f.infoHash, int(f.fileIndex), retainedUntil); err != nil {
			s.logger.Warn("debrid source retain failed", "request_id", f.requestID, "err", err)
		}
		s.logger.Info("debrid source verified", "info_hash", f.infoHash, "file_index", f.fileIndex, "bytes", verified)
		s.enforceRetentionBudget(now)
	}
	if terminal {
		s.deps.Retention.ReleaseDebridSource(f.infoHash, int(f.fileIndex))
	}
	s.pushStatus(f)
	s.persistFill(f)
	if terminal {
		f.closeSessions()
	}
}

// librarySatisfiesFill answers a fill from the owner's unified library when the
// target file is already canonical content. It re-opens reciprocal public seeding
// from the library, reports VERIFIED/SEEDING without charging provider budget, and
// keeps the normal retention window. Returns true when the fill was satisfied.
func (s *Service) librarySatisfiesFill(f *fillState) bool {
	if s == nil || f == nil || s.deps.LibraryFillLookup == nil {
		return false
	}
	f.mu.Lock()
	infoHash := f.infoHash
	fileIndex := int(f.fileIndex)
	metainfoBytes := append([]byte(nil), f.metainfo...)
	size := f.fileSize
	if size == 0 {
		size = f.expectedSize
	}
	f.mu.Unlock()

	contentID, ok := s.deps.LibraryFillLookup(s.ctx, infoHash, fileIndex, metainfoBytes)
	if !ok {
		return false
	}
	if s.deps.SeedFromLibrary != nil {
		if err := s.deps.SeedFromLibrary(s.ctx, infoHash, fileIndex); err != nil {
			s.logger.Warn("debrid source library fill: reopen public seeding failed",
				"info_hash", infoHash, "file_index", fileIndex, "err", err)
		}
	}
	f.mu.Lock()
	f.librarySatisfied = true
	f.mu.Unlock()
	s.logger.Info("debrid source fill satisfied from library",
		"info_hash", infoHash, "file_index", fileIndex,
		"content_id", contentID, "bytes", size, "provider_spend", false)
	s.finishFill(f, stateVerified, "", size)
	return true
}

// enforceRetentionBudget expires the oldest retained source caches until the
// configured MaxCacheBytes bound is respected. It runs after a fill is retained.
func (s *Service) enforceRetentionBudget(now time.Time) {
	s.mu.Lock()
	var victims []*fillState
	for s.retainedTotal > s.cfg.MaxCacheBytes && len(s.retention) > 0 {
		victimKey := ""
		var victimUntil time.Time
		for key, until := range s.retention {
			if victimKey == "" || until.Before(victimUntil) {
				victimKey = key
				victimUntil = until
			}
		}
		if victimKey == "" {
			break
		}
		if f := s.fills[victimKey]; f != nil {
			victims = append(victims, f)
		}
		s.dropRetainedAccountingLocked(victimKey)
	}
	s.mu.Unlock()
	for _, f := range victims {
		s.expireVerified(f)
	}
}

func (s *Service) dropRetainedAccountingLocked(key string) {
	if bytes, ok := s.retainedBytes[key]; ok {
		if s.retainedTotal >= bytes {
			s.retainedTotal -= bytes
		} else {
			s.retainedTotal = 0
		}
		delete(s.retainedBytes, key)
	}
	delete(s.retention, key)
}

// expireVerified moves a retained VERIFIED fill to EXPIRED when its retention
// deadline passes.
func (s *Service) expireVerified(f *fillState) {
	now := s.clock().UTC()
	f.mu.Lock()
	if f.state != stateVerified {
		f.mu.Unlock()
		return
	}
	f.state = stateExpired
	f.terminal = true
	f.updatedAt = now
	f.retainedUntil = time.Time{}
	f.mu.Unlock()
	s.mu.Lock()
	delete(s.fills, f.key)
	delete(s.byRequest, f.requestID)
	s.dropRetainedAccountingLocked(f.key)
	s.mu.Unlock()
	s.deps.Retention.ReleaseDebridSource(f.infoHash, int(f.fileIndex))
	s.pushStatus(f)
	s.persistFill(f)
	f.closeSessions()
}

func (s *Service) pushStatus(f *fillState) {
	f.mu.Lock()
	sessions := make([]*ownerSession, 0, len(f.sessions))
	for sess := range f.sessions {
		sessions = append(sessions, sess)
	}
	f.mu.Unlock()
	for _, sess := range sessions {
		s.pushStatusTo(f, sess)
	}
}

// wireStateFor projects the internal retained VERIFIED state to the wire. A
// requester that advertised seeding_state_v1 sees SEEDING (verified and actively
// seeding); legacy requesters keep receiving VERIFIED so their M26 UI keeps the
// play action.
func wireStateFor(f *fillState, sess *ownerSession) string {
	if f == nil {
		return ""
	}
	f.mu.Lock()
	state := f.state
	f.mu.Unlock()
	if state == stateVerified && sess != nil && sess.supports(capabilitySeedingStateV1) {
		return stateSeeding
	}
	return state
}

func (s *Service) pushStatusTo(f *fillState, sess *ownerSession) {
	state, verified, errCode, _, metainfo := f.snapshot()
	wireState := state
	if state == stateVerified && sess != nil && sess.supports(capabilitySeedingStateV1) {
		wireState = stateSeeding
	}
	status := wireStatus{
		RequestID:     f.requestID,
		State:         wireState,
		VerifiedBytes: verified,
		PeerAddrs:     s.publicPeerAddrs(),
		Metainfo:      metainfo,
		ErrorCode:     errCode,
	}
	if err := sess.send(wireTypeStatus, status); err != nil {
		f.removeSession(sess)
	}
}

// persistMetainfo writes hash-verified metainfo so the owner's daemon can ingest
// without a DHT round-trip (loadDebridMetaInfo reads manifests/<hash>.torrent).
func (s *Service) persistMetainfo(f *fillState) error {
	f.mu.Lock()
	data := append([]byte(nil), f.metainfo...)
	infoHash := f.infoHash
	f.mu.Unlock()
	if len(data) == 0 || s.deps.ManifestsDir == "" {
		return nil
	}
	path := fmt.Sprintf("%s/%s.torrent", strings.TrimRight(s.deps.ManifestsDir, "/"), infoHash)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil
		}
		return err
	}
	defer func() { _ = file.Close() }()
	_, err = file.Write(data)
	return err
}

func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

func mustRandom(n int) []byte {
	buf, err := randomToken(n)
	if err != nil {
		return nil
	}
	return buf
}
