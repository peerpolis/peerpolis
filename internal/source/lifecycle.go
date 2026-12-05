package source

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/data"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// cancelAckTimeout bounds how long a requester waits for the owner's status
	// after sending a cancel frame.
	cancelAckTimeout = 5 * time.Second
	// cancelTransferTimeout bounds the daemon-side CloseTransfer call.
	cancelTransferTimeout = 10 * time.Second
	// storeWriteTimeout bounds one persistence write.
	storeWriteTimeout = 5 * time.Second
)

// ---------------------------------------------------------------------------
// Persistence helpers
// ---------------------------------------------------------------------------

func (s *Service) storeCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), storeWriteTimeout)
}

func (s *Service) persistFill(f *fillState) {
	if s == nil || s.store == nil || f == nil {
		return
	}
	rec := s.fillRecord(f)
	ctx, cancel := s.storeCtx()
	defer cancel()
	if err := s.store.Upsert(ctx, rec); err != nil {
		s.logger.Warn("persist debrid source fill failed", "request_id", f.requestID, "err", err)
	}
}

func (s *Service) fillRecord(f *fillState) Record {
	now := s.clock().UTC()
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := Record{
		RequestID:                     f.requestID,
		Role:                          RoleOwner,
		State:                         f.state,
		ErrorCode:                     f.errorCode,
		CancelSource:                  f.cancelSource,
		CancelConfirmed:               f.cancelRequested,
		InfoHash:                      f.infoHash,
		FileIndex:                     f.fileIndex,
		ExpectedSize:                  f.expectedSize,
		FilePath:                      f.filePath,
		FileSize:                      f.fileSize,
		MimeType:                      f.mimeType,
		PeerID:                        f.requesterPeerID,
		RequesterUserID:               f.requesterUserID,
		RequesterPeerID:               f.requesterPeerID,
		FillRequestID:                 f.requestID,
		TransferID:                    f.transferID,
		BytesFetched:                  f.bytesFetched,
		VerifiedBytes:                 f.verifiedBytes,
		RetainedUntil:                 f.retainedUntil,
		CreatedAt:                     f.createdAt,
		UpdatedAt:                     f.updatedAt,
		FillKey:                       f.key,
		ProviderSpendStopped:          f.terminal || f.state == stateVerified,
		ProviderSpendAlreadyCommitted: f.transferID != "" || f.bytesFetched > 0,
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = now
	}
	if f.terminal {
		rec.TerminalAt = rec.UpdatedAt
	}
	return rec
}

func (s *Service) persistRequester(st *requesterState) {
	if s == nil || s.store == nil || st == nil {
		return
	}
	rec := st.record()
	ctx, cancel := s.storeCtx()
	defer cancel()
	if err := s.store.Upsert(ctx, rec); err != nil {
		s.logger.Warn("persist debrid source request failed", "request_id", st.requestID, "err", err)
	}
}

// recoverInterrupted marks every non-terminal row from a previous process as
// FAILED/INTERRUPTED, releases owner retention markers, and prunes history.
func (s *Service) recoverInterrupted(ctx context.Context) error {
	now := s.clock().UTC()
	owners, err := s.store.MarkInterrupted(ctx, now)
	if err != nil {
		return err
	}
	for _, rec := range owners {
		s.deps.Retention.ReleaseDebridSource(rec.InfoHash, int(rec.FileIndex))
	}
	olderThan := now.Add(-time.Duration(s.cfg.HistoryRetentionSeconds) * time.Second)
	if _, perr := s.store.Prune(ctx, olderThan, s.cfg.HistoryMaxEntries); perr != nil {
		s.logger.Warn("prune debrid source history failed", "err", perr)
	}
	if len(owners) > 0 {
		s.logger.Info("debrid source recovered interrupted records", "count", len(owners))
	}
	return nil
}

// ---------------------------------------------------------------------------
// Owner-side interest and cancellation
// ---------------------------------------------------------------------------

func (s *Service) cancelTargetsSession(sess *ownerSession, requestID string) bool {
	id := strings.TrimSpace(requestID)
	if sess == nil || id == "" {
		return false
	}
	return id == sess.requestID || id == sess.fillRequestID
}

// sessionLostInterest removes a session and cancels the fill only when no other
// requester remains and the fill is not retained as VERIFIED.
func (s *Service) sessionLostInterest(sess *ownerSession) {
	if sess == nil {
		return
	}
	s.mu.Lock()
	f := s.byRequest[sess.fillRequestID]
	s.mu.Unlock()
	if f == nil {
		return
	}
	f.removeSession(sess)
	s.maybeCancelFill(f, "requester")
}

// maybeCancelFill cancels a fill for lost requester interest. A retained
// VERIFIED fill keeps seeding under the owner's retention policy.
func (s *Service) maybeCancelFill(f *fillState, source string) {
	if f == nil {
		return
	}
	f.mu.Lock()
	state := f.state
	terminal := f.terminal
	f.mu.Unlock()
	if terminal || state == stateVerified {
		return
	}
	if f.sessionCount() > 0 {
		return
	}
	if !f.requestCancel(source) {
		return
	}
	s.closeTransferForFill(f)
	s.finishFill(f, stateCancelled, errCancelled, s.refreshFillBytes(f))
}

// handleRequesterCancel answers a wire cancel frame truthfully: STOPPED only
// when the fill actually stopped for everyone, CONTINUES_RETENTION when the
// owner's retention keeps a VERIFIED fill seeding.
func (s *Service) handleRequesterCancel(sess *ownerSession) {
	if sess == nil {
		return
	}
	s.mu.Lock()
	f := s.byRequest[sess.fillRequestID]
	s.mu.Unlock()
	if f == nil {
		return
	}
	// Remove this session first so finishFill's closeSessions does not race the
	// status frame we are about to send on it.
	f.removeSession(sess)
	s.maybeCancelFill(f, "requester")

	f.mu.Lock()
	state, verified, errCode := f.state, f.verifiedBytes, f.errorCode
	f.mu.Unlock()
	status := wireStatus{
		RequestID:     f.requestID,
		State:         state,
		VerifiedBytes: verified,
		PeerAddrs:     s.publicPeerAddrs(),
		Metainfo:      nil,
		ErrorCode:     errCode,
	}
	switch {
	case state == stateCancelled:
		status.CancelOutcome = cancelOutcomeStopped
	case state == stateVerified:
		status.CancelOutcome = cancelOutcomeContinuesRetention
	case isTerminalState(state):
		status.CancelOutcome = cancelOutcomeAlreadyTerminal
	}
	_ = sess.send(wireTypeStatus, status)
}

// refreshFillBytes reads the current fetched-byte count from the transfer tracker
// before a disposition so cancellation/failure charges real spend, not a stale 0.
func (s *Service) refreshFillBytes(f *fillState) uint64 {
	if f == nil {
		return 0
	}
	f.mu.Lock()
	transferID := f.transferID
	f.mu.Unlock()
	if transferID != "" {
		if status := s.deps.Transfers.Get(transferID); status != nil {
			s.trackFillBytes(f, status.GetBytesDownloaded())
		}
	}
	return f.snapshotBytes()
}

// cancelFill is the owner-role cancellation path used by CancelDebridSource.
func (s *Service) cancelFill(ctx context.Context, requestID string) *pbv1.DebridSourceCancelOutcome {
	id := strings.TrimSpace(requestID)
	if id == "" {
		return nil
	}
	s.mu.Lock()
	f := s.byRequest[id]
	s.mu.Unlock()
	if f == nil {
		return nil
	}
	f.mu.Lock()
	prev, terminal := f.state, f.terminal
	f.mu.Unlock()
	if terminal {
		rec := s.fillRecord(f)
		return cancelOutcomeFromRecord(rec, prev, errAlreadyTerminal, true)
	}
	f.requestCancel("owner")
	s.closeTransferForFill(f)
	s.finishFill(f, stateCancelled, errCancelled, s.refreshFillBytes(f))
	rec := s.fillRecord(f)
	out := cancelOutcomeFromRecord(rec, prev, "", false)
	out.ProviderSpendStopped = true
	out.ProviderSpendAlreadyCommitted = rec.ProviderSpendAlreadyCommitted
	out.RetentionContinues = false
	return out
}

// closeTransferForFill stops daemon-side provider bandwidth for a fill that
// already has a transfer. Errors are logged; the provider link/bytes already
// spent cannot be undone.
func (s *Service) closeTransferForFill(f *fillState) {
	if f == nil || s.deps.CloseTransfer == nil {
		return
	}
	f.mu.Lock()
	transferID := f.transferID
	f.mu.Unlock()
	if transferID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), cancelTransferTimeout)
	defer cancel()
	if _, err := s.deps.CloseTransfer(ctx, data.CloseTransferInput{TransferID: transferID}); err != nil {
		s.logger.Debug("debrid source cancel transfer", "request_id", f.requestID, "err", err)
	}
}

// ---------------------------------------------------------------------------
// Local API: cancel + list
// ---------------------------------------------------------------------------

// CancelRequest cancels the local rows for requestID according to role.
func (s *Service) CancelRequest(ctx context.Context, requestID string, role pbv1.DebridSourceRole) ([]*pbv1.DebridSourceCancelOutcome, error) {
	id := strings.TrimSpace(requestID)
	if id == "" {
		return nil, ErrRequestNotFound
	}
	var outcomes []*pbv1.DebridSourceCancelOutcome
	wantRequester := role == pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_UNSPECIFIED || role == pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER
	wantOwner := role == pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_UNSPECIFIED || role == pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER

	if wantRequester {
		if out := s.cancelRequester(ctx, id); out != nil {
			outcomes = append(outcomes, out)
		} else if rec, err := s.lookupRecord(ctx, id, RoleRequester); err == nil {
			outcomes = append(outcomes, cancelOutcomeFromRecord(*rec, rec.State, terminalErrorCode(*rec), rec.Terminal()))
		}
	}
	if wantOwner {
		if out := s.cancelFill(ctx, id); out != nil {
			outcomes = append(outcomes, out)
		} else if rec, err := s.lookupRecord(ctx, id, RoleOwner); err == nil {
			outcomes = append(outcomes, cancelOutcomeFromRecord(*rec, rec.State, terminalErrorCode(*rec), rec.Terminal()))
		}
	}
	if len(outcomes) == 0 {
		return nil, ErrRequestNotFound
	}
	return outcomes, nil
}

func (s *Service) lookupRecord(ctx context.Context, requestID string, role Role) (*Record, error) {
	if s.store == nil {
		return nil, ErrRecordNotFound
	}
	rec, err := s.store.Get(ctx, requestID, role)
	if err != nil {
		return nil, err
	}
	return rec, nil
}

func terminalErrorCode(rec Record) string {
	if rec.Terminal() {
		return errAlreadyTerminal
	}
	return errNotCancellable
}

// ListRequests returns persisted lifecycle rows and the next page token.
func (s *Service) ListRequests(ctx context.Context, filter ListFilter) ([]*pbv1.DebridSourceRequestInfo, string, error) {
	recs, next, err := s.store.List(ctx, filter)
	if err != nil {
		return nil, "", err
	}
	out := make([]*pbv1.DebridSourceRequestInfo, 0, len(recs))
	for _, rec := range recs {
		out = append(out, recordToProto(rec))
	}
	return out, next, nil
}

func recordToProto(rec Record) *pbv1.DebridSourceRequestInfo {
	role := pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER
	if rec.Role == RoleOwner {
		role = pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER
	}
	info := &pbv1.DebridSourceRequestInfo{
		RequestId:                     rec.RequestID,
		Role:                          role,
		State:                         protoState(rec.State),
		ErrorCode:                     rec.ErrorCode,
		CancelSource:                  rec.CancelSource,
		CancelConfirmed:               rec.CancelConfirmed,
		ProviderSpendStopped:          rec.ProviderSpendStopped,
		ProviderSpendAlreadyCommitted: rec.ProviderSpendAlreadyCommitted,
		InfoHash:                      rec.InfoHash,
		FileIndex:                     rec.FileIndex,
		ExpectedSize:                  rec.ExpectedSize,
		VerifiedBytes:                 rec.VerifiedBytes,
		PeerId:                        rec.PeerID,
		FilePath:                      rec.FilePath,
		FileSize:                      rec.FileSize,
		MimeType:                      rec.MimeType,
		CreatedAtMs:                   rec.CreatedAt.UnixMilli(),
		UpdatedAtMs:                   rec.UpdatedAt.UnixMilli(),
		RetainedUntilMs:               retainedUntilMillis(rec.RetainedUntil),
		Terminal:                      rec.Terminal(),
		FillRequestId:                 rec.FillRequestID,
		TransferId:                    rec.TransferID,
	}
	if rec.Role == RoleOwner {
		// Requester identity is exposed only on owner rows.
		info.RequesterUserId = rec.RequesterUserID
		info.RequesterPeerId = rec.RequesterPeerID
	}
	if rec.Terminal() {
		info.CancelSource = rec.CancelSource
	}
	return info
}

func retainedUntilMillis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func cancelOutcomeFromRecord(rec Record, prevState, errorCode string, alreadyTerminal bool) *pbv1.DebridSourceCancelOutcome {
	role := pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER
	if rec.Role == RoleOwner {
		role = pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER
	}
	out := &pbv1.DebridSourceCancelOutcome{
		RequestId:                     rec.RequestID,
		Role:                          role,
		PreviousState:                 protoState(prevState),
		State:                         protoState(rec.State),
		ErrorCode:                     errorCode,
		AlreadyTerminal:               alreadyTerminal,
		CancelConfirmed:               rec.CancelConfirmed,
		ProviderSpendStopped:          rec.ProviderSpendStopped,
		ProviderSpendAlreadyCommitted: rec.ProviderSpendAlreadyCommitted,
		RetentionContinues:            rec.State == stateVerified,
		UpdatedAtMs:                   rec.UpdatedAt.UnixMilli(),
	}
	return out
}

// validateCancelRole rejects unknown role values.
func validateCancelRole(role pbv1.DebridSourceRole) error {
	switch role {
	case pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_UNSPECIFIED,
		pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER,
		pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER:
		return nil
	default:
		return errors.New("invalid debrid source role")
	}
}
