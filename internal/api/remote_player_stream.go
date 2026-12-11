package api

import (
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Core M38: the server side of the remote player stream. The reader owns the
// session; one writer goroutine serializes directives so stream sends never
// block the registry or the console handlers.

// ServeStream runs one AttachRemotePlayer session until the client disconnects.
func (r *RemotePlayerRegistry) ServeStream(stream pbv1.DaemonService_AttachRemotePlayerServer) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	hello := first.GetHello()
	if hello == nil {
		return status.Error(codes.InvalidArgument, "first remote player frame must be a hello")
	}
	p, session, events, perr := r.registerPlayer(hello)
	if perr != nil {
		return status.Error(codes.InvalidArgument, perr.Error())
	}
	r.emitAudit(events)

	writerDone := make(chan error, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				writerDone <- nil
				return
			case <-p.done:
				writerDone <- nil
				return
			case d := <-p.directives:
				if sendErr := stream.Send(d); sendErr != nil {
					writerDone <- sendErr
					return
				}
			}
		}
	}()

	r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_HelloAck{HelloAck: &pbv1.RemotePlayerHelloAck{
		PlayerId:            p.id,
		ProtocolVersion:     remotePlayerProtocolVersion,
		HeartbeatIntervalMs: int64(remoteHeartbeatEvery / time.Millisecond),
		LeaseTtlMs:          int64(remoteLeaseTTL / time.Millisecond),
		MaxCommandTtlMs:     int64(remoteMaxCommandTTL / time.Millisecond),
	}}})
	r.flushQueue(p, session)

	for {
		ev, recvErr := stream.Recv()
		if recvErr != nil {
			r.disconnectPlayer(p, session)
			<-writerDone
			return nil
		}
		if ev == nil {
			continue
		}
		r.handleEvent(p, session, ev)
	}
}

// handleEvent dispatches one client frame.
func (r *RemotePlayerRegistry) handleEvent(p *remotePlayer, session uint64, ev *pbv1.RemotePlayerEvent) {
	switch body := ev.GetBody().(type) {
	case *pbv1.RemotePlayerEvent_Heartbeat:
		r.handleHeartbeat(p, session, body.Heartbeat)
	case *pbv1.RemotePlayerEvent_Ack:
		r.emitAudit(r.handleAck(p, session, body.Ack))
	case *pbv1.RemotePlayerEvent_Consent:
		r.handleConsentState(p, session, body.Consent)
	case *pbv1.RemotePlayerEvent_ConsentDecision:
		r.emitAudit(r.handleConsentDecision(p, session, body.ConsentDecision))
	case *pbv1.RemotePlayerEvent_OwnerInput:
		r.emitAudit(r.ownerInput(p, session, body.OwnerInput.GetAction()))
	}
}

func (r *RemotePlayerRegistry) handleHeartbeat(p *remotePlayer, session uint64, hb *pbv1.RemotePlayerHeartbeat) {
	if hb == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.session != session {
		return
	}
	p.lastSeen = r.clock()
	p.state = boundedState(hb.GetState())
	if !p.online {
		p.online = true
		p.offlineCause = ""
	}
}

// handleConsentState replaces the grant list with the client's authoritative
// statement (sent on hello and on every local grant/revoke).
func (r *RemotePlayerRegistry) handleConsentState(p *remotePlayer, session uint64, state *pbv1.RemotePlayerConsentState) {
	if state == nil {
		return
	}
	now := r.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.session != session {
		return
	}
	next := make(map[string]*remoteGrant, len(state.GetGrants()))
	for _, g := range state.GetGrants() {
		tokenID := g.GetControllerTokenId()
		if tokenID == "" || len(next) >= remoteMaxConsents {
			continue
		}
		scopes, err := normalizeConsentScopes(g.GetScopes())
		if err != nil {
			continue
		}
		grant := &remoteGrant{tokenID: tokenID, scopes: scopeSet(scopes), grantedAt: r.clock()}
		if g.GetGrantedAtMs() > 0 {
			grant.grantedAt = timeFromMS(g.GetGrantedAtMs())
		}
		if g.GetExpiresAtMs() > 0 {
			grant.expiresAt = timeFromMS(g.GetExpiresAtMs())
			if !now.Before(grant.expiresAt) {
				continue
			}
		}
		next[tokenID] = grant
	}
	p.consents = next
	// A grant that disappeared invalidates that controller's lease and queue.
	if p.lease != nil {
		if _, ok := next[p.lease.tokenID]; !ok {
			r.dropControllerLocked(p, p.lease.tokenID)
		}
	}
	if p.queueTokenID != "" {
		if _, ok := next[p.queueTokenID]; !ok {
			r.dropControllerLocked(p, p.queueTokenID)
		}
	}
}

// flushQueue forwards the unexpired offline queue after a reconnect. Each
// command is still gated by consent, capabilities and the deadline.
func (r *RemotePlayerRegistry) flushQueue(p *remotePlayer, session uint64) {
	now := r.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.session != session || !p.online || len(p.queue) == 0 {
		return
	}
	queue := p.queue
	p.queue = nil
	p.queueTokenID = ""
	for _, q := range queue {
		cmd := q.command
		tokenID := cmd.GetControllerTokenId()
		if !now.Before(q.expiresAt) {
			r.commandsExpired.Add(1)
			r.rememberLocked(p, cmd.GetCommandId(), tokenID, "expired", "", nil, q.expiresAt)
			r.emitAuditLater(tokenID, "player.command", p.id, "expired")
			continue
		}
		scope := remoteKnownActions[cmd.GetAction()]
		if !p.consents[tokenID].allows(scope, now) || !p.capabilities[cmd.GetAction()] {
			r.rememberLocked(p, cmd.GetCommandId(), tokenID, "superseded", "consent_revoked", nil, q.expiresAt)
			r.emitAuditLater(tokenID, "player.command", p.id, "superseded:consent_revoked")
			continue
		}
		if p.leaseActiveLocked(now) && p.lease.tokenID != tokenID {
			r.rememberLocked(p, cmd.GetCommandId(), tokenID, "superseded", "lease_changed", nil, q.expiresAt)
			r.emitAuditLater(tokenID, "player.command", p.id, "superseded:lease_changed")
			continue
		}
		if !p.leaseActiveLocked(now) {
			p.lease = &remoteLease{tokenID: tokenID, label: cmd.GetControllerLabel(), expires: now.Add(remoteLeaseTTL)}
		}
		if !r.sendLocked(p, &pbv1.RemotePlayerDirective{Body: &pbv1.RemotePlayerDirective_Command{Command: cmd}}) {
			r.rememberLocked(p, cmd.GetCommandId(), tokenID, "superseded", "player_offline", nil, q.expiresAt)
			continue
		}
		commandID := cmd.GetCommandId()
		expiresAt := q.expiresAt
		time.AfterFunc(r.ackTimeout(), func() {
			r.flushAckTimeout(p, session, commandID, tokenID, expiresAt)
		})
	}
}

// flushAckTimeout marks a flushed queue command as timed out when no ack
// arrived and the record is still "queued".
func (r *RemotePlayerRegistry) flushAckTimeout(p *remotePlayer, session uint64, commandID, tokenID string, expiresAt time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.session != session {
		return
	}
	rec := p.recent[commandID]
	if rec == nil || rec.status != "queued" {
		return
	}
	r.rememberLocked(p, commandID, tokenID, "timeout", "ack_timeout", nil, expiresAt)
}

func timeFromMS(ms int64) time.Time {
	return time.UnixMilli(ms)
}
