package api

import (
	"context"
	"errors"
	"net/http"
	"strings"
)

// Core M38: the console half of the remote player registry. These handlers are
// only reachable through the authenticated /api/v1 dispatch, so every call has
// a token id and a trusted label resolved from the token row.

const remotePlayerPathPrefix = "/api/v1/players/"

type remoteConsentRequestBody struct {
	Scopes []string `json:"scopes"`
}

type remoteTakeoverBody struct {
	Confirm bool `json:"confirm"`
}

type remoteCommandBody struct {
	Action           string  `json:"action"`
	PositionMS       *int64  `json:"position_ms"`
	Volume           *uint32 `json:"volume"`
	TTLMS            *int64  `json:"ttl_ms"`
	ClientInstanceID string  `json:"client_instance_id"`
	Seq              *uint64 `json:"seq"`
	ClientCommandID  string  `json:"client_command_id"`
}

type remoteCommandResponse struct {
	CommandID   string           `json:"command_id"`
	Status      string           `json:"status"`
	ErrorCode   string           `json:"error_code,omitempty"`
	Duplicate   bool             `json:"duplicate,omitempty"`
	Queued      bool             `json:"queued,omitempty"`
	ExpiresAtMS int64            `json:"expires_at_ms,omitempty"`
	State       *remoteStateView `json:"state,omitempty"`
}

func (s *RemoteServer) handleRemotePlayers(w http.ResponseWriter, r *http.Request) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	info, ok := remoteTokenFromContext(r)
	if !ok {
		writeRemoteError(w, r, http.StatusUnauthorized, "unauthorized", "missing token context")
		return
	}
	if s.players == nil {
		writeRemoteJSON(w, r, http.StatusOK, map[string]any{"enabled": false, "players": []remotePlayerView{}})
		return
	}
	players := s.players.ListForToken(info.TokenID)
	writeRemoteJSON(w, r, http.StatusOK, map[string]any{
		"enabled": true,
		"now_ms":  s.clock().UnixMilli(),
		"players": players,
	})
}

func (s *RemoteServer) handleRemotePlayer(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	info, _ := remoteTokenFromContext(r)
	view, err := s.players.GetForToken(info.TokenID, id)
	if err != nil {
		writeRemotePlayerError(w, r, err)
		return
	}
	writeRemoteJSON(w, r, http.StatusOK, view)
}

func (s *RemoteServer) handleRemoteConsentRequest(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodPost) {
		return
	}
	var body remoteConsentRequestBody
	if !s.decodeRemoteBody(w, r, &body) {
		return
	}
	info, _ := remoteTokenFromContext(r)
	requestID, expiresAt, events, err := s.players.RequestConsent(r.Context(), info.TokenID, info.Label, id, body.Scopes)
	if err != nil {
		writeRemotePlayerError(w, r, err)
		return
	}
	s.players.emitAudit(events)
	writeRemoteJSON(w, r, http.StatusAccepted, map[string]any{
		"request_id":    requestID,
		"expires_at_ms": expiresAt,
	})
}

func (s *RemoteServer) handleRemoteConsentRevoke(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodDelete) {
		return
	}
	info, _ := remoteTokenFromContext(r)
	events, err := s.players.RevokeConsent(info.TokenID, id)
	if err != nil {
		writeRemotePlayerError(w, r, err)
		return
	}
	s.players.emitAudit(events)
	writeRemoteJSON(w, r, http.StatusOK, map[string]any{"revoked": true})
}

func (s *RemoteServer) handleRemotePlayerCommand(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodPost) {
		return
	}
	var body remoteCommandBody
	if !s.decodeRemoteBody(w, r, &body) {
		return
	}
	info, _ := remoteTokenFromContext(r)
	req := remoteCommandRequest{
		PlayerID:         id,
		TokenID:          info.TokenID,
		ControllerLabel:  info.Label,
		ClientIP:         remoteClientIPFromContext(r),
		Action:           strings.TrimSpace(body.Action),
		ClientInstanceID: strings.TrimSpace(body.ClientInstanceID),
		ClientCommandID:  strings.TrimSpace(body.ClientCommandID),
	}
	if body.PositionMS != nil {
		req.PositionMS = *body.PositionMS
		req.HasPosition = true
	}
	if body.Volume != nil {
		req.Volume = *body.Volume
		req.HasVolume = true
	}
	if body.TTLMS != nil {
		req.TTLMS = *body.TTLMS
	}
	if body.Seq != nil {
		req.Seq = *body.Seq
		req.HasSeq = true
	}
	res, events, err := s.players.SubmitCommand(r.Context(), req)
	if err != nil {
		writeRemotePlayerError(w, r, err)
		return
	}
	s.players.emitAudit(events)
	status := http.StatusOK
	if res.Status == "pending" || res.Status == "queued" {
		status = http.StatusAccepted
	}
	writeRemoteJSON(w, r, status, remoteCommandResponse{
		CommandID:   res.CommandID,
		Status:      res.Status,
		ErrorCode:   res.ErrorCode,
		Duplicate:   res.Duplicate,
		Queued:      res.Queued,
		ExpiresAtMS: res.ExpiresAtMS,
		State:       stateView(res.State),
	})
}

func (s *RemoteServer) handleRemoteCommandResult(w http.ResponseWriter, r *http.Request, id, commandID string) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	info, _ := remoteTokenFromContext(r)
	res, err := s.players.CommandResult(info.TokenID, id, commandID)
	if err != nil {
		writeRemotePlayerError(w, r, err)
		return
	}
	writeRemoteJSON(w, r, http.StatusOK, remoteCommandResponse{
		CommandID:   res.CommandID,
		Status:      res.Status,
		ErrorCode:   res.ErrorCode,
		Duplicate:   res.Duplicate,
		Queued:      res.Queued,
		ExpiresAtMS: res.ExpiresAtMS,
		State:       stateView(res.State),
	})
}

func (s *RemoteServer) handleRemoteTakeover(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodPost) {
		return
	}
	var body remoteTakeoverBody
	if !s.decodeRemoteBody(w, r, &body) {
		return
	}
	if !body.Confirm {
		writeRemoteError(w, r, http.StatusBadRequest, "invalid_request", "takeover requires confirm=true")
		return
	}
	info, _ := remoteTokenFromContext(r)
	lease, events, err := s.players.Takeover(r.Context(), info.TokenID, info.Label, id)
	if err != nil {
		writeRemotePlayerError(w, r, err)
		return
	}
	s.players.emitAudit(events)
	writeRemoteJSON(w, r, http.StatusOK, map[string]any{"lease": lease})
}

// dispatchRemotePlayer routes /api/v1/players/{id}/... .
func (s *RemoteServer) dispatchRemotePlayer(w http.ResponseWriter, r *http.Request) {
	if s.players == nil {
		writeRemoteError(w, r, http.StatusServiceUnavailable, "unavailable", "remote player control is not enabled")
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, remotePlayerPathPrefix)
	parts := strings.Split(rest, "/")
	id := parts[0]
	if !remoteValidPlayerID(id) {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	switch {
	case len(parts) == 1:
		s.handleRemotePlayer(w, r, id)
	case len(parts) == 2 && parts[1] == "consent-requests":
		s.handleRemoteConsentRequest(w, r, id)
	case len(parts) == 2 && parts[1] == "consent":
		s.handleRemoteConsentRevoke(w, r, id)
	case len(parts) == 2 && parts[1] == "commands":
		s.handleRemotePlayerCommand(w, r, id)
	case len(parts) == 3 && parts[1] == "commands" && remoteValidCommandID(parts[2]):
		s.handleRemoteCommandResult(w, r, id, parts[2])
	case len(parts) == 3 && parts[1] == "lease" && parts[2] == "takeover":
		s.handleRemoteTakeover(w, r, id)
	default:
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
	}
}

func remoteValidPlayerID(id string) bool {
	if id == "" || len(id) > remoteMaxDeviceIDLen {
		return false
	}
	for _, c := range id {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

func remoteValidCommandID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for _, c := range id {
		if (c < 'a' || c > 'f') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// writeRemotePlayerError maps a registry error to the single JSON envelope.
func writeRemotePlayerError(w http.ResponseWriter, r *http.Request, err error) {
	var pe *remotePlayerAPIError
	if errors.As(err, &pe) {
		writeRemoteError(w, r, pe.status, pe.code, pe.message)
		return
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		writeRemoteError(w, r, http.StatusGatewayTimeout, "timeout", "the request timed out")
		return
	}
	writeRemoteError(w, r, http.StatusInternalServerError, remoteErrorCodeGeneric, "internal error")
}
