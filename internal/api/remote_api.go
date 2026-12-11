package api

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/peerpolis/peerpolis/internal/library"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	remoteDefaultPageLimit = 50
	remoteMaxPageLimit     = 200
	remoteMaxPageOffset    = 10000
	remoteLibraryScanCap   = 20000
	remoteErrorCodeGeneric = "internal"
)

// remoteErrorBody is the single JSON error envelope.
type remoteErrorBody struct {
	Error remoteErrorDetail `json:"error"`
}

type remoteErrorDetail struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

type remotePage struct {
	Limit  int `json:"limit"`
	Offset int `json:"offset"`
	Total  int `json:"total"`
}

type remoteArtistDTO struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	AlbumCount int    `json:"album_count"`
	TrackCount int    `json:"track_count"`
}

type remoteAlbumDTO struct {
	ID          string `json:"id"`
	AlbumArtist string `json:"album_artist"`
	Album       string `json:"album"`
	Year        int    `json:"year"`
	TrackCount  int    `json:"track_count"`
	DurationMS  int64  `json:"duration_ms"`
}

type remoteTrackDTO struct {
	ID           string `json:"id"`
	Title        string `json:"title"`
	TrackNo      int    `json:"track_no"`
	DiscNo       int    `json:"disc_no"`
	DurationMS   int64  `json:"duration_ms"`
	SizeBytes    int64  `json:"size_bytes"`
	MIMEType     string `json:"mime_type"`
	Codec        string `json:"codec"`
	BitrateKbps  uint32 `json:"bitrate_kbps"`
	SampleRateHz uint32 `json:"sample_rate_hz"`
	Channels     uint32 `json:"channels"`
}

type remoteTrackDetailDTO struct {
	remoteTrackDTO
	AlbumArtist string `json:"album_artist"`
	Album       string `json:"album"`
	Year        int    `json:"year"`
	TicketPath  string `json:"ticket_path"`
}

type remoteTransferDTO struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"`
	State       string `json:"state"`
	BytesDone   uint64 `json:"bytes_downloaded"`
	TotalBytes  uint64 `json:"total_bytes"`
	DownloadBPS uint64 `json:"download_bps"`
	UploadBPS   uint64 `json:"upload_bps"`
	Seeders     uint32 `json:"seeders"`
	Peers       uint32 `json:"peers"`
	Paused      bool   `json:"paused"`
	PauseReason string `json:"pause_reason,omitempty"`
	InfoHash    string `json:"info_hash,omitempty"`
	FileName    string `json:"file_name,omitempty"`
	UpdatedAtMS int64  `json:"updated_at_ms"`
}

type remoteStatusDTO struct {
	Version       string             `json:"version"`
	UptimeSeconds int64              `json:"uptime_seconds"`
	Node          remoteNodeDTO      `json:"node"`
	Groups        remoteGroupsDTO    `json:"groups"`
	Transfers     remoteTransfersDTO `json:"transfers"`
	Library       remoteLibraryDTO   `json:"library"`
	Remote        remoteRemoteDTO    `json:"remote"`
	GeneratedAt   string             `json:"generated_at"`
}

type remoteNodeDTO struct {
	PeerID     string `json:"peer_id"`
	UserID     string `json:"user_id"`
	DeviceName string `json:"device_name"`
}

type remoteGroupsDTO struct {
	Total               uint32 `json:"total"`
	ActivePrivateSwarms uint32 `json:"active_private_swarms"`
	ActivePublicSwarms  uint32 `json:"active_public_swarms"`
}

type remoteTransfersDTO struct {
	Active  int `json:"active"`
	Seeding int `json:"seeding"`
	Paused  int `json:"paused"`
	Total   int `json:"total"`
}

type remoteLibraryDTO struct {
	Available bool `json:"available"`
}

type remoteRemoteDTO struct {
	Bind         string `json:"bind"`
	LANExposed   bool   `json:"lan_exposed"`
	TLS          bool   `json:"tls"`
	TokensActive uint32 `json:"tokens_active"`
}

// handleRemoteStatus renders the daemon summary from the existing gRPC methods.
func (s *RemoteServer) handleRemoteStatus(w http.ResponseWriter, r *http.Request) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	ctx := r.Context()
	node, err := s.daemon.GetNodeStatus(ctx, &pbv1.GetNodeStatusRequest{})
	if err != nil {
		writeRemoteGRPCError(w, r, "get node status", err)
		return
	}
	counts := remoteTransfersDTO{}
	if transfers, terr := s.daemon.GetTransferStatus(ctx, &pbv1.GetTransferStatusRequest{}); terr == nil {
		for _, t := range transfers.GetTransfers() {
			counts.Total++
			switch t.GetState() {
			case pbv1.TransferState_TRANSFER_STATE_BUFFERING,
				pbv1.TransferState_TRANSFER_STATE_STREAMING,
				pbv1.TransferState_TRANSFER_STATE_DOWNLOADING:
				counts.Active++
			case pbv1.TransferState_TRANSFER_STATE_SEEDING:
				counts.Seeding++
			}
			if t.GetPaused() {
				counts.Paused++
			}
		}
	} else if status.Code(terr) != codes.FailedPrecondition {
		writeRemoteGRPCError(w, r, "get transfer status", terr)
		return
	}
	remote := s.Status()
	out := remoteStatusDTO{
		Version:       node.GetVersion(),
		UptimeSeconds: node.GetUptimeSeconds(),
		Node: remoteNodeDTO{
			PeerID:     node.GetNodePeerId(),
			UserID:     node.GetUserId(),
			DeviceName: node.GetDeviceName(),
		},
		Groups: remoteGroupsDTO{
			Total:               node.GetGroupCount(),
			ActivePrivateSwarms: node.GetActivePrivateSwarms(),
			ActivePublicSwarms:  node.GetActivePublicSwarms(),
		},
		Transfers: counts,
		Library:   remoteLibraryDTO{Available: s.library != nil},
		Remote: remoteRemoteDTO{
			Bind:         remote.Bind,
			LANExposed:   remote.LANExposed,
			TLS:          remote.TLSEnabled,
			TokensActive: remote.TokensActive,
		},
		GeneratedAt: s.clock().UTC().Format(time.RFC3339),
	}
	writeRemoteJSONETag(w, r, http.StatusOK, out)
}

// handleRemoteArtists lists the browse artists, optionally filtered by q.
func (s *RemoteServer) handleRemoteArtists(w http.ResponseWriter, r *http.Request) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	lib, ok := s.requireLibrary(w, r)
	if !ok {
		return
	}
	groups, err := lib.Artists(r.Context())
	if err != nil {
		writeRemoteLibraryError(w, r, "list artists", err)
		return
	}
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	items := make([]remoteArtistDTO, 0, len(groups))
	for _, g := range groups {
		if q != "" && !strings.Contains(strings.ToLower(g.AlbumArtist), q) {
			continue
		}
		items = append(items, remoteArtistDTO{
			ID:         library.ArtistObjectID(g.AlbumArtist),
			Name:       g.AlbumArtist,
			AlbumCount: g.AlbumCount,
			TrackCount: g.ItemCount,
		})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
	page, ok := parseRemotePage(w, r)
	if !ok {
		return
	}
	if len(items) > remoteLibraryScanCap {
		items = items[:remoteLibraryScanCap]
	}
	window, total := paginateRemoteArtists(items, page)
	writeRemoteJSONETag(w, r, http.StatusOK, map[string]any{
		"items": window, "total": total, "limit": page.Limit, "offset": page.Offset,
	})
}

// handleRemoteAlbums lists albums, optionally scoped to an artist or filtered by q.
func (s *RemoteServer) handleRemoteAlbums(w http.ResponseWriter, r *http.Request) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	lib, ok := s.requireLibrary(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	var groups []library.AlbumGroup
	var err error
	if artistID := strings.TrimSpace(r.URL.Query().Get("artist_id")); artistID != "" {
		name, aerr := lib.ArtistByObjectID(ctx, artistID)
		if aerr != nil {
			writeRemoteLibraryError(w, r, "resolve artist", aerr)
			return
		}
		groups, err = lib.ArtistAlbums(ctx, name)
	} else {
		groups, err = lib.AlbumGroups(ctx)
	}
	if err != nil {
		writeRemoteLibraryError(w, r, "list albums", err)
		return
	}
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	items := make([]remoteAlbumDTO, 0, len(groups))
	for _, g := range groups {
		if q != "" && !strings.Contains(strings.ToLower(g.AlbumArtist), q) && !strings.Contains(strings.ToLower(g.Album), q) {
			continue
		}
		items = append(items, remoteAlbumDTO{
			ID:          library.AlbumObjectID(g.AlbumArtist, g.Album),
			AlbumArtist: g.AlbumArtist,
			Album:       g.Album,
			Year:        g.Year,
			TrackCount:  g.ItemCount,
			DurationMS:  g.DurationMS,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].AlbumArtist != items[j].AlbumArtist {
			return items[i].AlbumArtist < items[j].AlbumArtist
		}
		if items[i].Album != items[j].Album {
			return items[i].Album < items[j].Album
		}
		return items[i].Year < items[j].Year
	})
	page, ok := parseRemotePage(w, r)
	if !ok {
		return
	}
	if len(items) > remoteLibraryScanCap {
		items = items[:remoteLibraryScanCap]
	}
	window, total := paginateRemoteAlbums(items, page)
	writeRemoteJSONETag(w, r, http.StatusOK, map[string]any{
		"items": window, "total": total, "limit": page.Limit, "offset": page.Offset,
	})
}

// handleRemoteAlbum renders one album and its ordered tracks.
func (s *RemoteServer) handleRemoteAlbum(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	lib, ok := s.requireLibrary(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	group, err := lib.AlbumByObjectID(ctx, id)
	if err != nil {
		writeRemoteLibraryError(w, r, "get album", err)
		return
	}
	tracks, err := lib.AlbumTracks(ctx, group.AlbumArtist, group.Album)
	if err != nil {
		writeRemoteLibraryError(w, r, "list album tracks", err)
		return
	}
	out := struct {
		remoteAlbumDTO
		Tracks []remoteTrackDTO `json:"tracks"`
	}{
		remoteAlbumDTO: remoteAlbumDTO{
			ID:          library.AlbumObjectID(group.AlbumArtist, group.Album),
			AlbumArtist: group.AlbumArtist,
			Album:       group.Album,
			Year:        group.Year,
			TrackCount:  group.ItemCount,
			DurationMS:  group.DurationMS,
		},
		Tracks: make([]remoteTrackDTO, 0, len(tracks)),
	}
	for i := range tracks {
		out.Tracks = append(out.Tracks, remoteTrackDTOFromItem(&tracks[i]))
	}
	writeRemoteJSONETag(w, r, http.StatusOK, out)
}

// handleRemoteTrack renders one track without exposing any path.
func (s *RemoteServer) handleRemoteTrack(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	lib, ok := s.requireLibrary(w, r)
	if !ok {
		return
	}
	item, err := lib.TrackByObjectID(r.Context(), id)
	if err != nil {
		writeRemoteLibraryError(w, r, "get track", err)
		return
	}
	out := remoteTrackDetailDTO{
		remoteTrackDTO: remoteTrackDTOFromItem(item),
		AlbumArtist:    item.AlbumArtist,
		Album:          item.Album,
		Year:           item.Year,
		TicketPath:     "/api/v1/library/tracks/" + id + "/ticket",
	}
	writeRemoteJSONETag(w, r, http.StatusOK, out)
}

// handleRemoteTransfers lists transfer snapshots with optional filters.
func (s *RemoteServer) handleRemoteTransfers(w http.ResponseWriter, r *http.Request) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	resp, err := s.daemon.GetTransferStatus(r.Context(), &pbv1.GetTransferStatusRequest{})
	if err != nil {
		writeRemoteGRPCError(w, r, "get transfer status", err)
		return
	}
	stateFilter := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("state")))
	kindFilter := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("kind")))
	items := make([]remoteTransferDTO, 0, len(resp.GetTransfers()))
	for _, t := range resp.GetTransfers() {
		dto := remoteTransferDTOFromProto(t)
		if stateFilter != "" && dto.State != stateFilter {
			continue
		}
		if kindFilter != "" && dto.Kind != kindFilter {
			continue
		}
		items = append(items, dto)
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	page, ok := parseRemotePage(w, r)
	if !ok {
		return
	}
	window, total := paginateRemoteTransfers(items, page)
	writeRemoteJSONETag(w, r, http.StatusOK, map[string]any{
		"items": window, "total": total, "limit": page.Limit, "offset": page.Offset,
	})
}

// handleRemoteTransfer renders one transfer by id.
func (s *RemoteServer) handleRemoteTransfer(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodGet, http.MethodHead) {
		return
	}
	if !remoteValidTransferID(id) {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	resp, err := s.daemon.GetTransferStatus(r.Context(), &pbv1.GetTransferStatusRequest{TransferId: id})
	if err != nil {
		writeRemoteGRPCError(w, r, "get transfer status", err)
		return
	}
	if len(resp.GetTransfers()) == 0 {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	writeRemoteJSONETag(w, r, http.StatusOK, remoteTransferDTOFromProto(resp.GetTransfers()[0]))
}

// handleRemoteTransferClose closes one transfer (the only mutation M35 ships).
func (s *RemoteServer) handleRemoteTransferClose(w http.ResponseWriter, r *http.Request, id string) {
	if !requireRemoteMethod(w, r, http.MethodPost) {
		return
	}
	if !remoteValidTransferID(id) {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	var body struct {
		DropCache bool `json:"drop_cache"`
	}
	if !s.decodeRemoteBody(w, r, &body) {
		return
	}
	info, _ := remoteTokenFromContext(r)
	ip := remoteClientIPFromContext(r)
	resp, err := s.daemon.CloseTransfer(r.Context(), &pbv1.CloseTransferRequest{
		TransferId: id,
		DropCache:  body.DropCache,
	})
	if err != nil {
		_ = s.tokens.Record(r.Context(), info.TokenID, RemoteAuditEntry{
			Action: "transfer.close", Target: id, Result: "error", ClientIP: ip,
		})
		writeRemoteCloseError(w, r, err)
		return
	}
	_ = s.tokens.Record(r.Context(), info.TokenID, RemoteAuditEntry{
		Action: "transfer.close", Target: id, Result: "ok", ClientIP: ip,
	})
	writeRemoteJSON(w, r, http.StatusOK, map[string]any{
		"closed":          resp.GetClosedTransferIds(),
		"count":           resp.GetClosedCount(),
		"reclaimed_bytes": resp.GetReclaimedBytes(),
		"already_closed":  resp.GetAlreadyClosed(),
	})
}

func (s *RemoteServer) requireLibrary(w http.ResponseWriter, r *http.Request) (remoteLibrary, bool) {
	if s.library == nil {
		writeRemoteError(w, r, http.StatusServiceUnavailable, "unavailable", "library is not configured")
		return nil, false
	}
	return s.library, true
}

// requireRemoteMethod enforces one of methods and emits a JSON 405 with Allow.
func requireRemoteMethod(w http.ResponseWriter, r *http.Request, methods ...string) bool {
	for _, method := range methods {
		if method == http.MethodHead && r.Method == http.MethodGet {
			return true
		}
		if r.Method == method {
			return true
		}
	}
	w.Header().Set("Allow", strings.Join(methods, ", "))
	writeRemoteError(w, r, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	return false
}

// parseRemotePage parses limit/offset with stable bounds.
func parseRemotePage(w http.ResponseWriter, r *http.Request) (remotePage, bool) {
	page := remotePage{Limit: remoteDefaultPageLimit}
	q := r.URL.Query()
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > remoteMaxPageLimit {
			writeRemoteError(w, r, http.StatusBadRequest, "invalid_request", "limit must be within 1..200")
			return page, false
		}
		page.Limit = n
	}
	if raw := strings.TrimSpace(q.Get("offset")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 || n > remoteMaxPageOffset {
			writeRemoteError(w, r, http.StatusBadRequest, "invalid_request", "offset must be within 0..10000")
			return page, false
		}
		page.Offset = n
	}
	return page, true
}

func paginateRemoteArtists(items []remoteArtistDTO, page remotePage) ([]remoteArtistDTO, int) {
	total := len(items)
	start, end := remoteWindow(total, page)
	if start >= end {
		return []remoteArtistDTO{}, total
	}
	return items[start:end], total
}

func paginateRemoteAlbums(items []remoteAlbumDTO, page remotePage) ([]remoteAlbumDTO, int) {
	total := len(items)
	start, end := remoteWindow(total, page)
	if start >= end {
		return []remoteAlbumDTO{}, total
	}
	return items[start:end], total
}

func paginateRemoteTransfers(items []remoteTransferDTO, page remotePage) ([]remoteTransferDTO, int) {
	total := len(items)
	start, end := remoteWindow(total, page)
	if start >= end {
		return []remoteTransferDTO{}, total
	}
	return items[start:end], total
}

func remoteWindow(total int, page remotePage) (int, int) {
	if page.Offset >= total {
		return total, total
	}
	end := page.Offset + page.Limit
	if end > total {
		end = total
	}
	return page.Offset, end
}

// decodeRemoteBody enforces JSON content type, size caps and unknown fields.
func (s *RemoteServer) decodeRemoteBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	if r.Body == nil || r.ContentLength == 0 {
		return true
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/json") {
		writeRemoteError(w, r, http.StatusUnsupportedMediaType, "unsupported_media_type", "content type must be application/json")
		return false
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return true
		}
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeRemoteError(w, r, http.StatusRequestEntityTooLarge, "payload_too_large", "request body is too large")
			return false
		}
		writeRemoteError(w, r, http.StatusBadRequest, "invalid_request", "invalid JSON body")
		return false
	}
	if dec.More() {
		writeRemoteError(w, r, http.StatusBadRequest, "invalid_request", "invalid JSON body")
		return false
	}
	return true
}

// writeRemoteJSON writes one JSON payload.
func writeRemoteJSON(w http.ResponseWriter, r *http.Request, statusCode int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-PeerPolis-Api-Version", "1")
	w.WriteHeader(statusCode)
	if r.Method == http.MethodHead {
		return
	}
	_ = json.NewEncoder(w).Encode(value)
}

// writeRemoteJSONETag writes a JSON payload with a weak ETag and 304 support.
func writeRemoteJSONETag(w http.ResponseWriter, r *http.Request, statusCode int, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		writeRemoteError(w, r, http.StatusInternalServerError, remoteErrorCodeGeneric, "internal error")
		return
	}
	sum := sha256.Sum256(body)
	etag := `W/"` + hex.EncodeToString(sum[:8]) + `"`
	w.Header().Set("ETag", etag)
	if match := strings.TrimSpace(r.Header.Get("If-None-Match")); match != "" && match == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-PeerPolis-Api-Version", "1")
	w.WriteHeader(statusCode)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
	_, _ = w.Write([]byte("\n"))
}

// writeRemoteError writes the single error envelope.
func writeRemoteError(w http.ResponseWriter, r *http.Request, statusCode int, code, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-PeerPolis-Api-Version", "1")
	w.WriteHeader(statusCode)
	if r.Method == http.MethodHead {
		return
	}
	_ = json.NewEncoder(w).Encode(remoteErrorBody{Error: remoteErrorDetail{
		Code:      code,
		Message:   message,
		RequestID: remoteRequestID(r),
	}})
}

// writeRemoteGRPCError maps a gRPC status to the HTTP envelope.
func writeRemoteGRPCError(w http.ResponseWriter, r *http.Request, op string, err error) {
	code, message := remoteHTTPStatusForGRPC(err)
	if code == http.StatusInternalServerError {
		message = "internal error"
	}
	if code == http.StatusServiceUnavailable {
		message = "daemon subsystem is not available"
	}
	writeRemoteError(w, r, code, remoteErrorCodeForStatus(code), message)
}

// writeRemoteCloseError maps close failures, including the contract-owned 409.
func writeRemoteCloseError(w http.ResponseWriter, r *http.Request, err error) {
	if status.Code(err) == codes.FailedPrecondition {
		writeRemoteError(w, r, http.StatusConflict, "conflict", "transfer lifecycle cannot be closed here")
		return
	}
	writeRemoteGRPCError(w, r, "close transfer", err)
}

func remoteHTTPStatusForGRPC(err error) (int, string) {
	switch status.Code(err) {
	case codes.NotFound:
		return http.StatusNotFound, "not found"
	case codes.InvalidArgument:
		return http.StatusBadRequest, "invalid request"
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests, "resource exhausted"
	case codes.PermissionDenied:
		return http.StatusForbidden, "forbidden"
	case codes.Unauthenticated:
		return http.StatusUnauthorized, "unauthorized"
	case codes.Aborted:
		return http.StatusConflict, "conflict"
	case codes.FailedPrecondition:
		return http.StatusServiceUnavailable, "unavailable"
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout, "timed out"
	default:
		return http.StatusInternalServerError, "internal error"
	}
}

func remoteErrorCodeForStatus(code int) string {
	switch code {
	case http.StatusNotFound:
		return "not_found"
	case http.StatusBadRequest:
		return "invalid_request"
	case http.StatusTooManyRequests:
		return "too_many_requests"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusConflict:
		return "conflict"
	case http.StatusServiceUnavailable:
		return "unavailable"
	case http.StatusGatewayTimeout:
		return "timeout"
	default:
		return remoteErrorCodeGeneric
	}
}

// writeRemoteLibraryError maps library errors; every path-ish failure is a 404 so
// unsafe, missing and unreadable items are indistinguishable.
func writeRemoteLibraryError(w http.ResponseWriter, r *http.Request, op string, err error) {
	if errors.Is(err, library.ErrItemNotFound) || errors.Is(err, library.ErrUnsafePath) {
		writeRemoteError(w, r, http.StatusNotFound, "not_found", "not found")
		return
	}
	writeRemoteError(w, r, http.StatusInternalServerError, remoteErrorCodeGeneric, "internal error")
}

func remoteTrackDTOFromItem(item *library.Item) remoteTrackDTO {
	if item == nil {
		return remoteTrackDTO{}
	}
	return remoteTrackDTO{
		ID:           library.TrackObjectIDFromItem(item.ItemID),
		Title:        item.Title,
		TrackNo:      item.TrackNo,
		DiscNo:       item.DiscNo,
		DurationMS:   item.DurationMS,
		SizeBytes:    item.SizeBytes,
		MIMEType:     mediaServerMime(item),
		Codec:        item.Codec,
		BitrateKbps:  item.BitrateKbps,
		SampleRateHz: item.SampleRateHz,
		Channels:     item.Channels,
	}
}

func remoteTransferDTOFromProto(t *pbv1.TransferStatus) remoteTransferDTO {
	if t == nil {
		return remoteTransferDTO{}
	}
	name := filepath.Base(strings.TrimSpace(t.GetFilePath()))
	if name == "." || name == "/" || name == `\` {
		name = ""
	}
	name = strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == 0 {
			return -1
		}
		return r
	}, name)
	return remoteTransferDTO{
		ID:          t.GetTransferId(),
		Kind:        transferKindString(t.GetSourceKind()),
		State:       transferStateString(t.GetState()),
		BytesDone:   t.GetBytesDownloaded(),
		TotalBytes:  t.GetTotalBytes(),
		DownloadBPS: t.GetDownloadBps(),
		UploadBPS:   t.GetUploadBps(),
		Seeders:     t.GetSeeders(),
		Peers:       t.GetPeers(),
		Paused:      t.GetPaused(),
		PauseReason: t.GetPauseReason(),
		InfoHash:    t.GetInfoHash(),
		FileName:    name,
		UpdatedAtMS: t.GetUpdatedAtMs(),
	}
}

func transferStateString(state pbv1.TransferState) string {
	return strings.ToLower(strings.TrimPrefix(state.String(), "TRANSFER_STATE_"))
}

func transferKindString(kind pbv1.TransferSourceKind) string {
	return strings.ToLower(strings.TrimPrefix(kind.String(), "TRANSFER_SOURCE_KIND_"))
}

// remoteValidTransferID bounds the opaque transfer id accepted on the wire.
func remoteValidTransferID(id string) bool {
	if id == "" || len(id) > 256 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '_', c == '-', c == '.', c == ':':
		default:
			return false
		}
	}
	return true
}
