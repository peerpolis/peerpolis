package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
)

// Core M38 test harness: a real console listener, a fake daemon backend and an
// in-process fake player stream. No network beyond loopback and no real client.

type m70Harness struct {
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	db     *storage.DB
	repo   *storage.Repository
	tokens *RemoteTokenService
	reg    *RemotePlayerRegistry
	srv    *RemoteServer
	clock  *m35Clock
	base   string
	secret string
	token  string
	mu     sync.Mutex
}

func newM70Harness(t *testing.T) *m70Harness {
	t.Helper()
	ctx := context.Background()
	clock := newM35Clock()
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	repo := storage.NewRepository(db)
	tokens, err := NewRemoteTokenService(repo, clock.Now, nil, 100)
	if err != nil {
		t.Fatalf("NewRemoteTokenService: %v", err)
	}
	created, err := tokens.Create(ctx, "phone", 0, "")
	if err != nil {
		t.Fatalf("create token: %v", err)
	}
	reg := NewRemotePlayerRegistry(clock.Now, nil)
	reg.ackTimeoutOverride = 300 * time.Millisecond
	reg.SetAudit(func(_ context.Context, tokenID, action, target, result string) {
		_ = tokens.Record(context.Background(), tokenID, RemoteAuditEntry{Action: action, Target: target, Result: result, ClientIP: "127.0.0.1"})
	})
	tokens.SetRevokeHook(reg.RevokeController)

	srv, err := NewRemoteServer(RemoteServerOptions{
		Bind:                  "127.0.0.1:0",
		Daemon:                newM35FakeDaemon(),
		Tokens:                tokens,
		Players:               reg,
		Clock:                 clock.Now,
		MaxBodyBytes:          16384,
		RequestsPerSecond:     1000,
		RequestsBurst:         1000,
		AuthFailuresPerMinute: 10,
		TicketTTL:             time.Minute,
	})
	if err != nil {
		t.Fatalf("NewRemoteServer: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = srv.Serve(runCtx)
		close(done)
	}()
	h := &m70Harness{
		t: t, ctx: ctx, cancel: cancel, done: done, db: db, repo: repo,
		tokens: tokens, reg: reg, srv: srv, clock: clock,
		base: "http://" + srv.Addr(), secret: created.Secret, token: created.Info.TokenID,
	}
	t.Cleanup(func() {
		h.cancel()
		select {
		case <-h.done:
		case <-time.After(3 * time.Second):
			t.Logf("console did not stop within 3s")
		}
		reg.Close()
		_ = db.Close(ctx)
	})
	h.waitReady()
	return h
}

func (h *m70Harness) waitReady() {
	h.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodGet, h.base+"/api/v1/players", nil)
		req.Header.Set("Authorization", "Bearer "+h.secret)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatal("console did not become ready")
}

type m70HTTPResult struct {
	code int
	body map[string]any
}

func (h *m70Harness) do(method, path string, body any, secret string) m70HTTPResult {
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, h.base+path, reader)
	if err != nil {
		h.t.Fatalf("new request: %v", err)
	}
	if secret == "" {
		secret = h.secret
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	out := map[string]any{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			h.t.Fatalf("%s %s: decode %q: %v", method, path, string(raw), err)
		}
	}
	return m70HTTPResult{code: resp.StatusCode, body: out}
}

func (h *m70Harness) startCommand(playerID string, body map[string]any) <-chan m70HTTPResult {
	ch := make(chan m70HTTPResult, 1)
	go func() {
		ch <- h.do(http.MethodPost, "/api/v1/players/"+playerID+"/commands", body, "")
	}()
	return ch
}

// m70FakePlayer implements the bidi server stream in memory.
type m70FakePlayer struct {
	grpc.ServerStream
	ctx    context.Context
	cancel context.CancelFunc
	in     chan *pbv1.RemotePlayerEvent
	out    chan *pbv1.RemotePlayerDirective
	done   chan struct{}
}

func (f *m70FakePlayer) Send(d *pbv1.RemotePlayerDirective) error {
	select {
	case f.out <- d:
		return nil
	case <-f.ctx.Done():
		return io.EOF
	}
}

func (f *m70FakePlayer) Recv() (*pbv1.RemotePlayerEvent, error) {
	select {
	case ev := <-f.in:
		return ev, nil
	case <-f.ctx.Done():
		return nil, io.EOF
	}
}

func (f *m70FakePlayer) Context() context.Context { return f.ctx }

func (f *m70FakePlayer) close() {
	f.cancel()
	select {
	case <-f.done:
	case <-time.After(2 * time.Second):
	}
}

func (f *m70FakePlayer) waitDirective(t *testing.T) *pbv1.RemotePlayerDirective {
	t.Helper()
	select {
	case d := <-f.out:
		return d
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for a player directive")
		return nil
	}
}

func (f *m70FakePlayer) waitCommand(t *testing.T) *pbv1.RemotePlayerCommand {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case d := <-f.out:
			if cmd := d.GetCommand(); cmd != nil {
				return cmd
			}
		case <-deadline:
			t.Fatal("timed out waiting for a player command")
			return nil
		}
	}
}

func (f *m70FakePlayer) expectNoCommand(t *testing.T, wait time.Duration) {
	t.Helper()
	deadline := time.After(wait)
	for {
		select {
		case d := <-f.out:
			if d.GetCommand() != nil {
				t.Fatalf("unexpected command %q", d.GetCommand().GetAction())
			}
		case <-deadline:
			return
		}
	}
}

func (f *m70FakePlayer) send(ev *pbv1.RemotePlayerEvent) { f.in <- ev }

func (f *m70FakePlayer) ack(commandID, status, code string) {
	f.send(&pbv1.RemotePlayerEvent{Body: &pbv1.RemotePlayerEvent_Ack{Ack: &pbv1.RemotePlayerCommandAck{
		CommandId: commandID,
		Status:    status,
		ErrorCode: code,
	}}})
}

func (h *m70Harness) attach(deviceID, name string, caps ...string) *m70FakePlayer {
	return h.attachWithGrants(deviceID, name, nil, caps...)
}

func (h *m70Harness) attachWithGrants(deviceID, name string, grants []*pbv1.RemoteConsentGrant, caps ...string) *m70FakePlayer {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := &m70FakePlayer{
		ctx: ctx, cancel: cancel,
		in:   make(chan *pbv1.RemotePlayerEvent, 32),
		out:  make(chan *pbv1.RemotePlayerDirective, 32),
		done: make(chan struct{}),
	}
	go func() {
		defer close(f.done)
		_ = h.reg.ServeStream(f)
	}()
	if len(caps) == 0 {
		caps = []string{"play", "pause", "play_pause", "next", "prev", "seek", "set_volume"}
	}
	f.send(&pbv1.RemotePlayerEvent{Body: &pbv1.RemotePlayerEvent_Hello{Hello: &pbv1.RemotePlayerHello{
		DeviceId:        deviceID,
		DeviceName:      name,
		AppVersion:      "0.82.0",
		ProtocolVersion: 1,
		Capabilities:    caps,
		Grants:          grants,
		State: &pbv1.RemotePlayerState{
			Playing:    false,
			Title:      "A Track",
			Artist:     "An Artist",
			PositionMs: 1000,
			DurationMs: 240000,
			Volume:     60,
			Revision:   1,
			AsOfMs:     1765000000000,
		},
	}}})
	ack := f.waitDirective(h.t)
	if ack.GetHelloAck() == nil {
		h.t.Fatalf("expected hello_ack, got %T", ack.GetBody())
	}
	h.t.Cleanup(f.close)
	return f
}

// grantConsent performs the full console → stream → decision handshake.
func (h *m70Harness) grantConsent(f *m70FakePlayer, playerID string, scopes ...string) {
	h.t.Helper()
	if len(scopes) == 0 {
		scopes = []string{"transport", "volume"}
	}
	res := h.do(http.MethodPost, "/api/v1/players/"+playerID+"/consent-requests", map[string]any{"scopes": scopes}, "")
	if res.code != http.StatusAccepted {
		h.t.Fatalf("consent request status = %d (%v)", res.code, res.body)
	}
	req := (*pbv1.RemoteConsentRequest)(nil)
	for i := 0; i < 4 && req == nil; i++ {
		d := f.waitDirective(h.t)
		req = d.GetConsentRequest()
	}
	if req == nil {
		h.t.Fatal("player never received a consent request")
	}
	f.send(&pbv1.RemotePlayerEvent{Body: &pbv1.RemotePlayerEvent_ConsentDecision{ConsentDecision: &pbv1.RemoteConsentDecision{
		RequestId: req.GetRequestId(),
		Granted:   true,
		Scopes:    req.GetScopes(),
	}}})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		view := h.do(http.MethodGet, "/api/v1/players/"+playerID, nil, "")
		consent, _ := view.body["consent"].(map[string]any)
		if consent != nil && consent["granted"] == true {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatal("consent grant did not become visible")
}

func (h *m70Harness) playerView(playerID string) map[string]any {
	h.t.Helper()
	res := h.do(http.MethodGet, "/api/v1/players/"+playerID, nil, "")
	if res.code != http.StatusOK {
		h.t.Fatalf("get player status = %d (%v)", res.code, res.body)
	}
	return res.body
}

// runCommand starts a command and drives the fake player's ack.
func (h *m70Harness) runCommand(f *m70FakePlayer, playerID string, body map[string]any, ackStatus, ackCode string) m70HTTPResult {
	h.t.Helper()
	ch := h.startCommand(playerID, body)
	cmd := f.waitCommand(h.t)
	f.ack(cmd.GetCommandId(), ackStatus, ackCode)
	select {
	case res := <-ch:
		return res
	case <-time.After(3 * time.Second):
		h.t.Fatal("command did not return")
		return m70HTTPResult{}
	}
}

func m70CommandBody(action string, extra map[string]any) map[string]any {
	body := map[string]any{"action": action, "ttl_ms": 10000}
	for k, v := range extra {
		body[k] = v
	}
	return body
}

func TestM70PlayerPresenceAndCapabilities(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("9f2c0a", "Living room")
	defer f.close()

	list := h.do(http.MethodGet, "/api/v1/players", nil, "")
	if list.code != http.StatusOK {
		t.Fatalf("players status = %d", list.code)
	}
	players, _ := list.body["players"].([]any)
	if len(players) != 1 {
		t.Fatalf("players = %v", list.body["players"])
	}
	view := players[0].(map[string]any)
	if view["device_name"] != "Living room" || view["online"] != true || view["app_version"] != "0.82.0" {
		t.Fatalf("player view = %v", view)
	}
	caps, _ := view["capabilities"].([]any)
	if len(caps) != 7 {
		t.Fatalf("capabilities = %v", caps)
	}
	infos := h.reg.ListInfos()
	if len(infos) != 1 || infos[0].GetPlayerId() != "9f2c0a" || len(infos[0].GetCapabilities()) != 7 {
		t.Fatalf("list infos = %v", infos)
	}
	if st := h.reg.Status(); st.PlayersOnline != 1 {
		t.Fatalf("players online = %d", st.PlayersOnline)
	}
}

func TestM70ConsentRequiredBeforeCommand(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()

	// No consent yet: the proxy refuses without writing a frame.
	res := h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("pause", nil), "")
	f.expectNoCommand(t, 150*time.Millisecond)
	if res.code != http.StatusForbidden || res.body["error"].(map[string]any)["code"] != "consent_required" {
		t.Fatalf("unconsented command = %d %v", res.code, res.body)
	}

	h.grantConsent(f, "living")
	res = h.runCommand(f, "living", m70CommandBody("pause", nil), "applied", "")
	if res.code != http.StatusOK || res.body["status"] != "applied" {
		t.Fatalf("consented pause = %d %v", res.code, res.body)
	}

	// The command is audited against the player id, never a title.
	rows, err := h.tokens.RecentAudit(context.Background(), 20)
	if err != nil {
		t.Fatalf("recent audit: %v", err)
	}
	var seen bool
	for _, row := range rows {
		if row.Action == "player.command" && row.Target == "living" {
			seen = true
		}
		if strings.Contains(row.Target, "A Track") || strings.Contains(row.Result, "A Track") {
			t.Fatalf("audit leaked a title: %+v", row)
		}
	}
	if !seen {
		t.Fatalf("player.command audit row missing: %+v", rows)
	}
}

func TestM70OwnerPreemptsController(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()
	h.grantConsent(f, "living")

	res := h.runCommand(f, "living", m70CommandBody("pause", nil), "applied", "")
	if res.body["status"] != "applied" {
		t.Fatalf("pause = %v", res.body)
	}

	f.send(&pbv1.RemotePlayerEvent{Body: &pbv1.RemotePlayerEvent_OwnerInput{OwnerInput: &pbv1.RemotePlayerOwnerInput{Action: "pause"}}})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.playerView("living")["owner_active"] == true {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if h.playerView("living")["owner_active"] != true {
		t.Fatal("owner input did not set owner_active")
	}

	res = h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("play", nil), "")
	if res.code != http.StatusConflict || res.body["error"].(map[string]any)["code"] != "owner_cooldown" {
		t.Fatalf("command during owner cooldown = %d %v", res.code, res.body)
	}

	h.clock.Advance(remoteOwnerCooldown + time.Second)
	res = h.runCommand(f, "living", m70CommandBody("play", nil), "applied", "")
	if res.body["status"] != "applied" {
		t.Fatalf("play after cooldown = %d %v", res.code, res.body)
	}
}

func TestM70OfflineQueueExpires(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	h.grantConsent(f, "living")
	f.close()

	// Offline, a pause is queueable; a play is not.
	res := h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("pause", nil), "")
	if res.code != http.StatusAccepted || res.body["status"] != "queued" {
		t.Fatalf("offline pause = %d %v", res.code, res.body)
	}
	commandID, _ := res.body["command_id"].(string)
	if commandID == "" {
		t.Fatal("queued command has no id")
	}
	if view := h.playerView("living"); view["online"] != false {
		t.Fatalf("player should be offline: %v", view)
	}

	// Expire it, then reconnect: the command is reported, never delivered.
	h.clock.Advance(remoteQueueTTL + time.Second)
	f2 := h.attach("living", "Living room")
	defer f2.close()
	f2.expectNoCommand(t, 300*time.Millisecond)

	got := h.do(http.MethodGet, "/api/v1/players/living/commands/"+commandID, nil, "")
	if got.code != http.StatusOK || got.body["status"] != "expired" {
		t.Fatalf("expired result = %d %v", got.code, got.body)
	}
	if st := h.reg.Status(); st.CommandsExpired == 0 {
		t.Fatal("expired counter did not move")
	}
}

func TestM70NoCommandWithoutLease(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()
	other, err := h.tokens.Create(context.Background(), "kitchen", 0, "")
	if err != nil {
		t.Fatalf("create second token: %v", err)
	}

	h.grantConsent(f, "living")
	// Grant the second controller too by asking with its own token.
	askRes := h.do(http.MethodPost, "/api/v1/players/living/consent-requests", map[string]any{"scopes": []string{"transport"}}, other.Secret)
	if askRes.code != http.StatusAccepted {
		t.Fatalf("second consent request = %d %v", askRes.code, askRes.body)
	}
	reqD := f.waitDirective(t)
	if reqD.GetConsentRequest() == nil {
		t.Fatalf("expected consent request, got %T", reqD.GetBody())
	}
	f.send(&pbv1.RemotePlayerEvent{Body: &pbv1.RemotePlayerEvent_ConsentDecision{ConsentDecision: &pbv1.RemoteConsentDecision{
		RequestId: reqD.GetConsentRequest().GetRequestId(), Granted: true, Scopes: []string{"transport"},
	}}})

	res := h.runCommand(f, "living", m70CommandBody("pause", nil), "applied", "")
	if res.body["status"] != "applied" {
		t.Fatalf("first controller pause = %v", res.body)
	}

	// The second controller is refused while the lease is held by the first.
	ch := make(chan m70HTTPResult, 1)
	go func() {
		ch <- h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("next", nil), other.Secret)
	}()
	select {
	case blocked := <-ch:
		if blocked.code != http.StatusConflict || blocked.body["error"].(map[string]any)["code"] != "lease_held" {
			t.Fatalf("second controller = %d %v", blocked.code, blocked.body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second controller command hung")
	}

	// Takeover moves the lease explicitly.
	take := h.do(http.MethodPost, "/api/v1/players/living/lease/takeover", map[string]any{"confirm": true}, other.Secret)
	if take.code != http.StatusOK {
		t.Fatalf("takeover = %d %v", take.code, take.body)
	}
	ch = make(chan m70HTTPResult, 1)
	go func() {
		ch <- h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("next", nil), other.Secret)
	}()
	cmd := f.waitCommand(t)
	f.ack(cmd.GetCommandId(), "applied", "")
	select {
	case ok := <-ch:
		if ok.body["status"] != "applied" {
			t.Fatalf("new holder next = %d %v", ok.code, ok.body)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("new holder command hung")
	}
}
