package api

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func m70Grants(tokenID string, now time.Time) []*pbv1.RemoteConsentGrant {
	return []*pbv1.RemoteConsentGrant{{
		ControllerTokenId: tokenID,
		Scopes:            []string{"transport", "volume"},
		GrantedAtMs:       now.UnixMilli(),
	}}
}

func TestM70DuplicateCommandIdempotent(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()
	h.grantConsent(f, "living")

	body := m70CommandBody("pause", nil)
	body["client_command_id"] = "pause-1"
	res := h.runCommand(f, "living", body, "applied", "")
	if res.body["status"] != "applied" {
		t.Fatalf("first command = %d %v", res.code, res.body)
	}
	again := h.do(http.MethodPost, "/api/v1/players/living/commands", body, "")
	if again.code != http.StatusOK || again.body["duplicate"] != true || again.body["status"] != "applied" {
		t.Fatalf("duplicate = %d %v", again.code, again.body)
	}
	f.expectNoCommand(t, 150*time.Millisecond)
}

func TestM70PlayerReconnectSupersedesDuplicate(t *testing.T) {
	h := newM70Harness(t)
	now := h.clock.Now()
	f1 := h.attachWithGrants("living", "Living room", m70Grants(h.token, now))
	h.grantConsent(f1, "living")
	f2 := h.attachWithGrants("living", "Living room", m70Grants(h.token, now))
	defer f2.close()

	if infos := h.reg.ListInfos(); len(infos) != 1 {
		t.Fatalf("players after reconnect = %d", len(infos))
	}
	if view := h.playerView("living"); view["online"] != true {
		t.Fatalf("reconnected player = %v", view)
	}
	res := h.runCommand(f2, "living", m70CommandBody("pause", nil), "applied", "")
	if res.body["status"] != "applied" {
		t.Fatalf("command after reconnect = %d %v", res.code, res.body)
	}
	f1.close()
}

func TestM70ReconnectFlushesUnexpiredQueue(t *testing.T) {
	h := newM70Harness(t)
	now := h.clock.Now()
	f := h.attachWithGrants("living", "Living room", m70Grants(h.token, now))
	h.grantConsent(f, "living")
	f.close()

	queued := h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("pause", nil), "")
	if queued.code != http.StatusAccepted || queued.body["status"] != "queued" {
		t.Fatalf("offline queue = %d %v", queued.code, queued.body)
	}
	commandID := queued.body["command_id"].(string)

	f2 := h.attachWithGrants("living", "Living room", m70Grants(h.token, now))
	defer f2.close()
	cmd := f2.waitCommand(t)
	if cmd.GetCommandId() != commandID || cmd.GetAction() != "pause" {
		t.Fatalf("flushed command = %v", cmd)
	}
	f2.ack(cmd.GetCommandId(), "applied", "")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got := h.do(http.MethodGet, "/api/v1/players/living/commands/"+commandID, nil, "")
		if got.body["status"] == "applied" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("flushed command never reported applied")
}

func TestM70HeartbeatTimeoutMarksOffline(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")

	h.clock.Advance(remotePlayerOfflineGap + time.Second)
	h.reg.sweep()
	if view := h.playerView("living"); view["online"] != false {
		t.Fatalf("player after heartbeat timeout = %v", view)
	}

	f.close()
	h.clock.Advance(remotePlayerTombstone + time.Second)
	h.reg.sweep()
	if got := h.do(http.MethodGet, "/api/v1/players/living", nil, ""); got.code != http.StatusNotFound {
		t.Fatalf("tombstone after 10m = %d %v", got.code, got.body)
	}
}

func TestM70ConsentRevocationDropsLease(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()
	h.grantConsent(f, "living")

	res := h.runCommand(f, "living", m70CommandBody("pause", nil), "applied", "")
	if res.body["status"] != "applied" {
		t.Fatalf("pause = %v", res.body)
	}
	if view := h.playerView("living"); view["lease"] == nil {
		t.Fatal("expected a lease after the command")
	}

	revoked := h.do(http.MethodDelete, "/api/v1/players/living/consent", nil, "")
	if revoked.code != http.StatusOK || revoked.body["revoked"] != true {
		t.Fatalf("revoke = %d %v", revoked.code, revoked.body)
	}
	view := h.playerView("living")
	consent, _ := view["consent"].(map[string]any)
	if consent["granted"] == true || view["lease"] != nil {
		t.Fatalf("state after revoke = %v", view)
	}
	blocked := h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("pause", nil), "")
	if blocked.code != http.StatusForbidden {
		t.Fatalf("command after revoke = %d %v", blocked.code, blocked.body)
	}
}

func TestM70TokenRevokeDropsController(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()
	h.grantConsent(f, "living")
	if res := h.runCommand(f, "living", m70CommandBody("pause", nil), "applied", ""); res.body["status"] != "applied" {
		t.Fatalf("pause = %v", res.body)
	}

	observer, err := h.tokens.Create(context.Background(), "observer", 0, "")
	if err != nil {
		t.Fatalf("observer token: %v", err)
	}
	if _, _, err := h.tokens.Revoke(context.Background(), h.token); err != nil {
		t.Fatalf("revoke controller token: %v", err)
	}
	view := h.do(http.MethodGet, "/api/v1/players/living", nil, observer.Secret)
	if view.code != http.StatusOK {
		t.Fatalf("observer view = %d %v", view.code, view.body)
	}
	consent, _ := view.body["consent"].(map[string]any)
	if consent["granted"] == true || view.body["lease"] != nil {
		t.Fatalf("controller survived token revoke: %v", view.body)
	}
}

func TestM70QueueDropsNonIdempotentActions(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	h.grantConsent(f, "living")
	f.close()

	for _, body := range []map[string]any{
		m70CommandBody("play", nil),
		m70CommandBody("play_pause", nil),
		m70CommandBody("next", nil),
		m70CommandBody("prev", nil),
		m70CommandBody("seek", map[string]any{"position_ms": 1000}),
	} {
		res := h.do(http.MethodPost, "/api/v1/players/living/commands", body, "")
		if res.code != http.StatusConflict {
			t.Fatalf("%v: status = %d %v", body["action"], res.code, res.body)
		}
		if errBody, _ := res.body["error"].(map[string]any); errBody["code"] != "player_offline" {
			t.Fatalf("%v: error = %v", body["action"], res.body)
		}
	}
	view := h.playerView("living")
	queue, _ := view["queue"].(map[string]any)
	if queue["depth"].(float64) != 0 {
		t.Fatalf("queue depth = %v", queue["depth"])
	}
}

func TestM70QueueFull(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	h.grantConsent(f, "living")
	f.close()

	for i := 0; i < remoteMaxQueue; i++ {
		res := h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("pause", nil), "")
		if res.code != http.StatusAccepted {
			t.Fatalf("queue %d = %d %v", i, res.code, res.body)
		}
	}
	res := h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("pause", nil), "")
	if res.code != http.StatusConflict || res.body["error"].(map[string]any)["code"] != "queue_full" {
		t.Fatalf("ninth queue = %d %v", res.code, res.body)
	}
}

func TestM70SameTokenIsOneController(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()
	h.grantConsent(f, "living")

	body := m70CommandBody("pause", nil)
	body["client_instance_id"] = "aabbccdd"
	body["seq"] = 2
	if res := h.runCommand(f, "living", body, "applied", ""); res.body["status"] != "applied" {
		t.Fatalf("first instance command = %v", res.body)
	}

	stale := m70CommandBody("next", nil)
	stale["client_instance_id"] = "aabbccdd"
	stale["seq"] = 1
	res := h.do(http.MethodPost, "/api/v1/players/living/commands", stale, "")
	if res.code != http.StatusConflict || res.body["error"].(map[string]any)["code"] != "stale_sequence" {
		t.Fatalf("stale sequence = %d %v", res.code, res.body)
	}
	f.expectNoCommand(t, 150*time.Millisecond)
}

func TestM70UnsupportedActionRejected(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room", "play", "pause")
	defer f.close()
	h.grantConsent(f, "living")

	res := h.do(http.MethodPost, "/api/v1/players/living/commands", m70CommandBody("next", nil), "")
	if res.code != http.StatusConflict || res.body["error"].(map[string]any)["code"] != "unsupported_action" {
		t.Fatalf("unsupported action = %d %v", res.code, res.body)
	}
	f.expectNoCommand(t, 150*time.Millisecond)
}

func TestM70SeekOutOfRangeRejected(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()
	h.grantConsent(f, "living")

	res := h.runCommand(f, "living", m70CommandBody("seek", map[string]any{"position_ms": 500000}), "rejected", "out_of_range")
	if res.code != http.StatusOK || res.body["status"] != "rejected" || res.body["error_code"] != "out_of_range" {
		t.Fatalf("seek out of range = %d %v", res.code, res.body)
	}
}

func TestM70PlayerDisconnectMidCommand(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	h.grantConsent(f, "living")

	ch := h.startCommand("living", m70CommandBody("pause", nil))
	_ = f.waitCommand(t)
	f.close()
	select {
	case res := <-ch:
		if res.code != http.StatusOK || res.body["status"] != "rejected" || res.body["error_code"] != "player_offline" {
			t.Fatalf("disconnect result = %d %v", res.code, res.body)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("command hung after disconnect")
	}
	// No retry: reconnecting produces no command.
	f2 := h.attachWithGrants("living", "Living room", m70Grants(h.token, h.clock.Now()))
	defer f2.close()
	f2.expectNoCommand(t, 250*time.Millisecond)
}

func TestM70RegistryRestartIsEmpty(t *testing.T) {
	clock := newM35Clock()
	reg := NewRemotePlayerRegistry(clock.Now, nil)
	defer reg.Close()
	if st := reg.Status(); st.PlayersOnline != 0 || st.CommandsTotal != 0 {
		t.Fatalf("fresh registry status = %+v", st)
	}
	if infos := reg.ListInfos(); len(infos) != 0 {
		t.Fatalf("fresh registry players = %v", infos)
	}
	if views := reg.ListForToken("token"); len(views) != 0 {
		t.Fatalf("fresh registry views = %v", views)
	}
}

func TestM70CommandCapsAndValidation(t *testing.T) {
	h := newM70Harness(t)
	f := h.attach("living", "Living room")
	defer f.close()
	h.grantConsent(f, "living")

	cases := []struct {
		body map[string]any
		code string
	}{
		{m70CommandBody("dance", nil), "invalid_action"},
		{m70CommandBody("seek", nil), "invalid_argument"},
		{m70CommandBody("set_volume", map[string]any{"volume": 101}), "invalid_argument"},
		{m70CommandBody("pause", map[string]any{"client_instance_id": "zz"}), "invalid_argument"},
	}
	for _, tc := range cases {
		res := h.do(http.MethodPost, "/api/v1/players/living/commands", tc.body, "")
		if res.code != http.StatusBadRequest {
			t.Fatalf("%v: status = %d %v", tc.body, res.code, res.body)
		}
		if got := res.body["error"].(map[string]any)["code"]; got != tc.code {
			t.Fatalf("%v: code = %v", tc.body, got)
		}
	}

	// A TTL above the cap is clamped to 60 s on the wire.
	clamped := m70CommandBody("pause", map[string]any{"ttl_ms": 999999})
	ch := h.startCommand("living", clamped)
	cmd := f.waitCommand(t)
	if delta := cmd.GetExpiresAtMs() - cmd.GetIssuedAtMs(); delta != int64(remoteMaxCommandTTL/time.Millisecond) {
		t.Fatalf("ttl clamp = %d ms", delta)
	}
	f.ack(cmd.GetCommandId(), "applied", "")
	<-ch
}

func TestM70ConsolePlayersViewAssets(t *testing.T) {
	assets, err := loadRemoteUIAssets()
	if err != nil {
		t.Fatalf("load assets: %v", err)
	}
	html := string(assets["index.html"].data)
	if !strings.Contains(html, `id="nav-players"`) || !strings.Contains(html, `id="view-players"`) {
		t.Fatal("console HTML is missing the Players view")
	}
	js := string(assets["app.js"].data)
	for _, want := range []string{"/api/v1", "/players", "Ask to control", "Take over"} {
		if !strings.Contains(js, want) {
			t.Fatalf("console JS is missing %q", want)
		}
	}
	css := string(assets["app.css"].data)
	if !strings.Contains(css, ".player-card") {
		t.Fatal("console CSS is missing the player card")
	}
}
