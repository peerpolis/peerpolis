package data

import (
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
)

// m33Clock is a deterministic clock for the seed-goal state machine.
type m33Clock struct {
	mu  sync.Mutex
	now time.Time
}

func newM33Clock() *m33Clock {
	return &m33Clock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
}

func (c *m33Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *m33Clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// m33NewSeedEngine builds the minimal engine surface the goal evaluator needs,
// plus a real, complete torrent so the pause path exercises anacrolix directly.
func m33NewSeedEngine(t *testing.T) (*SwarmEngine, *activeSwarm, *torrent.Torrent) {
	t.Helper()
	dir := t.TempDir()
	payload := make([]byte, 64*1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	path := filepath.Join(dir, "track.flac")
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatalf("m33 write payload: %v", err)
	}

	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(path); err != nil {
		t.Fatalf("m33 build metainfo: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("m33 bencode info: %v", err)
	}
	metaInfo := &metainfo.MetaInfo{InfoBytes: infoBytes}
	spec := torrent.TorrentSpecFromMetaInfo(metaInfo)

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = dir
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableUTP = true
	cfg.DisableTCP = true
	cfg.DisableIPv6 = true
	cfg.DisableWebseeds = true
	cfg.NoDefaultPortForwarding = true
	cfg.ListenPort = 0
	cfg.Seed = true
	client, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("m33 torrent client: %v", err)
	}
	t.Cleanup(func() { client.Close() })

	tt, _, err := client.AddTorrentSpec(spec)
	if err != nil {
		t.Fatalf("m33 add torrent: %v", err)
	}
	select {
	case <-tt.GotInfo():
	case <-time.After(5 * time.Second):
		t.Fatal("m33 torrent never got info")
	}
	tt.VerifyData()

	clock := newM33Clock()
	engine := &SwarmEngine{
		clock:             clock.Now,
		logger:            m33Logger(),
		seedGoalOverrides: make(map[string]SeedGoalPolicy),
		seedGoalHits:      &atomic.Uint64{},
		publicClient:      client,
	}
	var v2 infohash_v2.T
	as := &activeSwarm{
		engine:      engine,
		infoHashV2:  v2,
		infoHashV1:  metaInfo.HashInfoBytes(),
		hasV1:       true,
		visibility:  0,
		clientPlane: "public",
		isSeeder:    true,
		torrent:     tt,
	}
	engine.swarms = map[string]*activeSwarm{"m33": as}
	return engine, as, tt
}

func TestM33SeedGoalPausesWithoutDropping(t *testing.T) {
	engine, as, tt := m33NewSeedEngine(t)

	// Ratio math is a pure function: a torrent with no downloaded bytes has an
	// undefined ratio and can never satisfy a ratio goal.
	ratioGoal := SeedGoalPolicy{Enabled: true, Mode: SeedGoalRatio, Ratio: 1.0}
	if reached, defined := ratioGoal.ratioReached(10*1024, 0); reached || defined {
		t.Fatalf("m33 zero-download ratio = (reached=%t, defined=%t), want (false, false)", reached, defined)
	}
	if reached, defined := ratioGoal.ratioReached(10*1024, 8*1024); !reached || !defined {
		t.Fatalf("m33 ratio 1.0 with 10/8 KiB = (reached=%t, defined=%t), want (true, true)", reached, defined)
	}
	if reached, _ := ratioGoal.ratioReached(4*1024, 8*1024); reached {
		t.Fatal("m33 ratio goal fired below the threshold")
	}
	either := SeedGoalPolicy{Enabled: true, Mode: SeedGoalEither, Ratio: 2.0, TimeSeconds: 60}
	if !either.met(0, 100, 60) {
		t.Fatal("m33 either-mode time goal did not fire")
	}
	both := SeedGoalPolicy{Enabled: true, Mode: SeedGoalBoth, Ratio: 2.0, TimeSeconds: 60}
	if both.met(1000, 1000, 60) {
		t.Fatal("m33 both-mode fired without the ratio")
	}
	if !both.met(3000, 1000, 60) {
		t.Fatal("m33 both-mode did not fire with ratio and time met")
	}
	if err := (SeedGoalPolicy{Enabled: true, Mode: "bogus"}).Validate(); err == nil {
		t.Fatal("m33 invalid seed goal mode accepted")
	}
	if err := (SeedGoalPolicy{Enabled: true}).Validate(); err == nil {
		t.Fatal("m33 enabled goal with no threshold accepted")
	}

	// Time goal: drive the injected clock past the threshold.
	if err := engine.SetSeedGoalPolicy(SeedGoalPolicy{Enabled: true, Mode: SeedGoalTime, TimeSeconds: 30}); err != nil {
		t.Fatalf("m33 set goal: %v", err)
	}
	engine.evaluateSeedGoals() // seeds the accrual baseline
	if got := engine.PausedSwarmCount(); got != 0 {
		t.Fatalf("m33 paused before the goal: %d", got)
	}
	engine.clock = func() time.Time {
		return newM33Clock().Now().Add(31 * time.Second)
	}
	// Re-enter with an advanced clock while keeping the same accrual baseline.
	engine.clock = func() time.Time { return time.Date(2026, 12, 10, 12, 0, 31, 0, time.UTC) }
	engine.evaluateSeedGoals()

	if got := engine.PausedSwarmCount(); got != 1 {
		t.Fatalf("m33 paused swarms = %d, want 1 after the time goal", got)
	}
	if got := engine.SeedGoalHitsTotal(); got != 1 {
		t.Fatalf("m33 seed goal hits = %d, want 1", got)
	}

	// Truthful reporting: the swarm is still loaded, still listed, but not seeding.
	if tt.Info() == nil {
		t.Fatal("m33 pause dropped the torrent metadata")
	}
	stats := as.stats()
	if !stats.Paused || stats.PauseReason != "time_goal" {
		t.Fatalf("m33 stats paused=%t reason=%q, want true/time_goal", stats.Paused, stats.PauseReason)
	}
	if stats.IsSeeding {
		t.Fatal("m33 paused swarm still reports is_seeding=true")
	}
	if stats.SeedGoalSeconds != 30 {
		t.Fatalf("m33 reported goal seconds = %d, want 30", stats.SeedGoalSeconds)
	}
	if got := len(engine.ListActiveSwarms()); got != 1 {
		t.Fatalf("m33 active swarms = %d, want the paused swarm to remain listed", got)
	}
	if stats.RatioDefined {
		t.Fatal("m33 ratio should be undefined with zero downloaded bytes")
	}

	// A local reader defers evaluation but never resumes an already paused swarm.
	as.streamReaders = 1
	engine.evaluateSeedGoals()
	if !as.stats().Paused {
		t.Fatal("m33 a local reader silently resumed a paused swarm")
	}
	as.streamReaders = 0

	// Raising the goal resumes without a restart.
	if err := engine.SetSeedGoalPolicy(SeedGoalPolicy{Enabled: true, Mode: SeedGoalTime, TimeSeconds: 3600}); err != nil {
		t.Fatalf("m33 raise goal: %v", err)
	}
	if got := engine.PausedSwarmCount(); got != 0 {
		t.Fatalf("m33 paused swarms after raising the goal = %d, want 0", got)
	}
	if !as.stats().IsSeeding {
		t.Fatal("m33 resumed swarm should report is_seeding=true")
	}

	// Disabling the goal also resumes.
	engine.SetSeedGoalPolicy(SeedGoalPolicy{Enabled: true, Mode: SeedGoalTime, TimeSeconds: 1})
	engine.evaluateSeedGoals()
	_ = engine.SetSeedGoalPolicy(SeedGoalPolicy{})
	if got := engine.PausedSwarmCount(); got != 0 {
		t.Fatalf("m33 paused swarms after disabling the goal = %d, want 0", got)
	}
}

func TestM33SeedGoalNeverPausesIncompleteSwarm(t *testing.T) {
	engine, as, _ := m33NewSeedEngine(t)

	// Build metainfo from a real payload but open it in an empty data directory:
	// the torrent then has every piece missing, which is exactly the state that
	// must never be upload-paused.
	payloadPath := filepath.Join(t.TempDir(), "absent.flac")
	if err := os.WriteFile(payloadPath, make([]byte, 128*1024), 0o600); err != nil {
		t.Fatalf("m33 write absent payload: %v", err)
	}
	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(payloadPath); err != nil {
		t.Fatalf("m33 build absent metainfo: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("m33 bencode absent info: %v", err)
	}
	absentMeta := &metainfo.MetaInfo{InfoBytes: infoBytes}

	cfg := torrent.NewDefaultClientConfig()
	cfg.DataDir = t.TempDir()
	cfg.NoDHT = true
	cfg.DisableTrackers = true
	cfg.DisablePEX = true
	cfg.DisableUTP = true
	cfg.DisableTCP = true
	cfg.NoDefaultPortForwarding = true
	cfg.ListenPort = 0
	client, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("m33 incomplete client: %v", err)
	}
	t.Cleanup(func() { client.Close() })
	incomplete, _, err := client.AddTorrentSpec(torrent.TorrentSpecFromMetaInfo(absentMeta))
	if err != nil {
		t.Fatalf("m33 incomplete add: %v", err)
	}
	select {
	case <-incomplete.GotInfo():
	case <-time.After(5 * time.Second):
		t.Fatal("m33 incomplete torrent never got info")
	}
	if incomplete.BytesMissing() == 0 {
		t.Skip("m33 fixture unexpectedly complete")
	}
	engine.swarms["incomplete"] = &activeSwarm{
		engine:      engine,
		infoHashV1:  absentMeta.HashInfoBytes(),
		hasV1:       true,
		clientPlane: "public",
		torrent:     incomplete,
	}

	if err := engine.SetSeedGoalPolicy(SeedGoalPolicy{Enabled: true, Mode: SeedGoalEither, Ratio: 0.1, TimeSeconds: 1}); err != nil {
		t.Fatalf("m33 set goal: %v", err)
	}
	engine.evaluateSeedGoals()
	engine.evaluateSeedGoals()
	for key, swarm := range engine.swarms {
		if swarm.goalPaused() {
			t.Fatalf("m33 paused an incomplete swarm (%s, plane=%s)", key, swarm.clientPlane)
		}
	}

	// A paused swarm that becomes incomplete resumes: reciprocity beats the goal.
	engine.pauseSwarmSeed(as, "ratio_goal")
	if !as.goalPaused() {
		t.Fatal("m33 explicit pause did not take effect")
	}
	as.torrent = incomplete
	engine.evaluateSeedGoals()
	if as.goalPaused() {
		t.Fatal("m33 an incomplete swarm stayed upload-paused (leech-only risk)")
	}
}

// goalPaused is a lock-safe paused read for tests.
func (as *activeSwarm) goalPaused() bool {
	if as == nil {
		return false
	}
	paused, _, _ := as.seedGoalState()
	return paused
}
