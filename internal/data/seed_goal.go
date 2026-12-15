package data

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Core M33 seed goals: a ratio and/or time goal that pauses a swarm's upload
// without dropping the torrent, its connections, or its verified pieces.
//
// Hard invariants:
//   - a goal is evaluated only on a complete swarm with no local stream reader,
//     so M33 can never produce a leech-only public swarm;
//   - a swarm that becomes incomplete while paused resumes upload immediately;
//   - NoUpload stays false and Seed stays true on both clients; the pause is an
//     explicit, reported, resumable stop (torrent.DisallowDataUpload).
const (
	// SeedGoalRatio pauses when uploaded/downloaded reaches the ratio.
	SeedGoalRatio = "ratio"
	// SeedGoalTime pauses after the swarm has been complete and seeding for N seconds.
	SeedGoalTime = "time"
	// SeedGoalEither pauses when either goal is met.
	SeedGoalEither = "either"
	// SeedGoalBoth pauses only when both goals are met.
	SeedGoalBoth = "both"
)

var (
	// ErrInvalidSeedGoal indicates an unusable goal policy.
	ErrInvalidSeedGoal = errors.New("seed goal: invalid policy")
	// ErrSeedGoalSwarmNotFound indicates an unknown info hash.
	ErrSeedGoalSwarmNotFound = errors.New("seed goal: swarm not found")
)

// SeedGoalPolicy is the M33 seed goal configuration (session-scoped).
type SeedGoalPolicy struct {
	Enabled     bool
	Mode        string
	Ratio       float64
	TimeSeconds uint64
}

// Normalize mode and clamp non-positive goals to disabled.
func (p SeedGoalPolicy) Normalize() SeedGoalPolicy {
	out := p
	out.Mode = strings.ToLower(strings.TrimSpace(out.Mode))
	if out.Mode == "" {
		out.Mode = SeedGoalEither
	}
	if out.Ratio < 0 {
		out.Ratio = 0
	}
	return out
}

// Validate enforces a usable goal combination.
func (p SeedGoalPolicy) Validate() error {
	n := p.Normalize()
	switch n.Mode {
	case SeedGoalRatio, SeedGoalTime, SeedGoalEither, SeedGoalBoth:
	default:
		return fmt.Errorf("%w: mode %q (expected ratio, time, either, or both)", ErrInvalidSeedGoal, p.Mode)
	}
	if !n.Enabled {
		return nil
	}
	if n.Ratio <= 0 && n.TimeSeconds == 0 {
		return fmt.Errorf("%w: enabled goal needs ratio > 0 or time_seconds > 0", ErrInvalidSeedGoal)
	}
	if n.Mode == SeedGoalBoth && (n.Ratio <= 0 || n.TimeSeconds == 0) {
		return fmt.Errorf("%w: mode both needs ratio > 0 and time_seconds > 0", ErrInvalidSeedGoal)
	}
	return nil
}

// ratioReached reports whether the ratio goal is met. A torrent with no
// downloaded bytes has an undefined ratio and never meets a ratio goal (a single
// uploaded byte must not read as infinity).
func (p SeedGoalPolicy) ratioReached(uploaded, downloaded int64) (reached bool, defined bool) {
	if p.Ratio <= 0 || downloaded <= 0 {
		return false, false
	}
	return float64(uploaded)/float64(downloaded) >= p.Ratio, true
}

// met reports whether the goal fires, given the live counters.
func (p SeedGoalPolicy) met(uploaded, downloaded int64, seedingSeconds int64) bool {
	n := p.Normalize()
	if !n.Enabled {
		return false
	}
	ratioHit, _ := n.ratioReached(uploaded, downloaded)
	timeHit := n.TimeSeconds > 0 && seedingSeconds >= int64(n.TimeSeconds)
	switch n.Mode {
	case SeedGoalRatio:
		return ratioHit
	case SeedGoalTime:
		return timeHit
	case SeedGoalBoth:
		return ratioHit && timeHit
	default: // either
		if n.Ratio > 0 && ratioHit {
			return true
		}
		return timeHit
	}
}

// seedRatio computes the displayed ratio and whether it is defined.
func seedRatio(uploaded, downloaded int64) (float64, bool) {
	if downloaded <= 0 {
		return 0, false
	}
	return float64(uploaded) / float64(downloaded), true
}

// SetSeedGoalPolicy installs the global goal policy and re-evaluates immediately.
func (e *SwarmEngine) SetSeedGoalPolicy(p SeedGoalPolicy) error {
	if e == nil {
		return nil
	}
	if err := p.Validate(); err != nil {
		return err
	}
	e.seedGoalMu.Lock()
	e.seedGoal = p.Normalize()
	e.seedGoalMu.Unlock()
	e.evaluateSeedGoals()
	return nil
}

// SeedGoalPolicy returns the active global goal policy.
func (e *SwarmEngine) SeedGoalPolicy() SeedGoalPolicy {
	if e == nil {
		return SeedGoalPolicy{}
	}
	e.seedGoalMu.RLock()
	defer e.seedGoalMu.RUnlock()
	return e.seedGoal
}

// SetSwarmSeedGoal sets or clears a per-swarm override. resume clears a
// goal-triggered pause immediately.
func (e *SwarmEngine) SetSwarmSeedGoal(infoHash string, override *SeedGoalPolicy, resume bool) error {
	if e == nil {
		return nil
	}
	key := strings.ToLower(strings.TrimSpace(infoHash))
	if key == "" {
		return errors.New("seed goal: info_hash is required")
	}
	if override != nil {
		if err := override.Validate(); err != nil {
			return err
		}
		normalized := override.Normalize()
		e.seedGoalMu.Lock()
		if e.seedGoalOverrides == nil {
			e.seedGoalOverrides = make(map[string]SeedGoalPolicy)
		}
		e.seedGoalOverrides[key] = normalized
		e.seedGoalMu.Unlock()
	} else {
		e.seedGoalMu.Lock()
		delete(e.seedGoalOverrides, key)
		e.seedGoalMu.Unlock()
	}

	as := e.findActiveSwarmByHash(key)
	if as == nil {
		if override == nil && !resume {
			return fmt.Errorf("%w: %s", ErrSeedGoalSwarmNotFound, key)
		}
		return nil
	}
	if resume {
		e.resumeSwarmSeed(as, "", true)
	}
	e.evaluateSeedGoals()
	return nil
}

// swarmSeedGoal resolves the override (if any) or the global policy for as.
func (e *SwarmEngine) swarmSeedGoal(as *activeSwarm) SeedGoalPolicy {
	if e == nil || as == nil {
		return SeedGoalPolicy{}
	}
	e.seedGoalMu.RLock()
	defer e.seedGoalMu.RUnlock()
	if override, ok := e.seedGoalOverrides[as.infoHashV2.HexString()]; ok {
		return override
	}
	if as.hasV1 {
		if override, ok := e.seedGoalOverrides[as.infoHashV1.HexString()]; ok {
			return override
		}
	}
	return e.seedGoal
}

// findActiveSwarmByHash resolves a v1 or v2 hex info hash to a live swarm.
func (e *SwarmEngine) findActiveSwarmByHash(hexHash string) *activeSwarm {
	if e == nil || hexHash == "" {
		return nil
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, as := range e.swarms {
		if as.infoHashV2.HexString() == hexHash {
			return as
		}
		if as.hasV1 && as.infoHashV1.HexString() == hexHash {
			return as
		}
	}
	return nil
}

// evaluateSeedGoals is called from the existing 500ms telemetry tick; it never
// spawns a goroutine or a timer of its own.
func (e *SwarmEngine) evaluateSeedGoals() {
	if e == nil {
		return
	}
	now := e.clock()

	e.mu.RLock()
	active := make([]*activeSwarm, 0, len(e.swarms))
	readers := make(map[*activeSwarm]int, len(e.swarms))
	for _, as := range e.swarms {
		active = append(active, as)
		readers[as] = as.streamReaders
	}
	e.mu.RUnlock()

	for _, as := range active {
		e.evaluateSwarmSeedGoal(as, readers[as], now)
	}
	e.evaluateLibrarySeedGoals()
}

// evaluateSwarmSeedGoal applies the goal state machine to one swarm.
func (e *SwarmEngine) evaluateSwarmSeedGoal(as *activeSwarm, streamReaders int, now time.Time) {
	if as == nil || as.torrent == nil {
		return
	}
	info := as.torrent.Info()
	if info == nil {
		return
	}
	ts := as.torrent.Stats()
	uploaded := ts.BytesWrittenData.Int64()
	downloaded := ts.BytesReadData.Int64()
	complete := as.torrent.BytesMissing() == 0 && as.torrent.BytesCompleted() == as.torrent.Length()

	as.goalMu.Lock()
	// Reciprocity guard: the moment a swarm needs data again, upload must be on.
	// M33 must never produce a downloading-but-not-uploading public swarm.
	if !complete {
		as.seedingSince = time.Time{}
		as.seedingSeconds = 0
		paused := as.paused
		as.goalMu.Unlock()
		if paused {
			e.resumeSwarmSeed(as, "incomplete", false)
		}
		return
	}
	if as.seedingSince.IsZero() {
		as.seedingSince = now
		as.goalLastTick = now
	} else if !as.goalLastTick.IsZero() {
		delta := now.Sub(as.goalLastTick)
		if delta > 0 {
			as.seedingSeconds += int64(delta / time.Second)
		}
		as.goalLastTick = now
	}
	seedingSeconds := as.seedingSeconds
	paused := as.paused
	as.goalMu.Unlock()

	// Defer evaluation while a local reader may still need pieces. An already
	// paused swarm stays paused (a new reader must not silently resume seeding).
	if streamReaders > 0 {
		return
	}

	goal := e.swarmSeedGoal(as)
	if paused {
		if goal.Enabled && goal.met(uploaded, downloaded, seedingSeconds) {
			return
		}
		e.resumeSwarmSeed(as, "", false)
		return
	}
	if !goal.Enabled || !as.uploadPausedPossible() {
		return
	}
	if goal.met(uploaded, downloaded, seedingSeconds) {
		e.pauseSwarmSeed(as, seedGoalPauseReason(goal, uploaded, downloaded, seedingSeconds))
	}
}

func seedGoalPauseReason(p SeedGoalPolicy, uploaded, downloaded, seedingSeconds int64) string {
	n := p.Normalize()
	ratioHit, _ := n.ratioReached(uploaded, downloaded)
	timeHit := n.TimeSeconds > 0 && seedingSeconds >= int64(n.TimeSeconds)
	switch n.Mode {
	case SeedGoalTime:
		return "time_goal"
	case SeedGoalRatio:
		return "ratio_goal"
	case SeedGoalBoth:
		if ratioHit && timeHit {
			return "ratio_goal"
		}
		if timeHit {
			return "time_goal"
		}
		return "ratio_goal"
	default:
		if ratioHit && timeHit {
			return "ratio_goal"
		}
		if timeHit {
			return "time_goal"
		}
		return "ratio_goal"
	}
}

// uploadPausedPossible reports whether pausing upload would be meaningful.
func (as *activeSwarm) uploadPausedPossible() bool {
	return as != nil && as.torrent != nil
}

// pauseSwarmSeed stops upload on as without dropping the torrent.
func (e *SwarmEngine) pauseSwarmSeed(as *activeSwarm, reason string) {
	if as == nil || as.torrent == nil {
		return
	}
	as.goalMu.Lock()
	if as.paused {
		as.goalMu.Unlock()
		return
	}
	as.paused = true
	as.pauseReason = reason
	as.goalMu.Unlock()

	// DisallowDataUpload keeps the torrent, its peer connections and its verified
	// pieces; peers are simply choked. NoUpload on the client stays false.
	as.torrent.DisallowDataUpload()
	if e.seedGoalHits != nil {
		e.seedGoalHits.Add(1)
	}
	e.logger.Info("swarm seed goal reached; upload paused without dropping the swarm",
		"group_id", as.groupID,
		"info_hash", as.infoHashV2.HexString(),
		"visibility", as.visibility.String(),
		"plane", as.clientPlane,
		"pause_reason", reason,
	)
}

// resumeSwarmSeed re-enables upload on as.
func (e *SwarmEngine) resumeSwarmSeed(as *activeSwarm, reason string, clearOverride bool) {
	if as == nil || as.torrent == nil {
		return
	}
	as.goalMu.Lock()
	wasPaused := as.paused
	as.paused = false
	as.pauseReason = ""
	as.goalMu.Unlock()

	if clearOverride {
		e.seedGoalMu.Lock()
		delete(e.seedGoalOverrides, as.infoHashV2.HexString())
		if as.hasV1 {
			delete(e.seedGoalOverrides, as.infoHashV1.HexString())
		}
		e.seedGoalMu.Unlock()
	}
	if !wasPaused {
		return
	}
	as.torrent.AllowDataUpload()
	e.logger.Info("swarm seeding resumed",
		"group_id", as.groupID,
		"info_hash", as.infoHashV2.HexString(),
		"reason", reason,
	)
}

// SetOpenQueuePolicy applies the Core M33 bounded-wait policy live.
func (e *SwarmEngine) SetOpenQueuePolicy(maxWait time.Duration, maxDepth int) {
	if e == nil {
		return
	}
	if maxWait < 0 {
		maxWait = 0
	}
	if maxWait > MaxOpenQueueMaxWait {
		maxWait = MaxOpenQueueMaxWait
	}
	if maxDepth <= 0 || maxDepth > MaxOpenQueueMaxDepth {
		maxDepth = MaxOpenQueueMaxDepth
	}
	e.mu.Lock()
	e.openQueueMaxWait = maxWait
	e.openQueueMaxDepth = maxDepth
	e.mu.Unlock()
}

// OpenQueuePolicy returns the active bounded-wait policy.
func (e *SwarmEngine) OpenQueuePolicy() (time.Duration, int) {
	if e == nil {
		return 0, 0
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.openQueueMaxWait, e.openQueueMaxDepth
}

// PerTransferEnforcedOnPublicPlane reports whether anacrolix exposes a
// per-torrent limiter. It is always false for v1.63.0 and is surfaced so the
// policy never claims an enforcement it cannot deliver.
func PerTransferEnforcedOnPublicPlane() bool { return false }

// PausedSwarmCount reports how many swarms are paused by a seed goal.
func (e *SwarmEngine) PausedSwarmCount() int {
	if e == nil {
		return 0
	}
	e.mu.RLock()
	active := make([]*activeSwarm, 0, len(e.swarms))
	for _, as := range e.swarms {
		active = append(active, as)
	}
	e.mu.RUnlock()
	count := 0
	for _, as := range active {
		as.goalMu.Lock()
		if as.paused {
			count++
		}
		as.goalMu.Unlock()
	}
	return count
}

// SeedGoalHitsTotal reports how many times a goal has paused a swarm.
func (e *SwarmEngine) SeedGoalHitsTotal() uint64 {
	if e == nil || e.seedGoalHits == nil {
		return 0
	}
	return e.seedGoalHits.Load()
}

// seedGoalState is the per-swarm read view used by stats().
func (as *activeSwarm) seedGoalState() (paused bool, reason string, seedingSeconds int64) {
	if as == nil {
		return false, "", 0
	}
	as.goalMu.Lock()
	defer as.goalMu.Unlock()
	return as.paused, as.pauseReason, as.seedingSeconds
}
