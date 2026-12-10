package storage

import "sync"

// LibraryAuditState is the last completed Core M30.2 library/staging audit.
// It is process-scoped: a restart starts with no state until the first pass.
type LibraryAuditState struct {
	CompletedAt    int64
	OrphanFiles    uint64
	OrphanBytes    uint64
	ReclaimedFiles uint64
	ReclaimedBytes uint64
	Reattached     uint32
	Missing        uint32
	DanglingPins   uint32
	RefsDrift      uint32
	RefsRepaired   uint32
	Partial        bool
}

// LibraryAuditGuard serializes one library audit run without blocking readers.
//
// runMu is held for the duration of a pass and acquired with TryLock, so a second
// trigger is told "already running" immediately instead of queueing behind a long
// hash walk. stateMu is independent so diagnostics can read the last result while a
// pass is in flight.
type LibraryAuditGuard struct {
	runMu   sync.Mutex
	stateMu sync.RWMutex
	state   LibraryAuditState
	has     bool
}

// TryBegin starts a pass, returning false when another pass already owns the guard.
func (g *LibraryAuditGuard) TryBegin() bool {
	if g == nil {
		return false
	}
	return g.runMu.TryLock()
}

// Finish publishes a completed pass and releases the run lock.
func (g *LibraryAuditGuard) Finish(state LibraryAuditState) {
	if g == nil {
		return
	}
	g.stateMu.Lock()
	g.state = state
	g.has = true
	g.stateMu.Unlock()
	g.runMu.Unlock()
}

// Abort releases the run lock without publishing a state (shutdown/fatal failure).
func (g *LibraryAuditGuard) Abort() {
	if g == nil {
		return
	}
	g.runMu.Unlock()
}

// Last returns the last published pass, if any.
func (g *LibraryAuditGuard) Last() (LibraryAuditState, bool) {
	if g == nil {
		return LibraryAuditState{}, false
	}
	g.stateMu.RLock()
	defer g.stateMu.RUnlock()
	return g.state, g.has
}
