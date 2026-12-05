package source

import (
	"testing"
)

// TestM18_2SeedingStateIsCapabilityGated proves Core M18.2 only changes the wire
// state for requesters that advertised seeding_state_v1; legacy requesters keep
// receiving VERIFIED so their M26 UI does not lose the play action.
func TestM18_2SeedingStateIsCapabilityGated(t *testing.T) {
	f := &fillState{state: stateVerified}
	capable := &ownerSession{capabilities: []string{capabilitySeedingStateV1}}
	legacy := &ownerSession{capabilities: []string{capabilityCancelFillV1}}
	if got := wireStateFor(f, capable); got != stateSeeding {
		t.Fatalf("capable session state = %q, want SEEDING", got)
	}
	if got := wireStateFor(f, legacy); got != stateVerified {
		t.Fatalf("legacy session state = %q, want VERIFIED", got)
	}
	f.state = stateFetching
	if got := wireStateFor(f, capable); got != stateFetching {
		t.Fatalf("non-verified state = %q, want FETCHING", got)
	}
}
