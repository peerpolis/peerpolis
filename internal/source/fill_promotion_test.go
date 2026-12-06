package source

import (
	"context"
	"strings"
	"testing"
)

// TestM191LibrarySatisfiesFillSkipsProviderSpend proves the owner-side M19.1 dedupe:
// a fill whose target file is already canonical library content is reported VERIFIED
// without dispatching a provider fill and without charging provider budget.
func TestM191LibrarySatisfiesFillSkipsProviderSpend(t *testing.T) {
	transfers := newFakeTransfers()
	retention := newFakeRetention()
	var (
		lookupHash string
		lookupIdx  = -1
		seeded     bool
	)
	node := startSourceNode(t, Config{Enabled: true}, transfers, retention, "m191-owner", func(d *Deps) {
		d.LibraryFillLookup = func(_ context.Context, infoHashHex string, fileIndex int, metainfoBytes []byte) (string, bool) {
			lookupHash = infoHashHex
			lookupIdx = fileIndex
			return "sha256:abc", true
		}
		d.SeedFromLibrary = func(_ context.Context, infoHashHex string, fileIndex int) error {
			seeded = true
			return nil
		}
	})
	hash := strings.Repeat("a", 64)
	fill := newFillState("req-m191", hash, 0, 1024, nil, "user-1", "peer-1", node.svc.clock().UTC(), fillMeta{})
	if !node.svc.librarySatisfiesFill(fill) {
		t.Fatal("librarySatisfiesFill returned false for a library hit")
	}
	if lookupHash != hash || lookupIdx != 0 {
		t.Fatalf("lookup args = %q/%d, want %q/0", lookupHash, lookupIdx, hash)
	}
	if !seeded {
		t.Fatal("SeedFromLibrary was not invoked for a library-satisfied fill")
	}
	fill.mu.Lock()
	state := fill.state
	satisfied := fill.librarySatisfied
	verified := fill.verifiedBytes
	fill.mu.Unlock()
	if state != stateVerified {
		t.Fatalf("fill state = %q, want %q", state, stateVerified)
	}
	if !satisfied {
		t.Fatal("fill was not marked librarySatisfied")
	}
	if verified != 1024 {
		t.Fatalf("verified bytes = %d, want 1024", verified)
	}
	node.svc.mu.Lock()
	budget := node.svc.budget.bytes
	charged := fill.charged
	node.svc.mu.Unlock()
	if budget != 0 {
		t.Fatalf("provider budget charged %d bytes for a library-satisfied fill, want 0", budget)
	}
	if charged {
		t.Fatal("library-satisfied fill was marked charged")
	}
	if !retention.isRetained(hash, 0) {
		t.Fatal("library-satisfied fill was not retained")
	}
}

// TestM191LibrarySatisfiesFillMissDispatchesNormally proves a miss does not change
// the existing fill lifecycle: no state is rewritten and no budget is charged.
func TestM191LibrarySatisfiesFillMissDispatchesNormally(t *testing.T) {
	transfers := newFakeTransfers()
	retention := newFakeRetention()
	node := startSourceNode(t, Config{Enabled: true}, transfers, retention, "m191-owner-miss", func(d *Deps) {
		d.LibraryFillLookup = func(context.Context, string, int, []byte) (string, bool) {
			return "", false
		}
	})
	hash := strings.Repeat("b", 64)
	fill := newFillState("req-m191-miss", hash, 0, 512, nil, "user-1", "peer-1", node.svc.clock().UTC(), fillMeta{})
	if node.svc.librarySatisfiesFill(fill) {
		t.Fatal("librarySatisfiesFill returned true for a miss")
	}
	fill.mu.Lock()
	state := fill.state
	fill.mu.Unlock()
	if state != stateQueued {
		t.Fatalf("fill state = %q, want unchanged %q", state, stateQueued)
	}
	node.svc.mu.Lock()
	budget := node.svc.budget.bytes
	node.svc.mu.Unlock()
	if budget != 0 {
		t.Fatalf("budget = %d for a miss, want 0", budget)
	}
}
