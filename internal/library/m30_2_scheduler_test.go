package library

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

type m30ScheduledStaging struct {
	mu   sync.Mutex
	runs int
}

func (s *m30ScheduledStaging) AuditStaging(_ context.Context, _ storage.AuditOptions) (storage.AuditReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs++
	return storage.AuditReport{Fixed: true, OrphanFiles: 1, OrphanBytes: 10}, nil
}

func (s *m30ScheduledStaging) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runs
}

func TestM30ScheduledAuditIsBoundedAndOverlapSafe(t *testing.T) {
	f := newLibFixture(t)
	ctx, cancel := context.WithCancel(f.ctx())
	defer cancel()

	it := f.promote("scheduled.flac", []byte("scheduled audit bytes"), TrackMeta{Title: "Scheduled"}, Source{RelPath: "scheduled.flac"})
	abs, err := f.svc.AbsPath(it)
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	dst := filepath.Join(f.root, "stash", filepath.Base(it.RelPath))
	moveFixtureFile(t, abs, dst)

	staging := &m30ScheduledStaging{}
	ticks := make(chan time.Time, 2)
	hashStarted := make(chan struct{})
	var once sync.Once
	hashRelease := make(chan struct{})
	auditor, err := NewAuditor(AuditorConfig{
		Service:      f.svc,
		Staging:      staging,
		Interval:     time.Hour,
		StartupDelay: -1,
		Ticker: func(time.Duration) (<-chan time.Time, func()) {
			return ticks, func() {}
		},
		HashFile: func(hctx context.Context, path string) (string, int64, error) {
			once.Do(func() { close(hashStarted) })
			select {
			case <-hctx.Done():
				return "", 0, hctx.Err()
			case <-hashRelease:
				return IdentityFileContext(hctx, path)
			}
		},
	})
	if err != nil {
		t.Fatalf("NewAuditor: %v", err)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- auditor.Run(ctx) }()
	ticks <- time.Now()
	select {
	case <-hashStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("scheduled audit did not start hashing")
	}

	manual, err := auditor.Trigger(ctx, AuditOptions{Fix: true, Reattach: true, RepairRefs: true})
	if !errors.Is(err, ErrAuditAlreadyRunning) {
		t.Fatalf("overlapping Trigger = %+v err=%v, want ErrAuditAlreadyRunning", manual, err)
	}
	if got := staging.count(); got != 1 {
		t.Fatalf("staging ran %d times before the first pass completed, want 1", got)
	}

	cancel()
	select {
	case err := <-runDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}
	if _, ok := auditor.LastAuditState(); ok {
		t.Fatal("aborted pass published a last-audit state")
	}
	// The candidate was never released, so the aborted pass could not reattach it.
	if got, _, ok, err := f.svc.Resolve(f.ctx(), Key{ContentID: it.ContentID}); err != nil || ok {
		t.Fatalf("aborted pass mutated the item: ok=%t item=%+v err=%v", ok, got, err)
	}
}
