package library

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

// StagingAuditor is implemented by *storage.StorageGC. Keeping it as an interface
// lets the library auditor be tested without a storage database.
type StagingAuditor interface {
	AuditStaging(ctx context.Context, opts storage.AuditOptions) (storage.AuditReport, error)
}

// AuditorConfig wires the process-wide library audit loop.
type AuditorConfig struct {
	Service     *Service
	Staging     StagingAuditor
	ShareMounts func(ctx context.Context) ([]string, error)
	Interval    time.Duration
	// StartupDelay is the delay before the first scheduled pass. Zero selects
	// DefaultAuditStartupDelay; a negative value disables the delay (tests).
	StartupDelay time.Duration
	MaxScanFiles uint64
	MaxHashFiles uint64
	MaxHashBytes uint64
	MaxDuration  time.Duration
	// HashFile is a test seam forwarded to every triggered pass.
	HashFile func(ctx context.Context, absPath string) (contentID string, size int64, err error)
	Clock    func() time.Time
	Ticker   func(time.Duration) (<-chan time.Time, func())
	Logger   *slog.Logger
}

// Auditor runs the bounded, overlap-safe library/staging audit.
type Auditor struct {
	cfg   AuditorConfig
	guard storage.LibraryAuditGuard
}

// NewAuditor constructs an auditor. It does not start the ticker; call Run.
func NewAuditor(cfg AuditorConfig) (*Auditor, error) {
	if cfg.Service == nil {
		return nil, errors.New("library auditor: service is required")
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.Ticker == nil {
		cfg.Ticker = func(d time.Duration) (<-chan time.Time, func()) {
			t := time.NewTicker(d)
			return t.C, t.Stop
		}
	}
	if cfg.StartupDelay == 0 {
		cfg.StartupDelay = DefaultAuditStartupDelay
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Auditor{cfg: cfg}, nil
}

// Enabled reports whether a non-zero schedule is configured.
func (a *Auditor) Enabled() bool {
	return a != nil && a.cfg.Interval > 0
}

// LastAuditState returns the last completed combined pass, if any.
func (a *Auditor) LastAuditState() (storage.LibraryAuditState, bool) {
	if a == nil {
		return storage.LibraryAuditState{}, false
	}
	return a.guard.Last()
}

// Trigger runs one audit immediately. It returns ErrAuditAlreadyRunning when
// another manual or scheduled pass owns the guard.
func (a *Auditor) Trigger(ctx context.Context, opts AuditOptions) (AuditReport, error) {
	if a == nil || a.cfg.Service == nil {
		return AuditReport{}, errors.New("library audit: service is required")
	}
	opts = normalizeAuditOptions(opts)
	if opts.HashFile == nil {
		opts.HashFile = a.cfg.HashFile
	}
	if !a.guard.TryBegin() {
		return AuditReport{}, ErrAuditAlreadyRunning
	}
	finished := false
	defer func() {
		if !finished {
			a.guard.Abort()
		}
	}()

	rep := AuditReport{Fixed: opts.Fix, CompletedAt: a.cfg.Clock().UTC().Unix()}
	skipReattach := false
	if opts.ShareMounts == nil && a.cfg.ShareMounts != nil {
		mounts, err := a.cfg.ShareMounts(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return rep, ctx.Err()
			}
			// Without the share-mount list we cannot prove that a reattachment
			// target is safe, so the library pass is report-only for refs/pins.
			skipReattach = true
			rep.Partial = true
			addAuditWarning(&rep, "share_mounts_unavailable")
		} else {
			opts.ShareMounts = append([]string(nil), mounts...)
		}
	}

	if a.cfg.Staging != nil {
		stagingRep, err := a.cfg.Staging.AuditStaging(ctx, storage.AuditOptions{
			Fix:         opts.Fix,
			Grace:       opts.Grace,
			ShareMounts: opts.ShareMounts,
		})
		rep.Staging = stagingRep
		if err != nil {
			if ctx.Err() != nil {
				return rep, ctx.Err()
			}
			rep.Partial = true
			addAuditWarning(&rep, "staging_failed")
		}
	}

	if opts.Reattach || opts.RepairRefs {
		if skipReattach {
			opts.Reattach = false
		}
		libRep, err := a.cfg.Service.Audit(ctx, opts)
		if err != nil {
			return libRep, err
		}
		libRep.Staging = rep.Staging
		libRep.Partial = libRep.Partial || rep.Partial
		for _, warning := range rep.Warnings {
			addAuditWarning(&libRep, warning)
		}
		rep = libRep
	}

	rep.CompletedAt = a.cfg.Clock().UTC().Unix()
	sort.Strings(rep.Warnings)
	a.guard.Finish(storage.LibraryAuditState{
		CompletedAt:    rep.CompletedAt,
		OrphanFiles:    rep.Staging.OrphanFiles,
		OrphanBytes:    rep.Staging.OrphanBytes,
		ReclaimedFiles: rep.Staging.ReclaimedFiles,
		ReclaimedBytes: rep.Staging.ReclaimedBytes,
		Reattached:     rep.Scan.Reattached,
		Missing:        rep.Scan.Missing,
		DanglingPins:   rep.Pins.Dangling,
		RefsDrift:      rep.Refs.Drift,
		RefsRepaired:   rep.Refs.Repaired,
		Partial:        rep.Partial,
	})
	finished = true
	return rep, nil
}

// Run executes the configured schedule until ctx is cancelled. A zero interval is
// a disabled scheduler and returns immediately.
func (a *Auditor) Run(ctx context.Context) error {
	if !a.Enabled() {
		return nil
	}
	if a.cfg.StartupDelay > 0 {
		first, stop := a.cfg.Ticker(a.cfg.StartupDelay)
		select {
		case <-ctx.Done():
			stop()
			return nil
		case <-first:
			stop()
		}
	}
	ticks, stop := a.cfg.Ticker(a.cfg.Interval)
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticks:
			_, err := a.Trigger(ctx, AuditOptions{Fix: true, Reattach: true, RepairRefs: true})
			if errors.Is(err, ErrAuditAlreadyRunning) {
				a.cfg.Logger.Debug("library audit skipped: already running")
				continue
			}
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				a.cfg.Logger.Warn("library audit failed", "err", err)
			}
		}
	}
}
