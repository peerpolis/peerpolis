package library

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

// Default bounded-audit limits. A stable library with no missing items hashes no
// files at all; these caps only matter when there is drift to investigate.
const (
	DefaultAuditMaxScanFiles = 100_000
	DefaultAuditMaxHashFiles = 2_000
	DefaultAuditMaxHashBytes = 8 << 30 // 8 GiB
	DefaultAuditMaxDuration  = 2 * time.Minute
	DefaultAuditStartupDelay = 30 * time.Second
)

// ErrAuditAlreadyRunning is returned when a manual or scheduled trigger arrives
// while another library audit owns the process-wide guard.
var ErrAuditAlreadyRunning = errors.New("library audit already running")

// AuditOptions configures one library/staging audit pass.
type AuditOptions struct {
	Fix          bool
	Reattach     bool
	RepairRefs   bool
	Grace        time.Duration
	ShareMounts  []string
	MaxScanFiles uint64
	MaxHashFiles uint64
	MaxHashBytes uint64
	MaxDuration  time.Duration
	// HashFile is a test seam; nil means IdentityFileContext.
	HashFile func(ctx context.Context, absPath string) (contentID string, size int64, err error)
}

// PinAuditReport is the read-only pin portion of a library audit.
type PinAuditReport struct {
	Checked      uint32
	Dangling     uint32
	Expired      uint32
	MissingBytes uint32
}

// AuditReport is the library-side result. The Auditor adds the staging report.
type AuditReport struct {
	Fixed       bool
	CompletedAt int64
	Staging     storage.AuditReport
	Scan        ScanReport
	Pins        PinAuditReport
	Refs        RefReport
	Partial     bool
	Warnings    []string
}

func normalizeAuditOptions(opts AuditOptions) AuditOptions {
	if opts.MaxScanFiles == 0 {
		opts.MaxScanFiles = DefaultAuditMaxScanFiles
	}
	if opts.MaxHashFiles == 0 {
		opts.MaxHashFiles = DefaultAuditMaxHashFiles
	}
	if opts.MaxHashBytes == 0 {
		opts.MaxHashBytes = DefaultAuditMaxHashBytes
	}
	if opts.MaxDuration <= 0 {
		opts.MaxDuration = DefaultAuditMaxDuration
	}
	return opts
}

// Audit runs the library portion of the audit: bounded content-identity
// reattachment, a read-only pin report, and the existing reference verifier.
// It never deletes a canonical library file, an item row, or a pin.
func (s *Service) Audit(ctx context.Context, opts AuditOptions) (AuditReport, error) {
	opts = normalizeAuditOptions(opts)
	rep := AuditReport{Fixed: opts.Fix, CompletedAt: s.now().Unix()}

	if opts.Reattach {
		scanCtx := ctx
		cancel := func() {}
		if opts.MaxDuration > 0 {
			scanCtx, cancel = context.WithTimeout(ctx, opts.MaxDuration)
		}
		scanRep, err := s.scan(scanCtx, scanOptions{
			DryRun:          !opts.Fix,
			AdoptUnknown:    false,
			HashSizeFilter:  true,
			SkipShareMounts: opts.ShareMounts,
			SkipActive:      s.opts.ActivePath,
			MaxScanFiles:    opts.MaxScanFiles,
			MaxHashFiles:    opts.MaxHashFiles,
			MaxHashBytes:    opts.MaxHashBytes,
			HashFile:        opts.HashFile,
		})
		scanCtxErr := scanCtx.Err()
		cancel()
		rep.Scan = scanRep
		if err != nil {
			if ctx.Err() != nil {
				return rep, ctx.Err()
			}
			if errors.Is(err, context.DeadlineExceeded) && errors.Is(scanCtxErr, context.DeadlineExceeded) {
				rep.Scan.Truncated = true
				rep.Scan.BudgetReason = "duration"
				rep.Partial = true
				addAuditWarning(&rep, "budget_exceeded")
			} else {
				rep.Partial = true
				addAuditWarning(&rep, "scan_failed")
			}
		}
		if rep.Scan.Truncated {
			rep.Partial = true
			addAuditWarning(&rep, "budget_exceeded")
		}
	}
	if rep.Scan.Incomplete {
		rep.Partial = true
		addAuditWarning(&rep, "walk_denied")
	}
	if rep.Scan.Unreadable > 0 {
		rep.Partial = true
		addAuditWarning(&rep, "unreadable_file")
	}
	if rep.Scan.ContentMismatch > 0 {
		addAuditWarning(&rep, "content_mismatch")
	}
	if rep.Scan.DBErrors > 0 {
		rep.Partial = true
		addAuditWarning(&rep, "db_error")
	}

	pins, perr := s.auditPins(ctx)
	rep.Pins = pins
	if perr != nil {
		if ctx.Err() != nil {
			return rep, ctx.Err()
		}
		rep.Partial = true
		addAuditWarning(&rep, "pins_failed")
	} else {
		if rep.Pins.Dangling > 0 {
			addAuditWarning(&rep, "dangling_pins")
		}
		if rep.Pins.Expired > 0 {
			addAuditWarning(&rep, "expired_pins")
		}
	}

	refs, rerr := s.VerifyRefs(ctx, opts.Fix && opts.RepairRefs)
	rep.Refs = refs
	if rerr != nil {
		if ctx.Err() != nil {
			return rep, ctx.Err()
		}
		rep.Partial = true
		addAuditWarning(&rep, "refs_failed")
	}
	return rep, nil
}

// auditPins reports dangling, expired, and missing-bytes pins. It never mutates
// a pin; deleting user-visible retention is not an audit action.
func (s *Service) auditPins(ctx context.Context) (PinAuditReport, error) {
	var rep PinAuditReport
	pins, _, err := s.store.ListPins(ctx, "", "", 100000)
	if err != nil {
		return rep, err
	}
	now := s.now().Unix()
	for _, p := range pins {
		rep.Checked++
		if p.ExpiresAt != 0 && p.ExpiresAt <= now {
			rep.Expired++
		}
		it, ierr := s.store.GetItemByContentID(ctx, p.ContentID)
		if errors.Is(ierr, ErrItemNotFound) {
			rep.Dangling++
			continue
		}
		if ierr != nil {
			return rep, ierr
		}
		if it.State == StateMissing {
			rep.MissingBytes++
		}
	}
	return rep, nil
}

// addAuditWarning appends a bounded reason code once and keeps the order stable.
func addAuditWarning(rep *AuditReport, code string) {
	if rep == nil || code == "" {
		return
	}
	for _, existing := range rep.Warnings {
		if existing == code {
			return
		}
	}
	rep.Warnings = append(rep.Warnings, code)
	sort.Strings(rep.Warnings)
}
