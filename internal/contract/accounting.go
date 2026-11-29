package contract

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	// bytesPerGiB converts GB-hours seeded into equivalent upload byte credit via pool_storage_credit_weight.
	bytesPerGiB = float64(1 << 30)
)

// PeerStanding summarizes a group member's collective reciprocity standing under the active GroupContract.
type PeerStanding struct {
	GroupID              string
	UserID               string
	BytesUploaded        uint64
	BytesDownloaded      uint64
	GBHoursSeeded        float64
	MissedAudits         uint32
	CreditRevoked        bool
	EffectiveUploadBytes float64
	EffectiveRatio       float64
	PriorityScore        float64
	DownloadAllowed      bool
	UpdatedAt            int64
}

// AccountingLedger maintains the collective reciprocity ledger backed by SQLite peer_accounting.
type AccountingLedger struct {
	repo  *storage.Repository
	clock func() time.Time
}

// NewAccountingLedger creates an AccountingLedger backed by repo and an injectable clock.
func NewAccountingLedger(repo *storage.Repository, clock func() time.Time) (*AccountingLedger, error) {
	if repo == nil {
		return nil, errors.New("new accounting ledger: repository is required")
	}
	if clock == nil {
		clock = time.Now
	}
	return &AccountingLedger{
		repo:  repo,
		clock: clock,
	}, nil
}

// RecordTransfer records bandwidth upload/download deltas for (groupID, userID).
func (l *AccountingLedger) RecordTransfer(ctx context.Context, groupID, userID string, uploadedDelta, downloadedDelta uint64) error {
	if uploadedDelta == 0 && downloadedDelta == 0 {
		return nil
	}
	return l.repo.AddPeerTransferBytes(ctx, groupID, userID, uploadedDelta, downloadedDelta, l.clock().UTC().Unix())
}

// AccruePoolGBHours converts poolBytes seeded over duration into GB-hours and persists the delta,
// unless the peer's pool storage credit has been revoked by failed storage audits.
func (l *AccountingLedger) AccruePoolGBHours(
	ctx context.Context,
	groupID string,
	userID string,
	poolBytes uint64,
	duration time.Duration,
	contract *pbv1.GroupContract,
) (float64, error) {
	if poolBytes == 0 || duration <= 0 {
		return 0, nil
	}
	rec, err := l.getOrZeroRecord(ctx, groupID, userID)
	if err != nil {
		return 0, err
	}
	if IsPoolCreditRevoked(rec.MissedAudits, contract) {
		return 0, nil
	}

	gbHours := (float64(poolBytes) / bytesPerGiB) * duration.Hours()
	if gbHours <= 0 {
		return 0, nil
	}
	if err := l.repo.AddPeerGBHours(ctx, groupID, userID, gbHours, l.clock().UTC().Unix()); err != nil {
		return 0, err
	}
	return gbHours, nil
}

// RecordAuditFailure increments missed_audits for (groupID, userID). Once missed_audits reaches
// maxMissedAudits (> 0), pool storage credit is revoked (gb_hours_seeded cleared and creditRevoked=true).
func (l *AccountingLedger) RecordAuditFailure(
	ctx context.Context,
	groupID string,
	userID string,
	maxMissedAudits uint32,
) (missed uint32, creditRevoked bool, err error) {
	nowUnix := l.clock().UTC().Unix()
	missed, err = l.repo.IncrementMissedAudits(ctx, groupID, userID, nowUnix)
	if err != nil {
		return 0, false, err
	}
	if maxMissedAudits > 0 && missed >= maxMissedAudits {
		creditRevoked = true
		if serr := l.repo.SetMissedAudits(ctx, groupID, userID, missed, true, nowUnix); serr != nil {
			return missed, true, fmt.Errorf("revoke pool credit %s/%s: %w", groupID, userID, serr)
		}
	}
	return missed, creditRevoked, nil
}

// RecordAuditSuccess resets missed_audits to 0 on a verified Proof-of-Storage proof.
func (l *AccountingLedger) RecordAuditSuccess(ctx context.Context, groupID, userID string) error {
	return l.repo.ResetMissedAudits(ctx, groupID, userID, l.clock().UTC().Unix())
}

// ApplyRemoteAuditRevocation records a verified group-propagated audit strike/revocation for userID.
func (l *AccountingLedger) ApplyRemoteAuditRevocation(ctx context.Context, groupID, userID string, missed uint32, creditRevoked bool) error {
	return l.repo.SetMissedAudits(ctx, groupID, userID, missed, creditRevoked, l.clock().UTC().Unix())
}

// EvaluateUser loads peer_accounting for (groupID, userID) and evaluates reciprocity policy standing.
func (l *AccountingLedger) EvaluateUser(
	ctx context.Context,
	groupID string,
	userID string,
	contract *pbv1.GroupContract,
	activePoolBytes uint64,
) (PeerStanding, error) {
	rec, err := l.getOrZeroRecord(ctx, groupID, userID)
	if err != nil {
		return PeerStanding{}, err
	}
	return EvaluatePeerStanding(rec, contract, activePoolBytes), nil
}

// ListGroupStandings evaluates every peer_accounting row in groupID against contract.
func (l *AccountingLedger) ListGroupStandings(ctx context.Context, groupID string, contract *pbv1.GroupContract) ([]PeerStanding, error) {
	records, err := l.repo.ListPeerAccounting(ctx, groupID)
	if err != nil {
		return nil, err
	}
	out := make([]PeerStanding, 0, len(records))
	for _, rec := range records {
		out = append(out, EvaluatePeerStanding(rec, contract, 0))
	}
	return out, nil
}

func (l *AccountingLedger) getOrZeroRecord(ctx context.Context, groupID, userID string) (storage.PeerAccountingRecord, error) {
	rec, err := l.repo.GetPeerAccounting(ctx, groupID, userID)
	if errors.Is(err, storage.ErrNotFound) {
		return storage.PeerAccountingRecord{
			GroupID: groupID,
			UserID:  userID,
		}, nil
	}
	if err != nil {
		return storage.PeerAccountingRecord{}, err
	}
	return *rec, nil
}

// IsPoolCreditRevoked reports whether missedAudits has reached or exceeded the contract's strike limit.
func IsPoolCreditRevoked(missedAudits uint32, contract *pbv1.GroupContract) bool {
	if contract == nil || !contract.EnableStorageAudits || contract.MaxMissedAudits == 0 {
		return false
	}
	return missedAudits >= contract.MaxMissedAudits
}

// EvaluatePeerStanding computes effective upload credits, ratio, unchoke priority, and download
// admission for rec under FREELEECH, SOFT_RECIPROCITY, or STRICT_RATIO.
// Note: STRICT_RATIO admission applies exclusively to private group peers (never publicClient).
func EvaluatePeerStanding(
	rec storage.PeerAccountingRecord,
	contract *pbv1.GroupContract,
	activePoolBytes uint64,
) PeerStanding {
	creditRevoked := IsPoolCreditRevoked(rec.MissedAudits, contract)

	var poolCreditBytes float64
	if !creditRevoked && contract != nil && contract.PoolStorageCreditWeight > 0 && rec.GBHoursSeeded > 0 {
		poolCreditBytes = rec.GBHoursSeeded * float64(contract.PoolStorageCreditWeight) * bytesPerGiB
	}

	effectiveUploaded := float64(rec.BytesUploaded) + poolCreditBytes
	var ratio float64
	if rec.BytesDownloaded == 0 {
		ratio = math.Inf(1)
	} else {
		ratio = effectiveUploaded / float64(rec.BytesDownloaded)
	}

	standing := PeerStanding{
		GroupID:              rec.GroupID,
		UserID:               rec.UserID,
		BytesUploaded:        rec.BytesUploaded,
		BytesDownloaded:      rec.BytesDownloaded,
		GBHoursSeeded:        rec.GBHoursSeeded,
		MissedAudits:         rec.MissedAudits,
		CreditRevoked:        creditRevoked,
		EffectiveUploadBytes: effectiveUploaded,
		EffectiveRatio:       ratio,
		UpdatedAt:            rec.UpdatedAt,
	}

	if contract == nil {
		standing.DownloadAllowed = true
		standing.PriorityScore = 1.0
		return standing
	}

	switch contract.RatioPolicy {
	case pbv1.RatioPolicy_RATIO_POLICY_FREELEECH:
		standing.DownloadAllowed = true
		standing.PriorityScore = 1.0

	case pbv1.RatioPolicy_RATIO_POLICY_SOFT_RECIPROCITY:
		standing.DownloadAllowed = true
		// Continuous unchoke priority scaling with collective bandwidth + pool credit.
		if rec.BytesDownloaded == 0 {
			standing.PriorityScore = 1.0 + (effectiveUploaded / bytesPerGiB)
		} else {
			standing.PriorityScore = (effectiveUploaded + 1.0) / (float64(rec.BytesDownloaded) + 1.0)
		}

	case pbv1.RatioPolicy_RATIO_POLICY_STRICT_RATIO:
		meetsRatio := rec.BytesDownloaded == 0 || ratio >= float64(contract.MinRatioRequired)
		meetsPoolDonation := !creditRevoked && contract.MinPoolStorageBytes > 0 && activePoolBytes >= contract.MinPoolStorageBytes
		standing.DownloadAllowed = meetsRatio || meetsPoolDonation
		if rec.BytesDownloaded == 0 {
			standing.PriorityScore = 1.0 + (effectiveUploaded / bytesPerGiB)
		} else {
			standing.PriorityScore = effectiveUploaded / float64(rec.BytesDownloaded)
		}

	default:
		standing.DownloadAllowed = true
		standing.PriorityScore = 1.0
	}

	return standing
}
