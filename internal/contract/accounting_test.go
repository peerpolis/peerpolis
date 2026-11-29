package contract

import (
	"context"
	"math"
	"path/filepath"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestEvaluatePeerStanding_PoliciesAndCredits(t *testing.T) {
	const oneGiB = 1 << 30

	tests := []struct {
		name            string
		rec             storage.PeerAccountingRecord
		contract        *pbv1.GroupContract
		activePoolBytes uint64
		wantAllowed     bool
		wantRevoked     bool
		minRatio        float64
	}{
		{
			name: "freeleech allows zero-upload peer",
			rec: storage.PeerAccountingRecord{
				GroupID:         "g1",
				UserID:          "u1",
				BytesUploaded:   0,
				BytesDownloaded: 10 * oneGiB,
			},
			contract: &pbv1.GroupContract{
				RatioPolicy:      pbv1.RatioPolicy_RATIO_POLICY_FREELEECH,
				MinRatioRequired: 1.0,
			},
			wantAllowed: true,
			minRatio:    0,
		},
		{
			name: "soft reciprocity always allows but scales priority",
			rec: storage.PeerAccountingRecord{
				GroupID:         "g1",
				UserID:          "u2",
				BytesUploaded:   oneGiB / 2,
				BytesDownloaded: 2 * oneGiB,
			},
			contract: &pbv1.GroupContract{
				RatioPolicy:      pbv1.RatioPolicy_RATIO_POLICY_SOFT_RECIPROCITY,
				MinRatioRequired: 0.8,
			},
			wantAllowed: true,
			minRatio:    0.24,
		},
		{
			name: "strict ratio blocks leecher below threshold without pool credit",
			rec: storage.PeerAccountingRecord{
				GroupID:         "g1",
				UserID:          "u3",
				BytesUploaded:   200 << 20, // 200 MiB
				BytesDownloaded: oneGiB,    // 1 GiB -> ratio 0.195
			},
			contract: &pbv1.GroupContract{
				RatioPolicy:             pbv1.RatioPolicy_RATIO_POLICY_STRICT_RATIO,
				MinRatioRequired:        0.8,
				PoolStorageCreditWeight: 0.5,
				MinPoolStorageBytes:     oneGiB,
			},
			activePoolBytes: 0,
			wantAllowed:     false,
		},
		{
			name: "strict ratio admits peer whose GB-hours pool credit lifts effective ratio",
			rec: storage.PeerAccountingRecord{
				GroupID:         "g1",
				UserID:          "u4",
				BytesUploaded:   200 << 20, // ~0.195 GiB
				BytesDownloaded: oneGiB,    // 1 GiB
				GBHoursSeeded:   2.0,       // 2.0 * 0.5 = 1.0 GiB credit -> effective ratio ~1.195 >= 0.8
			},
			contract: &pbv1.GroupContract{
				RatioPolicy:             pbv1.RatioPolicy_RATIO_POLICY_STRICT_RATIO,
				MinRatioRequired:        0.8,
				PoolStorageCreditWeight: 0.5,
				EnableStorageAudits:     true,
				MaxMissedAudits:         3,
			},
			wantAllowed: true,
			minRatio:    1.1,
		},
		{
			name: "strict ratio revokes pool credit once missed_audits >= max_missed_audits",
			rec: storage.PeerAccountingRecord{
				GroupID:         "g1",
				UserID:          "u5",
				BytesUploaded:   200 << 20,
				BytesDownloaded: oneGiB,
				GBHoursSeeded:   10.0,
				MissedAudits:    3,
			},
			contract: &pbv1.GroupContract{
				RatioPolicy:             pbv1.RatioPolicy_RATIO_POLICY_STRICT_RATIO,
				MinRatioRequired:        0.8,
				PoolStorageCreditWeight: 1.0,
				MinPoolStorageBytes:     oneGiB,
				EnableStorageAudits:     true,
				MaxMissedAudits:         3,
			},
			activePoolBytes: 2 * oneGiB, // ignored because credit is revoked
			wantAllowed:     false,
			wantRevoked:     true,
		},
		{
			name: "strict ratio admits honest peer fulfilling min_pool_storage_bytes",
			rec: storage.PeerAccountingRecord{
				GroupID:         "g1",
				UserID:          "u6",
				BytesUploaded:   0,
				BytesDownloaded: oneGiB,
			},
			contract: &pbv1.GroupContract{
				RatioPolicy:         pbv1.RatioPolicy_RATIO_POLICY_STRICT_RATIO,
				MinRatioRequired:    0.8,
				MinPoolStorageBytes: 512 << 20,
				EnableStorageAudits: true,
				MaxMissedAudits:     3,
			},
			activePoolBytes: oneGiB,
			wantAllowed:     true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := EvaluatePeerStanding(tc.rec, tc.contract, tc.activePoolBytes)
			if st.DownloadAllowed != tc.wantAllowed {
				t.Fatalf("DownloadAllowed=%v, want %v (ratio=%.4f revoked=%v)", st.DownloadAllowed, tc.wantAllowed, st.EffectiveRatio, st.CreditRevoked)
			}
			if st.CreditRevoked != tc.wantRevoked {
				t.Fatalf("CreditRevoked=%v, want %v", st.CreditRevoked, tc.wantRevoked)
			}
			if tc.minRatio > 0 && st.EffectiveRatio < tc.minRatio {
				t.Fatalf("EffectiveRatio=%.4f < min %.4f", st.EffectiveRatio, tc.minRatio)
			}
		})
	}

	// Verify SOFT_RECIPROCITY assigns strictly higher priority to higher-credit peer.
	softContract := &pbv1.GroupContract{
		RatioPolicy:             pbv1.RatioPolicy_RATIO_POLICY_SOFT_RECIPROCITY,
		PoolStorageCreditWeight: 1.0,
	}
	low := EvaluatePeerStanding(storage.PeerAccountingRecord{BytesUploaded: 10 << 20, BytesDownloaded: oneGiB}, softContract, 0)
	high := EvaluatePeerStanding(storage.PeerAccountingRecord{BytesUploaded: 10 << 20, BytesDownloaded: oneGiB, GBHoursSeeded: 5.0}, softContract, 0)
	if high.PriorityScore <= low.PriorityScore {
		t.Fatalf("expected higher pool credit priority (%.4f) > low credit priority (%.4f)", high.PriorityScore, low.PriorityScore)
	}
}

func TestAccountingLedger_PersistenceAndAuditRevocation(t *testing.T) {
	ctx := context.Background()
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "acct.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	repo := storage.NewRepository(db)

	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	id, err := ppcrypto.GenerateIdentity("dev-acct", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	if err := repo.UpsertPeer(ctx, storage.PeerRecord{
		UserID: id.UserID(), UserPubKey: id.UserPublicKey(), FirstSeenAt: now.Unix(), LastSeenAt: now.Unix(),
	}); err != nil {
		t.Fatalf("UpsertPeer: %v", err)
	}
	if err := repo.CreateGroup(ctx, storage.GroupRecord{
		GroupID: "grp-acct", Name: "Acct", Tier: pbv1.GroupTier_GROUP_TIER_PRIVATE,
		KeyEpoch: 1, GroupSecret: make([]byte, 32), CreatedAt: now.Unix(),
	}); err != nil {
		t.Fatalf("CreateGroup: %v", err)
	}

	ledger, err := NewAccountingLedger(repo, func() time.Time { return now })
	if err != nil {
		t.Fatalf("NewAccountingLedger: %v", err)
	}

	c := &pbv1.GroupContract{
		RatioPolicy:             pbv1.RatioPolicy_RATIO_POLICY_STRICT_RATIO,
		MinRatioRequired:        0.8,
		PoolStorageCreditWeight: 1.0,
		EnableStorageAudits:     true,
		MaxMissedAudits:         2,
	}

	if err := ledger.RecordTransfer(ctx, "grp-acct", id.UserID(), 100<<20, 1<<30); err != nil {
		t.Fatalf("RecordTransfer: %v", err)
	}
	gbh, err := ledger.AccruePoolGBHours(ctx, "grp-acct", id.UserID(), 1<<30, 2*time.Hour, c)
	if err != nil {
		t.Fatalf("AccruePoolGBHours: %v", err)
	}
	if math.Abs(gbh-2.0) > 1e-6 {
		t.Fatalf("expected 2.0 GB-hours, got %f", gbh)
	}

	st, err := ledger.EvaluateUser(ctx, "grp-acct", id.UserID(), c, 0)
	if err != nil {
		t.Fatalf("EvaluateUser: %v", err)
	}
	if !st.DownloadAllowed || st.CreditRevoked {
		t.Fatalf("expected allowed & unrevoked standing before strikes, got %+v", st)
	}

	// Strike 1: not yet revoked.
	missed, revoked, err := ledger.RecordAuditFailure(ctx, "grp-acct", id.UserID(), 2)
	if err != nil || missed != 1 || revoked {
		t.Fatalf("strike 1: got missed=%d revoked=%v err=%v", missed, revoked, err)
	}
	// Strike 2: reaches max_missed_audits -> credit revoked!
	missed, revoked, err = ledger.RecordAuditFailure(ctx, "grp-acct", id.UserID(), 2)
	if err != nil || missed != 2 || !revoked {
		t.Fatalf("strike 2: got missed=%d revoked=%v err=%v", missed, revoked, err)
	}

	stAfter, err := ledger.EvaluateUser(ctx, "grp-acct", id.UserID(), c, 0)
	if err != nil {
		t.Fatalf("EvaluateUser after revocation: %v", err)
	}
	if !stAfter.CreditRevoked || stAfter.DownloadAllowed || stAfter.GBHoursSeeded != 0 {
		t.Fatalf("expected credit revoked and blocked under STRICT_RATIO, got %+v", stAfter)
	}
}
