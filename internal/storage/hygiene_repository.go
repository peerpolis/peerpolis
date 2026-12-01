package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// StorageHygieneState mirrors the persisted singleton storage_hygiene_state row.
type StorageHygieneState struct {
	LastGCAt                 int64
	LastGCReclaimedBytes     uint64
	LastGCReclaimedFiles     uint32
	LastAuditAt              int64
	LastAuditCorruptedChunks uint64
	LastAuditRepairedChunks  uint64
	LastAuditCheckedFiles    uint64
}

type storedBandwidthWindow struct {
	DaysOfWeek  []uint32 `json:"days_of_week,omitempty"`
	StartMinute uint32   `json:"start_minute"`
	EndMinute   uint32   `json:"end_minute"`
	UseUTC      bool     `json:"use_utc,omitempty"`
	UploadBps   uint64   `json:"upload_bps"`
	DownloadBps uint64   `json:"download_bps"`
	Label       string   `json:"label,omitempty"`
}

// GetBandwidthPolicy loads the persisted singleton bandwidth policy, or ErrNotFound if not yet stored.
func (r *Repository) GetBandwidthPolicy(ctx context.Context) (*pbv1.BandwidthPolicy, error) {
	var (
		uploadBps     uint64
		downloadBps   uint64
		schedulesJSON string
		updatedAt     int64
	)
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT global_upload_bps, global_download_bps, schedules_json, updated_at
		 FROM bandwidth_policy WHERE id = 1`,
	).Scan(&uploadBps, &downloadBps, &schedulesJSON, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get bandwidth policy: %w", err)
	}

	var stored []storedBandwidthWindow
	if schedulesJSON != "" {
		if err := json.Unmarshal([]byte(schedulesJSON), &stored); err != nil {
			return nil, fmt.Errorf("get bandwidth policy: unmarshal schedules: %w", err)
		}
	}

	schedules := make([]*pbv1.BandwidthWindow, 0, len(stored))
	for _, w := range stored {
		schedules = append(schedules, &pbv1.BandwidthWindow{
			DaysOfWeek:  append([]uint32(nil), w.DaysOfWeek...),
			StartMinute: w.StartMinute,
			EndMinute:   w.EndMinute,
			UseUtc:      w.UseUTC,
			UploadBps:   w.UploadBps,
			DownloadBps: w.DownloadBps,
			Label:       w.Label,
		})
	}

	return &pbv1.BandwidthPolicy{
		UploadBps:   uploadBps,
		DownloadBps: downloadBps,
		Schedules:   schedules,
		UpdatedAt:   updatedAt,
	}, nil
}

// UpsertBandwidthPolicy persists the singleton global and scheduled bandwidth policy.
func (r *Repository) UpsertBandwidthPolicy(ctx context.Context, policy *pbv1.BandwidthPolicy) error {
	if policy == nil {
		return errors.New("upsert bandwidth policy: nil policy")
	}
	stored := make([]storedBandwidthWindow, 0, len(policy.Schedules))
	for _, w := range policy.Schedules {
		if w == nil {
			continue
		}
		stored = append(stored, storedBandwidthWindow{
			DaysOfWeek:  append([]uint32(nil), w.DaysOfWeek...),
			StartMinute: w.StartMinute,
			EndMinute:   w.EndMinute,
			UseUTC:      w.UseUtc,
			UploadBps:   w.UploadBps,
			DownloadBps: w.DownloadBps,
			Label:       w.Label,
		})
	}
	raw, err := json.Marshal(stored)
	if err != nil {
		return fmt.Errorf("upsert bandwidth policy: marshal schedules: %w", err)
	}

	_, err = r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO bandwidth_policy (id, global_upload_bps, global_download_bps, schedules_json, updated_at)
		 VALUES (1, ?, ?, ?, ?)
		 ON CONFLICT(id) DO UPDATE SET
		   global_upload_bps = excluded.global_upload_bps,
		   global_download_bps = excluded.global_download_bps,
		   schedules_json = excluded.schedules_json,
		   updated_at = excluded.updated_at`,
		policy.UploadBps, policy.DownloadBps, string(raw), policy.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert bandwidth policy: %w", err)
	}
	return nil
}

// GetStorageHygieneState loads the persisted GC and integrity audit telemetry.
// Returns a zero-valued StorageHygieneState (no error) if no run has been recorded yet.
func (r *Repository) GetStorageHygieneState(ctx context.Context) (StorageHygieneState, error) {
	var st StorageHygieneState
	err := r.db.SQL().QueryRowContext(
		ctx,
		`SELECT last_gc_at, last_gc_reclaimed_bytes, last_gc_reclaimed_files,
		        last_audit_at, last_audit_corrupted_chunks, last_audit_repaired_chunks,
		        last_audit_checked_files
		 FROM storage_hygiene_state WHERE id = 1`,
	).Scan(
		&st.LastGCAt, &st.LastGCReclaimedBytes, &st.LastGCReclaimedFiles,
		&st.LastAuditAt, &st.LastAuditCorruptedChunks, &st.LastAuditRepairedChunks,
		&st.LastAuditCheckedFiles,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return StorageHygieneState{}, nil
	}
	if err != nil {
		return StorageHygieneState{}, fmt.Errorf("get storage hygiene state: %w", err)
	}
	return st, nil
}

// RecordGCRun persists the latest storage garbage collection run telemetry.
func (r *Repository) RecordGCRun(ctx context.Context, completedAt int64, reclaimedBytes uint64, reclaimedFiles uint32) error {
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO storage_hygiene_state (
			id, last_gc_at, last_gc_reclaimed_bytes, last_gc_reclaimed_files
		) VALUES (1, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			last_gc_at = excluded.last_gc_at,
			last_gc_reclaimed_bytes = excluded.last_gc_reclaimed_bytes,
			last_gc_reclaimed_files = excluded.last_gc_reclaimed_files`,
		completedAt, reclaimedBytes, reclaimedFiles,
	)
	if err != nil {
		return fmt.Errorf("record gc run: %w", err)
	}
	return nil
}

// RecordIntegrityAuditRun persists the latest integrity audit run telemetry.
func (r *Repository) RecordIntegrityAuditRun(ctx context.Context, completedAt int64, corruptedChunks, repairedChunks, checkedFiles uint64) error {
	_, err := r.db.SQL().ExecContext(
		ctx,
		`INSERT INTO storage_hygiene_state (
			id, last_audit_at, last_audit_corrupted_chunks, last_audit_repaired_chunks, last_audit_checked_files
		) VALUES (1, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			last_audit_at = excluded.last_audit_at,
			last_audit_corrupted_chunks = excluded.last_audit_corrupted_chunks,
			last_audit_repaired_chunks = excluded.last_audit_repaired_chunks,
			last_audit_checked_files = excluded.last_audit_checked_files`,
		completedAt, corruptedChunks, repairedChunks, checkedFiles,
	)
	if err != nil {
		return fmt.Errorf("record integrity audit run: %w", err)
	}
	return nil
}
