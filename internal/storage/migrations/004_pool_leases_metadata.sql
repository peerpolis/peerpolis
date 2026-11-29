-- Milestone 4: Collective Storage Pool Lease Metadata & Indexes

ALTER TABLE storage_leases ADD COLUMN channel_id TEXT NOT NULL DEFAULT '';
ALTER TABLE storage_leases ADD COLUMN serve_count INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_leases_pieces_root ON storage_leases(pieces_root);
CREATE INDEX IF NOT EXISTS idx_leases_group_infohash ON storage_leases(group_id, info_hash_v2);
