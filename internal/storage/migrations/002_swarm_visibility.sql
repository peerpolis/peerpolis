-- Milestone 2: Swarm Visibility Governance & Hybrid v1+v2 Support (SPEC.md v1.2.0-draft Section 5.2)

ALTER TABLE group_contracts ADD COLUMN allow_public_swarm_bridge INTEGER NOT NULL DEFAULT 0;
ALTER TABLE group_contracts ADD COLUMN default_swarm_visibility INTEGER NOT NULL DEFAULT 1;

ALTER TABLE share_mounts ADD COLUMN swarm_visibility INTEGER NOT NULL DEFAULT 1;
ALTER TABLE share_mounts ADD COLUMN info_hash_v1 BLOB;

ALTER TABLE files_catalog ADD COLUMN info_hash_v1 BLOB;
ALTER TABLE files_catalog ADD COLUMN swarm_visibility INTEGER NOT NULL DEFAULT 1;
