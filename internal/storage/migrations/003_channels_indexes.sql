-- Milestone 3: Multi-Author Channel Group Bindings & Release Query Indexes

CREATE TABLE IF NOT EXISTS channel_groups (
    channel_id  TEXT NOT NULL REFERENCES channels(channel_id) ON DELETE CASCADE,
    group_id    TEXT NOT NULL REFERENCES groups(group_id) ON DELETE CASCADE,
    PRIMARY KEY (channel_id, group_id)
);
CREATE INDEX IF NOT EXISTS idx_channel_groups_group ON channel_groups(group_id);

CREATE INDEX IF NOT EXISTS idx_channel_releases_channel_seq
    ON channel_releases(channel_id, sequence_num DESC, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_channel_releases_group
    ON channel_releases(group_id, channel_id);
