package storage

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/protobuf/proto"
)

// SwarmManifestRef identifies one published manifest by its swarm coordinates.
// InfoHashV2Hex is the 64-character BEP 52 info hash in hexadecimal. The batch
// lookup accepts either case and returns lowercase keys.
type SwarmManifestRef struct {
	GroupID       string
	InfoHashV2Hex string
}

const (
	// DefaultManifestBatchRows bounds the event rows examined per group by the
	// batch manifest lookup. It is a display-only bound: an older manifest that
	// falls outside the window resolves to "unknown" instead of scanning the
	// whole group log.
	DefaultManifestBatchRows = 256
	// MaxManifestBatchRows is the hard ceiling accepted by the batch lookup.
	MaxManifestBatchRows = 4096
)

// GetManifestsByInfoHashBatch resolves the most recently stored published
// ContentManifest for each requested (group_id, info_hash_v2) pair using at most
// one bounded event-log scan per distinct group. Refs without a manifest are
// absent from the result; absence means "unknown", never an error.
//
// The query orders by rowid DESC so SQLite can follow the table's storage order
// instead of sorting the unindexed timestamp column, and LIMIT bounds how many
// rows are examined per group. group_events is append-only and is never
// vacuumed, so the contract is "the most recently stored published manifest for
// the pair", not "the newest by timestamp".
func (r *Repository) GetManifestsByInfoHashBatch(ctx context.Context, refs []SwarmManifestRef, maxRowsPerGroup int) (map[SwarmManifestRef]*pbv1.ContentManifest, error) {
	out := make(map[SwarmManifestRef]*pbv1.ContentManifest, len(refs))
	if r == nil || len(refs) == 0 {
		return out, nil
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}

	maxRows := maxRowsPerGroup
	if maxRows <= 0 {
		maxRows = DefaultManifestBatchRows
	}
	if maxRows > MaxManifestBatchRows {
		maxRows = MaxManifestBatchRows
	}

	pending := make(map[string]map[string][]byte)
	for _, ref := range refs {
		groupID := strings.TrimSpace(ref.GroupID)
		hashHex := strings.ToLower(strings.TrimSpace(ref.InfoHashV2Hex))
		if groupID == "" || len(hashHex) != 64 {
			continue
		}
		hash, err := hex.DecodeString(hashHex)
		if err != nil || len(hash) != 32 {
			continue
		}
		if pending[groupID] == nil {
			pending[groupID] = make(map[string][]byte)
		}
		pending[groupID][hashHex] = hash
	}

	groupIDs := make([]string, 0, len(pending))
	for groupID := range pending {
		groupIDs = append(groupIDs, groupID)
	}
	sort.Strings(groupIDs)

	for _, groupID := range groupIDs {
		wanted := pending[groupID]
		if len(wanted) == 0 {
			continue
		}
		rows, err := r.db.SQL().QueryContext(ctx, `
			SELECT event_type, raw_protobuf
			FROM group_events
			WHERE group_id = ? AND event_type IN ('MANIFEST_PUBLISH', 'CHANNEL_RELEASE')
			ORDER BY rowid DESC
			LIMIT ?`, groupID, maxRows)
		if err != nil {
			return out, fmt.Errorf("batch manifest lookup %s: %w", groupID, err)
		}
		for rows.Next() {
			if err := ctx.Err(); err != nil {
				_ = rows.Close()
				return out, err
			}
			var eventType string
			var raw []byte
			if err := rows.Scan(&eventType, &raw); err != nil {
				_ = rows.Close()
				return out, fmt.Errorf("batch manifest lookup %s: scan: %w", groupID, err)
			}
			manifest := publishedManifest(eventType, raw)
			if manifest == nil {
				continue
			}
			hashHex := hex.EncodeToString(manifest.InfoHashV2)
			want, ok := wanted[hashHex]
			if !ok || !bytes.Equal(want, manifest.InfoHashV2) {
				continue
			}
			out[SwarmManifestRef{GroupID: groupID, InfoHashV2Hex: hashHex}] = manifest
			delete(wanted, hashHex)
			if len(wanted) == 0 {
				break
			}
		}
		rowsErr := rows.Err()
		closeErr := rows.Close()
		if rowsErr != nil {
			return out, fmt.Errorf("batch manifest lookup %s: iterate: %w", groupID, rowsErr)
		}
		if closeErr != nil {
			return out, fmt.Errorf("batch manifest lookup %s: close: %w", groupID, closeErr)
		}
	}
	return out, nil
}

// publishedManifest decodes one group event into its published ContentManifest.
// Malformed payloads are skipped by the caller, mirroring GetManifestByInfoHash.
func publishedManifest(eventType string, raw []byte) *pbv1.ContentManifest {
	var ev pbv1.GroupEvent
	if err := proto.Unmarshal(raw, &ev); err != nil {
		return nil
	}
	switch eventType {
	case "MANIFEST_PUBLISH":
		var m pbv1.ContentManifest
		if err := proto.Unmarshal(ev.Payload, &m); err != nil || len(m.InfoHashV2) != 32 {
			return nil
		}
		return &m
	case "CHANNEL_RELEASE":
		var rel pbv1.ChannelReleaseEvent
		if err := proto.Unmarshal(ev.Payload, &rel); err != nil || rel.Manifest == nil || len(rel.Manifest.InfoHashV2) != 32 {
			return nil
		}
		return rel.Manifest
	default:
		return nil
	}
}
