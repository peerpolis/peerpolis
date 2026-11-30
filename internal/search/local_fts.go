package search

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

const (
	defaultSearchLimit = 50
	maxSearchLimit     = 500
)

// SearchRequest specifies parameters for a Pull query across local group catalogs.
type SearchRequest struct {
	Query          string
	GroupIDs       []string
	MimeTypePrefix string
	Limit          int
	Offset         int
}

// SearchHit represents a single matched file in the local multi-group FTS5 catalog
// or returned from a federated Ultrapeer query.
type SearchHit struct {
	GroupID         string
	GroupName       string
	ManifestID      string
	OwnerUserID     string
	InfoHashV2      []byte
	InfoHashV1      []byte
	SwarmVisibility pbv1.SwarmVisibility
	PiecesRoot      []byte
	RelativePath    string
	FileName        string
	SizeBytes       uint64
	MimeType        string
	Tags            map[string]string
	CreatedAt       int64
	Rank            float64
	Remote          bool
	SourcePeerID    string
}

// SearchIndex executes Pull queries and manages catalog lifecycle per SPEC.md Section 6.2.
type SearchIndex interface {
	IndexManifest(ctx context.Context, groupID string, manifest *pbv1.ContentManifest) error
	RemoveManifest(ctx context.Context, groupID string, manifestID string) error
	Query(ctx context.Context, req SearchRequest) ([]SearchHit, error)
}

// LocalFTSIndex implements SearchIndex backed by SQLite FTS5 (files_fts + files_catalog)
// with unicode61 diacritic-insensitive tokenization, multi-group scoping, and optional
// federated Ultrapeer merging for Public and large groups.
type LocalFTSIndex struct {
	repo      *storage.Repository
	mu        sync.RWMutex
	federated FederatedSearcher
}

var _ SearchIndex = (*LocalFTSIndex)(nil)

// NewLocalFTSIndex creates a LocalFTSIndex backed by repo.
func NewLocalFTSIndex(repo *storage.Repository) (*LocalFTSIndex, error) {
	if repo == nil {
		return nil, errors.New("new local fts index: repository is required")
	}
	return &LocalFTSIndex{repo: repo}, nil
}

// SetFederatedSearcher wires an optional UltrapeerRouter into LocalFTSIndex so Query
// seamlessly merges remote Ultrapeer hits with local FTS5 hits.
func (idx *LocalFTSIndex) SetFederatedSearcher(fs FederatedSearcher) {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.federated = fs
}

func (idx *LocalFTSIndex) federatedSearcher() FederatedSearcher {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.federated
}

// IndexManifest persists all FileEntry rows of manifest into files_catalog for groupID,
// triggering SQLite FTS5 indexing via files_catalog_ai and refreshing Bloom summaries if needed.
func (idx *LocalFTSIndex) IndexManifest(ctx context.Context, groupID string, manifest *pbv1.ContentManifest) error {
	if groupID == "" {
		return errors.New("index manifest: group_id is required")
	}
	if manifest == nil || manifest.ManifestId == "" {
		return errors.New("index manifest: valid manifest with manifest_id is required")
	}
	if len(manifest.OwnerUserKey) != ed25519.PublicKeySize {
		return errors.New("index manifest: invalid owner_user_key length")
	}
	ownerUserID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(manifest.OwnerUserKey))
	if err != nil {
		return fmt.Errorf("index manifest %s: derive owner user_id: %w", manifest.ManifestId, err)
	}
	if err := idx.repo.IndexManifestFiles(ctx, groupID, ownerUserID, manifest); err != nil {
		return err
	}
	if fs := idx.federatedSearcher(); fs != nil {
		fs.NotifyCatalogUpdated(ctx, groupID)
	}
	return nil
}

// RemoveManifest deletes all files_catalog rows for (groupID, manifestID),
// triggering files_catalog_ad so revoked files disappear from search results.
func (idx *LocalFTSIndex) RemoveManifest(ctx context.Context, groupID string, manifestID string) error {
	if groupID == "" || manifestID == "" {
		return errors.New("remove manifest: group_id and manifest_id are required")
	}
	if err := idx.repo.DeleteManifestFiles(ctx, groupID, manifestID); err != nil {
		return err
	}
	if fs := idx.federatedSearcher(); fs != nil {
		fs.NotifyCatalogUpdated(ctx, groupID)
	}
	return nil
}

// Query executes a sanitized FTS5 Pull search across all joined groups (when GroupIDs is empty)
// or scoped strictly to req.GroupIDs, merging remote Ultrapeer hits deduplicated by
// (group_id, manifest_id, relative_path) when a FederatedSearcher is attached.
func (idx *LocalFTSIndex) Query(ctx context.Context, req SearchRequest) ([]SearchHit, error) {
	matchExpr := BuildFTS5MatchQuery(req.Query)
	if matchExpr == "" {
		return nil, nil
	}

	limit := req.Limit
	if limit <= 0 {
		limit = defaultSearchLimit
	}
	if limit > maxSearchLimit {
		limit = maxSearchLimit
	}
	offset := req.Offset
	if offset < 0 {
		offset = 0
	}

	groupIDs := dedupeNonEmpty(req.GroupIDs)
	fs := idx.federatedSearcher()
	if fs == nil {
		records, err := idx.repo.SearchFilesFTS(
			ctx,
			matchExpr,
			groupIDs,
			strings.TrimSpace(req.MimeTypePrefix),
			limit,
			offset,
		)
		if err != nil {
			return nil, fmt.Errorf("search query %q: %w", req.Query, err)
		}
		return searchRecordsToHits(records), nil
	}

	// Fetch enough local hits to satisfy offset+limit after deduplicated merge with remote hits.
	fetchCap := offset + limit
	if fetchCap > maxSearchLimit {
		fetchCap = maxSearchLimit
	}
	records, err := idx.repo.SearchFilesFTS(
		ctx,
		matchExpr,
		groupIDs,
		strings.TrimSpace(req.MimeTypePrefix),
		fetchCap,
		0,
	)
	if err != nil {
		return nil, fmt.Errorf("search query %q: %w", req.Query, err)
	}

	localHits := searchRecordsToHits(records)

	targetGroups, gerr := idx.resolveTargetGroups(ctx, groupIDs)
	if gerr != nil {
		return paginateHits(localHits, offset, limit), nil
	}

	var remoteHits []SearchHit
	remoteReq := SearchRequest{
		Query:          req.Query,
		MimeTypePrefix: req.MimeTypePrefix,
		Limit:          fetchCap,
	}
	for i := range targetGroups {
		g := targetGroups[i]
		rh, ferr := fs.SearchGroup(ctx, &g, remoteReq)
		if ferr != nil || len(rh) == 0 {
			continue
		}
		remoteHits = append(remoteHits, rh...)
	}

	merged := mergeAndDedupeHits(localHits, remoteHits)
	return paginateHits(merged, offset, limit), nil
}

func (idx *LocalFTSIndex) resolveTargetGroups(ctx context.Context, groupIDs []string) ([]storage.GroupRecord, error) {
	if len(groupIDs) == 0 {
		return idx.repo.ListGroups(ctx)
	}
	groups := make([]storage.GroupRecord, 0, len(groupIDs))
	for _, gid := range groupIDs {
		g, err := idx.repo.GetGroup(ctx, gid)
		if err != nil {
			continue
		}
		groups = append(groups, *g)
	}
	return groups, nil
}

func searchRecordsToHits(records []storage.FileSearchRecord) []SearchHit {
	hits := make([]SearchHit, 0, len(records))
	for _, r := range records {
		hits = append(hits, SearchHit{
			GroupID:         r.GroupID,
			GroupName:       r.GroupName,
			ManifestID:      r.ManifestID,
			OwnerUserID:     r.OwnerUserID,
			InfoHashV2:      append([]byte(nil), r.InfoHashV2...),
			InfoHashV1:      append([]byte(nil), r.InfoHashV1...),
			SwarmVisibility: r.SwarmVisibility,
			PiecesRoot:      append([]byte(nil), r.PiecesRoot...),
			RelativePath:    r.RelativePath,
			FileName:        r.FileName,
			SizeBytes:       r.SizeBytes,
			MimeType:        r.MimeType,
			Tags:            cloneTags(r.Tags),
			CreatedAt:       r.CreatedAt,
			Rank:            r.Rank,
		})
	}
	return hits
}

func searchHitDedupKey(h SearchHit) string {
	return h.GroupID + "\x00" + h.ManifestID + "\x00" + h.RelativePath
}

// mergeAndDedupeHits merges local FTS5 hits and remote Ultrapeer hits, deduplicating strictly by
// (group_id, manifest_id, relative_path) while preferring local hits over remote duplicates.
func mergeAndDedupeHits(localHits, remoteHits []SearchHit) []SearchHit {
	seen := make(map[string]struct{}, len(localHits)+len(remoteHits))
	merged := make([]SearchHit, 0, len(localHits)+len(remoteHits))
	for _, h := range localHits {
		key := searchHitDedupKey(h)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		merged = append(merged, h)
	}
	for _, h := range remoteHits {
		key := searchHitDedupKey(h)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		merged = append(merged, h)
	}
	return merged
}

func paginateHits(hits []SearchHit, offset, limit int) []SearchHit {
	if offset >= len(hits) {
		return nil
	}
	end := offset + limit
	if end > len(hits) {
		end = len(hits)
	}
	return hits[offset:end]
}

// BuildFTS5MatchQuery sanitizes arbitrary user query text into a safe SQLite FTS5 MATCH expression.
//   - Balanced quoted segments ("Miles Davis") become exact FTS5 phrase queries.
//   - Unquoted words become safe quoted prefix terms ("joao"*).
//   - FTS5 syntax metacharacters (:, -, +, *, ^, (, ), unbalanced quotes) are stripped so user input
//     can never trigger FTS5 syntax errors.
//   - Returns "" when no searchable tokens remain.
func BuildFTS5MatchQuery(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}

	runes := []rune(trimmed)
	var terms []string

	for i := 0; i < len(runes); {
		if runes[i] == '"' {
			// Look ahead for a matching closing quote.
			closeIdx := -1
			for j := i + 1; j < len(runes); j++ {
				if runes[j] == '"' {
					closeIdx = j
					break
				}
			}
			if closeIdx > i+1 {
				phraseTokens := extractUnicodeTokens(runes[i+1 : closeIdx])
				if len(phraseTokens) > 0 {
					terms = append(terms, `"`+strings.Join(phraseTokens, " ")+`"`)
				}
				i = closeIdx + 1
				continue
			}
			// Unbalanced quote: skip the quote character and parse remaining text as tokens.
			i++
			continue
		}

		// Collect until the next quote or end of input.
		start := i
		for i < len(runes) && runes[i] != '"' {
			i++
		}
		for _, tok := range extractUnicodeTokens(runes[start:i]) {
			terms = append(terms, `"`+tok+`"*`)
		}
	}

	return strings.Join(terms, " ")
}

func extractUnicodeTokens(runes []rune) []string {
	var (
		tokens []string
		buf    strings.Builder
	)
	flush := func() {
		if buf.Len() > 0 {
			tokens = append(tokens, buf.String())
			buf.Reset()
		}
	}
	for _, r := range runes {
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			buf.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return tokens
}

func dedupeNonEmpty(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func cloneTags(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
