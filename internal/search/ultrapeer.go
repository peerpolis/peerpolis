package search

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"path"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	libp2pcrypto "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/peerpolis/peerpolis/internal/contract"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"golang.org/x/text/unicode/norm"
	"google.golang.org/protobuf/proto"
)

const (
	// SearchProtocolID is the canonical libp2p stream protocol for federated Ultrapeer search
	// per SPEC.md Section 4.2 and AGENTS.md Section 3.
	SearchProtocolID protocol.ID = "/peerpolis/search/1.0.0"

	// DefaultUltrapeerTTL is the default hop limit for Ultrapeer queries (SPEC.md Section 4.2).
	DefaultUltrapeerTTL uint32 = 3
	// MaxUltrapeerTTL caps inbound query TTL to bound amplification.
	MaxUltrapeerTTL uint32 = 5
	// DefaultLargeGroupPeerThreshold is the active peer threshold above which non-public
	// groups engage federated Ultrapeer routing (SPEC.md Section 4.2).
	DefaultLargeGroupPeerThreshold = 5000

	// DefaultBloomBits is the baseline Bloom filter size (8192 bits = 1 KiB).
	DefaultBloomBits uint32 = 8192
	// MaxBloomBits caps accepted Bloom filter bitsets to prevent memory abuse (65536 bits = 8 KiB).
	MaxBloomBits uint32 = 65536
	// DefaultBloomHashes is the default number of hash probes k.
	DefaultBloomHashes uint32 = 5
	// MaxBloomHashes caps hash iterations per lookup.
	MaxBloomHashes uint32 = 16

	// DefaultQueryCacheMaxEntries bounds the query_id deduplication cache size.
	DefaultQueryCacheMaxEntries = 4096
	// DefaultQueryCacheTTL bounds how long seen query_ids are retained for loop prevention.
	DefaultQueryCacheTTL = 2 * time.Minute
	// DefaultUltrapeerQueryTimeout bounds per-hop query RPC execution.
	DefaultUltrapeerQueryTimeout = 3 * time.Second
	// DefaultLeafSummaryTTL bounds how long an unrefreshed leaf Bloom summary remains active.
	DefaultLeafSummaryTTL = 30 * time.Minute

	maxSearchFrameBytes = 4 * 1024 * 1024

	searchFramePlainBloom byte = 0x01
	searchFramePlainQuery byte = 0x02
	searchFramePlainResp  byte = 0x03
	searchFrameAck        byte = 0x04
	searchFrameSealed     byte = 0x10
)

// GroupPeerCountProvider supplies active peer counts for non-public groups so UltrapeerRouter
// can decide when large private groups cross the configured peer threshold.
type GroupPeerCountProvider interface {
	ActiveGroupPeerCount(ctx context.Context, groupID string) int
}

// FederatedSearcher abstracts remote Ultrapeer search integration for LocalFTSIndex.
type FederatedSearcher interface {
	SearchGroup(ctx context.Context, group *storage.GroupRecord, req SearchRequest) ([]SearchHit, error)
	NotifyCatalogUpdated(ctx context.Context, groupID string)
}

// NormalizeSearchTokens splits raw into lowercase, NFD-diacritic-stripped Unicode alphanumeric tokens,
// matching SQLite FTS5's unicode61 remove_diacritics 2 tokenization.
func NormalizeSearchTokens(raw string) []string {
	decomposed := norm.NFD.String(raw)
	var (
		tokens []string
		seen   = make(map[string]struct{})
		buf    strings.Builder
	)
	flush := func() {
		if buf.Len() == 0 {
			return
		}
		tok := buf.String()
		buf.Reset()
		if _, dup := seen[tok]; dup {
			return
		}
		seen[tok] = struct{}{}
		tokens = append(tokens, tok)
	}
	for _, r := range decomposed {
		if unicode.Is(unicode.Mn, r) {
			continue
		}
		if unicode.IsLetter(r) || unicode.IsNumber(r) {
			buf.WriteRune(unicode.ToLower(r))
		} else {
			flush()
		}
	}
	flush()
	return tokens
}

// ExtractCatalogTokens collects all normalized tokens for a file entry (title, path, filename, MIME, tags).
func ExtractCatalogTokens(title, relativePath, fileName, mimeType string, tags map[string]string) []string {
	var parts []string
	if title != "" {
		parts = append(parts, title)
	}
	if relativePath != "" {
		parts = append(parts, relativePath)
	}
	if fileName != "" {
		parts = append(parts, fileName)
	}
	if mimeType != "" {
		parts = append(parts, mimeType)
	}
	for _, v := range tags {
		if v != "" {
			parts = append(parts, v)
		}
	}
	return NormalizeSearchTokens(strings.Join(parts, " "))
}

// BloomFilter is a pure-Go, deterministic, false-negative-free Bloom filter using SHA-256 double hashing.
type BloomFilter struct {
	NumBits   uint32
	NumHashes uint32
	Bits      []byte
	ItemCount uint32
}

// NewBloomFilter creates an empty BloomFilter with numBits bits and numHashes probe functions.
func NewBloomFilter(numBits, numHashes uint32) (*BloomFilter, error) {
	if numBits == 0 || numBits > MaxBloomBits {
		return nil, fmt.Errorf("bloom filter: num_bits %d out of range [1, %d]", numBits, MaxBloomBits)
	}
	if numHashes == 0 || numHashes > MaxBloomHashes {
		return nil, fmt.Errorf("bloom filter: num_hashes %d out of range [1, %d]", numHashes, MaxBloomHashes)
	}
	byteLen := (numBits + 7) / 8
	return &BloomFilter{
		NumBits:   numBits,
		NumHashes: numHashes,
		Bits:      make([]byte, byteLen),
	}, nil
}

// NewBloomFilterForCount allocates a BloomFilter sized for expectedItems at ~1% target FPR,
// clamped between DefaultBloomBits and MaxBloomBits.
func NewBloomFilterForCount(expectedItems int) *BloomFilter {
	bits := DefaultBloomBits
	if expectedItems > 0 {
		// m = -n * ln(p) / (ln(2)^2), p = 0.01 -> ~9.585 bits/item
		needed := uint32(math.Ceil(float64(expectedItems) * 9.6))
		if needed > bits {
			bits = needed
		}
		if bits > MaxBloomBits {
			bits = MaxBloomBits
		}
	}
	bf, _ := NewBloomFilter(bits, DefaultBloomHashes)
	return bf
}

// BloomFilterFromSummary reconstructs a BloomFilter from a validated BloomFilterSummary protobuf.
func BloomFilterFromSummary(s *pbv1.BloomFilterSummary) (*BloomFilter, error) {
	if s == nil {
		return nil, errors.New("bloom filter: nil summary")
	}
	if s.NumBits == 0 || s.NumBits > MaxBloomBits {
		return nil, fmt.Errorf("bloom filter: num_bits %d out of range [1, %d]", s.NumBits, MaxBloomBits)
	}
	if s.NumHashes == 0 || s.NumHashes > MaxBloomHashes {
		return nil, fmt.Errorf("bloom filter: num_hashes %d out of range [1, %d]", s.NumHashes, MaxBloomHashes)
	}
	expectedBytes := int((s.NumBits + 7) / 8)
	if len(s.Bitset) != expectedBytes {
		return nil, fmt.Errorf("bloom filter: bitset len %d != expected %d", len(s.Bitset), expectedBytes)
	}
	return &BloomFilter{
		NumBits:   s.NumBits,
		NumHashes: s.NumHashes,
		Bits:      append([]byte(nil), s.Bitset...),
		ItemCount: s.ItemCount,
	}, nil
}

// Add inserts a single token (normalized) into the Bloom filter.
func (bf *BloomFilter) Add(token string) {
	for _, normTok := range NormalizeSearchTokens(token) {
		bf.addNormalized(normTok)
	}
}

// AddNormalizedTokens inserts already-normalized tokens into the Bloom filter.
func (bf *BloomFilter) AddNormalizedTokens(tokens []string) {
	for _, tok := range tokens {
		if tok != "" {
			bf.addNormalized(tok)
		}
	}
}

func (bf *BloomFilter) addNormalized(tok string) {
	h1, h2 := bloomHashPair(tok)
	m := uint64(bf.NumBits)
	for i := uint32(0); i < bf.NumHashes; i++ {
		pos := (h1 + uint64(i)*h2) % m
		bf.Bits[pos/8] |= 1 << (pos % 8)
	}
	bf.ItemCount++
}

// Contains reports whether token may be present in the Bloom filter (zero false negatives).
func (bf *BloomFilter) Contains(token string) bool {
	normTokens := NormalizeSearchTokens(token)
	if len(normTokens) == 0 {
		return false
	}
	return bf.ContainsAll(normTokens)
}

// ContainsAll reports whether every token in tokens is present in the Bloom filter.
func (bf *BloomFilter) ContainsAll(tokens []string) bool {
	if bf == nil || len(bf.Bits) == 0 || bf.NumBits == 0 || len(tokens) == 0 {
		return false
	}
	m := uint64(bf.NumBits)
	for _, raw := range tokens {
		normList := NormalizeSearchTokens(raw)
		if len(normList) == 0 {
			return false
		}
		for _, tok := range normList {
			h1, h2 := bloomHashPair(tok)
			for i := uint32(0); i < bf.NumHashes; i++ {
				pos := (h1 + uint64(i)*h2) % m
				if bf.Bits[pos/8]&(1<<(pos%8)) == 0 {
					return false
				}
			}
		}
	}
	return true
}

func bloomHashPair(token string) (uint64, uint64) {
	sum := sha256.Sum256([]byte(token))
	h1 := binary.BigEndian.Uint64(sum[0:8])
	h2 := binary.BigEndian.Uint64(sum[8:16]) | 1 // Ensure odd non-zero step
	return h1, h2
}

// QueryDedupCache is a concurrency-safe bounded TTL cache of seen query_id values for loop prevention.
type QueryDedupCache struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	entries    map[string]time.Time
	order      []string
}

// NewQueryDedupCache initializes a bounded TTL deduplication cache.
func NewQueryDedupCache(maxEntries int, ttl time.Duration) *QueryDedupCache {
	if maxEntries <= 0 {
		maxEntries = DefaultQueryCacheMaxEntries
	}
	if ttl <= 0 {
		ttl = DefaultQueryCacheTTL
	}
	return &QueryDedupCache{
		maxEntries: maxEntries,
		ttl:        ttl,
		entries:    make(map[string]time.Time),
	}
}

// MarkSeen records queryID at now. It returns true if queryID was already seen and not expired.
func (c *QueryDedupCache) MarkSeen(queryID string, now time.Time) bool {
	if queryID == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	c.purgeExpiredLocked(now)
	if exp, ok := c.entries[queryID]; ok && now.Before(exp) {
		return true
	}

	for len(c.entries) >= c.maxEntries && len(c.order) > 0 {
		oldest := c.order[0]
		c.order = c.order[1:]
		delete(c.entries, oldest)
	}
	c.entries[queryID] = now.Add(c.ttl)
	c.order = append(c.order, queryID)
	return false
}

// Len returns the number of currently tracked query_id entries.
func (c *QueryDedupCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

func (c *QueryDedupCache) purgeExpiredLocked(now time.Time) {
	if len(c.order) == 0 {
		return
	}
	keep := c.order[:0]
	for _, id := range c.order {
		exp, ok := c.entries[id]
		if !ok || !now.Before(exp) {
			delete(c.entries, id)
			continue
		}
		keep = append(keep, id)
	}
	c.order = keep
}

// UltrapeerConfig configures UltrapeerRouter behavior.
type UltrapeerConfig struct {
	IsUltrapeer             bool
	DefaultTTL              uint32
	MaxTTL                  uint32
	LargeGroupPeerThreshold int
	QueryCacheMaxEntries    int
	QueryCacheTTL           time.Duration
	QueryTimeout            time.Duration
	MaxResultsPerQuery      int
	LeafSummaryTTL          time.Duration
	GroupPeers              GroupPeerCountProvider
	Clock                   func() time.Time
	Logger                  *slog.Logger
}

type leafBloomEntry struct {
	peerID     peer.ID
	summary    *pbv1.BloomFilterSummary
	filter     *BloomFilter
	receivedAt time.Time
}

// UltrapeerRouter implements federated Bloom-filter search routing over /peerpolis/search/1.0.0
// for GROUP_TIER_PUBLIC and large groups exceeding LargeGroupPeerThreshold.
type UltrapeerRouter struct {
	host       host.Host
	identity   *ppcrypto.Identity
	repo       *storage.Repository
	groupPeers GroupPeerCountProvider
	clock      func() time.Time
	logger     *slog.Logger

	isUltrapeer             bool
	defaultTTL              uint32
	maxTTL                  uint32
	largeGroupPeerThreshold int
	queryTimeout            time.Duration
	maxResults              int
	leafSummaryTTL          time.Duration

	dedup *QueryDedupCache

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.RWMutex
	ultrapeers  map[peer.ID]struct{}
	leafBlooms  map[string]map[peer.ID]*leafBloomEntry // groupID -> leaf PeerID -> entry
	generations map[string]uint64                      // groupID -> local Bloom generation
	closed      bool

	processedQueries         atomic.Uint64
	droppedDuplicates        atomic.Uint64
	droppedZeroTTL           atomic.Uint64
	rejectedManifests        atomic.Uint64
	federatedQueriesTotal    atomic.Uint64
	federatedQueriesWithHits atomic.Uint64
	bloomProbesTotal         atomic.Uint64
	bloomProbesMatched       atomic.Uint64
}

var _ FederatedSearcher = (*UltrapeerRouter)(nil)

// NewUltrapeerRouter initializes UltrapeerRouter and registers the /peerpolis/search/1.0.0
// stream handler on libp2pHost (when non-nil).
func NewUltrapeerRouter(
	libp2pHost host.Host,
	identity *ppcrypto.Identity,
	repo *storage.Repository,
	cfg UltrapeerConfig,
) (*UltrapeerRouter, error) {
	if identity == nil || repo == nil {
		return nil, errors.New("new ultrapeer router: identity and repository are required")
	}

	defaultTTL := cfg.DefaultTTL
	if defaultTTL == 0 {
		defaultTTL = DefaultUltrapeerTTL
	}
	maxTTL := cfg.MaxTTL
	if maxTTL == 0 {
		maxTTL = MaxUltrapeerTTL
	}
	if defaultTTL > maxTTL {
		defaultTTL = maxTTL
	}
	threshold := cfg.LargeGroupPeerThreshold
	if threshold <= 0 {
		threshold = DefaultLargeGroupPeerThreshold
	}
	qTimeout := cfg.QueryTimeout
	if qTimeout <= 0 {
		qTimeout = DefaultUltrapeerQueryTimeout
	}
	maxRes := cfg.MaxResultsPerQuery
	if maxRes <= 0 {
		maxRes = defaultSearchLimit
	}
	leafTTL := cfg.LeafSummaryTTL
	if leafTTL <= 0 {
		leafTTL = DefaultLeafSummaryTTL
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	rCtx, cancel := context.WithCancel(context.Background())
	r := &UltrapeerRouter{
		host:                    libp2pHost,
		identity:                identity,
		repo:                    repo,
		groupPeers:              cfg.GroupPeers,
		clock:                   clock,
		logger:                  logger,
		isUltrapeer:             cfg.IsUltrapeer,
		defaultTTL:              defaultTTL,
		maxTTL:                  maxTTL,
		largeGroupPeerThreshold: threshold,
		queryTimeout:            qTimeout,
		maxResults:              maxRes,
		leafSummaryTTL:          leafTTL,
		dedup:                   NewQueryDedupCache(cfg.QueryCacheMaxEntries, cfg.QueryCacheTTL),
		ctx:                     rCtx,
		cancel:                  cancel,
		ultrapeers:              make(map[peer.ID]struct{}),
		leafBlooms:              make(map[string]map[peer.ID]*leafBloomEntry),
		generations:             make(map[string]uint64),
	}

	if libp2pHost != nil {
		libp2pHost.SetStreamHandler(SearchProtocolID, r.handleSearchStream)
	}
	return r, nil
}

// Run executes periodic stale-leaf pruning until ctx is canceled.
func (r *UltrapeerRouter) Run(ctx context.Context) error {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-r.ctx.Done():
			return nil
		case <-ticker.C:
			r.pruneExpiredLeaves()
		}
	}
}

// Close unregisters /peerpolis/search/1.0.0 and waits for any background Bloom pushes to finish.
func (r *UltrapeerRouter) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()

	if r.host != nil {
		r.host.RemoveStreamHandler(SearchProtocolID)
	}
	r.cancel()
	r.wg.Wait()
	return nil
}

// IsUltrapeer reports whether this node acts as an Ultrapeer.
func (r *UltrapeerRouter) IsUltrapeer() bool {
	return r.isUltrapeer
}

// AddUltrapeer registers a peer ID as an Ultrapeer (leaf uplink or neighbor Ultrapeer).
func (r *UltrapeerRouter) AddUltrapeer(pid peer.ID) {
	if pid == "" || (r.host != nil && pid == r.host.ID()) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ultrapeers[pid] = struct{}{}
}

// RemoveUltrapeer removes a peer ID from the known Ultrapeer set.
func (r *UltrapeerRouter) RemoveUltrapeer(pid peer.ID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.ultrapeers, pid)
}

// Ultrapeers returns a deterministic sorted snapshot of registered Ultrapeer peer IDs.
func (r *UltrapeerRouter) Ultrapeers() []peer.ID {
	r.mu.RLock()
	out := make([]peer.ID, 0, len(r.ultrapeers))
	for pid := range r.ultrapeers {
		out = append(out, pid)
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ConnectAndAddUltrapeer parses a /p2p/<PeerID> multiaddr, connects to it, and adds it as an Ultrapeer.
func (r *UltrapeerRouter) ConnectAndAddUltrapeer(ctx context.Context, addrStr string) (peer.ID, error) {
	if r.host == nil {
		return "", errors.New("connect ultrapeer: libp2p host is not configured")
	}
	maddr, err := ma.NewMultiaddr(strings.TrimSpace(addrStr))
	if err != nil {
		return "", fmt.Errorf("connect ultrapeer %q: parse multiaddr: %w", addrStr, err)
	}
	ai, err := peer.AddrInfoFromP2pAddr(maddr)
	if err != nil {
		return "", fmt.Errorf("connect ultrapeer %q: extract peer info: %w", addrStr, err)
	}
	if ai.ID == r.host.ID() {
		return ai.ID, nil
	}
	if err := r.host.Connect(ctx, *ai); err != nil {
		return "", fmt.Errorf("connect ultrapeer %s: %w", ai.ID.String(), err)
	}
	r.AddUltrapeer(ai.ID)
	return ai.ID, nil
}

// ProcessedQueries returns the total number of unique non-dropped search queries handled by this router.
func (r *UltrapeerRouter) ProcessedQueries() uint64 { return r.processedQueries.Load() }

// DroppedDuplicates returns the count of queries rejected by the query_id deduplication cache.
func (r *UltrapeerRouter) DroppedDuplicates() uint64 { return r.droppedDuplicates.Load() }

// DroppedZeroTTL returns the count of inbound queries dropped because ttl == 0.
func (r *UltrapeerRouter) DroppedZeroTTL() uint64 { return r.droppedZeroTTL.Load() }

// RejectedManifests returns the count of tampered, unsigned, or policy-invalid manifests discarded.
func (r *UltrapeerRouter) RejectedManifests() uint64 { return r.rejectedManifests.Load() }

// HitRate returns the ratio of federated Ultrapeer queries (or Bloom probes when acting purely as a router)
// that returned at least one verified hit, in [0.0, 1.0]. Returns 0.0 if no queries have been observed.
func (r *UltrapeerRouter) HitRate() float64 {
	if r == nil {
		return 0
	}
	if total := r.federatedQueriesTotal.Load(); total > 0 {
		return float64(r.federatedQueriesWithHits.Load()) / float64(total)
	}
	if probes := r.bloomProbesTotal.Load(); probes > 0 {
		return float64(r.bloomProbesMatched.Load()) / float64(probes)
	}
	return 0
}

// RegisteredLeafCount returns the number of active leaf Bloom filters registered for groupID.
func (r *UltrapeerRouter) RegisteredLeafCount(groupID string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.leafBlooms[groupID])
}

// IsGroupFederated reports whether group should use federated Ultrapeer search.
func (r *UltrapeerRouter) IsGroupFederated(ctx context.Context, group *storage.GroupRecord) bool {
	if group == nil {
		return false
	}
	if group.Tier == pbv1.GroupTier_GROUP_TIER_PUBLIC {
		return true
	}
	if r.groupPeers != nil && r.groupPeers.ActiveGroupPeerCount(ctx, group.GroupID) > r.largeGroupPeerThreshold {
		return true
	}
	return false
}

// BuildBloomSummary constructs and signs a BloomFilterSummary for all files currently indexed
// locally in groupID.
func (r *UltrapeerRouter) BuildBloomSummary(ctx context.Context, groupID string) (*pbv1.BloomFilterSummary, error) {
	if groupID == "" {
		return nil, errors.New("build bloom summary: group_id is required")
	}
	if r.host == nil {
		return nil, errors.New("build bloom summary: libp2p host is required")
	}

	files, err := r.repo.ListCatalogFilesByGroup(ctx, groupID)
	if err != nil {
		return nil, fmt.Errorf("build bloom summary %s: %w", groupID, err)
	}

	tokenSet := make(map[string]struct{})
	for _, f := range files {
		for _, tok := range ExtractCatalogTokens("", f.RelativePath, f.FileName, f.MimeType, f.Tags) {
			tokenSet[tok] = struct{}{}
		}
	}

	bf := NewBloomFilterForCount(len(tokenSet))
	tokens := make([]string, 0, len(tokenSet))
	for tok := range tokenSet {
		tokens = append(tokens, tok)
	}
	sort.Strings(tokens)
	bf.AddNormalizedTokens(tokens)

	r.mu.Lock()
	r.generations[groupID]++
	gen := r.generations[groupID]
	r.mu.Unlock()

	summary := &pbv1.BloomFilterSummary{
		GroupId:    groupID,
		PeerId:     r.host.ID().String(),
		Bitset:     append([]byte(nil), bf.Bits...),
		NumBits:    bf.NumBits,
		NumHashes:  bf.NumHashes,
		ItemCount:  bf.ItemCount,
		Generation: gen,
		UpdatedAt:  r.clock().UTC().Unix(),
	}
	if err := r.identity.SignBloomFilterSummary(summary); err != nil {
		return nil, fmt.Errorf("build bloom summary %s: sign: %w", groupID, err)
	}
	return summary, nil
}

// PushBloomSummary builds a signed BloomFilterSummary for groupID and registers it with ultrapeer
// over /peerpolis/search/1.0.0.
func (r *UltrapeerRouter) PushBloomSummary(ctx context.Context, groupID string, ultrapeer peer.ID) error {
	if r.host == nil {
		return errors.New("push bloom summary: libp2p host is not configured")
	}
	if ultrapeer == "" || ultrapeer == r.host.ID() {
		return errors.New("push bloom summary: invalid target ultrapeer")
	}
	group, err := r.repo.GetGroup(ctx, groupID)
	if err != nil {
		return fmt.Errorf("push bloom summary %s: load group: %w", groupID, err)
	}
	summary, err := r.BuildBloomSummary(ctx, groupID)
	if err != nil {
		return err
	}

	pushCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	s, err := r.host.NewStream(pushCtx, ultrapeer, SearchProtocolID)
	if err != nil {
		return fmt.Errorf("push bloom summary %s to %s: open stream: %w", groupID, ultrapeer.String(), err)
	}
	defer func() { _ = s.Close() }()
	_ = s.SetDeadline(time.Now().Add(r.queryTimeout))

	if err := writeSearchFrame(s, group, searchFramePlainBloom, summary); err != nil {
		_ = s.Reset()
		return fmt.Errorf("push bloom summary %s to %s: write: %w", groupID, ultrapeer.String(), err)
	}
	_ = s.CloseWrite()

	reader := bufio.NewReader(s)
	kind, body, err := readRawSearchFrame(reader)
	if err != nil {
		return fmt.Errorf("push bloom summary %s to %s: read ack: %w", groupID, ultrapeer.String(), err)
	}
	if kind != searchFrameAck || len(body) == 0 || body[0] != 0x00 {
		return fmt.Errorf("push bloom summary %s to %s: rejected by ultrapeer", groupID, ultrapeer.String())
	}
	return nil
}

// PushBloomSummaryToAll pushes the local BloomFilterSummary for groupID to all registered Ultrapeers.
func (r *UltrapeerRouter) PushBloomSummaryToAll(ctx context.Context, groupID string) error {
	targets := r.Ultrapeers()
	if len(targets) == 0 {
		return nil
	}
	var errs []error
	for _, up := range targets {
		if err := r.PushBloomSummary(ctx, groupID, up); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// NotifyCatalogUpdated asynchronously pushes a refreshed BloomFilterSummary to connected Ultrapeers
// when a federated group's local catalog changes.
func (r *UltrapeerRouter) NotifyCatalogUpdated(ctx context.Context, groupID string) {
	if r == nil || r.host == nil || groupID == "" {
		return
	}
	r.mu.RLock()
	closed := r.closed
	hasUltrapeers := len(r.ultrapeers) > 0
	r.mu.RUnlock()
	if closed || !hasUltrapeers {
		return
	}

	group, err := r.repo.GetGroup(ctx, groupID)
	if err != nil || !r.IsGroupFederated(ctx, group) {
		return
	}

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		pushCtx, cancel := context.WithTimeout(r.ctx, r.queryTimeout)
		defer cancel()
		if perr := r.PushBloomSummaryToAll(pushCtx, groupID); perr != nil {
			r.logger.Debug("bloom summary refresh failed", "group_id", groupID, "err", perr)
		}
	}()
}

// SearchGroup executes a federated Ultrapeer query for group and returns verified remote SearchHits.
func (r *UltrapeerRouter) SearchGroup(ctx context.Context, group *storage.GroupRecord, req SearchRequest) ([]SearchHit, error) {
	if r == nil || r.host == nil || group == nil {
		return nil, nil
	}
	if !r.IsGroupFederated(ctx, group) {
		return nil, nil
	}

	tokens := NormalizeSearchTokens(req.Query)
	if len(tokens) == 0 {
		return nil, nil
	}

	limit := req.Limit
	if limit <= 0 {
		limit = r.maxResults
	}
	if limit > maxSearchLimit {
		limit = maxSearchLimit
	}

	queryID, err := generateQueryID()
	if err != nil {
		return nil, fmt.Errorf("ultrapeer search %s: generate query_id: %w", group.GroupID, err)
	}
	// Mark query_id seen locally so cyclic graphs never loop back into the origin node.
	r.dedup.MarkSeen(queryID, r.clock())

	q := &pbv1.UltrapeerSearchQuery{
		QueryId:        queryID,
		GroupId:        group.GroupID,
		Query:          strings.TrimSpace(req.Query),
		Tokens:         tokens,
		MimeTypePrefix: strings.TrimSpace(req.MimeTypePrefix),
		Ttl:            r.defaultTTL,
		Limit:          uint32(limit),
		OriginPeerId:   r.host.ID().String(),
		IssuedAt:       r.clock().UTC().Unix(),
	}

	var (
		activeContract *pbv1.GroupContract
		targets        = make(map[peer.ID]uint32) // peerID -> TTL to send
	)
	if c, cerr := r.repo.GetActiveGroupContract(ctx, group.GroupID); cerr == nil {
		activeContract = c
	}

	for _, up := range r.Ultrapeers() {
		if up != r.host.ID() {
			targets[up] = q.Ttl
		}
	}
	if r.isUltrapeer {
		for _, leaf := range r.matchingLeaves(group.GroupID, tokens, "", "") {
			if _, exists := targets[leaf]; !exists {
				targets[leaf] = 1
			}
		}
	}
	if len(targets) == 0 {
		return nil, nil
	}

	r.federatedQueriesTotal.Add(1)

	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	type peerResp struct {
		peerID peer.ID
		resp   *pbv1.UltrapeerSearchResponse
	}
	resCh := make(chan peerResp, len(targets))
	var fanWG sync.WaitGroup
	for targetPeer, hopTTL := range targets {
		fanWG.Add(1)
		go func(pid peer.ID, ttl uint32) {
			defer fanWG.Done()
			subQ := proto.Clone(q).(*pbv1.UltrapeerSearchQuery)
			subQ.Ttl = ttl
			resp, qerr := r.sendQueryWithGroup(queryCtx, group, pid, subQ)
			if qerr != nil {
				r.logger.Debug("ultrapeer query hop failed", "group_id", group.GroupID, "peer_id", pid.String(), "err", qerr)
				return
			}
			resCh <- peerResp{peerID: pid, resp: resp}
		}(targetPeer, hopTTL)
	}
	fanWG.Wait()
	close(resCh)

	seenManifests := make(map[string]struct{})
	var hits []SearchHit
	for pr := range resCh {
		if pr.resp == nil || pr.resp.QueryId != queryID || pr.resp.GroupId != group.GroupID {
			continue
		}
		for i, m := range pr.resp.Manifests {
			if err := r.verifyRemoteManifest(group, activeContract, m); err != nil {
				r.rejectedManifests.Add(1)
				r.logger.Warn("ultrapeer search: rejected invalid manifest",
					"group_id", group.GroupID,
					"peer_id", pr.peerID.String(),
					"err", err,
				)
				continue
			}
			if _, dup := seenManifests[m.ManifestId]; dup {
				continue
			}
			seenManifests[m.ManifestId] = struct{}{}

			sourcePeer := pr.resp.ResponderPeerId
			if i < len(pr.resp.SourcePeerIds) && pr.resp.SourcePeerIds[i] != "" {
				sourcePeer = pr.resp.SourcePeerIds[i]
			}
			if sourcePeer == "" {
				sourcePeer = pr.peerID.String()
			}
			hits = append(hits, manifestToSearchHits(group, m, tokens, q.MimeTypePrefix, sourcePeer)...)
		}
	}
	if len(hits) > 0 {
		r.federatedQueriesWithHits.Add(1)
	}
	return hits, nil
}

// SendRawQuery sends an explicit UltrapeerSearchQuery directly to target over /peerpolis/search/1.0.0.
// Used internally for forwarding and exposed for deterministic protocol-level testing (e.g. TTL=0).
func (r *UltrapeerRouter) SendRawQuery(
	ctx context.Context,
	target peer.ID,
	q *pbv1.UltrapeerSearchQuery,
) (*pbv1.UltrapeerSearchResponse, error) {
	if r.host == nil {
		return nil, errors.New("send raw query: libp2p host is not configured")
	}
	if q == nil || q.GroupId == "" {
		return nil, errors.New("send raw query: query with group_id is required")
	}
	group, err := r.repo.GetGroup(ctx, q.GroupId)
	if err != nil {
		return nil, fmt.Errorf("send raw query %s: load group: %w", q.GroupId, err)
	}
	return r.sendQueryWithGroup(ctx, group, target, q)
}

func (r *UltrapeerRouter) sendQueryWithGroup(
	ctx context.Context,
	group *storage.GroupRecord,
	target peer.ID,
	q *pbv1.UltrapeerSearchQuery,
) (*pbv1.UltrapeerSearchResponse, error) {
	hopCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()

	s, err := r.host.NewStream(hopCtx, target, SearchProtocolID)
	if err != nil {
		return nil, fmt.Errorf("open search stream to %s: %w", target.String(), err)
	}
	defer func() { _ = s.Close() }()
	_ = s.SetDeadline(time.Now().Add(r.queryTimeout))

	if err := writeSearchFrame(s, group, searchFramePlainQuery, q); err != nil {
		_ = s.Reset()
		return nil, fmt.Errorf("write search query to %s: %w", target.String(), err)
	}
	_ = s.CloseWrite()

	reader := bufio.NewReader(s)
	kind, body, err := readSearchFrame(reader, func(gid string) (*storage.GroupRecord, error) {
		if gid == group.GroupID {
			return group, nil
		}
		return r.repo.GetGroup(hopCtx, gid)
	})
	if err != nil {
		return nil, fmt.Errorf("read search response from %s: %w", target.String(), err)
	}
	if kind != searchFramePlainResp {
		return nil, fmt.Errorf("unexpected search response frame kind 0x%02x from %s", kind, target.String())
	}

	var resp pbv1.UltrapeerSearchResponse
	if err := proto.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal search response from %s: %w", target.String(), err)
	}
	return &resp, nil
}

func (r *UltrapeerRouter) handleSearchStream(s network.Stream) {
	defer func() { _ = s.Close() }()

	ctx, cancel := context.WithTimeout(r.ctx, r.queryTimeout*2)
	defer cancel()
	_ = s.SetDeadline(time.Now().Add(r.queryTimeout * 2))

	remotePeer := s.Conn().RemotePeer()
	reader := bufio.NewReader(s)

	var resolvedGroup *storage.GroupRecord
	kind, body, err := readSearchFrame(reader, func(gid string) (*storage.GroupRecord, error) {
		g, gerr := r.repo.GetGroup(ctx, gid)
		if gerr == nil {
			resolvedGroup = g
		}
		return g, gerr
	})
	if err != nil {
		r.logger.Debug("search inbound: read frame failed", "peer_id", remotePeer.String(), "err", err)
		_ = s.Reset()
		return
	}

	switch kind {
	case searchFramePlainBloom:
		r.handleInboundBloom(ctx, s, remotePeer, resolvedGroup, body)
	case searchFramePlainQuery:
		r.handleInboundQuery(ctx, s, remotePeer, resolvedGroup, body)
	default:
		r.logger.Debug("search inbound: unsupported frame kind", "kind", kind, "peer_id", remotePeer.String())
		_ = s.Reset()
	}
}

func (r *UltrapeerRouter) handleInboundBloom(
	ctx context.Context,
	s network.Stream,
	remotePeer peer.ID,
	sealedGroup *storage.GroupRecord,
	body []byte,
) {
	if !r.isUltrapeer {
		_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x01})
		return
	}

	var summary pbv1.BloomFilterSummary
	if err := proto.Unmarshal(body, &summary); err != nil {
		_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x01})
		return
	}
	if summary.GroupId == "" || summary.PeerId != remotePeer.String() {
		_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x01})
		return
	}

	group := sealedGroup
	if group == nil {
		var err error
		group, err = r.repo.GetGroup(ctx, summary.GroupId)
		if err != nil {
			_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x01})
			return
		}
	}
	if group.Tier != pbv1.GroupTier_GROUP_TIER_PUBLIC && sealedGroup == nil {
		// Non-public group summaries MUST arrive encrypted inside EncryptedGroupEnvelope.
		_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x01})
		return
	}

	nodePub, err := extractEd25519PubKeyFromPeerID(remotePeer)
	if err != nil {
		_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x01})
		return
	}
	if err := ppcrypto.VerifyBloomFilterSummary(nodePub, &summary); err != nil {
		r.logger.Warn("search inbound: rejected invalid bloom summary signature",
			"group_id", summary.GroupId,
			"peer_id", remotePeer.String(),
			"err", err,
		)
		_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x01})
		return
	}

	bf, err := BloomFilterFromSummary(&summary)
	if err != nil {
		_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x01})
		return
	}

	now := r.clock()
	r.mu.Lock()
	if r.leafBlooms[summary.GroupId] == nil {
		r.leafBlooms[summary.GroupId] = make(map[peer.ID]*leafBloomEntry)
	}
	if existing, ok := r.leafBlooms[summary.GroupId][remotePeer]; !ok || summary.Generation >= existing.summary.Generation {
		r.leafBlooms[summary.GroupId][remotePeer] = &leafBloomEntry{
			peerID:     remotePeer,
			summary:    proto.Clone(&summary).(*pbv1.BloomFilterSummary),
			filter:     bf,
			receivedAt: now,
		}
	}
	r.mu.Unlock()

	_ = writeRawSearchFrame(s, searchFrameAck, []byte{0x00})
}

func (r *UltrapeerRouter) handleInboundQuery(
	ctx context.Context,
	s network.Stream,
	remotePeer peer.ID,
	sealedGroup *storage.GroupRecord,
	body []byte,
) {
	var q pbv1.UltrapeerSearchQuery
	if err := proto.Unmarshal(body, &q); err != nil {
		_ = s.Reset()
		return
	}
	if q.GroupId == "" || q.QueryId == "" {
		_ = s.Reset()
		return
	}

	group := sealedGroup
	if group == nil {
		var err error
		group, err = r.repo.GetGroup(ctx, q.GroupId)
		if err != nil {
			_ = s.Reset()
			return
		}
	}
	if group.Tier != pbv1.GroupTier_GROUP_TIER_PUBLIC && sealedGroup == nil {
		// Non-public group queries MUST arrive encrypted inside EncryptedGroupEnvelope.
		_ = s.Reset()
		return
	}

	emptyResp := &pbv1.UltrapeerSearchResponse{
		QueryId:         q.QueryId,
		GroupId:         q.GroupId,
		ResponderPeerId: r.host.ID().String(),
	}

	// Enforce TTL=0 drop immediately before any local lookup or forwarding.
	if q.Ttl == 0 {
		r.droppedZeroTTL.Add(1)
		_ = writeSearchFrame(s, group, searchFramePlainResp, emptyResp)
		return
	}
	if q.Ttl > r.maxTTL {
		q.Ttl = r.maxTTL
	}

	// Loop prevention via bounded TTL query_id deduplication cache.
	if r.dedup.MarkSeen(q.QueryId, r.clock()) {
		r.droppedDuplicates.Add(1)
		_ = writeSearchFrame(s, group, searchFramePlainResp, emptyResp)
		return
	}

	r.processedQueries.Add(1)

	tokens := q.Tokens
	if len(tokens) == 0 {
		tokens = NormalizeSearchTokens(q.Query)
	}
	if len(tokens) == 0 {
		_ = writeSearchFrame(s, group, searchFramePlainResp, emptyResp)
		return
	}

	limit := int(q.Limit)
	if limit <= 0 || limit > r.maxResults {
		limit = r.maxResults
	}

	var activeContract *pbv1.GroupContract
	if c, cerr := r.repo.GetActiveGroupContract(ctx, group.GroupID); cerr == nil {
		activeContract = c
	}

	seenManifests := make(map[string]struct{})
	var (
		manifests     []*pbv1.ContentManifest
		sourcePeerIDs []string
	)
	addVerified := func(m *pbv1.ContentManifest, srcPeer string) {
		if len(manifests) >= limit {
			return
		}
		if err := r.verifyRemoteManifest(group, activeContract, m); err != nil {
			r.rejectedManifests.Add(1)
			r.logger.Warn("search inbound: discarded invalid manifest",
				"group_id", group.GroupID,
				"source_peer", srcPeer,
				"err", err,
			)
			return
		}
		if _, dup := seenManifests[m.ManifestId]; dup {
			return
		}
		seenManifests[m.ManifestId] = struct{}{}
		manifests = append(manifests, m)
		sourcePeerIDs = append(sourcePeerIDs, srcPeer)
	}

	// 1. Query local FTS5 catalog and collect verified signed ContentManifest stubs.
	localManifests, lerr := r.queryLocalManifests(ctx, group.GroupID, q.Query, tokens, q.MimeTypePrefix, limit)
	if lerr != nil {
		r.logger.Debug("search inbound: local FTS lookup failed", "group_id", group.GroupID, "err", lerr)
	} else {
		selfID := r.host.ID().String()
		for _, m := range localManifests {
			addVerified(m, selfID)
		}
	}

	// 2. If Ultrapeer, query matching leaf peers (Bloom filter hit) and forward to neighbor Ultrapeers (TTL - 1).
	if r.isUltrapeer && len(manifests) < limit {
		originPeer := peer.ID("")
		if q.OriginPeerId != "" {
			if decoded, derr := peer.Decode(q.OriginPeerId); derr == nil {
				originPeer = decoded
			}
		}

		forwardTargets := make(map[peer.ID]uint32)
		for _, leaf := range r.matchingLeaves(group.GroupID, tokens, remotePeer, originPeer) {
			forwardTargets[leaf] = 1
		}
		if q.Ttl > 1 {
			nextTTL := q.Ttl - 1
			for _, neighbor := range r.Ultrapeers() {
				if neighbor == r.host.ID() || neighbor == remotePeer || neighbor == originPeer {
					continue
				}
				forwardTargets[neighbor] = nextTTL
			}
		}

		if len(forwardTargets) > 0 {
			type hopResult struct {
				peerID peer.ID
				resp   *pbv1.UltrapeerSearchResponse
			}
			hopCh := make(chan hopResult, len(forwardTargets))
			var hopWG sync.WaitGroup
			for targetPeer, hopTTL := range forwardTargets {
				hopWG.Add(1)
				go func(pid peer.ID, ttl uint32) {
					defer hopWG.Done()
					fwd := proto.Clone(&q).(*pbv1.UltrapeerSearchQuery)
					fwd.Ttl = ttl
					resp, ferr := r.sendQueryWithGroup(ctx, group, pid, fwd)
					if ferr != nil {
						r.logger.Debug("search forward hop failed", "group_id", group.GroupID, "peer_id", pid.String(), "err", ferr)
						return
					}
					hopCh <- hopResult{peerID: pid, resp: resp}
				}(targetPeer, hopTTL)
			}
			hopWG.Wait()
			close(hopCh)

			for hr := range hopCh {
				if hr.resp == nil || hr.resp.QueryId != q.QueryId || hr.resp.GroupId != q.GroupId {
					continue
				}
				for i, m := range hr.resp.Manifests {
					src := hr.resp.ResponderPeerId
					if i < len(hr.resp.SourcePeerIds) && hr.resp.SourcePeerIds[i] != "" {
						src = hr.resp.SourcePeerIds[i]
					}
					if src == "" {
						src = hr.peerID.String()
					}
					addVerified(m, src)
				}
			}
		}
	}

	resp := &pbv1.UltrapeerSearchResponse{
		QueryId:         q.QueryId,
		GroupId:         q.GroupId,
		Manifests:       manifests,
		ResponderPeerId: r.host.ID().String(),
		SourcePeerIds:   sourcePeerIDs,
	}
	_ = writeSearchFrame(s, group, searchFramePlainResp, resp)
}

func (r *UltrapeerRouter) queryLocalManifests(
	ctx context.Context,
	groupID string,
	rawQuery string,
	tokens []string,
	mimePrefix string,
	limit int,
) ([]*pbv1.ContentManifest, error) {
	queryStr := strings.TrimSpace(rawQuery)
	if queryStr == "" {
		queryStr = strings.Join(tokens, " ")
	}
	matchExpr := BuildFTS5MatchQuery(queryStr)
	if matchExpr == "" {
		return nil, nil
	}

	records, err := r.repo.SearchFilesFTS(ctx, matchExpr, []string{groupID}, strings.TrimSpace(mimePrefix), limit*4, 0)
	if err != nil {
		return nil, err
	}

	seen := make(map[string]struct{})
	var out []*pbv1.ContentManifest
	for _, rec := range records {
		if len(out) >= limit {
			break
		}
		if _, dup := seen[rec.ManifestID]; dup {
			continue
		}
		seen[rec.ManifestID] = struct{}{}

		manifest, merr := r.repo.GetManifestByID(ctx, groupID, rec.ManifestID)
		if merr != nil {
			continue
		}
		out = append(out, manifest)
	}
	return out, nil
}

func (r *UltrapeerRouter) matchingLeaves(groupID string, tokens []string, excludePeer, originPeer peer.ID) []peer.ID {
	now := r.clock()
	r.mu.RLock()
	leaves := r.leafBlooms[groupID]
	var matched []peer.ID
	for pid, entry := range leaves {
		if pid == r.host.ID() || pid == excludePeer || pid == originPeer {
			continue
		}
		if r.leafSummaryTTL > 0 && now.Sub(entry.receivedAt) > r.leafSummaryTTL {
			continue
		}
		r.bloomProbesTotal.Add(1)
		if entry.filter.ContainsAll(tokens) {
			r.bloomProbesMatched.Add(1)
			matched = append(matched, pid)
		}
	}
	r.mu.RUnlock()
	sort.Slice(matched, func(i, j int) bool { return matched[i] < matched[j] })
	return matched
}

func (r *UltrapeerRouter) pruneExpiredLeaves() {
	if r.leafSummaryTTL <= 0 {
		return
	}
	now := r.clock()
	r.mu.Lock()
	defer r.mu.Unlock()
	for gid, leaves := range r.leafBlooms {
		for pid, entry := range leaves {
			if now.Sub(entry.receivedAt) > r.leafSummaryTTL {
				delete(leaves, pid)
			}
		}
		if len(leaves) == 0 {
			delete(r.leafBlooms, gid)
		}
	}
}

func (r *UltrapeerRouter) verifyRemoteManifest(
	group *storage.GroupRecord,
	activeContract *pbv1.GroupContract,
	m *pbv1.ContentManifest,
) error {
	if m == nil {
		return errors.New("nil manifest")
	}
	if err := ppcrypto.VerifyContentManifest(m); err != nil {
		return err
	}
	if len(m.InfoHashV2) != sha256.Size {
		return fmt.Errorf("invalid info_hash_v2 length %d", len(m.InfoHashV2))
	}
	if m.SwarmVisibility != pbv1.SwarmVisibility_SWARM_VISIBILITY_UNSPECIFIED {
		if err := contract.ValidateSwarmVisibility(group.Tier, activeContract, m.SwarmVisibility); err != nil {
			return err
		}
	}
	return nil
}

func manifestToSearchHits(
	group *storage.GroupRecord,
	m *pbv1.ContentManifest,
	queryTokens []string,
	mimePrefix string,
	sourcePeerID string,
) []SearchHit {
	ownerUserID, err := ppcrypto.DeriveUserID(ed25519.PublicKey(m.OwnerUserKey))
	if err != nil {
		return nil
	}
	prefix := strings.ToLower(strings.TrimSpace(mimePrefix))
	var hits []SearchHit
	for _, f := range m.Files {
		if prefix != "" && !strings.HasPrefix(strings.ToLower(f.MimeType), prefix) {
			continue
		}
		fileName := path.Base(f.RelativePath)
		fileTokens := ExtractCatalogTokens(m.Title, f.RelativePath, fileName, f.MimeType, f.Tags)
		if !tokensMatchAll(fileTokens, queryTokens) {
			continue
		}
		hits = append(hits, SearchHit{
			GroupID:         group.GroupID,
			GroupName:       group.Name,
			ManifestID:      m.ManifestId,
			OwnerUserID:     ownerUserID,
			InfoHashV2:      append([]byte(nil), m.InfoHashV2...),
			InfoHashV1:      append([]byte(nil), m.InfoHashV1...),
			SwarmVisibility: m.SwarmVisibility,
			PiecesRoot:      append([]byte(nil), f.PiecesRoot...),
			RelativePath:    f.RelativePath,
			FileName:        fileName,
			SizeBytes:       f.SizeBytes,
			MimeType:        f.MimeType,
			Tags:            cloneTags(f.Tags),
			CreatedAt:       m.CreatedAt,
			Rank:            0,
			Remote:          true,
			SourcePeerID:    sourcePeerID,
		})
	}
	return hits
}

func tokensMatchAll(haystackTokens []string, queryTokens []string) bool {
	if len(queryTokens) == 0 {
		return false
	}
	for _, qt := range queryTokens {
		found := false
		for _, ht := range haystackTokens {
			if ht == qt || strings.HasPrefix(ht, qt) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func writeSearchFrame(w io.Writer, group *storage.GroupRecord, kind byte, msg proto.Message) error {
	body, err := ppcrypto.MarshalDeterministic(msg)
	if err != nil {
		return fmt.Errorf("marshal search frame: %w", err)
	}
	if group != nil && group.Tier != pbv1.GroupTier_GROUP_TIER_PUBLIC && len(group.GroupSecret) == ppcrypto.GroupSecretSize {
		plaintext := make([]byte, 1+len(body))
		plaintext[0] = kind
		copy(plaintext[1:], body)
		env, err := ppcrypto.SealGroupEnvelope(group.GroupID, group.KeyEpoch, group.GroupSecret, plaintext)
		if err != nil {
			return fmt.Errorf("seal search frame: %w", err)
		}
		envBytes, err := ppcrypto.MarshalDeterministic(env)
		if err != nil {
			return fmt.Errorf("marshal sealed search frame: %w", err)
		}
		return writeRawSearchFrame(w, searchFrameSealed, envBytes)
	}
	return writeRawSearchFrame(w, kind, body)
}

func writeRawSearchFrame(w io.Writer, kind byte, payload []byte) error {
	if len(payload) > maxSearchFrameBytes {
		return fmt.Errorf("search frame too large: %d bytes", len(payload))
	}
	if _, err := w.Write([]byte{kind}); err != nil {
		return fmt.Errorf("write search frame kind: %w", err)
	}
	var lenBuf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(lenBuf[:], uint64(len(payload)))
	if _, err := w.Write(lenBuf[:n]); err != nil {
		return fmt.Errorf("write search frame length: %w", err)
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return fmt.Errorf("write search frame body: %w", err)
		}
	}
	return nil
}

func readRawSearchFrame(r *bufio.Reader) (byte, []byte, error) {
	kind, err := r.ReadByte()
	if err != nil {
		return 0, nil, fmt.Errorf("read search frame kind: %w", err)
	}
	length, err := binary.ReadUvarint(r)
	if err != nil {
		return 0, nil, fmt.Errorf("read search frame length: %w", err)
	}
	if length > maxSearchFrameBytes {
		return 0, nil, fmt.Errorf("search frame too large: %d bytes", length)
	}
	buf := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, buf); err != nil {
			return 0, nil, fmt.Errorf("read search frame body: %w", err)
		}
	}
	return kind, buf, nil
}

func readSearchFrame(r *bufio.Reader, loadGroup func(string) (*storage.GroupRecord, error)) (byte, []byte, error) {
	kind, body, err := readRawSearchFrame(r)
	if err != nil {
		return 0, nil, err
	}
	if kind != searchFrameSealed {
		return kind, body, nil
	}
	var env pbv1.EncryptedGroupEnvelope
	if err := proto.Unmarshal(body, &env); err != nil {
		return 0, nil, fmt.Errorf("unmarshal sealed search envelope: %w", err)
	}
	group, err := loadGroup(env.GroupId)
	if err != nil {
		return 0, nil, fmt.Errorf("load group for sealed search %s: %w", env.GroupId, err)
	}
	if env.KeyEpoch != group.KeyEpoch {
		return 0, nil, fmt.Errorf("sealed search key_epoch mismatch (got %d, want %d)", env.KeyEpoch, group.KeyEpoch)
	}
	plaintext, err := ppcrypto.OpenGroupEnvelope(&env, group.GroupSecret)
	if err != nil {
		return 0, nil, fmt.Errorf("decrypt sealed search envelope: %w", err)
	}
	if len(plaintext) == 0 {
		return 0, nil, errors.New("empty decrypted search frame")
	}
	return plaintext[0], plaintext[1:], nil
}

func extractEd25519PubKeyFromPeerID(pid peer.ID) (ed25519.PublicKey, error) {
	pub, err := pid.ExtractPublicKey()
	if err != nil {
		return nil, fmt.Errorf("extract pubkey from peer_id: %w", err)
	}
	if pub.Type() != libp2pcrypto.Ed25519 {
		return nil, fmt.Errorf("unsupported peer key type %s", pub.Type().String())
	}
	raw, err := pub.Raw()
	if err != nil {
		return nil, fmt.Errorf("raw ed25519 pubkey: %w", err)
	}
	if len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid ed25519 pubkey length %d", len(raw))
	}
	return ed25519.PublicKey(raw), nil
}

func generateQueryID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
