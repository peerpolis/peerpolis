package data

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	infohash_v2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/peerpolis/peerpolis/internal/library"
)

const (
	defaultLibrarySeedMaxActive     = 32
	defaultLibrarySeedFlushInterval = 60 * time.Second
)

// librarySeedLinkStore is the library-service seam used by the external
// library seed reconciler. It is optional so pre-M44 unit fakes keep working.
type librarySeedLinkStore interface {
	ListActiveSeedLinks(ctx context.Context) ([]library.SeedLink, error)
	AddSeedLinkProgress(ctx context.Context, infoHash string, uploadedDelta, seedSecondsDelta, lastSeededAt int64) error
}

type librarySeedMount struct {
	hash       string
	aliases    []string
	torrent    *torrent.Torrent
	storage    *libraryBackedSeedStorage
	links      []library.SeedLink
	signature  string
	downloaded int64

	persistedUploaded int64
	persistedSeconds  int64
	pendingUploaded   int64
	pendingSeconds    int64
	lastUploadedSeen  int64
	lastTick          time.Time
	secondCarry       time.Duration
	completeForGoal   bool
	paused            bool
	pauseReason       string
}

type librarySeedGroup struct {
	hash              string
	links             []library.SeedLink
	mappings          []librarySeedFile
	persistedUploaded int64
	persistedSeconds  int64
	lastSeededAt      int64
	downloaded        int64
}

func (g *librarySeedGroup) signature() string {
	var b strings.Builder
	for _, l := range g.links {
		b.WriteString(l.LinkID)
		b.WriteByte('|')
		b.WriteString(l.ContentID)
		b.WriteByte('|')
		b.WriteString(l.InfoHash)
		b.WriteByte('|')
		b.WriteString(fmt.Sprintf("%d|%s|%d|%s|%t;", l.FileIndex, l.TorrentRelPath, l.FileSize, l.AbsPath, l.Enabled))
	}
	return b.String()
}

func (e *SwarmEngine) librarySeedStore() librarySeedLinkStore {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	lib := e.library
	e.mu.RUnlock()
	if lib == nil {
		return nil
	}
	store, _ := lib.(librarySeedLinkStore)
	return store
}

// SetLibrarySeedMaxActive configures the maximum number of external/debrid/
// archive library seed torrents mounted concurrently on publicClient.
func (e *SwarmEngine) SetLibrarySeedMaxActive(maxActive int) {
	if e == nil {
		return
	}
	if maxActive <= 0 {
		maxActive = defaultLibrarySeedMaxActive
	}
	e.librarySeedMu.Lock()
	e.librarySeedMaxActive = maxActive
	e.librarySeedMu.Unlock()
}

// SetLibrarySeedFlushInterval configures how often accumulated upload bytes and
// seeding seconds flush to library_seed_links.
func (e *SwarmEngine) SetLibrarySeedFlushInterval(interval time.Duration) {
	if e == nil {
		return
	}
	if interval <= 0 {
		interval = defaultLibrarySeedFlushInterval
	}
	e.librarySeedMu.Lock()
	e.librarySeedFlushInterval = interval
	e.librarySeedMu.Unlock()
}

// LibrarySeedActive reports whether the given info hash is currently mounted on
// publicClient as an active (not goal-paused) library seeder.
func (e *SwarmEngine) LibrarySeedActive(infoHash string) bool {
	if e == nil {
		return false
	}
	h := strings.ToLower(strings.TrimSpace(infoHash))
	if h == "" {
		return false
	}
	e.librarySeedMu.Lock()
	defer e.librarySeedMu.Unlock()
	for _, m := range e.librarySeedMounts {
		if m == nil {
			continue
		}
		if m.hash == h || hashInAliases(h, m.aliases) {
			return !m.paused
		}
	}
	return false
}

// IsLibrarySeedActive is an alias for LibrarySeedActive used by node wiring.
func (e *SwarmEngine) IsLibrarySeedActive(infoHash string) bool {
	return e.LibrarySeedActive(infoHash)
}

// LibrarySeedMountCount reports the number of mounted library seed torrents.
func (e *SwarmEngine) LibrarySeedMountCount() int {
	if e == nil {
		return 0
	}
	e.librarySeedMu.Lock()
	defer e.librarySeedMu.Unlock()
	return len(e.librarySeedMounts)
}

func hashInAliases(h string, aliases []string) bool {
	for _, a := range aliases {
		if strings.EqualFold(a, h) {
			return true
		}
	}
	return false
}

// ReconcileLibraryExternalSeeds mounts every enabled library_seed_links group
// whose canonical library files are present and not already being streamed,
// bounded by the configured active seed cap. Missing files, missing metainfo,
// and streaming conflicts are skipped safely.
func (e *SwarmEngine) ReconcileLibraryExternalSeeds(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		return nil
	}
	store := e.librarySeedStore()
	if store == nil {
		return nil
	}
	links, err := store.ListActiveSeedLinks(ctx)
	if err != nil {
		return err
	}
	groups := groupLibrarySeedLinks(links)

	e.librarySeedMu.Lock()
	defer e.librarySeedMu.Unlock()

	e.mu.RLock()
	closed = e.closed
	e.mu.RUnlock()
	if closed {
		return nil
	}

	pruned := make(map[string]*librarySeedGroup, len(groups))
	for hash, g := range groups {
		if len(g.links) == 0 {
			continue
		}
		pruned[hash] = g
	}

	// Build the priority list, skipping hashes currently streaming through the
	// ephemeral external/debrid swarm cache.
	type candidate struct {
		hash         string
		unfulfilled  bool
		lastSeededAt int64
		order        int
	}
	var candidates []candidate
	i := 0
	for hash, g := range pruned {
		e.mu.RLock()
		conflict := e.librarySeedConflictLocked(hash)
		e.mu.RUnlock()
		if conflict {
			continue
		}
		fulfilled := e.librarySeedGoalMet(g.persistedUploaded, g.persistedSeconds, g.downloaded)
		candidates = append(candidates, candidate{
			hash:         hash,
			unfulfilled:  !fulfilled,
			lastSeededAt: g.lastSeededAt,
			order:        i,
		})
		i++
	}
	sort.SliceStable(candidates, func(a, b int) bool {
		if candidates[a].unfulfilled != candidates[b].unfulfilled {
			return candidates[a].unfulfilled
		}
		if candidates[a].lastSeededAt != candidates[b].lastSeededAt {
			return candidates[a].lastSeededAt < candidates[b].lastSeededAt
		}
		return candidates[a].hash < candidates[b].hash
	})
	capN := e.librarySeedMaxActive
	if capN <= 0 {
		capN = defaultLibrarySeedMaxActive
	}
	if len(candidates) > capN {
		candidates = candidates[:capN]
	}
	selected := make(map[string]struct{}, len(candidates))
	for _, c := range candidates {
		selected[c.hash] = struct{}{}
	}

	var errs []error
	now := e.clock()
	for hash, m := range e.librarySeedMounts {
		g, want := pruned[hash]
		if m == nil {
			delete(e.librarySeedMounts, hash)
			continue
		}
		_, keep := selected[hash]
		if keep && want && g != nil && m.signature == g.signature() {
			m.links = g.links
			continue
		}
		if ferr := e.flushLibrarySeedMountLocked(ctx, m, store, now); ferr != nil {
			errs = append(errs, ferr)
		}
		e.dropLibrarySeedMountLocked(m)
		delete(e.librarySeedMounts, hash)
	}

	for _, c := range candidates {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		if _, exists := e.librarySeedMounts[c.hash]; exists {
			continue
		}
		g := pruned[c.hash]
		m, merr := e.mountLibrarySeedLocked(ctx, g)
		if merr != nil {
			if e.logger != nil {
				e.logger.Debug("library seed mount skipped", "info_hash", c.hash, "err", merr)
			}
			continue
		}
		if m == nil {
			continue
		}
		e.librarySeedMounts[c.hash] = m
		e.evaluateLibrarySeedMountGoalLocked(m, now)
	}
	return errors.Join(errs...)
}

func groupLibrarySeedLinks(links []library.SeedLink) map[string]*librarySeedGroup {
	groups := make(map[string]*librarySeedGroup)
	sort.SliceStable(links, func(i, j int) bool {
		if links[i].InfoHash != links[j].InfoHash {
			return links[i].InfoHash < links[j].InfoHash
		}
		if links[i].FileIndex != links[j].FileIndex {
			return links[i].FileIndex < links[j].FileIndex
		}
		if links[i].ContentID != links[j].ContentID {
			return links[i].ContentID < links[j].ContentID
		}
		return links[i].LinkID < links[j].LinkID
	})
	seen := make(map[string]struct{})
	for _, l := range links {
		if !l.Enabled {
			continue
		}
		hash := strings.ToLower(strings.TrimSpace(l.InfoHash))
		if len(hash) != 40 && len(hash) != 64 {
			continue
		}
		if _, err := hex.DecodeString(hash); err != nil {
			continue
		}
		rel, err := normalizeTorrentRelPOSIX(l.TorrentRelPath)
		if err != nil || l.FileSize <= 0 || strings.TrimSpace(l.AbsPath) == "" {
			continue
		}
		st, err := os.Stat(l.AbsPath)
		if err != nil || !st.Mode().IsRegular() || st.Size() != l.FileSize {
			continue
		}
		l.InfoHash = hash
		l.TorrentRelPath = rel
		key := fmt.Sprintf("%s|%s|%d", l.ContentID, hash, l.FileIndex)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		g := groups[hash]
		if g == nil {
			g = &librarySeedGroup{hash: hash}
			groups[hash] = g
		}
		g.links = append(g.links, l)
		g.mappings = append(g.mappings, librarySeedFile{
			FileIndex:      l.FileIndex,
			TorrentRelPath: rel,
			AbsPath:        l.AbsPath,
			Size:           l.FileSize,
		})
		if l.UploadedBytes > 0 {
			g.persistedUploaded += l.UploadedBytes
		}
		if l.SeedSeconds > g.persistedSeconds {
			g.persistedSeconds = l.SeedSeconds
		}
		if l.LastSeededAt > g.lastSeededAt {
			g.lastSeededAt = l.LastSeededAt
		}
		g.downloaded += l.FileSize
	}
	return groups
}

func (e *SwarmEngine) mountLibrarySeedLocked(ctx context.Context, g *librarySeedGroup) (*librarySeedMount, error) {
	if g == nil || len(g.mappings) == 0 {
		return nil, nil
	}
	mi, ok := e.loadLibrarySeedMetaInfo(g.hash)
	if !ok || mi == nil {
		if e.logger != nil {
			e.logger.Debug("library seed mount skipped: verified metainfo unavailable", "info_hash", g.hash)
		}
		return nil, nil
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return nil, fmt.Errorf("library seed: unmarshal info: %w", err)
	}
	if info.PieceLength <= 0 || info.NumPieces() <= 0 {
		return nil, errors.New("library seed: invalid metainfo piece layout")
	}
	store := newLibraryBackedSeedStorage(g.mappings)
	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("library seed: torrent spec: %w", err)
	}
	spec.Storage = store
	spec.DisallowDataDownload = true
	spec.DisallowDataUpload = false // reciprocal seeding invariant; SeedGoalPolicy may pause explicitly
	spec.DeferStorageOpen = false

	t, isNew, err := e.publicClient.AddTorrentSpec(spec)
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("library seed: add torrent: %w", err)
	}
	if !isNew {
		// Another owner (for example a group share or active stream) already holds
		// this torrent on publicClient. Never steal or double-manage it.
		_ = store.Close()
		return nil, nil
	}
	cleanup := true
	defer func() {
		if cleanup {
			t.Drop()
			_ = store.Close()
		}
	}()
	select {
	case <-t.GotInfo():
	case <-t.Closed():
		return nil, errors.New("library seed: torrent closed before info")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if t.Info() == nil {
		return nil, errors.New("library seed: torrent info unavailable")
	}
	t.DisallowDataDownload()
	t.AllowDataUpload()

	held := store.heldPieces()
	if len(held) == 0 {
		return nil, nil
	}
	completeHeld := 0
	for _, pi := range held {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := t.Piece(pi).VerifyDataContext(ctx); err != nil {
			if e.logger != nil {
				e.logger.Debug("library seed piece verification failed",
					"info_hash", g.hash, "piece", pi, "err", err)
			}
			continue
		}
		if t.PieceState(pi).Complete {
			completeHeld++
		}
	}
	if completeHeld == 0 {
		return nil, nil
	}
	_, aliases := canonicalExternalHashes(t)
	cleanup = false
	now := e.clock()
	return &librarySeedMount{
		hash:              g.hash,
		aliases:           aliases,
		torrent:           t,
		storage:           store,
		links:             append([]library.SeedLink(nil), g.links...),
		signature:         g.signature(),
		downloaded:        g.downloaded,
		persistedUploaded: g.persistedUploaded,
		persistedSeconds:  g.persistedSeconds,
		lastTick:          now,
		completeForGoal:   completeHeld == len(held),
	}, nil
}

func (e *SwarmEngine) dropLibrarySeedMountLocked(m *librarySeedMount) {
	if m == nil {
		return
	}
	if m.torrent != nil {
		select {
		case <-m.torrent.Closed():
		default:
			m.torrent.Drop()
		}
	}
	if m.storage != nil {
		_ = m.storage.Close()
	}
}

func torrentUploadedBytes(t *torrent.Torrent) int64 {
	if t == nil {
		return 0
	}
	ts := t.Stats()
	return max(ts.BytesWrittenData.Int64(), 0)
}

func (e *SwarmEngine) flushLibrarySeedMountLocked(ctx context.Context, m *librarySeedMount, store librarySeedLinkStore, now time.Time) error {
	if m == nil || store == nil || m.torrent == nil {
		return nil
	}
	cur := torrentUploadedBytes(m.torrent)
	if cur > m.lastUploadedSeen {
		m.pendingUploaded += cur - m.lastUploadedSeen
		m.lastUploadedSeen = cur
	}
	e.accrueLibrarySeedSecondsLocked(m, now)
	if m.pendingUploaded == 0 && m.pendingSeconds == 0 {
		return nil
	}
	if err := store.AddSeedLinkProgress(ctx, m.hash, m.pendingUploaded, m.pendingSeconds, now.Unix()); err != nil {
		return err
	}
	m.persistedUploaded += m.pendingUploaded
	m.persistedSeconds += m.pendingSeconds
	m.pendingUploaded = 0
	m.pendingSeconds = 0
	return nil
}

func (e *SwarmEngine) accrueLibrarySeedSecondsLocked(m *librarySeedMount, now time.Time) {
	if m == nil {
		return
	}
	if m.lastTick.IsZero() {
		m.lastTick = now
		return
	}
	delta := now.Sub(m.lastTick)
	if delta < 0 {
		delta = 0
	}
	m.lastTick = now
	if m.paused || !m.completeForGoal {
		m.secondCarry = 0
		return
	}
	m.secondCarry += delta
	if m.secondCarry >= time.Second {
		secs := int64(m.secondCarry / time.Second)
		m.pendingSeconds += secs
		m.secondCarry -= time.Duration(secs) * time.Second
	}
}

// FlushLibrarySeedCounters flushes session upload bytes and seeding seconds for
// every mounted library seed torrent to library_seed_links.
func (e *SwarmEngine) FlushLibrarySeedCounters(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	store := e.librarySeedStore()
	if store == nil {
		return nil
	}
	now := e.clock()
	e.librarySeedMu.Lock()
	defer e.librarySeedMu.Unlock()
	var errs []error
	for _, m := range e.librarySeedMounts {
		if err := e.flushLibrarySeedMountLocked(ctx, m, store, now); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (e *SwarmEngine) maybeFlushLibrarySeedCounters(ctx context.Context) {
	if e == nil {
		return
	}
	store := e.librarySeedStore()
	if store == nil {
		return
	}
	now := e.clock()
	e.librarySeedMu.Lock()
	defer e.librarySeedMu.Unlock()
	interval := e.librarySeedFlushInterval
	if interval <= 0 {
		interval = defaultLibrarySeedFlushInterval
	}
	if !e.librarySeedLastFlush.IsZero() && now.Sub(e.librarySeedLastFlush) < interval {
		return
	}
	e.librarySeedLastFlush = now
	for _, m := range e.librarySeedMounts {
		if err := e.flushLibrarySeedMountLocked(ctx, m, store, now); err != nil && e.logger != nil {
			e.logger.Debug("library seed counter flush failed", "info_hash", m.hash, "err", err)
		}
	}
}

func (e *SwarmEngine) evaluateLibrarySeedGoals() {
	if e == nil {
		return
	}
	now := e.clock()
	e.librarySeedMu.Lock()
	defer e.librarySeedMu.Unlock()
	for _, m := range e.librarySeedMounts {
		if m == nil || m.torrent == nil {
			continue
		}
		cur := torrentUploadedBytes(m.torrent)
		if cur > m.lastUploadedSeen {
			m.pendingUploaded += cur - m.lastUploadedSeen
			m.lastUploadedSeen = cur
		}
		e.accrueLibrarySeedSecondsLocked(m, now)
		e.evaluateLibrarySeedMountGoalLocked(m, now)
	}
}

func (e *SwarmEngine) librarySeedGoalMet(persistedUploaded, persistedSeconds, downloaded int64) bool {
	goal := e.SeedGoalPolicy()
	if !goal.Enabled {
		return false
	}
	return goal.met(persistedUploaded, downloaded, persistedSeconds)
}

func (e *SwarmEngine) evaluateLibrarySeedMountGoalLocked(m *librarySeedMount, now time.Time) {
	if m == nil || m.torrent == nil {
		return
	}
	goal := e.SeedGoalPolicy()
	uploaded := m.persistedUploaded + m.pendingUploaded
	seconds := m.persistedSeconds + m.pendingSeconds
	if !goal.Enabled {
		if m.paused {
			m.paused = false
			m.pauseReason = ""
			m.torrent.AllowDataUpload()
		}
		return
	}
	if m.paused {
		if !goal.met(uploaded, m.downloaded, seconds) {
			m.paused = false
			m.pauseReason = ""
			m.torrent.AllowDataUpload()
			if e.logger != nil {
				e.logger.Info("library seed goal raised; seeding resumed", "info_hash", m.hash)
			}
		}
		return
	}
	if !m.completeForGoal {
		return
	}
	if !goal.met(uploaded, m.downloaded, seconds) {
		return
	}
	m.paused = true
	m.pauseReason = seedGoalPauseReason(goal, uploaded, m.downloaded, seconds)
	m.torrent.DisallowDataUpload()
	if e.seedGoalHits != nil {
		e.seedGoalHits.Add(1)
	}
	if e.logger != nil {
		e.logger.Info("library seed goal reached; upload paused without dropping torrent",
			"info_hash", m.hash, "pause_reason", m.pauseReason)
	}
}

// suspendLibrarySeedMount flushes counters and drops any mounted library seed
// torrent matching one of hashes, so ephemeral external/debrid streaming can own
// the publicClient torrent. Reconcile mounts it again after streaming ends.
func (e *SwarmEngine) suspendLibrarySeedMount(ctx context.Context, hashes ...string) {
	if e == nil {
		return
	}
	store := e.librarySeedStore()
	if ctx == nil {
		ctx = context.Background()
	}
	e.librarySeedMu.Lock()
	defer e.librarySeedMu.Unlock()
	now := e.clock()
	for hash, m := range e.librarySeedMounts {
		if m == nil {
			delete(e.librarySeedMounts, hash)
			continue
		}
		match := false
		for _, raw := range hashes {
			h := strings.ToLower(strings.TrimSpace(raw))
			if h == "" {
				continue
			}
			if h == m.hash || hashInAliases(h, m.aliases) {
				match = true
				break
			}
		}
		if !match {
			continue
		}
		if store != nil {
			_ = e.flushLibrarySeedMountLocked(ctx, m, store, now)
		}
		e.dropLibrarySeedMountLocked(m)
		delete(e.librarySeedMounts, hash)
	}
}

func (e *SwarmEngine) closeLibrarySeeds(ctx context.Context) {
	if e == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	store := e.librarySeedStore()
	e.librarySeedMu.Lock()
	defer e.librarySeedMu.Unlock()
	now := e.clock()
	for hash, m := range e.librarySeedMounts {
		if m == nil {
			delete(e.librarySeedMounts, hash)
			continue
		}
		if store != nil {
			if err := e.flushLibrarySeedMountLocked(ctx, m, store, now); err != nil && e.logger != nil {
				e.logger.Debug("library seed shutdown flush failed", "info_hash", hash, "err", err)
			}
		}
		e.dropLibrarySeedMountLocked(m)
		delete(e.librarySeedMounts, hash)
	}
}

func (e *SwarmEngine) triggerLibrarySeedReconcile() {
	if e == nil {
		return
	}
	e.mu.RLock()
	closed := e.closed || (e.rootCtx != nil && e.rootCtx.Err() != nil)
	if !closed {
		e.librarySeedWG.Add(1)
	}
	e.mu.RUnlock()
	if closed {
		return
	}
	go func() {
		defer e.librarySeedWG.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := e.ReconcileLibraryExternalSeeds(ctx); err != nil && !errors.Is(err, context.Canceled) {
			if e.logger != nil {
				e.logger.Debug("library seed reconcile failed", "err", err)
			}
		}
	}()
}

func (e *SwarmEngine) librarySeedConflictLocked(hash string) bool {
	h := strings.ToLower(strings.TrimSpace(hash))
	if h == "" {
		return false
	}
	if es := e.lookupExternalSwarmByHashLocked(h); es != nil {
		return true
	}
	for key, swarm := range e.debridSwarms {
		if swarm == nil {
			continue
		}
		if strings.EqualFold(key, h) {
			return true
		}
		swarm.mu.RLock()
		_, matched := swarm.keys[h]
		swarm.mu.RUnlock()
		if matched {
			return true
		}
	}
	return false
}

func (e *SwarmEngine) lookupExternalSwarmByHashLocked(hash string) *externalSwarm {
	if e == nil {
		return nil
	}
	h := strings.ToLower(strings.TrimSpace(hash))
	if h == "" {
		return nil
	}
	if canon, ok := e.externalAliases[h]; ok {
		if es := e.externalSwarms[canon]; es != nil {
			return es
		}
	}
	if es := e.externalSwarms[h]; es != nil {
		return es
	}
	for _, es := range e.externalSwarms {
		if es == nil {
			continue
		}
		if strings.EqualFold(es.canonicalHash, h) || hashInAliases(h, es.aliases) {
			return es
		}
	}
	return nil
}

func (e *SwarmEngine) loadLibrarySeedMetaInfo(hash string) (*metainfo.MetaInfo, bool) {
	if e == nil || strings.TrimSpace(e.manifestsDir) == "" {
		return nil, false
	}
	h := strings.ToLower(strings.TrimSpace(hash))
	if len(h) != 40 && len(h) != 64 {
		return nil, false
	}
	if _, err := hex.DecodeString(h); err != nil {
		return nil, false
	}
	candidates := []string{
		filepath.Join(e.manifestsDir, h+".torrent"),
		filepath.Join(e.manifestsDir, "external", h+".torrent"),
	}
	for _, target := range candidates {
		mi, err := metainfo.LoadFromFile(target)
		if err != nil || mi == nil {
			continue
		}
		info, err := mi.UnmarshalInfo()
		if err != nil {
			continue
		}
		if len(h) == 40 {
			if mi.HashInfoBytes().HexString() != h {
				continue
			}
		} else {
			if !info.HasV2() {
				continue
			}
			v2 := infohash_v2.HashBytes(mi.InfoBytes)
			if v2.HexString() != h {
				continue
			}
		}
		return mi, true
	}
	return nil, false
}

// ResolveSeedLinkInfoHash maps a 40-char v1 info hash alias to the canonical
// 64-char v2 hash when a retained hybrid/v2 metainfo is available under that
// alias. Unknown or non-hybrid hashes return the normalized input unchanged.
func (e *SwarmEngine) ResolveSeedLinkInfoHash(infoHash string) string {
	h := strings.ToLower(strings.TrimSpace(infoHash))
	if len(h) != 40 {
		return h
	}
	mi, ok := e.loadLibrarySeedMetaInfo(h)
	if !ok || mi == nil {
		return h
	}
	info, err := mi.UnmarshalInfo()
	if err != nil || !info.HasV2() {
		return h
	}
	v2 := infohash_v2.HashBytes(mi.InfoBytes)
	if hexString := v2.HexString(); hexString != "" {
		return hexString
	}
	return h
}

// saveVerifiedMetaInfoAliases persists a verified metainfo blob under every
// applicable v1/v2 hash filename in the durable manifests directory.
func (e *SwarmEngine) saveVerifiedMetaInfoAliases(requestedHash string, raw []byte) error {
	if e == nil || len(raw) == 0 {
		return nil
	}
	if e.manifestsDir == "" {
		return nil
	}
	hashes := make([]string, 0, 3)
	addHash := func(h string) {
		h = strings.ToLower(strings.TrimSpace(h))
		if h == "" {
			return
		}
		for _, existing := range hashes {
			if existing == h {
				return
			}
		}
		hashes = append(hashes, h)
	}
	addHash(requestedHash)
	if mi, err := metainfo.Load(bytes.NewReader(raw)); err == nil && mi != nil {
		if info, ierr := mi.UnmarshalInfo(); ierr == nil {
			if info.HasV1() {
				addHash(mi.HashInfoBytes().HexString())
			}
			if info.HasV2() {
				v2 := infohash_v2.HashBytes(mi.InfoBytes)
				addHash(v2.HexString())
			}
		}
	}
	var errs []error
	for _, h := range hashes {
		if len(h) != 40 && len(h) != 64 {
			continue
		}
		if _, err := hex.DecodeString(h); err != nil {
			continue
		}
		if err := e.saveVerifiedMetaInfo(h, raw); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func torrentMetainfoBytes(t *torrent.Torrent) []byte {
	if t == nil {
		return nil
	}
	mi := t.Metainfo()
	var buf bytes.Buffer
	if err := mi.Write(&buf); err == nil && buf.Len() > 0 {
		return buf.Bytes()
	}
	return nil
}

func (e *SwarmEngine) persistSeedMetainfoForTorrent(t *torrent.Torrent, hashes ...string) {
	if e == nil || t == nil {
		return
	}
	raw := torrentMetainfoBytes(t)
	if len(raw) == 0 {
		return
	}
	requested := ""
	for _, h := range hashes {
		if trimmed := strings.ToLower(strings.TrimSpace(h)); trimmed != "" {
			requested = trimmed
			break
		}
	}
	if requested == "" {
		requested, _ = canonicalExternalHashes(t)
	}
	if err := e.saveVerifiedMetaInfoAliases(requested, raw); err != nil && e.logger != nil {
		e.logger.Warn("persist library seed metainfo failed", "info_hash", requested, "err", err)
	}
}
