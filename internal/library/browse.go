package library

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// Object IDs are the single namespace shared by the DLNA/UPnP AV face and the
// Subsonic-compatible face (Core M34). They are opaque, ASCII-only (so they never
// need XML escaping), stable across restarts and rescans, and derived only from
// library metadata or content identity — never from a filesystem path.
const (
	// ObjectIDRoot is the UPnP root container ("0", parentID "-1").
	ObjectIDRoot = "0"
	// ObjectIDArtists is the "Artists" container directly under root.
	ObjectIDArtists = "1"
	// ObjectIDAlbums is the flat "Albums" container directly under root.
	ObjectIDAlbums = "2"

	artistIDPrefix = "ar"
	albumIDPrefix  = "al"
	trackIDPrefix  = "tr"
	itemIDPrefix   = "itm_"
)

// ObjectKind classifies a parsed object id.
type ObjectKind int

const (
	// ObjectKindInvalid is not a valid object id.
	ObjectKindInvalid ObjectKind = iota
	// ObjectKindRoot is the root container.
	ObjectKindRoot
	// ObjectKindArtistsIndex is the "Artists" index container.
	ObjectKindArtistsIndex
	// ObjectKindAlbumsIndex is the flat "Albums" container.
	ObjectKindAlbumsIndex
	// ObjectKindArtist is one album-artist container.
	ObjectKindArtist
	// ObjectKindAlbum is one album container.
	ObjectKindAlbum
	// ObjectKindTrack is one playable track item.
	ObjectKindTrack
)

// AlbumGroup is one (album_artist, album) projection row over present items.
type AlbumGroup struct {
	AlbumArtist string
	Album       string
	Year        int
	ItemCount   int
	DurationMS  int64
}

// ArtistGroup is one album-artist projection row derived from AlbumGroup rows.
type ArtistGroup struct {
	AlbumArtist string
	AlbumCount  int
	ItemCount   int
}

// ArtistObjectID derives the stable container id for an album artist.
func ArtistObjectID(albumArtist string) string {
	sum := sha256.Sum256([]byte("artist|" + albumArtist))
	return artistIDPrefix + hex.EncodeToString(sum[:8])
}

// AlbumObjectID derives the stable container id for one album of an album artist.
func AlbumObjectID(albumArtist, album string) string {
	sum := sha256.Sum256([]byte("album|" + albumArtist + "\x00" + album))
	return albumIDPrefix + hex.EncodeToString(sum[:8])
}

// durationMSFromTags parses the probe's duration_ms tag, returning 0 when absent
// or malformed.
func durationMSFromTags(tags map[string]string) int64 {
	if tags == nil {
		return 0
	}
	ms, err := strconv.ParseInt(strings.TrimSpace(tags["duration_ms"]), 10, 64)
	if err != nil || ms < 0 {
		return 0
	}
	return ms
}

// TrackObjectID derives the stable item id for a track from its content identity.
// It reuses the deterministic ItemID so the id needs no extra column and can never
// disagree with the stored row.
func TrackObjectID(contentID string) string {
	return TrackObjectIDFromItem(ItemID(contentID))
}

// TrackObjectIDFromItem derives the track object id from a stored item_id.
func TrackObjectIDFromItem(itemID string) string {
	return trackIDPrefix + strings.TrimPrefix(itemID, itemIDPrefix)
}

// ParseObjectID classifies id and returns its payload (the hash suffix, or the
// item id for tracks).
func ParseObjectID(id string) (ObjectKind, string) {
	switch id {
	case ObjectIDRoot:
		return ObjectKindRoot, ""
	case ObjectIDArtists:
		return ObjectKindArtistsIndex, ""
	case ObjectIDAlbums:
		return ObjectKindAlbumsIndex, ""
	}
	switch {
	case len(id) == len(artistIDPrefix)+16 && strings.HasPrefix(id, artistIDPrefix):
		if isLowerHex(id[len(artistIDPrefix):]) {
			return ObjectKindArtist, id[len(artistIDPrefix):]
		}
	case len(id) == len(albumIDPrefix)+16 && strings.HasPrefix(id, albumIDPrefix):
		if isLowerHex(id[len(albumIDPrefix):]) {
			return ObjectKindAlbum, id[len(albumIDPrefix):]
		}
	case len(id) > len(trackIDPrefix) && strings.HasPrefix(id, trackIDPrefix):
		if isLowerHex(id[len(trackIDPrefix):]) {
			return ObjectKindTrack, itemIDPrefix + id[len(trackIDPrefix):]
		}
	}
	return ObjectKindInvalid, ""
}

// isLowerHex reports whether s is non-empty and only [0-9a-f].
func isLowerHex(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// BrowseIndex projects the unified library for the read-only media-server faces.
// It never mutates library rows and never touches ShareMounts.
type BrowseIndex struct {
	store *Store
}

// NewBrowseIndex wraps store for browse projection.
func NewBrowseIndex(store *Store) *BrowseIndex {
	return &BrowseIndex{store: store}
}

// AlbumGroups returns every artist/album pair that has at least one present item.
func (b *BrowseIndex) AlbumGroups(ctx context.Context) ([]AlbumGroup, error) {
	if b == nil || b.store == nil {
		return nil, fmt.Errorf("library browse: store is required")
	}
	return b.store.ListAlbumGroups(ctx)
}

// Artists derives the distinct album artists with album and item counts.
func (b *BrowseIndex) Artists(ctx context.Context) ([]ArtistGroup, error) {
	groups, err := b.AlbumGroups(ctx)
	if err != nil {
		return nil, err
	}
	index := make(map[string]*ArtistGroup, len(groups))
	order := make([]string, 0, len(groups))
	for _, g := range groups {
		agg, ok := index[g.AlbumArtist]
		if !ok {
			agg = &ArtistGroup{AlbumArtist: g.AlbumArtist}
			index[g.AlbumArtist] = agg
			order = append(order, g.AlbumArtist)
		}
		agg.AlbumCount++
		agg.ItemCount += g.ItemCount
	}
	out := make([]ArtistGroup, 0, len(order))
	for _, name := range order {
		out = append(out, *index[name])
	}
	return out, nil
}

// ArtistAlbums returns the albums of one album artist in stable order.
func (b *BrowseIndex) ArtistAlbums(ctx context.Context, albumArtist string) ([]AlbumGroup, error) {
	groups, err := b.AlbumGroups(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]AlbumGroup, 0, len(groups))
	for _, g := range groups {
		if g.AlbumArtist == albumArtist {
			out = append(out, g)
		}
	}
	return out, nil
}

// AlbumTracks returns the present tracks of one album ordered by disc, track, title.
func (b *BrowseIndex) AlbumTracks(ctx context.Context, albumArtist, album string) ([]Item, error) {
	if b == nil || b.store == nil {
		return nil, fmt.Errorf("library browse: store is required")
	}
	return b.store.ListAlbumTracks(ctx, albumArtist, album)
}

// AlbumByObjectID resolves an "al..." container id to its album group.
func (b *BrowseIndex) AlbumByObjectID(ctx context.Context, objectID string) (AlbumGroup, error) {
	kind, _ := ParseObjectID(objectID)
	if kind != ObjectKindAlbum {
		return AlbumGroup{}, ErrItemNotFound
	}
	groups, err := b.AlbumGroups(ctx)
	if err != nil {
		return AlbumGroup{}, err
	}
	for _, g := range groups {
		if AlbumObjectID(g.AlbumArtist, g.Album) == objectID {
			return g, nil
		}
	}
	return AlbumGroup{}, ErrItemNotFound
}

// ArtistByObjectID resolves an "ar..." container id to its album-artist name.
func (b *BrowseIndex) ArtistByObjectID(ctx context.Context, objectID string) (string, error) {
	kind, _ := ParseObjectID(objectID)
	if kind != ObjectKindArtist {
		return "", ErrItemNotFound
	}
	groups, err := b.AlbumGroups(ctx)
	if err != nil {
		return "", err
	}
	for _, g := range groups {
		if ArtistObjectID(g.AlbumArtist) == objectID {
			return g.AlbumArtist, nil
		}
	}
	return "", ErrItemNotFound
}

// TrackByObjectID resolves a "tr..." item id to one present library item.
func (b *BrowseIndex) TrackByObjectID(ctx context.Context, objectID string) (*Item, error) {
	kind, itemID := ParseObjectID(objectID)
	if kind != ObjectKindTrack {
		return nil, ErrItemNotFound
	}
	item, err := b.store.GetItemByItemID(ctx, itemID)
	if err != nil {
		return nil, err
	}
	if item.State != StatePresent {
		return nil, ErrItemNotFound
	}
	return item, nil
}

// SystemUpdateID is the UPnP container update id: a change detector derived from
// the present/missing item counts (not a change log).
func (b *BrowseIndex) SystemUpdateID(ctx context.Context) (uint32, error) {
	present, missing, err := b.store.PresentMissingCounts(ctx)
	if err != nil {
		return 0, err
	}
	return uint32(present*31 + missing), nil
}
