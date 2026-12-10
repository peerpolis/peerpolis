package library

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// GetItemByItemID loads one item by its stable item id.
func (s *Store) GetItemByItemID(ctx context.Context, itemID string) (*Item, error) {
	if itemID == "" {
		return nil, ErrItemNotFound
	}
	row := s.db.QueryRowContext(ctx,
		"SELECT "+itemColumns+" FROM library_items WHERE item_id = ?", itemID)
	it, err := scanItem(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrItemNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("library store: get item %s: %w", itemID, err)
	}
	return it, nil
}

// ListAlbumGroups returns the present library grouped by album artist and album.
// It is the browse projection for the media server (Core M34): the database does
// the grouping so a TV browse never loads the whole table.
func (s *Store) ListAlbumGroups(ctx context.Context) ([]AlbumGroup, error) {
	const query = "SELECT album_artist, album, COALESCE(MAX(year), 0), COUNT(*), COALESCE(SUM(duration_ms), 0)" +
		" FROM library_items WHERE state = 'present'" +
		" GROUP BY album_artist, album" +
		" ORDER BY album_artist COLLATE NOCASE ASC, album COLLATE NOCASE ASC"
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("library store: list album groups: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []AlbumGroup
	for rows.Next() {
		var g AlbumGroup
		if err := rows.Scan(&g.AlbumArtist, &g.Album, &g.Year, &g.ItemCount, &g.DurationMS); err != nil {
			return nil, fmt.Errorf("library store: scan album group: %w", err)
		}
		out = append(out, g)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("library store: iterate album groups: %w", err)
	}
	return out, nil
}

// ListAlbumTracks returns the present items of one album in disc/track/title order.
func (s *Store) ListAlbumTracks(ctx context.Context, albumArtist, album string) ([]Item, error) {
	const query = "SELECT " + itemColumns + " FROM library_items" +
		" WHERE state = 'present' AND album_artist = ? AND album = ?" +
		" ORDER BY disc_no ASC, track_no ASC, title COLLATE NOCASE ASC"
	rows, err := s.db.QueryContext(ctx, query, albumArtist, album)
	if err != nil {
		return nil, fmt.Errorf("library store: list album tracks: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Item
	for rows.Next() {
		it, serr := scanItem(rows)
		if serr != nil {
			return nil, fmt.Errorf("library store: scan album track: %w", serr)
		}
		out = append(out, *it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("library store: iterate album tracks: %w", err)
	}
	return out, nil
}

// PresentMissingCounts returns the number of present and missing library items.
func (s *Store) PresentMissingCounts(ctx context.Context) (int64, int64, error) {
	const query = "SELECT" +
		" COALESCE(SUM(CASE WHEN state = 'present' THEN 1 ELSE 0 END), 0)," +
		" COALESCE(SUM(CASE WHEN state = 'missing' THEN 1 ELSE 0 END), 0)" +
		" FROM library_items"
	var present, missing int64
	if err := s.db.QueryRowContext(ctx, query).Scan(&present, &missing); err != nil {
		return 0, 0, fmt.Errorf("library store: count item states: %w", err)
	}
	return present, missing, nil
}
