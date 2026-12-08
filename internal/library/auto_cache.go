package library

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

// ErrAutoCacheBudgetExceeded is returned when evicting idle auto_cache pins
// cannot free enough space under the unified library auto_cache budget.
var ErrAutoCacheBudgetExceeded = errors.New("library: auto_cache budget exceeded")

// EnsureAutoCacheCapacity enforces limit (bytes) across all PinAutoCache items
// before admitting addBytes of new auto-cached content. Oldest pins are evicted
// first, skipping paths currently active in playback or seeding, and unreferenced
// library files are deleted immediately.
func (s *Service) EnsureAutoCacheCapacity(
	ctx context.Context,
	limit uint64,
	addBytes uint64,
	activePath func(absPath string) bool,
) error {
	if s == nil || limit == 0 {
		return nil
	}
	pins, _, err := s.ListPins(ctx, PinAutoCache, "", 10000)
	if err != nil {
		return fmt.Errorf("library auto-cache: list pins: %w", err)
	}
	sort.Slice(pins, func(i, j int) bool { return pins[i].CreatedAt < pins[j].CreatedAt })

	var used uint64
	for i := range pins {
		if pins[i].Item != nil && pins[i].Item.SizeBytes > 0 {
			used += uint64(pins[i].Item.SizeBytes)
		}
	}
	if used+addBytes <= limit {
		return nil
	}

	for i := range pins {
		if used+addBytes <= limit {
			break
		}
		pin := &pins[i]
		if pin.Item == nil || pin.Item.SizeBytes <= 0 {
			continue
		}
		if activePath != nil {
			if abs, aerr := s.AbsPath(pin.Item); aerr == nil && activePath(abs) {
				continue
			}
		}
		n, uerr := s.Unpin(ctx, []string{pin.PinID})
		if uerr != nil || n == 0 {
			continue
		}
		used -= uint64(pin.Item.SizeBytes)
		_, _ = s.DeleteContentIfUnreferenced(ctx, pin.ContentID)
	}
	if used+addBytes > limit {
		return fmt.Errorf("%w: auto_cache_max_total_bytes %d would be exceeded", ErrAutoCacheBudgetExceeded, limit)
	}
	return nil
}
