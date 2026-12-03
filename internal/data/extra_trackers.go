package data

import (
	"fmt"
	"net/url"
	"strings"
)

// maxExtraTrackers bounds the operator-configured fallback list to keep tracker
// announce fan-out predictable for external public swarms.
const maxExtraTrackers = 32

// NormalizeExtraTrackers validates and normalizes the [data_plane] extra_trackers
// list. Entries are trimmed, validated as absolute http/https/udp tracker URLs,
// deduplicated by exact string (first occurrence wins), and capped. Error
// messages never include the tracker URL, its host, path, query, or userinfo.
func NormalizeExtraTrackers(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}

	validated := make([]string, 0, len(raw))
	for i, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			return nil, fmt.Errorf("extra trackers[%d] (%s): empty tracker URL", i, redactTrackerURL(trimmed))
		}
		if strings.ContainsAny(trimmed, "\r\n\x00") {
			return nil, fmt.Errorf("extra trackers[%d] (%s): invalid characters in tracker URL", i, redactTrackerURL(trimmed))
		}

		u, err := url.Parse(trimmed)
		if err != nil || !u.IsAbs() || u.Host == "" {
			return nil, fmt.Errorf("extra trackers[%d] (%s): malformed tracker URL", i, redactTrackerURL(trimmed))
		}

		scheme := strings.ToLower(u.Scheme)
		switch scheme {
		case "http", "https", "udp":
			// Supported by the public anacrolix/torrent client.
		default:
			return nil, fmt.Errorf("extra trackers[%d] (%s): unsupported scheme %q (allowed: http, https, udp)",
				i, redactTrackerURL(trimmed), scheme)
		}

		if u.User != nil {
			return nil, fmt.Errorf("extra trackers[%d] (%s): userinfo credentials are not allowed in extra_trackers",
				i, redactTrackerURL(trimmed))
		}

		validated = append(validated, trimmed)
	}

	deduped := flattenTrackerTiers([][]string{validated})
	if len(deduped) > maxExtraTrackers {
		return nil, fmt.Errorf("extra trackers: at most %d unique entries are supported, got %d",
			maxExtraTrackers, len(deduped))
	}
	return deduped, nil
}

// redactTrackerURL renders a tracker URL safe for logs and error messages. Only
// the scheme is retained; userinfo, host, port, path, query, and fragment are
// never included.
func redactTrackerURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "<tracker>"
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme == "" {
		return "<tracker>"
	}
	return "<tracker:" + scheme + ">"
}

// filterResponseTrackers flattens tracker tiers for the inspect response and
// drops entries carrying URL userinfo. Path-embedded tokens cannot be reliably
// distinguished from ordinary tracker paths and remain the client's
// responsibility to classify before persisting.
func filterResponseTrackers(tiers [][]string) []string {
	flat := flattenTrackerTiers(tiers)
	if len(flat) == 0 {
		return nil
	}
	out := make([]string, 0, len(flat))
	for _, trackerURL := range flat {
		u, err := url.Parse(strings.TrimSpace(trackerURL))
		if err != nil || u.User != nil {
			continue
		}
		out = append(out, trackerURL)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// trackerSchemeCounts reports the scheme histogram used for redacted startup
// logging. It never returns or logs URLs.
func trackerSchemeCounts(trackers []string) (httpCount, httpsCount, udpCount int) {
	for _, trackerURL := range trackers {
		u, err := url.Parse(strings.TrimSpace(trackerURL))
		if err != nil {
			continue
		}
		switch strings.ToLower(u.Scheme) {
		case "http":
			httpCount++
		case "https":
			httpsCount++
		case "udp":
			udpCount++
		}
	}
	return
}
