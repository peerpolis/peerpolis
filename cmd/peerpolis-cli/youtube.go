package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func runYouTubeCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli youtube <probe|session|install|search|album|playlist|automix|download|jobs|job|cancel|retry|remove|config> [flags]")
	}
	switch args[0] {
	case "probe":
		resp, err := client.ProbeYouTube(ctx, &pbv1.ProbeYouTubeRequest{})
		if err != nil {
			return fmt.Errorf("youtube probe: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "enabled=%t state=%s yt_dlp=%s source=%s ffmpeg=%t\n",
			resp.GetEnabled(), resp.GetState(), resp.GetYtDlpVersion(), resp.GetYtDlpSource(), resp.GetFfmpegAvailable())
		if resp.GetMessage() != "" {
			_, _ = fmt.Fprintf(out, "%s\n", resp.GetMessage())
		}
		return nil

	case "session":
		resp, err := client.GetYouTubeSession(ctx, &pbv1.GetYouTubeSessionRequest{})
		if err != nil {
			return fmt.Errorf("youtube session: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "state=%s enabled=%t binary=%s version=%s cookies_configured=%t cookies_present=%t api=%t\n",
			resp.GetState(), resp.GetEnabled(), resp.GetBinaryState(), resp.GetBinaryVersion(),
			resp.GetCookiesConfigured(), resp.GetCookiesPresent(), resp.GetYoutubeMusicApi())
		if resp.GetReason() != "" {
			_, _ = fmt.Fprintf(out, "reason: %s\n", resp.GetReason())
		}
		if resp.GetRenewalHint() != "" {
			_, _ = fmt.Fprintf(out, "renewal: %s\n", resp.GetRenewalHint())
		}
		return nil

	case "install":
		fs := flag.NewFlagSet("youtube install", flag.ContinueOnError)
		upgrade := fs.Bool("upgrade", false, "upgrade existing managed yt-dlp binary")
		withFFmpeg := fs.Bool("ffmpeg", false, "also install managed ffmpeg")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.InstallYouTubeBinary(ctx, &pbv1.InstallYouTubeBinaryRequest{
			Upgrade: *upgrade, IncludeFfmpeg: *withFFmpeg,
		})
		if err != nil {
			return fmt.Errorf("youtube install: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "state=%s version=%s path=%s ffmpeg=%t\n",
			resp.GetState(), resp.GetYtDlpVersion(), resp.GetBinaryPath(), resp.GetFfmpegAvailable())
		return nil

	case "search":
		fs := flag.NewFlagSet("youtube search", flag.ContinueOnError)
		artist := fs.String("artist", "", "artist name")
		album := fs.String("album", "", "album name")
		title := fs.String("title", "", "track title")
		durationMS := fs.Uint64("duration-ms", 0, "target duration in milliseconds")
		kind := fs.String("kind", "track", "track|album")
		limit := fs.Int("limit", 8, "max candidates (1..20)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		query := strings.TrimSpace(strings.Join(fs.Args(), " "))
		sk := pbv1.YouTubeSearchKind_YOUTUBE_SEARCH_KIND_TRACK
		if strings.EqualFold(strings.TrimSpace(*kind), "album") {
			sk = pbv1.YouTubeSearchKind_YOUTUBE_SEARCH_KIND_ALBUM
		}
		resp, err := client.SearchYouTube(ctx, &pbv1.SearchYouTubeRequest{
			Query: query, Artist: *artist, Album: *album, Title: *title,
			DurationMs: *durationMS, Kind: sk, Limit: uint32(*limit),
		})
		if err != nil {
			return fmt.Errorf("youtube search: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, c := range resp.GetCandidates() {
			_, _ = fmt.Fprintf(out, "%s\t%s\t%s\t%dms\tscore=%.1f\tlibrary=%t\n",
				c.GetVideoId(), c.GetTitle(), c.GetArtist(), c.GetDurationMs(), c.GetMatchScore(), c.GetInLibrary())
		}
		return nil

	case "album":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli youtube album <album_id>")
		}
		resp, err := client.GetYouTubeAlbum(ctx, &pbv1.GetYouTubeAlbumRequest{AlbumId: args[1]})
		if err != nil {
			return fmt.Errorf("youtube album: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		alb := resp.GetAlbum()
		_, _ = fmt.Fprintf(out, "%s\t%s\t%s\ttracks=%d\n", alb.GetAlbumId(), alb.GetTitle(), alb.GetArtist(), alb.GetTrackCount())
		for _, t := range alb.GetTracks() {
			_, _ = fmt.Fprintf(out, "  %02d\t%s\t%s\t%dms\n", t.GetTrackNo(), t.GetVideoId(), t.GetTitle(), t.GetDurationMs())
		}
		return nil

	case "download":
		fs := flag.NewFlagSet("youtube download", flag.ContinueOnError)
		albumID := fs.String("album-id", "", "YouTube album/playlist ID")
		formatPref := fs.String("format", "", "m4a_or_opus|opus|m4a|bestaudio")
		pinKind := fs.String("pin-kind", "deliberate", "deliberate|auto_cache|prefetch")
		seed := fs.Bool("seed", false, "enable library/reference-lease seeding state")
		maxBytes := fs.Uint64("max-bytes", 0, "optional byte cap")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		videoID := ""
		if fs.NArg() > 0 {
			videoID = fs.Arg(0)
		}
		if videoID == "" && *albumID == "" {
			return errors.New("usage: peerpolis-cli youtube download <video_id> | --album-id <id>")
		}
		resp, err := client.StartYouTubeDownload(ctx, &pbv1.StartYouTubeDownloadRequest{
			VideoId: videoID, AlbumId: *albumID, FormatPref: *formatPref,
			PinKind: *pinKind, Seed: *seed, MaxBytes: *maxBytes,
		})
		if err != nil {
			return fmt.Errorf("youtube download: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "job_id=%s state=%s deduplicated=%t\n",
			resp.GetJobId(), resp.GetJob().GetState(), resp.GetDeduplicated())
		return nil

	case "jobs":
		fs := flag.NewFlagSet("youtube jobs", flag.ContinueOnError)
		state := fs.String("state", "", "queued|running|ready|partial|error|canceled|interrupted")
		limit := fs.Int("limit", 50, "page size")
		offset := fs.Int("offset", 0, "page offset")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ListYouTubeJobs(ctx, &pbv1.ListYouTubeJobsRequest{
			State: *state, Limit: uint32(*limit), Offset: uint32(*offset),
		})
		if err != nil {
			return fmt.Errorf("youtube jobs: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, j := range resp.GetJobs() {
			_, _ = fmt.Fprintf(out, "%s\t%s\t%s\t%s\t%d/%d bytes\n",
				j.GetJobId(), j.GetTargetKind(), j.GetTargetId(), j.GetState(), j.GetBytesDone(), j.GetTotalBytes())
		}
		return nil

	case "job":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli youtube job <job_id>")
		}
		resp, err := client.GetYouTubeJob(ctx, &pbv1.GetYouTubeJobRequest{JobId: args[1]})
		if err != nil {
			return fmt.Errorf("youtube job: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		j := resp.GetJob()
		_, _ = fmt.Fprintf(out, "%s\t%s\t%s\t%d/%d\n", j.GetJobId(), j.GetTargetId(), j.GetState(), j.GetBytesDone(), j.GetTotalBytes())
		for _, f := range resp.GetFiles() {
			_, _ = fmt.Fprintf(out, "  %s\t%s\tcontent_id=%s\tpin_id=%s\n", f.GetVideoId(), f.GetState(), f.GetContentId(), f.GetPinId())
		}
		return nil

	case "cancel":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli youtube cancel <job_id>")
		}
		resp, err := client.CancelYouTubeJob(ctx, &pbv1.CancelYouTubeJobRequest{JobId: args[1]})
		if err != nil {
			return fmt.Errorf("youtube cancel: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "canceled=%t\n", resp.GetCanceled())
		return nil

	case "retry":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli youtube retry <job_id>")
		}
		resp, err := client.RetryYouTubeJob(ctx, &pbv1.RetryYouTubeJobRequest{JobId: args[1]})
		if err != nil {
			return fmt.Errorf("youtube retry: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "job_id=%s state=%s\n", resp.GetJobId(), resp.GetJob().GetState())
		return nil

	case "remove":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli youtube remove <job_id>")
		}
		resp, err := client.RemoveYouTubeDownload(ctx, &pbv1.RemoveYouTubeDownloadRequest{JobId: args[1]})
		if err != nil {
			return fmt.Errorf("youtube remove: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "removed_pins=%d removed_files=%d\n", resp.GetRemovedPins(), resp.GetRemovedFiles())
		return nil

	case "config":
		fs := flag.NewFlagSet("youtube config", flag.ContinueOnError)
		enable := fs.String("enabled", "", "true|false")
		binaryPath := fs.String("binary-path", "", "explicit yt-dlp binary path")
		formatPref := fs.String("format", "", "m4a_or_opus|opus|m4a|bestaudio")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		cur, err := client.GetYouTubeConfig(ctx, &pbv1.GetYouTubeConfigRequest{})
		if err != nil {
			return fmt.Errorf("youtube config: %w", err)
		}
		if *enable == "" && *binaryPath == "" && *formatPref == "" {
			if asJSON {
				return writeJSON(out, cur)
			}
			c := cur.GetConfig()
			_, _ = fmt.Fprintf(out, "enabled=%t format=%s binary=%q auto_cache=%t budget=%d\n",
				c.GetEnabled(), c.GetPreferredFormat(), c.GetBinaryPath(), c.GetAutoCacheEnabled(), c.GetAutoCacheMaxTotalBytes())
			return nil
		}
		cfg := cur.GetConfig()
		switch strings.ToLower(strings.TrimSpace(*enable)) {
		case "true":
			cfg.Enabled = true
		case "false":
			cfg.Enabled = false
		}
		if *binaryPath != "" {
			cfg.BinaryPath = *binaryPath
		}
		if *formatPref != "" {
			cfg.PreferredFormat = *formatPref
		}
		upd, err := client.SetYouTubeConfig(ctx, &pbv1.SetYouTubeConfigRequest{Config: cfg})
		if err != nil {
			return fmt.Errorf("youtube set config: %w", err)
		}
		if asJSON {
			return writeJSON(out, upd)
		}
		_, _ = fmt.Fprintf(out, "enabled=%t format=%s\n", upd.GetConfig().GetEnabled(), upd.GetConfig().GetPreferredFormat())
		return nil

	case "playlist":
		fs := flag.NewFlagSet("youtube playlist", flag.ContinueOnError)
		cursor := fs.String("cursor", "", "opaque cursor from a previous page")
		limit := fs.Uint("limit", 50, "page size (max 200)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return errors.New("usage: peerpolis-cli youtube playlist <playlist-id-or-url> [--limit N] [--cursor C]")
		}
		resp, err := client.ResolveYouTubePlaylist(ctx, &pbv1.ResolveYouTubePlaylistRequest{
			PlaylistId: rest[0], Cursor: *cursor, Limit: uint32(*limit),
		})
		if err != nil {
			return fmt.Errorf("youtube playlist: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "playlist=%s title=%q channel=%q items=%d truncated=%t\n",
			resp.GetPlaylistId(), resp.GetTitle(), resp.GetChannel(), len(resp.GetItems()), resp.GetTruncated())
		for _, item := range resp.GetItems() {
			_, _ = fmt.Fprintf(out, "%4d  %s  %8.1fs  %s — %s\n",
				item.GetPosition()+1, item.GetVideoId(), float64(item.GetDurationMs())/1000.0, item.GetChannel(), item.GetTitle())
		}
		if resp.GetNextCursor() != "" {
			_, _ = fmt.Fprintf(out, "next_cursor=%s\n", resp.GetNextCursor())
		}
		return nil

	case "automix":
		fs := flag.NewFlagSet("youtube automix", flag.ContinueOnError)
		limit := fs.Uint("limit", 25, "max tracks (1..100)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		rest := fs.Args()
		if len(rest) == 0 {
			return errors.New("usage: peerpolis-cli youtube automix <video_id> [--limit N]")
		}
		resp, err := client.GetYouTubeAutomix(ctx, &pbv1.GetYouTubeAutomixRequest{
			VideoId: rest[0], Limit: uint32(*limit),
		})
		if err != nil {
			return fmt.Errorf("youtube automix: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "playlist=%s tracks=%d\n", resp.GetPlaylistId(), len(resp.GetTracks()))
		for i, t := range resp.GetTracks() {
			_, _ = fmt.Fprintf(out, "%4d  %s  %8.1fs  %s — %s\n",
				i+1, t.GetVideoId(), float64(t.GetDurationMs())/1000.0, t.GetArtist(), t.GetTitle())
		}
		if resp.GetWarning() != "" {
			_, _ = fmt.Fprintf(out, "warning=%s\n", resp.GetWarning())
		}
		return nil

	default:
		return fmt.Errorf("unknown youtube subcommand %q", args[0])
	}
}
