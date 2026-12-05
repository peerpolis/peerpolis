package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func runArchiveCommand(ctx context.Context, client pbv1.DaemonServiceClient, args []string, asJSON bool, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: peerpolis-cli archive <search|item|plan|download|jobs|job|cancel|retry|remove|config> [flags]")
	}
	switch args[0] {
	case "search":
		fs := flag.NewFlagSet("archive search", flag.ContinueOnError)
		limit := fs.Int("limit", 20, "result limit (1..100)")
		cursor := fs.String("cursor", "", "opaque page cursor")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() == 0 {
			return errors.New("usage: peerpolis-cli archive search <query>")
		}
		resp, err := client.SearchArchive(ctx, &pbv1.SearchArchiveRequest{Query: fs.Arg(0), Limit: uint32(*limit), Cursor: *cursor})
		if err != nil {
			return fmt.Errorf("archive search: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, it := range resp.GetItems() {
			_, _ = fmt.Fprintf(out, "%s\t%s\t%s\t%d\n", it.GetIdentifier(), it.GetTitle(), it.GetCreator(), it.GetYear())
		}
		if resp.GetNextCursor() != "" {
			_, _ = fmt.Fprintf(out, "next_cursor=%s total=%d\n", resp.GetNextCursor(), resp.GetTotal())
		}
		return nil

	case "item":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli archive item <identifier>")
		}
		resp, err := client.GetArchiveItem(ctx, &pbv1.GetArchiveItemRequest{Identifier: args[1]})
		if err != nil {
			return fmt.Errorf("archive item: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		item := resp.GetItem()
		_, _ = fmt.Fprintf(out, "%s\t%s\trestricted=%t torrent=%t files=%d\n", item.GetIdentifier(), item.GetTitle(), item.GetRestricted(), item.GetTorrent().GetValid(), len(resp.GetFiles()))
		for _, f := range resp.GetFiles() {
			_, _ = fmt.Fprintf(out, "  %s\t%s\t%d\tseedable=%t\n", f.GetName(), f.GetFormat(), f.GetSizeBytes(), f.GetSeedable())
		}
		return nil

	case "plan":
		fs := flag.NewFlagSet("archive plan", flag.ContinueOnError)
		var files, formats stringSliceFlag
		quality := fs.String("quality", "", "lossless|balanced|fastest")
		fs.Var(&files, "file", "selected file name (repeatable)")
		fs.Var(&formats, "format", "selected format (repeatable)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		identifier := fs.Arg(0)
		if identifier == "" {
			return errors.New("usage: peerpolis-cli archive plan <identifier>")
		}
		resp, err := client.PlanArchiveItem(ctx, &pbv1.PlanArchiveItemRequest{Identifier: identifier, FileNames: files, Formats: formats, Quality: *quality})
		if err != nil {
			return fmt.Errorf("archive plan: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, o := range resp.GetOptions() {
			_, _ = fmt.Fprintf(out, "%s\tbytes=%d\tfiles=%d\tseedable=%t\trecommended=%t\t%s\n",
				o.GetKind(), o.GetEstimatedBytes(), o.GetFileCount(), o.GetSeedable(), o.GetRecommended(), o.GetReason())
		}
		return nil

	case "download":
		fs := flag.NewFlagSet("archive download", flag.ContinueOnError)
		var files, formats stringSliceFlag
		transport := fs.String("transport", "", "torrent|http_file|http_zip")
		quality := fs.String("quality", "", "lossless|balanced|fastest")
		pinKind := fs.String("pin-kind", "deliberate", "deliberate|auto_cache")
		seed := fs.Bool("seed", false, "seed matched archive torrent data when possible")
		maxBytes := fs.Uint64("max-bytes", 0, "optional byte cap")
		fs.Var(&files, "file", "selected file name (repeatable)")
		fs.Var(&formats, "format", "selected format (repeatable)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		identifier := fs.Arg(0)
		if identifier == "" {
			return errors.New("usage: peerpolis-cli archive download <identifier>")
		}
		resp, err := client.StartArchiveDownload(ctx, &pbv1.StartArchiveDownloadRequest{
			Identifier: identifier, Transport: archiveTransportFromString(*transport), FileNames: files,
			Formats: formats, Quality: *quality, PinKind: *pinKind, Seed: *seed, MaxBytes: *maxBytes,
		})
		if err != nil {
			return fmt.Errorf("archive download: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		_, _ = fmt.Fprintf(out, "job_id=%s state=%s\n", resp.GetJobId(), resp.GetJob().GetState())
		return nil

	case "jobs":
		fs := flag.NewFlagSet("archive jobs", flag.ContinueOnError)
		state := fs.String("state", "", "queued|resolving|fetching|verifying|extracting|importing|seeding|completed|partial|failed|canceled|interrupted")
		limit := fs.Int("limit", 50, "page size")
		offset := fs.Int("offset", 0, "page offset")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.ListArchiveJobs(ctx, &pbv1.ListArchiveJobsRequest{State: *state, Limit: uint32(*limit), Offset: uint32(*offset)})
		if err != nil {
			return fmt.Errorf("archive jobs: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		for _, j := range resp.GetJobs() {
			_, _ = fmt.Fprintf(out, "%s\t%s\t%s\t%d/%d bytes\n", j.GetJobId(), j.GetIdentifier(), j.GetState(), j.GetBytesDone(), j.GetTotalBytes())
		}
		return nil

	case "job":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli archive job <job_id>")
		}
		resp, err := client.GetArchiveJob(ctx, &pbv1.GetArchiveJobRequest{JobId: args[1]})
		if err != nil {
			return fmt.Errorf("archive job: %w", err)
		}
		if asJSON {
			return writeJSON(out, resp)
		}
		j := resp.GetJob()
		_, _ = fmt.Fprintf(out, "%s\t%s\t%s\t%d/%d\n", j.GetJobId(), j.GetIdentifier(), j.GetState(), j.GetBytesDone(), j.GetTotalBytes())
		for _, f := range resp.GetFiles() {
			_, _ = fmt.Fprintf(out, "  %s\t%s\t%d\t%s\n", f.GetFileName(), f.GetState(), f.GetSizeBytes(), f.GetErrorCode())
		}
		return nil

	case "cancel":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli archive cancel <job_id>")
		}
		resp, err := client.CancelArchiveJob(ctx, &pbv1.CancelArchiveJobRequest{JobId: args[1]})
		if err != nil {
			return fmt.Errorf("archive cancel: %w", err)
		}
		return writeJSON(out, resp)

	case "retry":
		if len(args) < 2 {
			return errors.New("usage: peerpolis-cli archive retry <job_id>")
		}
		resp, err := client.RetryArchiveJob(ctx, &pbv1.RetryArchiveJobRequest{JobId: args[1]})
		if err != nil {
			return fmt.Errorf("archive retry: %w", err)
		}
		return writeJSON(out, resp)

	case "remove":
		fs := flag.NewFlagSet("archive remove", flag.ContinueOnError)
		identifier := fs.String("identifier", "", "archive identifier")
		jobID := fs.String("job", "", "job id")
		var pins, content stringSliceFlag
		fs.Var(&pins, "pin", "pin id (repeatable)")
		fs.Var(&content, "content", "content id (repeatable)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		resp, err := client.RemoveArchiveDownload(ctx, &pbv1.RemoveArchiveDownloadRequest{JobId: *jobID, Identifier: *identifier, PinIds: pins, ContentIds: content})
		if err != nil {
			return fmt.Errorf("archive remove: %w", err)
		}
		return writeJSON(out, resp)

	case "config":
		if len(args) > 1 && args[1] == "set" {
			return errors.New("archive config set is not implemented in the CLI yet; edit [archive] in config.toml and restart")
		}
		resp, err := client.GetArchiveConfig(ctx, &pbv1.GetArchiveConfigRequest{})
		if err != nil {
			return fmt.Errorf("archive config: %w", err)
		}
		return writeJSON(out, resp)

	default:
		return fmt.Errorf("unknown archive command %q", args[0])
	}
}

type stringSliceFlag []string

func (s *stringSliceFlag) String() string { return fmt.Sprint([]string(*s)) }
func (s *stringSliceFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func archiveTransportFromString(v string) pbv1.ArchiveTransportKind {
	switch v {
	case "torrent":
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_TORRENT
	case "http_file":
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_HTTP_FILE
	case "http_zip":
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_HTTP_ZIP
	default:
		return pbv1.ArchiveTransportKind_ARCHIVE_TRANSPORT_KIND_UNSPECIFIED
	}
}
