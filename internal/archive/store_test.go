package archive

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/storage"
)

var testBaseTime = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

func testTime(offset time.Duration) time.Time {
	return testBaseTime.Add(offset)
}

func newTestStore(t *testing.T) (*Store, *storage.DB) {
	t.Helper()
	ctx := context.Background()
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(context.Background()); err != nil {
			t.Errorf("db.Close: %v", err)
		}
	})
	return NewStore(db), db
}

func testJob(jobID, identifier string, selection []string, state JobState, updatedAt time.Time) Job {
	return Job{
		JobID:          jobID,
		Identifier:     identifier,
		Transport:      TransportHTTPFile,
		PinKind:        "deliberate",
		Selection:      selection,
		State:          state,
		TransferID:     "tr_" + jobID,
		TotalBytes:     1_000,
		BytesDone:      250,
		FileCount:      len(selection),
		CompletedCount: 0,
		FailedCount:    0,
		Seed:           true,
		SeedState:      "pending",
		SeedBytes:      10,
		ErrorCode:      "",
		ErrorText:      "",
		StagingDir:     "/staging/" + jobID,
		CacheDir:       "/cache/" + jobID,
		CreatedAt:      testTime(0),
		UpdatedAt:      updatedAt,
		FinishedAt:     time.Time{},
	}
}

func mustCreateJob(t *testing.T, store *Store, job Job) {
	t.Helper()
	if err := store.CreateJob(context.Background(), job); err != nil {
		t.Fatalf("CreateJob(%s): %v", job.JobID, err)
	}
}

func TestStoreItemRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, db := newTestStore(t)

	item := Item{
		Identifier: "nasa_apollo11",
		Title:      "Apollo 11",
		Creator:    "NASA",
		Year:       1969,
		MediaType:  "audio",
		Collections: []string{
			"nasa",
			"space",
		},
		Formats:    []string{"audio/mpeg", "audio/flac"},
		ItemSize:   987_654,
		FilesCount: 2,
		LicenceURL: "https://creativecommons.org/publicdomain/mark/1.0/",
		Rights:     "Public Domain",
		PublicDate: "1969-07-20",
		WatchURL:   "https://archive.org/details/nasa_apollo11",
		Restricted: false,
		Dark:       false,
		Torrent: TorrentInfo{
			Available:  true,
			Valid:      true,
			Stale:      false,
			InfoHash:   "abc123",
			Trackers:   []string{"https://bt1.archive.org/announce"},
			Webseeds:   []string{"https://archive.org/download/nasa_apollo11/"},
			FileCount:  2,
			TotalBytes: 987_654,
			Files: []TorrentFile{
				{Index: 0, Path: "01 - Liftoff.flac", SizeBytes: 500_000, Offset: 0},
				{Index: 1, Path: "02 - Landing.flac", SizeBytes: 487_654, Offset: 500_000},
			},
		},
		Zip: ZipInfo{
			Available: true,
			Formats:   []string{"zip"},
			Kind:      "compress",
		},
		Files: []File{
			{
				Name:              "01 - Liftoff.flac",
				Format:            "Flac",
				MimeType:          "audio/flac",
				SizeBytes:         500_000,
				Source:            "original",
				Original:          "01 - Liftoff.wav",
				Private:           false,
				Restricted:        false,
				MD5:               "md5-one",
				SHA1:              "sha1-one",
				CRC32:             "crc-one",
				Title:             "Liftoff",
				Artist:            "NASA",
				Album:             "Apollo 11",
				AlbumArtist:       "NASA",
				TrackNo:           1,
				DiscNo:            1,
				Year:              1969,
				DurationMS:        12_345,
				BitrateKbps:       320,
				TorrentFileIndex:  0,
				Seedable:          true,
				SeedabilityReason: "public",
			},
			{
				Name:              "02 - Landing.flac",
				Format:            "Flac",
				MimeType:          "audio/flac",
				SizeBytes:         487_654,
				Source:            "derivative",
				Private:           true,
				Restricted:        true,
				MD5:               "md5-two",
				TorrentFileIndex:  -1,
				Seedable:          false,
				SeedabilityReason: "private",
			},
		},
	}
	expiresAt := testTime(48 * time.Hour)
	fetchedBefore := time.Now().UTC().Add(-time.Millisecond)

	if err := store.UpsertItem(ctx, item, expiresAt); err != nil {
		t.Fatalf("UpsertItem: %v", err)
	}

	got, ok, err := store.GetItem(ctx, item.Identifier)
	if err != nil {
		t.Fatalf("GetItem: %v", err)
	}
	if !ok {
		t.Fatalf("GetItem(%s) = not found, want found", item.Identifier)
	}
	if !reflect.DeepEqual(got, item) {
		t.Fatalf("GetItem mismatch\n got: %#v\nwant: %#v", got, item)
	}

	var fetchedAtMS, expiresAtMS int64
	if err := db.SQL().QueryRowContext(ctx,
		`SELECT fetched_at, expires_at FROM archive_items WHERE identifier = ?`, item.Identifier,
	).Scan(&fetchedAtMS, &expiresAtMS); err != nil {
		t.Fatalf("query item timestamps: %v", err)
	}
	if want := expiresAt.UnixMilli(); expiresAtMS != want {
		t.Fatalf("expires_at_ms = %d, want %d", expiresAtMS, want)
	}
	if fetchedAtMS < fetchedBefore.UnixMilli() || fetchedAtMS > time.Now().UTC().UnixMilli()+1000 {
		t.Fatalf("fetched_at_ms = %d, outside [%d, now]", fetchedAtMS, fetchedBefore.UnixMilli())
	}

	// Upsert must refresh every stored field, including the JSON payload.
	updated := item
	updated.Title = "Apollo 11 (Restored)"
	updated.FilesCount = 1
	updated.Restricted = true
	updated.Torrent.InfoHash = "def456"
	updated.Torrent.Stale = true
	updated.Files = item.Files[:1]
	updated.Zip.Kind = "uploader"
	updated.WatchURL = "https://archive.org/details/nasa_apollo11_v2"
	if err := store.UpsertItem(ctx, updated, expiresAt.Add(time.Hour)); err != nil {
		t.Fatalf("UpsertItem(update): %v", err)
	}
	got, ok, err = store.GetItem(ctx, item.Identifier)
	if err != nil || !ok {
		t.Fatalf("GetItem(after update) = (%+v, %v, %v)", got, ok, err)
	}
	if !reflect.DeepEqual(got, updated) {
		t.Fatalf("GetItem(after update) mismatch\n got: %#v\nwant: %#v", got, updated)
	}

	// Empty optional slices stay round-trippable.
	emptyItem := Item{Identifier: "item_empty", Title: "Empty"}
	if err := store.UpsertItem(ctx, emptyItem, expiresAt); err != nil {
		t.Fatalf("UpsertItem(empty): %v", err)
	}
	got, ok, err = store.GetItem(ctx, "item_empty")
	if err != nil || !ok {
		t.Fatalf("GetItem(empty) = (%+v, %v, %v)", got, ok, err)
	}
	if len(got.Collections) != 0 || len(got.Formats) != 0 || len(got.Files) != 0 {
		t.Fatalf("GetItem(empty) slices = %#v, want empty", got)
	}

	if _, ok, err := store.GetItem(ctx, "missing_item"); err != nil || ok {
		t.Fatalf("GetItem(missing) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
}

func TestStoreJobsLifecycle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t)

	job := testJob("job_1", "item_one", []string{"a.flac", "b.flac"}, JobQueued, testTime(time.Second))
	mustCreateJob(t, store, job)

	got, ok, err := store.GetJob(ctx, job.JobID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if !ok {
		t.Fatalf("GetJob(%s) = not found, want found", job.JobID)
	}
	if !reflect.DeepEqual(got, job) {
		t.Fatalf("GetJob mismatch\n got: %#v\nwant: %#v", got, job)
	}

	// The partial unique active index rejects a second non-terminal job for the
	// same (identifier, transport, selection) tuple.
	duplicate := testJob("job_duplicate", job.Identifier, job.Selection, JobQueued, testTime(2*time.Second))
	err = store.CreateJob(ctx, duplicate)
	if !errors.Is(err, ErrActiveJobExists) {
		t.Fatalf("CreateJob(duplicate) error = %v, want ErrActiveJobExists", err)
	}

	// A different selection is a different active job.
	otherSelection := testJob("job_other", job.Identifier, []string{"c.flac"}, JobQueued, testTime(3*time.Second))
	mustCreateJob(t, store, otherSelection)

	// A zero CreatedAt preserves the stored creation timestamp.
	updated := got
	updated.State = JobFetching
	updated.BytesDone = 750
	updated.UpdatedAt = testTime(4 * time.Second)
	updated.CreatedAt = time.Time{}
	if err := store.UpdateJob(ctx, updated); err != nil {
		t.Fatalf("UpdateJob: %v", err)
	}
	got, ok, err = store.GetJob(ctx, job.JobID)
	if err != nil || !ok {
		t.Fatalf("GetJob(after update) = (%+v, %v, %v)", got, ok, err)
	}
	if got.State != JobFetching || got.BytesDone != 750 {
		t.Fatalf("GetJob(after update) state/bytes = %v/%d, want fetching/750", got.State, got.BytesDone)
	}
	if !got.CreatedAt.Equal(testTime(0)) {
		t.Fatalf("created_at = %v, want preserved %v", got.CreatedAt, testTime(0))
	}
	if !got.UpdatedAt.Equal(testTime(4 * time.Second)) {
		t.Fatalf("updated_at = %v, want %v", got.UpdatedAt, testTime(4*time.Second))
	}

	// A non-zero CreatedAt is written through.
	updated.CreatedAt = testTime(5 * time.Second)
	updated.UpdatedAt = testTime(6 * time.Second)
	if err := store.UpdateJob(ctx, updated); err != nil {
		t.Fatalf("UpdateJob(explicit created): %v", err)
	}
	got, ok, err = store.GetJob(ctx, job.JobID)
	if err != nil || !ok {
		t.Fatalf("GetJob(explicit created) = (%+v, %v, %v)", got, ok, err)
	}
	if !got.CreatedAt.Equal(testTime(5 * time.Second)) {
		t.Fatalf("created_at = %v, want %v", got.CreatedAt, testTime(5*time.Second))
	}

	// Once terminal, the tuple may be reused by a new active job.
	terminal := got
	terminal.State = JobCompleted
	terminal.FinishedAt = testTime(7 * time.Second)
	terminal.UpdatedAt = testTime(7 * time.Second)
	if err := store.UpdateJob(ctx, terminal); err != nil {
		t.Fatalf("UpdateJob(completed): %v", err)
	}
	mustCreateJob(t, store, duplicate)

	// Updating an active job into a tuple already covered by another active
	// job is rejected and leaves the row untouched.
	conflicting := otherSelection
	conflicting.Selection = duplicate.Selection
	conflicting.UpdatedAt = testTime(8 * time.Second)
	if err := store.UpdateJob(ctx, conflicting); !errors.Is(err, ErrActiveJobExists) {
		t.Fatalf("UpdateJob(conflicting) error = %v, want ErrActiveJobExists", err)
	}
	reloaded, ok, err := store.GetJob(ctx, otherSelection.JobID)
	if err != nil || !ok {
		t.Fatalf("GetJob(other) = (%+v, %v, %v)", reloaded, ok, err)
	}
	if !reflect.DeepEqual(reloaded.Selection, otherSelection.Selection) {
		t.Fatalf("GetJob(other).Selection = %v, want unchanged %v", reloaded.Selection, otherSelection.Selection)
	}

	// Updating an absent job is reported, not silently ignored.
	missing := testJob("job_missing", "item_missing", []string{"x.flac"}, JobQueued, testTime(time.Second))
	if err := store.UpdateJob(ctx, missing); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("UpdateJob(missing) error = %v, want ErrJobNotFound", err)
	}

	if _, ok, err := store.GetJob(ctx, "job_missing"); err != nil || ok {
		t.Fatalf("GetJob(missing) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
}

func TestStoreListJobs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t)

	jobs := []Job{
		testJob("job_queued", "item_a", []string{"a.flac"}, JobQueued, testTime(1*time.Second)),
		testJob("job_fetching", "item_b", []string{"b.flac"}, JobFetching, testTime(2*time.Second)),
		testJob("job_completed", "item_c", []string{"c.flac"}, JobCompleted, testTime(3*time.Second)),
		testJob("job_failed", "item_d", []string{"d.flac"}, JobFailed, testTime(4*time.Second)),
	}
	for _, job := range jobs {
		mustCreateJob(t, store, job)
	}

	listed, total, err := store.ListJobs(ctx, "", 0, 0)
	if err != nil {
		t.Fatalf("ListJobs(all): %v", err)
	}
	if total != len(jobs) || len(listed) != len(jobs) {
		t.Fatalf("ListJobs(all) = %d rows, total %d, want %d", len(listed), total, len(jobs))
	}
	wantOrder := []string{"job_failed", "job_completed", "job_fetching", "job_queued"}
	for i, wantID := range wantOrder {
		if listed[i].JobID != wantID {
			t.Fatalf("ListJobs(all)[%d] = %s, want %s (order %v)", i, listed[i].JobID, wantID, wantOrder)
		}
	}

	listed, total, err = store.ListJobs(ctx, string(JobQueued), 0, 0)
	if err != nil {
		t.Fatalf("ListJobs(queued): %v", err)
	}
	if total != 1 || len(listed) != 1 || listed[0].JobID != "job_queued" {
		t.Fatalf("ListJobs(queued) = %v, total %d, want [job_queued]/1", listed, total)
	}

	listed, total, err = store.ListJobs(ctx, "", 2, 1)
	if err != nil {
		t.Fatalf("ListJobs(page): %v", err)
	}
	if total != len(jobs) {
		t.Fatalf("ListJobs(page) total = %d, want %d", total, len(jobs))
	}
	if len(listed) != 2 || listed[0].JobID != "job_completed" || listed[1].JobID != "job_fetching" {
		t.Fatalf("ListJobs(page) = %v, want [job_completed job_fetching]", listed)
	}

	listed, total, err = store.ListJobs(ctx, "no_such_state", 0, 0)
	if err != nil {
		t.Fatalf("ListJobs(no_such_state): %v", err)
	}
	if total != 0 || len(listed) != 0 {
		t.Fatalf("ListJobs(no_such_state) = %v, total %d, want empty/0", listed, total)
	}
}

func TestStoreJobFilesAndDelete(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t)

	job := testJob("job_files", "item_files", []string{"a.flac", "b.flac"}, JobQueued, testTime(time.Second))
	job.Files = []JobFile{
		{
			JobID:             job.JobID,
			FileName:          "b.flac",
			State:             FileFetching,
			Format:            "Flac",
			SizeBytes:         200,
			BytesDone:         50,
			ContentID:         "cid-b",
			RelPath:           "Artist/Album/b.flac",
			AbsPath:           "/library/Artist/Album/b.flac",
			PinID:             "pin-b",
			Seedable:          true,
			SeedabilityReason: "public",
			SeedState:         "pending",
			TorrentFileIndex:  1,
			UpdatedAt:         testTime(2 * time.Second),
		},
		{
			JobID:            job.JobID,
			FileName:         "a.flac",
			State:            FilePending,
			Format:           "Flac",
			SizeBytes:        100,
			TorrentFileIndex: -1,
			UpdatedAt:        testTime(3 * time.Second),
		},
	}
	mustCreateJob(t, store, job)

	files, err := store.ListJobFiles(ctx, job.JobID)
	if err != nil {
		t.Fatalf("ListJobFiles: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("ListJobFiles = %d files, want 2", len(files))
	}
	if files[0].FileName != "a.flac" || files[1].FileName != "b.flac" {
		t.Fatalf("ListJobFiles order = [%s %s], want [a.flac b.flac]", files[0].FileName, files[1].FileName)
	}
	if !reflect.DeepEqual(files[1], job.Files[0]) {
		t.Fatalf("job file round-trip mismatch\n got: %#v\nwant: %#v", files[1], job.Files[0])
	}

	progress := files[0]
	progress.State = FileImported
	progress.BytesDone = 100
	progress.ContentID = "cid-a"
	progress.RelPath = "Artist/Album/a.flac"
	progress.AbsPath = "/library/Artist/Album/a.flac"
	progress.PinID = "pin-a"
	progress.Seedable = false
	progress.SeedabilityReason = "no_torrent_match"
	progress.TorrentFileIndex = -1
	progress.UpdatedAt = testTime(4 * time.Second)
	if err := store.UpsertJobFile(ctx, progress); err != nil {
		t.Fatalf("UpsertJobFile: %v", err)
	}
	extra := JobFile{
		JobID:     job.JobID,
		FileName:  "cover.jpg",
		State:     FileSkipped,
		SizeBytes: 10,
		UpdatedAt: testTime(5 * time.Second),
	}
	if err := store.UpsertJobFile(ctx, extra); err != nil {
		t.Fatalf("UpsertJobFile(extra): %v", err)
	}

	files, err = store.ListJobFiles(ctx, job.JobID)
	if err != nil {
		t.Fatalf("ListJobFiles(after upsert): %v", err)
	}
	if len(files) != 3 {
		t.Fatalf("ListJobFiles(after upsert) = %d files, want 3", len(files))
	}
	var gotProgress JobFile
	for _, f := range files {
		if f.FileName == "a.flac" {
			gotProgress = f
		}
	}
	if !reflect.DeepEqual(gotProgress, progress) {
		t.Fatalf("updated job file mismatch\n got: %#v\nwant: %#v", gotProgress, progress)
	}

	if err := store.UpsertJobFile(ctx, JobFile{FileName: "x.flac"}); err == nil {
		t.Fatal("UpsertJobFile without job id returned nil error")
	}
	if err := store.UpsertJobFile(ctx, JobFile{JobID: job.JobID}); err == nil {
		t.Fatal("UpsertJobFile without file name returned nil error")
	}

	if err := store.DeleteJob(ctx, job.JobID); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	if _, ok, err := store.GetJob(ctx, job.JobID); err != nil || ok {
		t.Fatalf("GetJob(after delete) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
	files, err = store.ListJobFiles(ctx, job.JobID)
	if err != nil {
		t.Fatalf("ListJobFiles(after delete): %v", err)
	}
	if len(files) != 0 {
		t.Fatalf("ListJobFiles(after delete) = %d files, want 0", len(files))
	}
	if err := store.DeleteJob(ctx, job.JobID); err != nil {
		t.Fatalf("DeleteJob(idempotent): %v", err)
	}
}

func TestStoreActiveJobsAndMarkInterrupted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, _ := newTestStore(t)

	active := []Job{
		testJob("job_queued", "item_a", []string{"a.flac"}, JobQueued, testTime(1*time.Second)),
		testJob("job_resolving", "item_b", []string{"b.flac"}, JobResolving, testTime(1*time.Second)),
		testJob("job_seeding", "item_c", []string{"c.flac"}, JobSeeding, testTime(1*time.Second)),
	}
	for _, job := range active {
		mustCreateJob(t, store, job)
	}
	terminal := []Job{
		testJob("job_completed", "item_d", []string{"d.flac"}, JobCompleted, testTime(1*time.Second)),
		testJob("job_failed", "item_e", []string{"e.flac"}, JobFailed, testTime(1*time.Second)),
	}
	for _, job := range terminal {
		mustCreateJob(t, store, job)
	}

	count, err := store.CountActiveJobs(ctx)
	if err != nil {
		t.Fatalf("CountActiveJobs: %v", err)
	}
	if count != len(active) {
		t.Fatalf("CountActiveJobs = %d, want %d", count, len(active))
	}

	changed, err := store.MarkInterrupted(ctx)
	if err != nil {
		t.Fatalf("MarkInterrupted: %v", err)
	}
	if changed != len(active) {
		t.Fatalf("MarkInterrupted = %d rows, want %d", changed, len(active))
	}
	for _, want := range active {
		got, ok, err := store.GetJob(ctx, want.JobID)
		if err != nil || !ok {
			t.Fatalf("GetJob(%s) = (%+v, %v, %v)", want.JobID, got, ok, err)
		}
		if got.State != JobInterrupted {
			t.Fatalf("GetJob(%s).State = %s, want interrupted", want.JobID, got.State)
		}
		if !got.UpdatedAt.After(testTime(1 * time.Second)) {
			t.Fatalf("GetJob(%s).UpdatedAt = %v, want after %v", want.JobID, got.UpdatedAt, testTime(time.Second))
		}
	}
	for _, want := range terminal {
		got, ok, err := store.GetJob(ctx, want.JobID)
		if err != nil || !ok {
			t.Fatalf("GetJob(%s) = (%+v, %v, %v)", want.JobID, got, ok, err)
		}
		if got.State != want.State {
			t.Fatalf("GetJob(%s).State = %s, want %s", want.JobID, got.State, want.State)
		}
	}

	count, err = store.CountActiveJobs(ctx)
	if err != nil {
		t.Fatalf("CountActiveJobs(after): %v", err)
	}
	if count != 0 {
		t.Fatalf("CountActiveJobs(after) = %d, want 0", count)
	}
	if changed, err = store.MarkInterrupted(ctx); err != nil || changed != 0 {
		t.Fatalf("MarkInterrupted(idempotent) = (%d, %v), want (0, nil)", changed, err)
	}
}

func TestStoreRequiresDatabase(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := NewStore(nil)
	if err := store.UpsertItem(ctx, Item{Identifier: "x"}, time.Time{}); err == nil {
		t.Fatal("UpsertItem on nil database returned nil error")
	}
	if _, _, err := store.GetItem(ctx, "x"); err == nil {
		t.Fatal("GetItem on nil database returned nil error")
	}
	if err := store.CreateJob(ctx, Job{JobID: "j", Identifier: "x"}); err == nil {
		t.Fatal("CreateJob on nil database returned nil error")
	}
	if _, _, err := store.GetJob(ctx, "j"); err == nil {
		t.Fatal("GetJob on nil database returned nil error")
	}
	if _, _, err := store.ListJobs(ctx, "", 0, 0); err == nil {
		t.Fatal("ListJobs on nil database returned nil error")
	}
	if _, err := store.ListJobFiles(ctx, "j"); err == nil {
		t.Fatal("ListJobFiles on nil database returned nil error")
	}
	if _, err := store.CountActiveJobs(ctx); err == nil {
		t.Fatal("CountActiveJobs on nil database returned nil error")
	}
	if _, err := store.MarkInterrupted(ctx); err == nil {
		t.Fatal("MarkInterrupted on nil database returned nil error")
	}
	if err := store.DeleteJob(ctx, "j"); err == nil {
		t.Fatal("DeleteJob on nil database returned nil error")
	}
}
