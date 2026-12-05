package source

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/data"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

// fakeMetaInfoResolver delegates to the real data-plane verifier.
type fakeMetaInfoResolver struct{}

func (fakeMetaInfoResolver) VerifyMetaInfoFiles(raw []byte, infoHash string) (*data.VerifiedMetaInfo, error) {
	return data.VerifyMetaInfoFiles(raw, infoHash)
}

// fakeCloseTransfer records CloseTransfer calls.
type fakeCloseTransfer struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakeCloseTransfer) Close(_ context.Context, in data.CloseTransferInput) (*data.CloseTransferResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, in.TransferID)
	return &data.CloseTransferResult{InfoHash: "closed", TransferIDs: []string{in.TransferID}}, nil
}

func (f *fakeCloseTransfer) called() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func testMetainfoBytes(t *testing.T) ([]byte, string) {
	t.Helper()
	mi, hash := buildTestMetainfo(t)
	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		t.Fatalf("write metainfo: %v", err)
	}
	return buf.Bytes(), hash
}

func metaFromBytes(t *testing.T, raw []byte, hash string, fileIndex int32) fillMeta {
	t.Helper()
	verified, err := data.VerifyMetaInfoFiles(raw, hash)
	if err != nil {
		t.Fatalf("verify metainfo: %v", err)
	}
	meta, ok := fillMetaFromVerified(verified, fileIndex, pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_REQUEST)
	if !ok {
		t.Fatalf("file index %d not in metainfo", fileIndex)
	}
	return meta
}

func waitFillTerminal(t *testing.T, f *fillState, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		terminal := f.terminal
		f.mu.Unlock()
		if terminal {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("fill did not become terminal")
}

func TestFillEventResolvesPathFromRequestMetainfo(t *testing.T) {
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, newFakeRetention(), "owner",
		func(d *Deps) { d.MetaInfo = fakeMetaInfoResolver{} })
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fills, err := owner.svc.WatchFills(ctx)
	if err != nil {
		t.Fatalf("WatchFills: %v", err)
	}
	raw, hash := testMetainfoBytes(t)
	requestID, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID:    owner.host.PeerID().String(),
		InfoHash:  hash,
		FileIndex: 0,
		Metainfo:  raw,
		Timeout:   15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	select {
	case ev := <-fills:
		if ev.GetMetadataSource() != pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_REQUEST {
			t.Fatalf("metadata_source = %v, want REQUEST", ev.GetMetadataSource())
		}
		if !strings.HasSuffix(ev.GetFilePath(), "track.mp3") {
			t.Fatalf("file_path = %q, want track.mp3 suffix", ev.GetFilePath())
		}
		if ev.GetFileSize() == 0 {
			t.Fatal("file_size must be resolved")
		}
		if len(ev.GetFiles()) != 1 || ev.GetFiles()[0].GetFileIndex() != 0 {
			t.Fatalf("files summary = %+v", ev.GetFiles())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("owner did not receive fill event")
	}
	if _, err := owner.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER); err != nil {
		t.Fatalf("cleanup cancel: %v", err)
	}
}

func TestFillEventReportsNoMetadataWithoutMetainfo(t *testing.T) {
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, newFakeRetention(), "owner",
		func(d *Deps) { d.MetaInfo = fakeMetaInfoResolver{} })
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fills, err := owner.svc.WatchFills(ctx)
	if err != nil {
		t.Fatalf("WatchFills: %v", err)
	}
	_, hash := testMetainfoBytes(t)
	requestID, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	select {
	case ev := <-fills:
		if ev.GetMetadataSource() != pbv1.DebridSourceMetadataSource_DEBRID_SOURCE_METADATA_SOURCE_NONE {
			t.Fatalf("metadata_source = %v, want NONE", ev.GetMetadataSource())
		}
		if ev.GetFilePath() != "" {
			t.Fatalf("file_path = %q, want empty", ev.GetFilePath())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("owner did not receive fill event")
	}
	_, _ = owner.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER)
}

func TestOwnerCancelFetchingClosesTransferAndChargesBudget(t *testing.T) {
	transfers := newFakeTransfers()
	retention := newFakeRetention()
	closer := &fakeCloseTransfer{}
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, retention, "owner",
		func(d *Deps) { d.CloseTransfer = closer.Close })
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fills, _ := owner.svc.WatchFills(ctx)
	_, hash := testMetainfoBytes(t)
	requestID, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	<-fills
	if !owner.svc.ObserveTransferOpened(hash, 0, "tx-cancel") {
		t.Fatal("ObserveTransferOpened returned false")
	}
	transfers.set("tx-cancel", pbv1.TransferState_TRANSFER_STATE_DOWNLOADING, 4096)

	outcomes, err := owner.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER)
	if err != nil || len(outcomes) != 1 {
		t.Fatalf("CancelRequest = %+v, %v", outcomes, err)
	}
	out := outcomes[0]
	if out.GetState() != pbv1.DebridSourceState_DEBRID_SOURCE_STATE_CANCELLED {
		t.Fatalf("state = %v, want CANCELLED", out.GetState())
	}
	if !out.GetProviderSpendStopped() || !out.GetProviderSpendAlreadyCommitted() {
		t.Fatalf("spend honesty booleans = %+v", out)
	}
	if got := closer.called(); len(got) != 1 || got[0] != "tx-cancel" {
		t.Fatalf("CloseTransfer calls = %v", got)
	}
	waitSourceState(t, requester.svc, requestID, stateCancelled)
	info := owner.svc.Info()
	if info.GetBytesFetchedToday() != 4096 {
		t.Fatalf("budget bytes = %d, want 4096", info.GetBytesFetchedToday())
	}
}

func TestCancelVerifiedKeepsSeedingUntilOwnerRevokes(t *testing.T) {
	transfers := newFakeTransfers()
	retention := newFakeRetention()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, retention, "owner")
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fills, _ := owner.svc.WatchFills(ctx)
	_, hash := testMetainfoBytes(t)
	requestID, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	<-fills
	if !owner.svc.ObserveTransferOpened(hash, 0, "tx-verified") {
		t.Fatal("ObserveTransferOpened returned false")
	}
	transfers.set("tx-verified", pbv1.TransferState_TRANSFER_STATE_SEEDING, 5000)
	waitSourceState(t, requester.svc, requestID, stateVerified)
	if !retention.isRetained(hash, 0) {
		t.Fatal("verified fill not retained")
	}

	outcomes, err := requester.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER)
	if err != nil || len(outcomes) != 1 {
		t.Fatalf("requester cancel = %+v, %v", outcomes, err)
	}
	out := outcomes[0]
	if out.GetState() != pbv1.DebridSourceState_DEBRID_SOURCE_STATE_CANCELLED {
		t.Fatalf("requester state = %v, want CANCELLED", out.GetState())
	}
	if !out.GetOwnerFillMayContinue() || !out.GetRetentionContinues() {
		t.Fatalf("requester must know the owner keeps seeding: %+v", out)
	}
	if !retention.isRetained(hash, 0) {
		t.Fatal("requester cancel must not release the owner's retention")
	}

	ownerOut, err := owner.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER)
	if err != nil || len(ownerOut) != 1 {
		t.Fatalf("owner revoke = %+v, %v", ownerOut, err)
	}
	if ownerOut[0].GetState() != pbv1.DebridSourceState_DEBRID_SOURCE_STATE_CANCELLED {
		t.Fatalf("owner revoke state = %v", ownerOut[0].GetState())
	}
	if retention.isRetained(hash, 0) {
		t.Fatal("owner revoke after verified must release retention")
	}
}

func TestCancelIsIdempotentAndUnknownIsNotFound(t *testing.T) {
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, newFakeRetention(), "owner")
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fills, _ := owner.svc.WatchFills(ctx)
	_, hash := testMetainfoBytes(t)
	requestID, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	<-fills
	if _, err := owner.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER); err != nil {
		t.Fatalf("first cancel: %v", err)
	}
	out, err := owner.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER)
	if err != nil || len(out) != 1 || !out[0].GetAlreadyTerminal() {
		t.Fatalf("second cancel = %+v, %v (want idempotent already_terminal)", out, err)
	}
	if _, err := owner.svc.CancelRequest(ctx, "does-not-exist", pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_OWNER); !errors.Is(err, ErrRequestNotFound) {
		t.Fatalf("unknown cancel error = %v, want ErrRequestNotFound", err)
	}
}

func TestRequesterCancelStopsQueuedFill(t *testing.T) {
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, newFakeRetention(), "owner")
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// No WatchFills subscriber: the fill waits for a local client, i.e. stays QUEUED.
	_, hash := testMetainfoBytes(t)
	requestID, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	out, err := requester.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER)
	if err != nil || len(out) != 1 {
		t.Fatalf("requester cancel = %+v, %v", out, err)
	}
	if !out[0].GetCancelConfirmed() || !out[0].GetOwnerCancelSupported() {
		t.Fatalf("cancel must be acknowledged by a capable owner: %+v", out[0])
	}
	if out[0].GetOwnerFillMayContinue() {
		t.Fatalf("stopped queued fill must not report owner_fill_may_continue: %+v", out[0])
	}
	owner.svc.mu.Lock()
	_, stillThere := owner.svc.byRequest[requestID]
	owner.svc.mu.Unlock()
	if stillThere {
		t.Fatal("owner fill was not cancelled")
	}
}

func TestOldPeerWithoutCapabilityDegradesHonestly(t *testing.T) {
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, newFakeRetention(), "owner")
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_, hash := testMetainfoBytes(t)
	requestID, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	// Simulate a 0.19.0 owner: it never advertised cancel_fill_v1.
	requester.svc.mu.Lock()
	st := requester.svc.requesters[requestID]
	requester.svc.mu.Unlock()
	st.mu.Lock()
	st.cancelSupported = false
	st.mu.Unlock()
	out, err := requester.svc.CancelRequest(ctx, requestID, pbv1.DebridSourceRole_DEBRID_SOURCE_ROLE_REQUESTER)
	if err != nil || len(out) != 1 {
		t.Fatalf("cancel = %+v, %v", out, err)
	}
	if out[0].GetCancelConfirmed() || out[0].GetOwnerCancelSupported() {
		t.Fatalf("must not claim owner confirmation without capability: %+v", out[0])
	}
	if !out[0].GetOwnerFillMayContinue() {
		t.Fatalf("must warn that the owner fill may continue: %+v", out[0])
	}
}

func TestCompletedIsNotVerifiedAndSeedingIs(t *testing.T) {
	var clockMS atomic.Int64
	base := time.Now().UTC()
	clockMS.Store(base.UnixMilli())
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, VerificationGraceSeconds: 1}, transfers, newFakeRetention(), "owner",
		func(d *Deps) { d.Clock = func() time.Time { return time.UnixMilli(clockMS.Load()).UTC() } })
	_, hash := testMetainfoBytes(t)
	f := newFillState("fill-unverified", hash, 0, 0, nil, "u", "p", base, fillMeta{})
	if !f.observe("tx-completed") {
		t.Fatal("observe failed")
	}
	owner.svc.mu.Lock()
	owner.svc.fills[f.key] = f
	owner.svc.byRequest[f.requestID] = f
	owner.svc.mu.Unlock()
	transfers.set("tx-completed", pbv1.TransferState_TRANSFER_STATE_COMPLETED, 777)
	go owner.svc.monitorTransfer(f, 10*time.Second)
	// Advance past the verification grace without a SEEDING transition.
	time.Sleep(300 * time.Millisecond)
	clockMS.Store(base.Add(2 * time.Second).UnixMilli())
	waitFillTerminal(t, f, 5*time.Second)
	f.mu.Lock()
	state, errCode := f.state, f.errorCode
	f.mu.Unlock()
	if state != stateFailed || errCode != errUnverified {
		t.Fatalf("completed-only fill = %s/%s, want FAILED/UNVERIFIED", state, errCode)
	}

	g := newFillState("fill-verified", hash, 0, 0, nil, "u", "p", base, fillMeta{})
	_ = g.observe("tx-seeding")
	owner.svc.mu.Lock()
	owner.svc.fills[g.key] = g
	owner.svc.byRequest[g.requestID] = g
	owner.svc.mu.Unlock()
	transfers.set("tx-seeding", pbv1.TransferState_TRANSFER_STATE_SEEDING, 888)
	go owner.svc.monitorTransfer(g, 10*time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		g.mu.Lock()
		st := g.state
		g.mu.Unlock()
		if st == stateVerified {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("seeding transfer was not reported VERIFIED")
}

func TestRestartRecoveryMarksInterruptedAndLists(t *testing.T) {
	shared := NewMemoryStore()
	now := time.Now().UTC()
	if err := shared.Upsert(context.Background(), Record{
		RequestID: "old-fill", Role: RoleOwner, State: stateFetching,
		InfoHash: "aa", FileIndex: 1, CreatedAt: now.Add(-time.Minute), UpdatedAt: now.Add(-time.Minute),
		FillKey: "aa|1", RequesterUserID: "u-owner", RequesterPeerID: "peer-owner",
	}); err != nil {
		t.Fatalf("seed store: %v", err)
	}
	retention := newFakeRetention()
	retention.retained[fillKey("aa", 1)] = now.Add(time.Hour)
	owner := startSourceNode(t, Config{Enabled: true}, newFakeTransfers(), retention, "owner",
		func(d *Deps) { d.Store = shared })
	// Start() runs recovery during construction helper; the marker must be released.
	rows, _, err := owner.svc.ListRequests(context.Background(), ListFilter{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("ListRequests = %+v, %v", rows, err)
	}
	if rows[0].GetState() != pbv1.DebridSourceState_DEBRID_SOURCE_STATE_FAILED || rows[0].GetErrorCode() != errInterrupted {
		t.Fatalf("recovered row = %+v, want FAILED/INTERRUPTED", rows[0])
	}
	if retention.isRetained("aa", 1) {
		t.Fatal("restart recovery must release owner retention")
	}
}

func TestListPaginationAndRequesterIdentityMinimisation(t *testing.T) {
	shared := NewMemoryStore()
	svc := startSourceNode(t, Config{Enabled: true}, newFakeTransfers(), newFakeRetention(), "owner",
		func(d *Deps) { d.Store = shared })
	// Seed after Start so restart recovery does not rewrite the timestamps.
	base := time.Now().UTC()
	ownerRow := Record{
		RequestID: "a-owner", Role: RoleOwner, State: stateVerified, InfoHash: "bb", FileIndex: 2,
		RequesterUserID: "u-sensitive", RequesterPeerID: "peer-sensitive",
		CreatedAt: base, UpdatedAt: base.Add(2 * time.Second), RetainedUntil: base.Add(time.Hour),
		FillKey: "bb|2",
	}
	requesterRow := Record{
		RequestID: "a-requester", Role: RoleRequester, State: stateCancelled, InfoHash: "bb", FileIndex: 2,
		CreatedAt: base, UpdatedAt: base.Add(time.Second), CancelSource: "requester", CancelConfirmed: true,
	}
	for _, rec := range []Record{ownerRow, requesterRow} {
		if err := shared.Upsert(context.Background(), rec); err != nil {
			t.Fatalf("seed store: %v", err)
		}
	}

	page1, next, err := svc.svc.ListRequests(context.Background(), ListFilter{Limit: 1})
	if err != nil || len(page1) != 1 || next == "" {
		t.Fatalf("page1 = %+v next=%q err=%v", page1, next, err)
	}
	if page1[0].GetRequestId() != "a-owner" {
		t.Fatalf("first page = %q, want newest row a-owner", page1[0].GetRequestId())
	}
	if page1[0].GetRequesterUserId() != "u-sensitive" {
		t.Fatalf("owner row must expose requester identity")
	}
	page2, next2, err := svc.svc.ListRequests(context.Background(), ListFilter{Limit: 1, PageToken: next})
	if err != nil || len(page2) != 1 || next2 != "" {
		t.Fatalf("page2 = %+v next=%q err=%v", page2, next2, err)
	}
	if page2[0].GetRequesterUserId() != "" || page2[0].GetRequesterPeerId() != "" {
		t.Fatalf("requester row must not expose requester identity: %+v", page2[0])
	}
}

func TestSQLStoreRoundTripAndMigration(t *testing.T) {
	db, err := storage.Open(context.Background(), filepath.Join(t.TempDir(), "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = db.Close(context.Background()) }()
	store, err := NewSQLStore(db.SQL())
	if err != nil {
		t.Fatalf("NewSQLStore: %v", err)
	}
	now := time.Now().UTC()
	rec := Record{
		RequestID: "sql-fill", Role: RoleOwner, State: stateVerified, InfoHash: "cc", FileIndex: 3,
		ExpectedSize: 1234, FileSize: 1234, FilePath: "Album/track.flac", MimeType: "audio/flac",
		RequesterUserID: "u1", RequesterPeerID: "p1", FillKey: "cc|3",
		RetainedUntil: now.Add(time.Hour), CreatedAt: now, UpdatedAt: now,
	}
	if err := store.Upsert(context.Background(), rec); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	got, err := store.Get(context.Background(), "sql-fill", RoleOwner)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.RequestID != rec.RequestID || got.FilePath != rec.FilePath || got.RetainedUntil.UnixMilli() != rec.RetainedUntil.UnixMilli() {
		t.Fatalf("roundtrip mismatch: %+v", got)
	}
	owners, err := store.MarkInterrupted(context.Background(), now)
	if err != nil || len(owners) != 1 {
		t.Fatalf("MarkInterrupted = %+v, %v", owners, err)
	}
	got, _ = store.Get(context.Background(), "sql-fill", RoleOwner)
	if got.State != stateFailed || got.ErrorCode != errInterrupted || !got.RetainedUntil.IsZero() {
		t.Fatalf("interrupted row = %+v", got)
	}
	if _, err := store.Get(context.Background(), "missing", RoleOwner); !errors.Is(err, ErrRecordNotFound) {
		t.Fatalf("missing get error = %v", err)
	}
}
