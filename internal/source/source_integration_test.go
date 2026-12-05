package source

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/peerpolis/peerpolis/internal/control"
	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
	"github.com/peerpolis/peerpolis/internal/data"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

type fakeTransfers struct {
	mu       sync.Mutex
	statuses map[string]*pbv1.TransferStatus
}

func newFakeTransfers() *fakeTransfers {
	return &fakeTransfers{statuses: make(map[string]*pbv1.TransferStatus)}
}

func (f *fakeTransfers) set(id string, state pbv1.TransferState, bytes uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses[id] = &pbv1.TransferStatus{TransferId: id, State: state, BytesDownloaded: bytes, TotalBytes: bytes}
}

func (f *fakeTransfers) Get(id string) *pbv1.TransferStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.statuses[id]
}

func (f *fakeTransfers) Snapshot(_ data.TransferFilter) []*pbv1.TransferStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*pbv1.TransferStatus, 0, len(f.statuses))
	for _, st := range f.statuses {
		out = append(out, st)
	}
	return out
}

type fakeRetention struct {
	mu       sync.Mutex
	retained map[string]time.Time
}

func newFakeRetention() *fakeRetention {
	return &fakeRetention{retained: make(map[string]time.Time)}
}

func (f *fakeRetention) RetainDebridSource(infoHashHex string, fileIndex int, until time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retained[fillKey(infoHashHex, int32(fileIndex))] = until
	return nil
}

func (f *fakeRetention) ReleaseDebridSource(infoHashHex string, fileIndex int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.retained, fillKey(infoHashHex, int32(fileIndex)))
}

func (f *fakeRetention) isRetained(hash string, fileIndex int32) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.retained[fillKey(hash, fileIndex)]
	return ok
}

type sourceTestNode struct {
	host *control.Host
	svc  *Service
}

func startSourceNode(t *testing.T, cfg Config, transfers *fakeTransfers, retention *fakeRetention, device string, opts ...func(*Deps)) *sourceTestNode {
	t.Helper()
	ctx := context.Background()
	id, err := ppcrypto.GenerateIdentity(device, time.Now().UTC(), 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	host, err := control.NewHost(ctx, id, control.HostConfig{
		ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/quic-v1", "/ip4/127.0.0.1/tcp/0"},
		EnableMDNS:  false,
		EnableDHT:   false,
		EnableNAT:   false,
	})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Close() })
	manifestsDir := filepath.Join(t.TempDir(), "manifests")
	if err := os.MkdirAll(manifestsDir, 0o750); err != nil {
		t.Fatalf("mkdir manifests: %v", err)
	}
	deps := Deps{
		Host:         host,
		Identity:     id,
		Transfers:    transfers,
		Retention:    retention,
		ManifestsDir: manifestsDir,
		PublicBTAddrs: func() []string {
			return nil
		},
	}
	for _, opt := range opts {
		opt(&deps)
	}
	svc, err := New(cfg, deps)
	if err != nil {
		t.Fatalf("New source service: %v", err)
	}
	svc.Start()
	t.Cleanup(func() { _ = svc.Close() })
	return &sourceTestNode{host: host, svc: svc}
}

func (n *sourceTestNode) connect(t *testing.T, other *sourceTestNode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := n.host.ConnectMultiaddr(ctx, other.host.FullAddrs()[0]); err != nil {
		t.Fatalf("ConnectMultiaddr: %v", err)
	}
}

func buildTestMetainfo(t *testing.T) (*metainfo.MetaInfo, string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "track.mp3"), bytes.Repeat([]byte("peerpolis-m18"), 4096), 0o600); err != nil {
		t.Fatalf("write fixture: %v", err)
	}
	info := metainfo.Info{PieceLength: 16 * 1024}
	if err := info.BuildFromFilePath(dir); err != nil {
		t.Fatalf("BuildFromFilePath: %v", err)
	}
	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatalf("bencode: %v", err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: infoBytes}
	return mi, mi.HashInfoBytes().HexString()
}

func waitSourceState(t *testing.T, svc *Service, requestID, want string) *pbv1.GetDebridSourceStatusResponse {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, ok := svc.GetSourceStatus(requestID)
		if ok && resp.GetState() == protoState(want) {
			return resp
		}
		time.Sleep(25 * time.Millisecond)
	}
	resp, _ := svc.GetSourceStatus(requestID)
	t.Fatalf("timed out waiting for source state %s; last=%+v", want, resp)
	return nil
}

func TestSourceFillEndToEnd(t *testing.T) {
	transfers := newFakeTransfers()
	retention := newFakeRetention()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, retention, "owner")
	requester := startSourceNode(t, Config{}, transfers, retention, "requester")
	requester.connect(t, owner)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fills, err := owner.svc.WatchFills(ctx)
	if err != nil {
		t.Fatalf("WatchFills: %v", err)
	}
	_, hash := buildTestMetainfo(t)

	requestID, state, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID:    owner.host.PeerID().String(),
		InfoHash:  hash,
		FileIndex: 0,
		Timeout:   15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	if state != pbv1.DebridSourceState_DEBRID_SOURCE_STATE_QUEUED {
		t.Fatalf("initial state = %v, want QUEUED", state)
	}
	var event *pbv1.DebridSourceFillEvent
	select {
	case event = <-fills:
	case <-time.After(5 * time.Second):
		t.Fatalf("owner did not receive fill event")
	}
	if event.GetInfoHash() != hash || event.GetFileIndex() != 0 {
		t.Fatalf("fill event mismatch: %+v", event)
	}
	if !owner.svc.ObserveTransferOpened(hash, 0, "transfer-1") {
		t.Fatalf("ObserveTransferOpened returned false")
	}
	transfers.set("transfer-1", pbv1.TransferState_TRANSFER_STATE_SEEDING, 12345)
	resp := waitSourceState(t, requester.svc, requestID, stateVerified)
	if resp.GetVerifiedBytes() != 12345 {
		t.Fatalf("verified bytes = %d, want 12345", resp.GetVerifiedBytes())
	}
	if !retention.isRetained(hash, 0) {
		t.Fatalf("owner did not retain verified source cache")
	}
	info := owner.svc.Info()
	if info.GetFillsToday() != 1 || info.GetBytesFetchedToday() != 12345 {
		t.Fatalf("budget counters = %+v", info)
	}
}

func TestSourceFillDeclinedByClient(t *testing.T) {
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open"}, transfers, newFakeRetention(), "owner")
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fills, err := owner.svc.WatchFills(ctx)
	if err != nil {
		t.Fatalf("WatchFills: %v", err)
	}
	_, hash := buildTestMetainfo(t)
	requestID, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("RequestSource: %v", err)
	}
	var event *pbv1.DebridSourceFillEvent
	select {
	case event = <-fills:
	case <-time.After(5 * time.Second):
		t.Fatalf("no fill event")
	}
	if err := owner.svc.ReportFill(event.GetRequestId(), false, errProviderNoCache); err != nil {
		t.Fatalf("ReportFill: %v", err)
	}
	resp := waitSourceState(t, requester.svc, requestID, stateFailed)
	if resp.GetErrorCode() != errProviderNoCache {
		t.Fatalf("error code = %q, want %q", resp.GetErrorCode(), errProviderNoCache)
	}
}

func TestSourcePolicyAllowlistRejectsUnlisted(t *testing.T) {
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "allowlist", Allowlist: []string{"someone-else"}}, transfers, newFakeRetention(), "owner")
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, hash := buildTestMetainfo(t)
	_, _, err := requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 10 * time.Second,
	})
	var rejected *RejectedError
	if !errors.As(err, &rejected) || rejected.Reason != errPolicyDenied {
		t.Fatalf("err = %v, want RejectedError POLICY_DENIED", err)
	}
}

func TestSourceQuotaPerRequester(t *testing.T) {
	transfers := newFakeTransfers()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open", MaxRequestsPerDay: 1}, transfers, newFakeRetention(), "owner")
	requester := startSourceNode(t, Config{}, transfers, newFakeRetention(), "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	fills, err := owner.svc.WatchFills(ctx)
	if err != nil {
		t.Fatalf("WatchFills: %v", err)
	}
	_, hash := buildTestMetainfo(t)
	_, _, err = requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, Timeout: 15 * time.Second,
	})
	if err != nil {
		t.Fatalf("first request: %v", err)
	}
	select {
	case <-fills:
	case <-time.After(5 * time.Second):
		t.Fatalf("no fill event")
	}
	_, _, err = requester.svc.RequestSource(ctx, RequesterRequest{
		PeerID: owner.host.PeerID().String(), InfoHash: hash, FileIndex: 0, Timeout: 15 * time.Second,
	})
	var rejected *RejectedError
	if !errors.As(err, &rejected) || rejected.Reason != errQuotaExceeded {
		t.Fatalf("second request err = %v, want QUOTA_EXCEEDED", err)
	}
}

func TestSourceCacheBudgetEvictsOldestRetained(t *testing.T) {
	transfers := newFakeTransfers()
	retention := newFakeRetention()
	owner := startSourceNode(t, Config{Enabled: true, Policy: "open", MaxCacheBytes: 100, MaxConcurrentFills: 2}, transfers, retention, "owner")
	requester := startSourceNode(t, Config{}, transfers, retention, "requester")
	requester.connect(t, owner)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	fills, err := owner.svc.WatchFills(ctx)
	if err != nil {
		t.Fatalf("WatchFills: %v", err)
	}
	dir1 := t.TempDir()
	if err := writeTestFile(dir1); err != nil {
		t.Fatalf("fixture1: %v", err)
	}
	info1 := metainfo.Info{PieceLength: 16 * 1024}
	if err := info1.BuildFromFilePath(dir1); err != nil {
		t.Fatalf("info1: %v", err)
	}
	b1, _ := bencode.Marshal(info1)
	miA := &metainfo.MetaInfo{InfoBytes: b1}
	hashA := miA.HashInfoBytes().HexString()

	dir2 := t.TempDir()
	if err := writeTestFile(dir2); err != nil {
		t.Fatalf("fixture2: %v", err)
	}
	info2 := metainfo.Info{PieceLength: 16 * 1024}
	if err := info2.BuildFromFilePath(dir2); err != nil {
		t.Fatalf("info2: %v", err)
	}
	b2, _ := bencode.Marshal(info2)
	miB := &metainfo.MetaInfo{InfoBytes: b2}
	hashB := miB.HashInfoBytes().HexString()
	if hashA == hashB {
		t.Fatalf("test fixtures hashed identically")
	}

	reqA, _, err := requester.svc.RequestSource(ctx, RequesterRequest{PeerID: owner.host.PeerID().String(), InfoHash: hashA, Timeout: 20 * time.Second})
	if err != nil {
		t.Fatalf("request A: %v", err)
	}
	<-fills
	if !owner.svc.ObserveTransferOpened(hashA, 0, "tx-a") {
		t.Fatalf("observe A")
	}
	transfers.set("tx-a", pbv1.TransferState_TRANSFER_STATE_SEEDING, 80)
	waitSourceState(t, requester.svc, reqA, stateVerified)

	reqB, _, err := requester.svc.RequestSource(ctx, RequesterRequest{PeerID: owner.host.PeerID().String(), InfoHash: hashB, Timeout: 20 * time.Second})
	if err != nil {
		t.Fatalf("request B: %v", err)
	}
	<-fills
	if !owner.svc.ObserveTransferOpened(hashB, 0, "tx-b") {
		t.Fatalf("observe B")
	}
	transfers.set("tx-b", pbv1.TransferState_TRANSFER_STATE_SEEDING, 80)
	waitSourceState(t, requester.svc, reqB, stateVerified)

	respA := waitSourceState(t, requester.svc, reqA, stateExpired)
	if respA.GetState() != protoState(stateExpired) {
		t.Fatalf("oldest retained fill not expired: %+v", respA)
	}
	if !retention.isRetained(hashB, 0) {
		t.Fatalf("newest retained fill missing")
	}
	if retention.isRetained(hashA, 0) {
		t.Fatalf("evicted fill still retained")
	}
}
