package node

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/peerpolis/peerpolis/internal/config"
	"github.com/peerpolis/peerpolis/internal/storage"
)

// TestM19InitializeStorageRootsPreservesLibraryLayout proves that recording the observed
// storage layout never loses the library root, even when the configured library dir is
// empty, and that a library relocation is not rejected like a pool/cache relocation.
func TestM19InitializeStorageRootsPreservesLibraryLayout(t *testing.T) {
	ctx := context.Background()
	baseDir := t.TempDir()
	paths, err := config.ResolvePaths(baseDir)
	if err != nil {
		t.Fatalf("resolve paths: %v", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("ensure dirs: %v", err)
	}
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	repo := storage.NewRepository(db)

	const storeUUID = "m19-node-store"
	recordedLibrary := filepath.Join(baseDir, "recorded-library")
	if err := repo.UpsertStorageLayout(ctx, storage.StorageLayoutRecord{
		StoreUUID:  storeUUID,
		PoolDir:    paths.GroupPoolDir,
		CacheDir:   paths.StreamCacheDir,
		LibraryDir: recordedLibrary,
	}); err != nil {
		t.Fatalf("seed storage layout: %v", err)
	}

	// An empty configured library dir must keep the previously observed root.
	emptyLibrary := paths
	emptyLibrary.LibraryDir = ""
	if err := initializeStorageRoots(ctx, repo, emptyLibrary, storeUUID, "user-m19", Config{}); err != nil {
		t.Fatalf("initialize storage roots (empty library): %v", err)
	}
	layout, err := repo.GetStorageLayout(ctx)
	if err != nil {
		t.Fatalf("get storage layout: %v", err)
	}
	if layout.LibraryDir != recordedLibrary {
		t.Fatalf("layout library_dir = %q, want preserved %q", layout.LibraryDir, recordedLibrary)
	}

	// A configured library root is recorded even without AcceptStorageRelocation: the
	// ownership-marker check in library.New guards a foreign root instead.
	relocated := paths
	relocated.LibraryDir = filepath.Join(baseDir, "relocated-library")
	if err := initializeStorageRoots(ctx, repo, relocated, storeUUID, "user-m19", Config{}); err != nil {
		t.Fatalf("initialize storage roots (relocated library): %v", err)
	}
	layout, err = repo.GetStorageLayout(ctx)
	if err != nil {
		t.Fatalf("get storage layout (relocated): %v", err)
	}
	if layout.LibraryDir != relocated.LibraryDir {
		t.Fatalf("layout library_dir = %q, want %q", layout.LibraryDir, relocated.LibraryDir)
	}
	if layout.PoolDir != filepath.Clean(paths.GroupPoolDir) || layout.CacheDir != filepath.Clean(paths.StreamCacheDir) {
		t.Fatalf("layout pool/cache = %q/%q, want %q/%q",
			layout.PoolDir, layout.CacheDir, paths.GroupPoolDir, paths.StreamCacheDir)
	}
}

// TestM19ProtectedSharePathsIncludeLibrary proves a user share can never publish the
// daemon-owned library root in either direction.
func TestM19ProtectedSharePathsIncludeLibrary(t *testing.T) {
	paths, err := config.ResolvePaths(t.TempDir())
	if err != nil {
		t.Fatalf("resolve paths: %v", err)
	}
	protected := protectedSharePaths(paths)
	found := false
	for _, p := range protected {
		if p == paths.LibraryDir {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("protectedSharePaths() does not include %q: %v", paths.LibraryDir, protected)
	}
	if err := storage.ValidateProtectedPath(paths.LibraryDir, protected); err == nil {
		t.Fatal("sharing the library root must be rejected as a protected path")
	}
	if err := storage.ValidateProtectedPath(filepath.Join(paths.LibraryDir, "Artist"), protected); err == nil {
		t.Fatal("sharing a directory inside the library root must be rejected")
	}
}

// TestM19AcceptStorageRelocationPreservesLibraryDir proves that relocating pool/cache
// roots through the storage config service never erases the observed library root.
func TestM19AcceptStorageRelocationPreservesLibraryDir(t *testing.T) {
	ctx := context.Background()
	baseDir := t.TempDir()
	paths, err := config.ResolvePaths(baseDir)
	if err != nil {
		t.Fatalf("resolve paths: %v", err)
	}
	if err := paths.EnsureDirs(); err != nil {
		t.Fatalf("ensure dirs: %v", err)
	}
	db, err := storage.Open(ctx, paths.DBPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	repo := storage.NewRepository(db)

	const storeUUID = "m19-relocation-store"
	if err := repo.UpsertStorageLayout(ctx, storage.StorageLayoutRecord{
		StoreUUID:  storeUUID,
		PoolDir:    paths.GroupPoolDir,
		CacheDir:   paths.StreamCacheDir,
		LibraryDir: paths.LibraryDir,
	}); err != nil {
		t.Fatalf("seed storage layout: %v", err)
	}
	svc, err := storage.NewStorageConfigService(storage.StorageConfigServiceConfig{
		ActivePaths: paths,
		ConfigPath:  paths.ConfigPath,
		StoreUUID:   storeUUID,
		Repo:        repo,
	})
	if err != nil {
		t.Fatalf("new storage config service: %v", err)
	}
	if err := svc.AcceptRelocation(ctx); err != nil {
		t.Fatalf("accept storage relocation: %v", err)
	}
	layout, err := repo.GetStorageLayout(ctx)
	if err != nil {
		t.Fatalf("get storage layout: %v", err)
	}
	if layout.LibraryDir != paths.LibraryDir {
		t.Fatalf("layout library_dir = %q, want preserved %q", layout.LibraryDir, paths.LibraryDir)
	}
}

// TestM19NodeWiresContentLibrary proves node.New claims the library root, records it in the
// observed storage layout, and exposes it on the gRPC server.
func TestM19NodeWiresContentLibrary(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	n, err := New(ctx, Config{
		DataDir:                t.TempDir(),
		GRPCAddr:               "127.0.0.1:0",
		HTTPStreamAddr:         "127.0.0.1:0",
		P2PAddrs:               []string{"/ip4/127.0.0.1/tcp/0"},
		PrivateDirectAddr:      "127.0.0.1:0",
		PublicListenAddr:       "127.0.0.1:0",
		DeviceName:             "m19-node",
		Passphrase:             "m19-test-passphrase",
		DisableMDNS:            true,
		DisableDHT:             true,
		DisableNAT:             true,
		DisablePublicBTNetwork: true,
		Logger:                 logger,
	})
	if err != nil {
		t.Fatalf("node.New: %v", err)
	}
	t.Cleanup(func() {
		if stopErr := n.Stop(context.Background()); stopErr != nil {
			t.Errorf("node.Stop: %v", stopErr)
		}
	})

	if n.library == nil {
		t.Fatal("node.New did not construct the unified content library")
	}
	if n.library.Root() != n.paths.LibraryDir {
		t.Fatalf("library root = %q, want %q", n.library.Root(), n.paths.LibraryDir)
	}
	if n.library.MarkerState() != "ok" {
		t.Fatalf("library marker state = %q, want ok", n.library.MarkerState())
	}
	if _, statErr := os.Stat(n.paths.LibraryDir); statErr != nil {
		t.Fatalf("library root does not exist: %v", statErr)
	}
	layout, err := n.repo.GetStorageLayout(ctx)
	if err != nil {
		t.Fatalf("get storage layout: %v", err)
	}
	if layout.LibraryDir != filepath.Clean(n.paths.LibraryDir) {
		t.Fatalf("layout library_dir = %q, want %q", layout.LibraryDir, n.paths.LibraryDir)
	}
}
