package main

import (
	"bytes"
	"context"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/api"
	"github.com/peerpolis/peerpolis/internal/storage"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
)

func m35CLIField(text, key string) string {
	for _, line := range strings.Split(text, "\n") {
		for _, field := range strings.Fields(line) {
			if strings.HasPrefix(field, key+"=") {
				return strings.TrimPrefix(field, key+"=")
			}
		}
	}
	return ""
}

func TestM35CLIRemoteTokenLifecycle(t *testing.T) {
	ctx := context.Background()
	db, err := storage.Open(ctx, filepath.Join(t.TempDir(), "db", "peerpolis.db"))
	if err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	defer func() { _ = db.Close(ctx) }()

	tokens, err := api.NewRemoteTokenService(storage.NewRepository(db), nil, nil, 100)
	if err != nil {
		t.Fatalf("NewRemoteTokenService: %v", err)
	}
	grpcSrv := &api.GRPCServer{}
	grpcSrv.AttachRemoteControl(tokens, nil)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := grpc.NewServer()
	pbv1.RegisterDaemonServiceServer(server, grpcSrv)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() { server.Stop() })
	addr := lis.Addr().String()

	var out bytes.Buffer
	if err := run([]string{"--addr", addr, "remote", "token", "create", "--label", "phone"}, &out); err != nil {
		t.Fatalf("remote token create: %v", err)
	}
	created := out.String()
	secret := m35CLIField(created, "token")
	tokenID := m35CLIField(created, "token_id")
	if !strings.HasPrefix(secret, api.RemoteTokenPrefix) || tokenID == "" {
		t.Fatalf("create output missing token fields: %s", created)
	}
	if !strings.Contains(created, "WARNING") {
		t.Fatalf("create output missing the copy-once warning: %s", created)
	}

	// List never prints the secret.
	out.Reset()
	if err := run([]string{"--addr", addr, "remote", "token", "list"}, &out); err != nil {
		t.Fatalf("remote token list: %v", err)
	}
	listed := out.String()
	if strings.Contains(listed, secret) || strings.Contains(listed, api.RemoteTokenPrefix) {
		t.Fatalf("list leaked a secret: %s", listed)
	}
	if !strings.Contains(listed, "label=phone") || !strings.Contains(listed, "status=active") {
		t.Fatalf("list output = %s", listed)
	}

	// Info reports the disabled console and the token count without secrets.
	out.Reset()
	if err := run([]string{"--addr", addr, "remote", "info"}, &out); err != nil {
		t.Fatalf("remote info: %v", err)
	}
	info := out.String()
	if !strings.Contains(info, "enabled=false") || !strings.Contains(info, "tokens_active=1") {
		t.Fatalf("info output = %s", info)
	}
	if strings.Contains(info, secret) {
		t.Fatalf("info leaked the secret")
	}

	// Revoke is idempotent and reflected by list.
	out.Reset()
	if err := run([]string{"--addr", addr, "remote", "token", "revoke", tokenID}, &out); err != nil {
		t.Fatalf("remote token revoke: %v", err)
	}
	if !strings.Contains(out.String(), "revoked=true") {
		t.Fatalf("revoke output = %s", out.String())
	}
	out.Reset()
	if err := run([]string{"--addr", addr, "remote", "token", "revoke", tokenID}, &out); err != nil {
		t.Fatalf("second remote token revoke: %v", err)
	}
	if !strings.Contains(out.String(), "revoked=false") || !strings.Contains(out.String(), "already_revoked=true") {
		t.Fatalf("second revoke output = %s", out.String())
	}
	out.Reset()
	if err := run([]string{"--addr", addr, "remote", "token", "list"}, &out); err != nil {
		t.Fatalf("remote token list after revoke: %v", err)
	}
	if !strings.Contains(out.String(), "status=revoked") {
		t.Fatalf("list after revoke = %s", out.String())
	}

	// Missing label is a client-side error.
	if err := run([]string{"--addr", addr, "remote", "token", "create"}, &bytes.Buffer{}); err == nil {
		t.Fatalf("create without --label must fail")
	}
}
