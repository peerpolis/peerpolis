package api

import (
	"context"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/peerpolis/peerpolis/internal/version"
	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
)

func TestM15PingAndGetNodeStatusShareVersion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client, cleanup := startTestDaemon(t, "m15-version-daemon", "127.0.0.1:0")
	defer cleanup()

	ping, err := client.Ping(ctx, &pbv1.PingRequest{})
	if err != nil {
		t.Fatalf("Ping: %v", err)
	}
	status, err := client.GetNodeStatus(ctx, &pbv1.GetNodeStatusRequest{})
	if err != nil {
		t.Fatalf("GetNodeStatus: %v", err)
	}

	if got, want := ping.GetVersion(), version.Short(); got != want {
		t.Fatalf("Ping.version = %q, want %q", got, want)
	}
	if got, want := status.GetVersion(), ping.GetVersion(); got != want {
		t.Fatalf("GetNodeStatus.version = %q, want Ping.version %q", got, want)
	}
	if status.GetVersion() == "0.10.0-dev" || strings.HasSuffix(status.GetVersion(), "-dev") {
		t.Fatalf("telemetry still reports the stale development suffix: %q", status.GetVersion())
	}
	semver := regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(\+[0-9A-Za-z.-]+)?$`)
	if !semver.MatchString(status.GetVersion()) {
		t.Fatalf("telemetry version %q is not valid SemVer", status.GetVersion())
	}
}
