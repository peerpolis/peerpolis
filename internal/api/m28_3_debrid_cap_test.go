package api

import (
	"fmt"
	"strings"
	"testing"

	"github.com/peerpolis/peerpolis/internal/data"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Core M28.3: hitting the per-torrent open-file cap is a retryable resource condition,
// not a malformed request, and the mapped message must not leak the source.
func TestM28_3CapErrorIsResourceExhausted(t *testing.T) {
	cause := fmt.Errorf("%w: 32 of 32 files open for this torrent", data.ErrDebridStreamLimitReached)
	err := mapDebridGRPCError("open debrid public stream", cause)
	if code := status.Code(err); code != codes.ResourceExhausted {
		t.Fatalf("m28.3: cap error code = %v, want ResourceExhausted", code)
	}
	msg := status.Convert(err).Message()
	for _, leak := range []string{"http://", "https://", "token=", "?token"} {
		if strings.Contains(msg, leak) {
			t.Fatalf("m28.3: cap error message leaked %q: %s", leak, msg)
		}
	}
	if !strings.Contains(msg, "32 of 32") {
		t.Fatalf("m28.3: cap error message should carry the counts, got %q", msg)
	}
}

// A resource-exhausted refusal must be distinguishable from the async failure state: the
// mapping for a genuinely failed stream stays FailedPrecondition.
func TestM28_3CapErrorDiffersFromFailedStream(t *testing.T) {
	failed := mapDebridGRPCError("open debrid public stream", data.ErrDebridStreamFailed)
	if code := status.Code(failed); code != codes.FailedPrecondition {
		t.Fatalf("m28.3: stream-failed code = %v, want FailedPrecondition", code)
	}
}
