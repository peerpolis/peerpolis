package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	pbv1 "github.com/peerpolis/peerpolis/pkg/protocol/v1"
	"google.golang.org/grpc"
)

type fakeM203YouTubeClient struct {
	pbv1.DaemonServiceClient
	cfg *pbv1.YouTubeConfig
}

func (f *fakeM203YouTubeClient) ProbeYouTube(_ context.Context, _ *pbv1.ProbeYouTubeRequest, _ ...grpc.CallOption) (*pbv1.ProbeYouTubeResponse, error) {
	return &pbv1.ProbeYouTubeResponse{
		Enabled:             true,
		State:               pbv1.YouTubeCapabilityState_YOUTUBE_CAPABILITY_STATE_READY,
		YtDlpVersion:        "2026.01.15",
		YtDlpSource:         "managed",
		FfmpegAvailable:     true,
		MinSupportedVersion: "2024.01.01",
		Message:             "yt-dlp 2026.01.15 ready",
	}, nil
}

func (f *fakeM203YouTubeClient) SearchYouTube(_ context.Context, _ *pbv1.SearchYouTubeRequest, _ ...grpc.CallOption) (*pbv1.SearchYouTubeResponse, error) {
	return &pbv1.SearchYouTubeResponse{
		Candidates: []*pbv1.YouTubeCandidate{{
			VideoId:    "dQw4w9WgXcQ",
			Title:      "Midnight Echoes",
			Artist:     "The Nighthawks",
			DurationMs: 210_000,
			MatchScore: 95.0,
		}},
	}, nil
}

func (f *fakeM203YouTubeClient) GetYouTubeAutomix(_ context.Context, req *pbv1.GetYouTubeAutomixRequest, _ ...grpc.CallOption) (*pbv1.GetYouTubeAutomixResponse, error) {
	return &pbv1.GetYouTubeAutomixResponse{
		PlaylistId: "RDAMVM" + req.GetVideoId(),
		Tracks: []*pbv1.YouTubeCandidate{{
			VideoId:    "ATVOffic001",
			Title:      "Midnight City",
			Artist:     "M83",
			DurationMs: 243_000,
		}},
	}, nil
}

func (f *fakeM203YouTubeClient) StartYouTubeDownload(_ context.Context, req *pbv1.StartYouTubeDownloadRequest, _ ...grpc.CallOption) (*pbv1.StartYouTubeDownloadResponse, error) {
	return &pbv1.StartYouTubeDownloadResponse{
		JobId: "yt-cli-1",
		Job: &pbv1.YouTubeJob{
			JobId:      "yt-cli-1",
			TargetKind: "track",
			TargetId:   req.GetVideoId(),
			State:      pbv1.YouTubeJobState_YOUTUBE_JOB_STATE_QUEUED,
		},
	}, nil
}

func (f *fakeM203YouTubeClient) GetYouTubeConfig(_ context.Context, _ *pbv1.GetYouTubeConfigRequest, _ ...grpc.CallOption) (*pbv1.GetYouTubeConfigResponse, error) {
	return &pbv1.GetYouTubeConfigResponse{Config: f.cfg}, nil
}

func (f *fakeM203YouTubeClient) SetYouTubeConfig(_ context.Context, req *pbv1.SetYouTubeConfigRequest, _ ...grpc.CallOption) (*pbv1.SetYouTubeConfigResponse, error) {
	f.cfg = req.GetConfig()
	return &pbv1.SetYouTubeConfigResponse{Config: f.cfg}, nil
}

func TestM203CLIYouTubeCommands(t *testing.T) {
	client := &fakeM203YouTubeClient{
		cfg: &pbv1.YouTubeConfig{
			Enabled:                false,
			PreferredFormat:        "m4a_or_opus",
			AutoCacheEnabled:       true,
			AutoCacheMaxTotalBytes: 20 << 30,
		},
	}

	var out bytes.Buffer
	if err := runYouTubeCommand(context.Background(), client, []string{"probe"}, false, &out); err != nil {
		t.Fatalf("youtube probe: %v", err)
	}
	if !strings.Contains(out.String(), "yt_dlp=2026.01.15") {
		t.Fatalf("unexpected probe output: %s", out.String())
	}

	out.Reset()
	if err := runYouTubeCommand(context.Background(), client, []string{"search", "--artist", "The Nighthawks", "--title", "Midnight Echoes"}, false, &out); err != nil {
		t.Fatalf("youtube search: %v", err)
	}
	if !strings.Contains(out.String(), "dQw4w9WgXcQ") {
		t.Fatalf("unexpected search output: %s", out.String())
	}

	out.Reset()
	if err := runYouTubeCommand(context.Background(), client, []string{"automix", "dQw4w9WgXcQ", "--limit", "5"}, false, &out); err != nil {
		t.Fatalf("youtube automix: %v", err)
	}
	if !strings.Contains(out.String(), "playlist=RDAMVMdQw4w9WgXcQ") || !strings.Contains(out.String(), "ATVOffic001") {
		t.Fatalf("unexpected automix output: %s", out.String())
	}

	out.Reset()
	if err := runYouTubeCommand(context.Background(), client, []string{"download", "dQw4w9WgXcQ"}, false, &out); err != nil {
		t.Fatalf("youtube download: %v", err)
	}
	if !strings.Contains(out.String(), "job_id=yt-cli-1") {
		t.Fatalf("unexpected download output: %s", out.String())
	}

	out.Reset()
	if err := runYouTubeCommand(context.Background(), client, []string{"config", "--enabled", "true", "--format", "opus"}, false, &out); err != nil {
		t.Fatalf("youtube config: %v", err)
	}
	if !strings.Contains(out.String(), "enabled=true format=opus") {
		t.Fatalf("unexpected config output: %s", out.String())
	}
}
