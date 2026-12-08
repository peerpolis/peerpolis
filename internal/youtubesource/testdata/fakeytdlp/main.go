package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func main() {
	args := os.Args[1:]
	if logPath := os.Getenv("PEERPOLIS_FAKE_YTDLP_ARG_LOG"); logPath != "" {
		_ = appendLine(logPath, strings.Join(args, " "))
	}

	for _, a := range args {
		if a == "--version" {
			if os.Getenv("PEERPOLIS_FAKE_YTDLP_VERSION_FAIL") == "1" {
				_, _ = fmt.Fprintln(os.Stderr, "broken yt-dlp")
				os.Exit(2)
			}
			ver := os.Getenv("PEERPOLIS_FAKE_YTDLP_VERSION")
			if ver == "" {
				ver = "2026.01.15"
			}
			fmt.Println(ver)
			return
		}
	}

	mode := os.Getenv("PEERPOLIS_FAKE_YTDLP_MODE")
	switch mode {
	case "rate_limit":
		_, _ = fmt.Fprintln(os.Stderr, "ERROR: [youtube] HTTP Error 429: Too Many Requests")
		os.Exit(1)
	case "restricted":
		_, _ = fmt.Fprintln(os.Stderr, "ERROR: [youtube] Private video. Sign in if you've been granted access")
		os.Exit(1)
	case "unavailable":
		_, _ = fmt.Fprintln(os.Stderr, "ERROR: [youtube] Video unavailable")
		os.Exit(1)
	case "oversize_json":
		chunk := strings.Repeat("a", 1024*1024)
		for i := 0; i < 10; i++ {
			fmt.Println(chunk)
		}
		return
	}

	var (
		outputTmpl    string
		skipDownload  bool
		dumpJSON      bool
		writeInfoJSON bool
		audioFormat   string
		target        string
		sawSep        bool
	)
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			sawSep = true
			if i+1 < len(args) {
				target = args[i+1]
			}
			break
		}
		switch a {
		case "-o", "--output":
			if i+1 < len(args) {
				outputTmpl = args[i+1]
				i++
			}
		case "--audio-format":
			if i+1 < len(args) {
				audioFormat = args[i+1]
				i++
			}
		case "--skip-download":
			skipDownload = true
		case "--dump-json", "--dump-single-json", "-j", "-J":
			dumpJSON = true
		case "--write-info-json":
			writeInfoJSON = true
		}
	}
	if !sawSep && len(args) > 0 {
		target = args[len(args)-1]
	}

	if strings.HasPrefix(target, "ytsearch") {
		emitSearchJSON()
		return
	}
	if strings.Contains(target, "playlist?list=") {
		emitAlbumJSON(target)
		return
	}

	vid := extractVideoID(target)
	if skipDownload && dumpJSON {
		emitSingleVideoJSON(vid)
		return
	}

	if outputTmpl == "" {
		outputTmpl = "%(id)s.%(ext)s"
	}
	ext := "m4a"
	if audioFormat == "opus" {
		ext = "opus"
	}
	outDir := filepath.Dir(outputTmpl)
	_ = os.MkdirAll(outDir, 0o750)

	if mode == "slow_cancel" {
		partPath := filepath.Join(outDir, vid+"."+ext+".part")
		_ = os.WriteFile(partPath, []byte("partial-bytes"), 0o640)
		fmt.Printf("progress:{\"info\":{\"id\":%q},\"progress\":{\"status\":\"downloading\",\"downloaded_bytes\":128,\"total_bytes\":4096,\"filename\":%q}}\n", vid, partPath)
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		select {
		case <-sigCh:
			os.Exit(1)
		case <-time.After(15 * time.Second):
		}
		return
	}

	outFile := filepath.Join(outDir, vid+"."+ext)
	var payload []byte
	if mode == "html_payload" {
		payload = []byte("<!DOCTYPE html><html><body>blocked</body></html>")
	} else {
		payload = makeAudioPayload(vid, ext)
	}
	if err := os.WriteFile(outFile, payload, 0o640); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	fmt.Printf("progress:{\"info\":{\"id\":%q},\"progress\":{\"status\":\"downloading\",\"downloaded_bytes\":%d,\"total_bytes\":%d,\"filename\":%q}}\n",
		vid, len(payload)/2, len(payload), outFile)
	fmt.Printf("progress:{\"info\":{\"id\":%q},\"progress\":{\"status\":\"finished\",\"downloaded_bytes\":%d,\"total_bytes\":%d,\"filename\":%q}}\n",
		vid, len(payload), len(payload), outFile)

	if writeInfoJSON {
		info := singleVideoPayload(vid)
		raw, _ := json.Marshal(info)
		_ = os.WriteFile(filepath.Join(outDir, vid+".info.json"), raw, 0o640)
	}
}

func emitSearchJSON() {
	omitDur := os.Getenv("PEERPOLIS_FAKE_YTDLP_OMIT_FLAT_DURATION") == "1"
	durMain := any(210.0)
	if omitDur {
		durMain = nil
	}
	payload := map[string]any{
		"_type": "playlist",
		"id":    "ytsearch",
		"entries": []map[string]any{
			{
				"_type":    "url",
				"id":       "dQw4w9WgXcQ",
				"title":    "Midnight Echoes (Official Audio)",
				"channel":  "The Nighthawks - Topic",
				"duration": durMain,
				"formats":  []map[string]any{{"ext": "m4a", "acodec": "mp4a.40.2"}},
			},
			{
				"_type":    "url",
				"id":       "xYz12345678",
				"title":    "Midnight Echoes (Live Stream)",
				"channel":  "Bootleg TV",
				"is_live":  true,
				"duration": 210.0,
			},
			{
				"_type":    "url",
				"id":       "sHoRt123456",
				"title":    "Midnight Echoes",
				"channel":  "The Nighthawks",
				"duration": 8.0,
			},
			{
				"_type":    "url",
				"id":       "wRoNgDur123",
				"title":    "Midnight Echoes",
				"channel":  "The Nighthawks",
				"duration": 420.0,
			},
		},
	}
	if os.Getenv("PEERPOLIS_FAKE_YTDLP_INCLUDE_URL") == "1" {
		entries := payload["entries"].([]map[string]any)
		entries[0]["url"] = "https://rr1---sn.googlevideo.com/videoplayback?secret=token"
	}
	raw, _ := json.Marshal(payload)
	fmt.Println(string(raw))
}

func emitAlbumJSON(target string) {
	_, aid, _ := strings.Cut(target, "list=")
	if aid == "" {
		aid = "OLAK5uy_testalbum01"
	}
	payload := map[string]any{
		"_type":             "playlist",
		"id":                aid,
		"playlist_id":       aid,
		"playlist_title":    "Nightfall Sessions",
		"playlist_uploader": "The Nighthawks - Topic",
		"release_year":      2024,
		"entries": []map[string]any{
			{
				"_type":        "url",
				"id":           "dQw4w9WgXcQ",
				"title":        "Midnight Echoes",
				"artist":       "The Nighthawks",
				"album":        "Nightfall Sessions",
				"track_number": 1,
				"duration":     210.0,
			},
			{
				"_type":        "url",
				"id":           "aBc98765432",
				"title":        "Dawn Chorus",
				"artist":       "The Nighthawks",
				"album":        "Nightfall Sessions",
				"track_number": 2,
				"duration":     185.0,
			},
		},
	}
	raw, _ := json.Marshal(payload)
	fmt.Println(string(raw))
}

func emitSingleVideoJSON(vid string) {
	raw, _ := json.Marshal(singleVideoPayload(vid))
	fmt.Println(string(raw))
}

func singleVideoPayload(vid string) map[string]any {
	streamURL := os.Getenv("PEERPOLIS_FAKE_YTDLP_STREAM_URL")
	if counterPath := os.Getenv("PEERPOLIS_FAKE_YTDLP_URL_COUNTER"); counterPath != "" {
		data, _ := os.ReadFile(counterPath)
		n := len(data)
		_ = os.WriteFile(counterPath, append(data, 'x'), 0o640)
		if n > 0 {
			if ref := os.Getenv("PEERPOLIS_FAKE_YTDLP_STREAM_URL_REFRESH"); ref != "" {
				streamURL = ref
			}
		}
	}
	obj := map[string]any{
		"_type":        "video",
		"id":           vid,
		"title":        "Midnight Echoes",
		"track":        "Midnight Echoes",
		"artist":       "The Nighthawks",
		"album":        "Nightfall Sessions",
		"track_number": 1,
		"release_year": 2024,
		"channel":      "The Nighthawks - Topic",
		"duration":     210.0,
		"ext":          "m4a",
		"formats":      []map[string]any{{"ext": "m4a", "acodec": "mp4a.40.2", "url": streamURL}},
	}
	if streamURL != "" {
		obj["url"] = streamURL
	}
	return obj
}

func extractVideoID(target string) string {
	if _, vid, ok := strings.Cut(target, "v="); ok && len(vid) >= 11 {
		return vid[:11]
	}
	if len(target) >= 11 {
		return target[len(target)-11:]
	}
	return "dQw4w9WgXcQ"
}

func makeAudioPayload(vid, ext string) []byte {
	var hdr []byte
	if ext == "opus" {
		hdr = []byte("OggS\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x13OpusHead\x01\x02\x00\x00\x80\xbb\x00\x00\x00\x00\x00")
	} else {
		hdr = []byte("\x00\x00\x00\x20ftypM4A \x00\x00\x00\x00M4A mp42isom")
	}
	body := []byte(strings.Repeat("PEERPOLIS_YOUTUBE_AUDIO_"+vid+"_", 64))
	return append(hdr, body...)
}

func appendLine(path, line string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = fmt.Fprintln(f, line)
	return err
}
