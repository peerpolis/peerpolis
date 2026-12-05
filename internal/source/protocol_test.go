package source

import (
	"bufio"
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

func TestNormalizeInfoHash(t *testing.T) {
	valid40 := strings.Repeat("ab", 20)
	valid64 := strings.Repeat("cd", 32)
	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{"v1", valid40, valid40, false},
		{"v2", valid64, valid64, false},
		{"uppercase", strings.ToUpper(valid40), valid40, false},
		{"zero v1", strings.Repeat("0", 40), "", true},
		{"short", "abcd", "", true},
		{"non hex", strings.Repeat("zz", 20), "", true},
		{"64 bad", strings.Repeat("0", 64), "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NormalizeInfoHash(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("NormalizeInfoHash: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestVerifyMetainfo(t *testing.T) {
	dir := t.TempDir()
	if err := writeTestFile(dir); err != nil {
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
	hash := mi.HashInfoBytes().HexString()
	var buf bytes.Buffer
	if err := mi.Write(&buf); err != nil {
		t.Fatalf("MetaInfo.Write: %v", err)
	}
	if err := VerifyMetainfo(buf.Bytes(), hash); err != nil {
		t.Fatalf("VerifyMetainfo valid: %v", err)
	}
	if err := VerifyMetainfo(buf.Bytes(), strings.Repeat("00", 20)); err == nil {
		t.Fatalf("expected mismatch error")
	}
	if err := VerifyMetainfo([]byte("not-metainfo"), hash); err == nil {
		t.Fatalf("expected parse error")
	}
	if err := VerifyMetainfo(buf.Bytes(), ""); err == nil {
		t.Fatalf("expected invalid hash error")
	}
}

func TestFrameRoundTripAndCap(t *testing.T) {
	var buf bytes.Buffer
	if err := writeFrame(&buf, wireTypeStatus, wireStatus{RequestID: "r1", State: stateVerified, VerifiedBytes: 5}); err != nil {
		t.Fatalf("writeFrame: %v", err)
	}
	typ, payload, err := readFrame(bufio.NewReader(bytes.NewReader(buf.Bytes())), maxFrameBytes)
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if typ != wireTypeStatus {
		t.Fatalf("type = %q", typ)
	}
	st, err := decodePayload[wireStatus](payload)
	if err != nil || st.RequestID != "r1" || st.VerifiedBytes != 5 {
		t.Fatalf("payload = %+v err=%v", st, err)
	}
	var huge bytes.Buffer
	_ = writeFrame(&huge, wireTypeStatus, wireStatus{RequestID: strings.Repeat("x", maxFrameBytes)})
	if _, _, err := readFrame(bufio.NewReader(bytes.NewReader(huge.Bytes())), maxFrameBytes); err == nil {
		t.Fatalf("expected frame cap error")
	}
}

func TestCategoryOf(t *testing.T) {
	if got := CategoryOf(&RejectedError{Reason: errProviderNoCache}); got != errProviderNoCache {
		t.Fatalf("category = %q", got)
	}
	if got := CategoryOf(errInvalidHashErr); got != errInvalidHash {
		t.Fatalf("category = %q", got)
	}
	if got := CategoryOf(errors.New("boom")); got != errInternal {
		t.Fatalf("category = %q", got)
	}
}
