package crypto

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"time"
)

func TestDeriveSwarmAuthToken(t *testing.T) {
	t.Parallel()

	secretA, err := GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret A: %v", err)
	}
	secretB, err := GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret B: %v", err)
	}

	infoHash1 := sha256.Sum256([]byte("torrent-content-1"))
	infoHash2 := sha256.Sum256([]byte("torrent-content-2"))

	tok1 := DeriveSwarmAuthToken(secretA, infoHash1[:])
	tok1Again := DeriveSwarmAuthToken(secretA, infoHash1[:])
	tokDiffHash := DeriveSwarmAuthToken(secretA, infoHash2[:])
	tokDiffSecret := DeriveSwarmAuthToken(secretB, infoHash1[:])

	if len(tok1) != sha256.Size {
		t.Fatalf("token length = %d, want %d", len(tok1), sha256.Size)
	}
	if !bytes.Equal(tok1, tok1Again) {
		t.Fatal("DeriveSwarmAuthToken is not deterministic")
	}
	if bytes.Equal(tok1, tokDiffHash) {
		t.Fatal("distinct info hashes produced identical SwarmAuthToken")
	}
	if bytes.Equal(tok1, tokDiffSecret) {
		t.Fatal("distinct group secrets produced identical SwarmAuthToken")
	}

	if !VerifySwarmAuthToken(secretA, infoHash1[:], tok1) {
		t.Fatal("VerifySwarmAuthToken rejected valid token")
	}
	if VerifySwarmAuthToken(secretB, infoHash1[:], tok1) {
		t.Fatal("VerifySwarmAuthToken accepted token from wrong group secret")
	}
	if VerifySwarmAuthToken(secretA, infoHash2[:], tok1) {
		t.Fatal("VerifySwarmAuthToken accepted token from wrong info_hash_v2")
	}
	badTok := append([]byte(nil), tok1...)
	badTok[0] ^= 0xFF
	if VerifySwarmAuthToken(secretA, infoHash1[:], badTok) {
		t.Fatal("VerifySwarmAuthToken accepted corrupted token")
	}
}

func TestDeriveRendezvousKey(t *testing.T) {
	t.Parallel()

	secret, err := GenerateGroupSecret()
	if err != nil {
		t.Fatalf("GenerateGroupSecret: %v", err)
	}

	day1Morning := time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)
	day1Evening := time.Date(2026, 11, 28, 23, 59, 59, 0, time.UTC)
	day2Start := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)

	bucket1A := UTCDayBucket(day1Morning)
	bucket1B := UTCDayBucket(day1Evening)
	bucket2 := UTCDayBucket(day2Start)

	if bucket1A != bucket1B {
		t.Fatalf("same UTC day produced different buckets: %d vs %d", bucket1A, bucket1B)
	}
	if bucket2 != bucket1A+1 {
		t.Fatalf("next UTC day bucket = %d, want %d", bucket2, bucket1A+1)
	}

	rk1 := DeriveRendezvousKey(secret, "group-jazz", bucket1A)
	rk1Again := DeriveRendezvousKey(secret, "group-jazz", bucket1B)
	rkNextDay := DeriveRendezvousKey(secret, "group-jazz", bucket2)
	rkOtherGroup := DeriveRendezvousKey(secret, "group-work", bucket1A)

	if len(rk1) != sha256.Size {
		t.Fatalf("rendezvous key length = %d, want %d", len(rk1), sha256.Size)
	}
	if !bytes.Equal(rk1, rk1Again) {
		t.Fatal("DeriveRendezvousKey not deterministic within same UTC day")
	}
	if bytes.Equal(rk1, rkNextDay) {
		t.Fatal("DeriveRendezvousKey did not rotate across UTC day boundary")
	}
	if bytes.Equal(rk1, rkOtherGroup) {
		t.Fatal("DeriveRendezvousKey collided across different group IDs")
	}
}
