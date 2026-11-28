package crypto

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"time"
)

const secondsPerDay int64 = 86400

// UTCDayBucket returns the UTC day bucket (Unix days since epoch) for rotating RendezvousKey derivation.
func UTCDayBucket(t time.Time) int64 {
	return t.UTC().Unix() / secondsPerDay
}

// DeriveSwarmAuthToken computes HMAC-SHA256(GroupSecret, InfoHashV2) as specified in SPEC.md Section 2.3.
func DeriveSwarmAuthToken(groupSecret, infoHashV2 []byte) []byte {
	mac := hmac.New(sha256.New, groupSecret)
	_, _ = mac.Write(infoHashV2)
	return mac.Sum(nil)
}

// VerifySwarmAuthToken verifies candidate in constant time against DeriveSwarmAuthToken(groupSecret, infoHashV2).
func VerifySwarmAuthToken(groupSecret, infoHashV2, candidate []byte) bool {
	if len(groupSecret) != GroupSecretSize || len(infoHashV2) == 0 || len(candidate) != sha256.Size {
		return false
	}
	expected := DeriveSwarmAuthToken(groupSecret, infoHashV2)
	return hmac.Equal(expected, candidate)
}

// DeriveRendezvousKey computes HMAC-SHA256(GroupSecret, GroupID || UTC_Day_Bucket)
// as specified in SPEC.md Section 2.2.
func DeriveRendezvousKey(groupSecret []byte, groupID string, dayBucket int64) []byte {
	mac := hmac.New(sha256.New, groupSecret)
	_, _ = mac.Write([]byte(groupID))
	var bucketBuf [8]byte
	binary.BigEndian.PutUint64(bucketBuf[:], uint64(dayBucket))
	_, _ = mac.Write(bucketBuf[:])
	return mac.Sum(nil)
}
