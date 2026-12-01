package identity

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	ppcrypto "github.com/peerpolis/peerpolis/internal/crypto"
)

func TestBIP39WordlistOfficialChecksum(t *testing.T) {
	t.Parallel()

	joined := strings.Join(bip39EnglishWordlist[:], "\n") + "\n"
	sum := sha256.Sum256([]byte(joined))
	const officialSHA256 = "2f5eed53a4727b4bf8880d8f3f199efc90e58503646d9ff8eff3a2ed3b24dbda"
	if got := hex.EncodeToString(sum[:]); got != officialSHA256 {
		t.Fatalf("BIP-39 wordlist SHA-256 = %s, want %s", got, officialSHA256)
	}
}

func TestBIP39Mnemonic24WordRoundTripAndValidation(t *testing.T) {
	t.Parallel()

	// Official BIP-39 256-bit test vector: 32 zero bytes -> 23x "abandon" + "art".
	zeroEntropy := make([]byte, 32)
	zeroMnemonic, err := EntropyToMnemonic(zeroEntropy)
	if err != nil {
		t.Fatalf("EntropyToMnemonic(zero): %v", err)
	}
	wantZero := strings.Repeat("abandon ", 23) + "art"
	if zeroMnemonic != wantZero {
		t.Fatalf("zero vector mnemonic = %q, want %q", zeroMnemonic, wantZero)
	}
	decodedZero, err := MnemonicToEntropy(zeroMnemonic)
	if err != nil || !bytes.Equal(decodedZero, zeroEntropy) {
		t.Fatalf("MnemonicToEntropy(zero) mismatch: err=%v", err)
	}

	// Deterministic Ed25519 root keypair round-trip from an existing M0-M6 GenerateIdentity root seed.
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	origID, err := ppcrypto.GenerateIdentity("legacy-m6-node", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity: %v", err)
	}
	seed, err := origID.UserSeed()
	if err != nil {
		t.Fatalf("UserSeed: %v", err)
	}
	mnemonic, err := EntropyToMnemonic(seed)
	if err != nil {
		t.Fatalf("EntropyToMnemonic: %v", err)
	}
	words := strings.Fields(mnemonic)
	if len(words) != 24 {
		t.Fatalf("expected 24 words, got %d", len(words))
	}

	// Case-insensitive + extra whitespace normalization should still succeed.
	messy := "  " + strings.ToUpper(strings.Join(words, "   ")) + "\n"
	recoveredPriv, err := DeriveRootKeyFromMnemonic(messy)
	if err != nil {
		t.Fatalf("DeriveRootKeyFromMnemonic: %v", err)
	}
	recoveredPub := recoveredPriv.Public().(ed25519.PublicKey)
	if !bytes.Equal(recoveredPub, origID.UserPublicKey()) {
		t.Fatal("recovered Ed25519 public key does not match original identity")
	}
	recoveredUID, err := ppcrypto.DeriveUserID(recoveredPub)
	if err != nil || recoveredUID != origID.UserID() {
		t.Fatalf("recovered UserID = %q, want %q (err=%v)", recoveredUID, origID.UserID(), err)
	}

	// Invalid checksum (change last word to another valid BIP-39 word).
	badChecksumWords := append([]string(nil), words...)
	if badChecksumWords[23] == "abandon" {
		badChecksumWords[23] = "ability"
	} else {
		badChecksumWords[23] = "abandon"
	}
	if _, err := MnemonicToEntropy(strings.Join(badChecksumWords, " ")); !errors.Is(err, ErrInvalidMnemonic) {
		t.Fatalf("expected ErrInvalidMnemonic for invalid checksum, got %v", err)
	}

	// Invalid word not in BIP-39 English wordlist.
	badWordWords := append([]string(nil), words...)
	badWordWords[5] = "peerpolisnotaword"
	if _, err := MnemonicToEntropy(strings.Join(badWordWords, " ")); !errors.Is(err, ErrInvalidMnemonic) {
		t.Fatalf("expected ErrInvalidMnemonic for unknown word, got %v", err)
	}

	// Wrong word counts (12, 23, 25, empty).
	for _, bad := range []string{
		"",
		strings.Join(words[:12], " "),
		strings.Join(words[:23], " "),
		strings.Join(append(append([]string(nil), words...), "zoo"), " "),
	} {
		if _, err := MnemonicToEntropy(bad); !errors.Is(err, ErrInvalidMnemonic) {
			t.Fatalf("expected ErrInvalidMnemonic for wrong word count (%d words), got %v", len(strings.Fields(bad)), err)
		}
	}
}

func TestShamirGF256InvariantsAndSubsets(t *testing.T) {
	t.Parallel()

	// Verify GF(256) multiplicative inverse identity a * a^(-1) == 1 for all non-zero elements 1..255.
	for a := 1; a <= 255; a++ {
		inv := gfInv(byte(a))
		if prod := gfMul(byte(a), inv); prod != 1 {
			t.Fatalf("gfMul(%d, gfInv(%d)) = %d, want 1", a, a, prod)
		}
	}

	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	// 1. 2-of-3: every pair reconstructs exact secret; single share fails.
	shares23, err := SplitSecret(secret, 2, 3)
	if err != nil {
		t.Fatalf("SplitSecret(2,3): %v", err)
	}
	for i := 0; i < 3; i++ {
		for j := i + 1; j < 3; j++ {
			got, err := CombineShares([]RawShare{shares23[i], shares23[j]}, 2)
			if err != nil {
				t.Fatalf("CombineShares(%d,%d): %v", i, j, err)
			}
			if !bytes.Equal(got, secret) {
				t.Fatalf("2-of-3 subset (%d,%d) reconstructed wrong secret", i, j)
			}
		}
	}
	if _, err := CombineShares([]RawShare{shares23[0]}, 2); err == nil {
		t.Fatal("expected error with M-1 (1) share in 2-of-3")
	}

	// 2. 3-of-5: every 3-subset (10 subsets) reconstructs exact secret; 2 shares fail.
	shares35, err := SplitSecret(secret, 3, 5)
	if err != nil {
		t.Fatalf("SplitSecret(3,5): %v", err)
	}
	subsetCount := 0
	for i := 0; i < 5; i++ {
		for j := i + 1; j < 5; j++ {
			for k := j + 1; k < 5; k++ {
				subsetCount++
				got, err := CombineShares([]RawShare{shares35[i], shares35[j], shares35[k]}, 3)
				if err != nil {
					t.Fatalf("CombineShares(%d,%d,%d): %v", i, j, k, err)
				}
				if !bytes.Equal(got, secret) {
					t.Fatalf("3-of-5 subset (%d,%d,%d) reconstructed wrong secret", i, j, k)
				}
			}
		}
	}
	if subsetCount != 10 {
		t.Fatalf("expected 10 subsets, checked %d", subsetCount)
	}
	if _, err := CombineShares([]RawShare{shares35[0], shares35[1]}, 3); err == nil {
		t.Fatal("expected error with M-1 (2) shares in 3-of-5")
	}

	// 3. Corrupted/tampered share byte must be caught immediately by 128-bit integrity tag.
	tampered := RawShare{
		Index: shares23[1].Index,
		Data:  append([]byte(nil), shares23[1].Data...),
	}
	tampered.Data[0] ^= 0x01
	if _, err := CombineShares([]RawShare{shares23[0], tampered}, 2); !errors.Is(err, ErrShareIntegrityFailed) {
		t.Fatalf("expected ErrShareIntegrityFailed for tampered share, got %v", err)
	}

	// 4. Duplicate share index must be rejected.
	if _, err := CombineShares([]RawShare{shares23[0], shares23[0]}, 2); err == nil {
		t.Fatal("expected error for duplicate share index")
	}

	// 5. Invalid share index 0 and invalid threshold bounds must be rejected.
	zeroIdx := RawShare{Index: 0, Data: shares23[0].Data}
	if _, err := CombineShares([]RawShare{zeroIdx, shares23[1]}, 2); err == nil {
		t.Fatal("expected error for share index 0")
	}
	if _, err := SplitSecret(secret, 1, 3); err == nil {
		t.Fatal("expected error for threshold < 2")
	}
	if _, err := SplitSecret(secret, 4, 3); err == nil {
		t.Fatal("expected error for threshold > total")
	}
}

func TestSocialRecoveryShareSealAndUnseal(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 1, 15, 0, 0, 0, time.UTC)
	owner, err := ppcrypto.GenerateIdentity("owner", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity owner: %v", err)
	}
	custodian, err := ppcrypto.GenerateIdentity("custodian", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity custodian: %v", err)
	}
	stranger, err := ppcrypto.GenerateIdentity("stranger", now, 0)
	if err != nil {
		t.Fatalf("GenerateIdentity stranger: %v", err)
	}

	seed, _ := owner.UserSeed()
	shares, err := SplitSecret(seed, 2, 3)
	if err != nil {
		t.Fatalf("SplitSecret: %v", err)
	}

	env, err := SealSocialRecoveryShare(owner, "rec-test-1", custodian.UserID(), custodian.UserPublicKey(), shares[0], 2, 3, nil, now)
	if err != nil {
		t.Fatalf("SealSocialRecoveryShare: %v", err)
	}
	if err := VerifySocialRecoveryShare(env); err != nil {
		t.Fatalf("VerifySocialRecoveryShare: %v", err)
	}

	custPriv, _ := custodian.UserPrivateKey()
	opened, err := UnsealSocialRecoveryShare(custPriv, env)
	if err != nil {
		t.Fatalf("UnsealSocialRecoveryShare: %v", err)
	}
	if opened.Index != shares[0].Index || !bytes.Equal(opened.Data, shares[0].Data) {
		t.Fatal("unsealed share data mismatch")
	}

	// Wrong custodian cannot decrypt.
	strangerPriv, _ := stranger.UserPrivateKey()
	if _, err := UnsealSocialRecoveryShare(strangerPriv, env); err == nil {
		t.Fatal("expected wrong custodian to fail UnsealSocialRecoveryShare")
	}
}
