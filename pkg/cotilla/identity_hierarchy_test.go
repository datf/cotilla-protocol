package cotilla

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestIdentityHierarchy_3TierCertChainAndRevocation(t *testing.T) {
	master, err := NewMasterIdentity()
	if err != nil {
		t.Fatalf("NewMasterIdentity: %v", err)
	}
	defer master.Zeroize()

	fp := MasterFingerprint(master.Address())
	if len(strings.Split(fp, "-")) != 8 {
		t.Fatalf("expected 8-group MasterFingerprint, got %q", fp)
	}

	dev, err := NewDeviceIdentity("Alice MacBook Pro")
	if err != nil {
		t.Fatalf("NewDeviceIdentity: %v", err)
	}
	defer dev.Zeroize()

	devCert, err := master.SignDeviceCert(dev.DeviceID, dev.ID.Address(), dev.ID.EncAddress(), dev.Label)
	if err != nil {
		t.Fatalf("SignDeviceCert: %v", err)
	}
	if err := VerifyDeviceCert(devCert); err != nil {
		t.Fatalf("VerifyDeviceCert: %v", err)
	}
	redacted := devCert.Redacted()
	if redacted.Label != "" {
		t.Fatalf("Redacted() must strip Label, got %q", redacted.Label)
	}
	if err := VerifyDeviceCert(redacted); err != nil {
		t.Fatalf("Redacted DeviceCert must still verify: %v", err)
	}

	sess, err := NewIdentity()
	if err != nil {
		t.Fatalf("NewIdentity: %v", err)
	}
	defer sess.Zeroize()

	sc, err := dev.SignRoomSessionCert("room-alpha", sess, time.Hour)
	if err != nil {
		t.Fatalf("SignRoomSessionCert: %v", err)
	}
	chain := (&IdentityCertChain{DeviceCert: devCert, SessionCert: sc}).Redacted()
	now := time.Now().UnixMilli()

	mPub, dPub, err := VerifyCertChain(chain, "room-alpha", sess.Address(), now, nil)
	if err != nil {
		t.Fatalf("VerifyCertChain: %v", err)
	}
	if mPub != master.Address() || dPub != dev.ID.Address() {
		t.Fatalf("unexpected resolved pubs: master=%s device=%s", mPub, dPub)
	}

	// Wrong room must fail
	if _, _, err := VerifyCertChain(chain, "room-beta", sess.Address(), now, nil); err == nil {
		t.Fatal("expected wrong room to fail VerifyCertChain")
	}

	// Expired session cert must fail
	future := now + int64(2*time.Hour/time.Millisecond)
	if _, _, err := VerifyCertChain(chain, "room-alpha", sess.Address(), future, nil); err == nil {
		t.Fatal("expected expired session cert to fail VerifyCertChain")
	}

	// Revoked device must fail
	rev, err := master.SignDeviceRevocation(dev.ID.Address(), dev.DeviceID, "lost laptop")
	if err != nil {
		t.Fatalf("SignDeviceRevocation: %v", err)
	}
	if err := VerifyDeviceRevocation(rev); err != nil {
		t.Fatalf("VerifyDeviceRevocation: %v", err)
	}
	revMap := map[string]*DeviceRevocation{dev.ID.Address(): rev}
	if _, _, err := VerifyCertChain(chain, "room-alpha", sess.Address(), now, revMap); err == nil {
		t.Fatal("expected revoked device to fail VerifyCertChain")
	}
}

func TestBIP39_24WordRoundTripAndChecksum(t *testing.T) {
	mnemonic, seed1, err := GenerateMnemonic24()
	if err != nil {
		t.Fatalf("GenerateMnemonic24: %v", err)
	}
	words := strings.Fields(mnemonic)
	if len(words) != 24 {
		t.Fatalf("expected 24 words, got %d", len(words))
	}

	// Case & whitespace normalization must recover identical seed
	messy := "  " + strings.ToUpper(strings.Join(words, "   ")) + "\n"
	seed2, err := SeedFromMnemonic24(messy)
	if err != nil {
		t.Fatalf("SeedFromMnemonic24: %v", err)
	}
	if seed1 != seed2 {
		t.Fatal("recovered seed mismatch")
	}

	// Corrupt last word -> checksum mismatch (try swapping to a different word)
	badWords := append([]string(nil), words...)
	if badWords[23] == "abandon" {
		badWords[23] = "ability"
	} else {
		badWords[23] = "abandon"
	}
	if _, err := SeedFromMnemonic24(strings.Join(badWords, " ")); err == nil {
		t.Fatal("expected corrupted checksum mnemonic to fail")
	}

	// Unknown word must fail
	badWords[0] = "notabip39word"
	if _, err := SeedFromMnemonic24(strings.Join(badWords, " ")); err == nil {
		t.Fatal("expected unknown word to fail")
	}
}

func TestVaultAndBackup_Argon2idEncryptionAndAADTtamper(t *testing.T) {
	salt := []byte("0123456789abcdef")
	key := DeriveVaultKeyArgon2id("correct horse battery staple", salt)

	_, acct, err := GenerateStoredAccount("Linux Desktop")
	if err != nil {
		t.Fatalf("GenerateStoredAccount: %v", err)
	}
	payload := &VaultPayload{
		ActiveAccountID: acct.MasterPub,
		Accounts:        map[string]*StoredAccount{acct.MasterPub: acct},
	}

	env, err := EncryptVaultPayload(key, VaultEnvelope{
		Version:  1,
		LockMode: VaultLockPassphrase,
		KDF:      "argon2id",
		SaltB64:  "MDEyMzQ1Njc4OWFiY2RlZg",
	}, payload)
	if err != nil {
		t.Fatalf("EncryptVaultPayload: %v", err)
	}

	dec, err := DecryptVaultPayload(key, env)
	if err != nil {
		t.Fatalf("DecryptVaultPayload: %v", err)
	}
	if dec.ActiveAccountID != acct.MasterPub {
		t.Fatalf("unexpected ActiveAccountID: %s", dec.ActiveAccountID)
	}

	// Lock-mode downgrade tamper (AAD check) MUST fail!
	tampered := *env
	tampered.LockMode = VaultLockNone
	if _, err := DecryptVaultPayload(key, &tampered); err == nil {
		t.Fatal("expected AAD tamper (LockMode downgrade) to fail decryption")
	}

	// Account backup round-trip
	rawAcct, _ := json.Marshal(acct)
	blob, err := EncryptAccountBackup(rawAcct, "s3cr3t-backup-pass")
	if err != nil {
		t.Fatalf("EncryptAccountBackup: %v", err)
	}
	plain, err := DecryptAccountBackup(blob, "s3cr3t-backup-pass")
	if err != nil {
		t.Fatalf("DecryptAccountBackup: %v", err)
	}
	if !bytes.Equal(plain, rawAcct) {
		t.Fatal("decrypted backup bytes mismatch")
	}
	if _, err := DecryptAccountBackup(blob, "wrong-pass"); err == nil {
		t.Fatal("expected wrong passphrase to fail DecryptAccountBackup")
	}
}
