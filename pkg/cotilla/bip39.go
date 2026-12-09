package cotilla

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
)

var (
	bip39IndexOnce sync.Once
	bip39WordIndex map[string]int
)

func getBIP39WordIndex() map[string]int {
	bip39IndexOnce.Do(func() {
		bip39WordIndex = make(map[string]int, len(bip39WordList))
		for i, w := range bip39WordList {
			bip39WordIndex[w] = i
		}
	})
	return bip39WordIndex
}

// GenerateMnemonic24 generates 256 bits of CSPRNG entropy, encodes it as a 24-word BIP-39
// English mnemonic, and derives the deterministic 32-byte MasterSeed via HKDF-SHA256.
func GenerateMnemonic24() (string, [32]byte, error) {
	var entropy [32]byte
	defer zeroizeBytes(entropy[:])
	if _, err := io.ReadFull(rand.Reader, entropy[:]); err != nil {
		return "", [32]byte{}, err
	}
	mnemonic := encodeBIP39Entropy256(entropy)
	seed, err := deriveMasterSeedFromEntropy(entropy[:])
	if err != nil {
		return "", [32]byte{}, err
	}
	return mnemonic, seed, nil
}

// SeedFromMnemonic24 validates a 24-word BIP-39 English mnemonic (including 8-bit SHA-256 checksum)
// and returns the deterministic 32-byte MasterSeed.
func SeedFromMnemonic24(mnemonic string) ([32]byte, error) {
	fields := strings.Fields(strings.ToLower(strings.TrimSpace(mnemonic)))
	if len(fields) != 24 {
		return [32]byte{}, fmt.Errorf("cotilla: mnemonic must have 24 words, got %d", len(fields))
	}
	idxMap := getBIP39WordIndex()

	// 24 * 11 = 264 bits = 33 bytes (32 bytes entropy + 1 byte SHA-256 checksum)
	var bits [33]byte
	defer zeroizeBytes(bits[:])
	bitPos := 0
	for _, w := range fields {
		idx, ok := idxMap[w]
		if !ok {
			return [32]byte{}, fmt.Errorf("cotilla: unknown BIP-39 word %q", w)
		}
		for b := 10; b >= 0; b-- {
			if (idx>>uint(b))&1 == 1 {
				bits[bitPos/8] |= 1 << uint(7-(bitPos%8))
			}
			bitPos++
		}
	}
	sum := sha256.Sum256(bits[:32])
	if bits[32] != sum[0] {
		return [32]byte{}, errors.New("cotilla: invalid BIP-39 mnemonic checksum")
	}
	return deriveMasterSeedFromEntropy(bits[:32])
}

func encodeBIP39Entropy256(entropy [32]byte) string {
	var bits [33]byte
	defer zeroizeBytes(bits[:])
	copy(bits[:32], entropy[:])
	sum := sha256.Sum256(entropy[:])
	bits[32] = sum[0]

	words := make([]string, 24)
	for i := 0; i < 24; i++ {
		val := 0
		for b := 0; b < 11; b++ {
			pos := i*11 + b
			bit := (bits[pos/8] >> uint(7-(pos%8))) & 1
			val = (val << 1) | int(bit)
		}
		words[i] = bip39WordList[val]
	}
	return strings.Join(words, " ")
}

func deriveMasterSeedFromEntropy(entropy []byte) ([32]byte, error) {
	var seed [32]byte
	r := hkdf.New(sha256.New, entropy, []byte("cotilla-bip39-v1"), []byte("master-seed"))
	if _, err := io.ReadFull(r, seed[:]); err != nil {
		return [32]byte{}, err
	}
	return seed, nil
}

type accountBackupEnvelope struct {
	V       int    `json:"v"`
	KDF     string `json:"kdf"`
	Time    uint32 `json:"time"`
	MemKiB  uint32 `json:"mem_kib"`
	Threads uint8  `json:"threads"`
	Salt    string `json:"salt"`
	Nonce   string `json:"nonce"`
	CT      []byte `json:"ct"`
}

func accountBackupAAD(env *accountBackupEnvelope) []byte {
	return EncodeCanonical(
		"cotilla-account-backup-v1",
		strconv.Itoa(env.V),
		env.KDF,
		strconv.FormatUint(uint64(env.Time), 10),
		strconv.FormatUint(uint64(env.MemKiB), 10),
		strconv.FormatUint(uint64(env.Threads), 10),
		env.Salt,
	)
}

// EncryptAccountBackup encrypts an account backup payload with Argon2id + XChaCha20-Poly1305.
func EncryptAccountBackup(payload []byte, passphrase string) ([]byte, error) {
	if passphrase == "" {
		return nil, errors.New("cotilla: backup passphrase cannot be empty")
	}
	var salt [16]byte
	if _, err := io.ReadFull(rand.Reader, salt[:]); err != nil {
		return nil, err
	}
	key := argon2.IDKey([]byte(passphrase), salt[:], vaultArgonTime, vaultArgonMemKiB, vaultArgonThreads, vaultKeyLen)
	defer zeroizeBytes(key)

	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	env := accountBackupEnvelope{
		V:       1,
		KDF:     "argon2id",
		Time:    vaultArgonTime,
		MemKiB:  vaultArgonMemKiB,
		Threads: vaultArgonThreads,
		Salt:    base64.RawURLEncoding.EncodeToString(salt[:]),
		Nonce:   base64.RawURLEncoding.EncodeToString(nonce),
	}
	env.CT = aead.Seal(nil, nonce, payload, accountBackupAAD(&env))
	return json.Marshal(&env)
}

// DecryptAccountBackup authenticates and decrypts an account backup produced by EncryptAccountBackup.
func DecryptAccountBackup(blob []byte, passphrase string) ([]byte, error) {
	if passphrase == "" {
		return nil, errors.New("cotilla: backup passphrase cannot be empty")
	}
	var env accountBackupEnvelope
	if err := json.Unmarshal(blob, &env); err != nil {
		return nil, fmt.Errorf("cotilla: invalid backup format: %w", err)
	}
	if env.V != 1 || env.KDF != "argon2id" || env.Time == 0 || env.MemKiB == 0 || env.Threads == 0 {
		return nil, errors.New("cotilla: unsupported backup KDF parameters")
	}
	// Cap KDF parameters to defend against memory/CPU exhaustion on untrusted backup files.
	if env.MemKiB > 512*1024 || env.Time > 20 || env.Threads > 16 {
		return nil, errors.New("cotilla: backup KDF parameters exceed safety limits")
	}
	salt, err := base64.RawURLEncoding.DecodeString(env.Salt)
	if err != nil || len(salt) < 8 {
		return nil, errors.New("cotilla: invalid backup salt")
	}
	nonce, err := base64.RawURLEncoding.DecodeString(env.Nonce)
	if err != nil {
		return nil, errors.New("cotilla: invalid backup nonce")
	}
	key := argon2.IDKey([]byte(passphrase), salt, env.Time, env.MemKiB, env.Threads, vaultKeyLen)
	defer zeroizeBytes(key)

	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return nil, err
	}
	if len(nonce) != aead.NonceSize() {
		return nil, errors.New("cotilla: invalid backup nonce length")
	}
	plain, err := aead.Open(nil, nonce, env.CT, accountBackupAAD(&env))
	if err != nil {
		return nil, errors.New("cotilla: backup decryption failed (wrong passphrase or tampered file)")
	}
	return plain, nil
}
