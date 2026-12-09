package cotilla

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"strconv"

	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/chacha20poly1305"
)

// VaultLockMode specifies how the local multi-account vault wrapping key is protected.
type VaultLockMode string

const (
	VaultLockNone       VaultLockMode = "none"
	VaultLockPassphrase VaultLockMode = "passphrase"
	VaultLockPasskeyPRF VaultLockMode = "passkey_prf"

	vaultEnvelopeVersion = 1
	vaultArgonTime       = 3
	vaultArgonMemKiB     = 64 * 1024
	vaultArgonThreads    = 2
	vaultKeyLen          = 32
)

// VaultEnvelope is the canonical authenticated encrypted vault container shared across Web and Native clients.
type VaultEnvelope struct {
	Version      int           `json:"v"`
	LockMode     VaultLockMode `json:"lock_mode"`
	KDF          string        `json:"kdf,omitempty"`           // "argon2id" | "hkdf-sha256"
	SaltB64      string        `json:"salt_b64,omitempty"`      // 16 bytes
	CredentialID string        `json:"credential_id,omitempty"` // WebAuthn credential ID (base64url)
	NonceB64     string        `json:"nonce_b64"`               // 24 bytes (XChaCha20-Poly1305)
	Ciphertext   []byte        `json:"ciphertext"`
}

// SavedRoomRecord persists a claimed user's joined room metadata for auto-rejoin and sync.
type SavedRoomRecord struct {
	RoomID       string           `json:"room_id"`
	BootstrapKey string           `json:"bootstrap_key"`
	GroupProps   *GroupProperties `json:"group_props,omitempty"`
	JoinedAt     int64            `json:"joined_at"`
	RemovedAt    int64            `json:"removed_at,omitempty"` // Tombstone; if >= JoinedAt, do not auto-rejoin
}

// SavedDMRecord persists a claimed user's active 1:1 DM scope for multi-device sync.
type SavedDMRecord struct {
	ScopeID       string `json:"scope_id"`
	RoomKey       string `json:"room_key"`
	PeerMasterPub string `json:"peer_master_pub,omitempty"`
	PeerAddr      string `json:"peer_addr,omitempty"`
	Title         string `json:"title,omitempty"`
	JoinedAt      int64  `json:"joined_at"`
	RemovedAt     int64  `json:"removed_at,omitempty"`
}

// KnownDeviceRecord tracks a paired device belonging to a claimed account.
type KnownDeviceRecord struct {
	DeviceID      string      `json:"device_id"`
	DeviceSignPub string      `json:"device_sign_pub"`
	DeviceEncPub  string      `json:"device_enc_pub"`
	Label         string      `json:"label"`
	Cert          *DeviceCert `json:"cert,omitempty"`
	AddedAt       int64       `json:"added_at"`
	LastSeenAt    int64       `json:"last_seen_at,omitempty"`
}

// StoredAccount holds a claimed account's persistent credentials, sync group, profile, and rooms.
type StoredAccount struct {
	MasterPub      string                       `json:"master_pub"`
	MasterSeedB64  string                       `json:"master_seed_b64"`
	DeviceID       string                       `json:"device_id"`
	DeviceLabel    string                       `json:"device_label"`
	DeviceSignPriv string                       `json:"device_sign_priv"` // hex-encoded 64-byte Ed25519 privkey
	DeviceEncPriv  string                       `json:"device_enc_priv"`  // hex-encoded 32-byte X25519 privkey
	DeviceCert     *DeviceCert                  `json:"device_cert"`
	SyncRoomID     string                       `json:"sync_room_id"`
	SyncBootstrap  string                       `json:"sync_bootstrap_key"`
	Profile        *UserProfile                 `json:"profile,omitempty"`
	AvatarBytes    []byte                       `json:"avatar_bytes,omitempty"`
	SavedRooms     map[string]SavedRoomRecord   `json:"saved_rooms,omitempty"`
	SavedDMs       map[string]SavedDMRecord     `json:"saved_dms,omitempty"`
	KnownDevices   map[string]KnownDeviceRecord `json:"known_devices,omitempty"`
	RevokedDevices map[string]*DeviceRevocation `json:"revoked_devices,omitempty"`
	CreatedAt      int64                        `json:"created_at"`
	UpdatedAt      int64                        `json:"updated_at"`
}

// VaultPayload is the decrypted multi-account vault state.
type VaultPayload struct {
	ActiveAccountID string                    `json:"active_account_id,omitempty"` // MasterPub or "" for Ephemeral
	Accounts        map[string]*StoredAccount `json:"accounts,omitempty"`
}

// DeriveVaultKeyArgon2id derives a 32-byte vault key from a user passphrase and 16-byte salt using Argon2id.
func DeriveVaultKeyArgon2id(passphrase string, salt []byte) [32]byte {
	var out [32]byte
	derived := argon2.IDKey([]byte(passphrase), salt, vaultArgonTime, vaultArgonMemKiB, vaultArgonThreads, vaultKeyLen)
	copy(out[:], derived)
	zeroizeBytes(derived)
	return out
}

func vaultEnvelopeAAD(env *VaultEnvelope) []byte {
	return EncodeCanonical(
		"cotilla-vault-v1",
		strconv.Itoa(env.Version),
		string(env.LockMode),
		env.KDF,
		env.SaltB64,
		env.CredentialID,
	)
}

// EncryptVaultPayload encrypts payload with XChaCha20-Poly1305 binding VaultEnvelope metadata as AEAD AAD.
func EncryptVaultPayload(key [32]byte, envMeta VaultEnvelope, payload *VaultPayload) (*VaultEnvelope, error) {
	if payload == nil {
		return nil, errors.New("cotilla: nil vault payload")
	}
	if envMeta.Version == 0 {
		envMeta.Version = vaultEnvelopeVersion
	}
	if envMeta.LockMode == "" {
		envMeta.LockMode = VaultLockNone
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	defer zeroizeBytes(raw)

	aead, err := chacha20poly1305.NewX(key[:])
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, err
	}
	env := envMeta
	env.NonceB64 = base64.RawURLEncoding.EncodeToString(nonce)
	env.Ciphertext = aead.Seal(nil, nonce, raw, vaultEnvelopeAAD(&env))
	return &env, nil
}

// DecryptVaultPayload authenticates env metadata as AAD and decrypts VaultPayload.
func DecryptVaultPayload(key [32]byte, env *VaultEnvelope) (*VaultPayload, error) {
	if env == nil || env.Version != vaultEnvelopeVersion {
		return nil, errors.New("cotilla: unsupported or nil vault envelope")
	}
	nonce, err := base64.RawURLEncoding.DecodeString(env.NonceB64)
	if err != nil {
		return nil, errors.New("cotilla: invalid vault nonce encoding")
	}
	aead, err := chacha20poly1305.NewX(key[:])
	if err != nil {
		return nil, err
	}
	if len(nonce) != aead.NonceSize() {
		return nil, errors.New("cotilla: invalid vault nonce length")
	}
	plain, err := aead.Open(nil, nonce, env.Ciphertext, vaultEnvelopeAAD(env))
	if err != nil {
		return nil, errors.New("cotilla: vault decryption failed (wrong key or tampered metadata)")
	}
	defer zeroizeBytes(plain)

	var payload VaultPayload
	if err := json.Unmarshal(plain, &payload); err != nil {
		return nil, err
	}
	if payload.Accounts == nil {
		payload.Accounts = make(map[string]*StoredAccount)
	}
	return &payload, nil
}
