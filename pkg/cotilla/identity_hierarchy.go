package cotilla

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/curve25519"
	"golang.org/x/crypto/hkdf"
)

const (
	// DefaultSessionCertTTL is the default validity period for a per-room RoomSessionCert.
	DefaultSessionCertTTL = 24 * time.Hour

	certClockSkewToleranceMs = int64(5 * time.Minute / time.Millisecond)
)

// Zeroize wipes the Identity's private signing and encryption keys in memory.
func (id *Identity) Zeroize() {
	if id == nil {
		return
	}
	zeroizeBytes(id.SignPriv)
	zeroizeBytes(id.EncPriv[:])
}

// MasterIdentity is the persistent root user identity derived from a 32-byte MasterSeed.
type MasterIdentity struct {
	Seed [32]byte
	ID   *Identity // Derived via HKDF-SHA256("cotilla-master-sign-v1" / "cotilla-master-enc-v1")
}

// NewMasterIdentity generates a fresh random MasterIdentity.
func NewMasterIdentity() (*MasterIdentity, error) {
	var seed [32]byte
	if _, err := io.ReadFull(rand.Reader, seed[:]); err != nil {
		return nil, err
	}
	return NewMasterIdentityFromSeed(seed)
}

// NewMasterIdentityFromSeed deterministically derives a domain-separated MasterIdentity from a 32-byte seed.
func NewMasterIdentityFromSeed(seed [32]byte) (*MasterIdentity, error) {
	id := &Identity{}

	signSeed := make([]byte, ed25519.SeedSize)
	defer zeroizeBytes(signSeed)
	if _, err := io.ReadFull(hkdf.New(sha256.New, seed[:], nil, []byte("cotilla-master-sign-v1")), signSeed); err != nil {
		return nil, err
	}
	priv := ed25519.NewKeyFromSeed(signSeed)
	id.SignPriv = priv
	id.SignPub = priv.Public().(ed25519.PublicKey)

	if _, err := io.ReadFull(hkdf.New(sha256.New, seed[:], nil, []byte("cotilla-master-enc-v1")), id.EncPriv[:]); err != nil {
		return nil, err
	}
	clampX25519Scalar(&id.EncPriv)
	pub, err := curve25519.X25519(id.EncPriv[:], curve25519.Basepoint)
	if err != nil {
		return nil, err
	}
	copy(id.EncPub[:], pub)

	return &MasterIdentity{Seed: seed, ID: id}, nil
}

// Address returns the hex-encoded Ed25519 master signing public key.
func (m *MasterIdentity) Address() string {
	if m == nil || m.ID == nil {
		return ""
	}
	return m.ID.Address()
}

// Zeroize wipes the master seed and derived private keys from memory.
func (m *MasterIdentity) Zeroize() {
	if m == nil {
		return
	}
	zeroizeBytes(m.Seed[:])
	m.ID.Zeroize()
}

// MasterFingerprint returns a human-readable grouped uppercase hex fingerprint for a master public key.
func MasterFingerprint(masterSignPubHex string) string {
	pubBytes, err := hex.DecodeString(masterSignPubHex)
	if err != nil || len(pubBytes) != ed25519.PublicKeySize {
		return ""
	}
	h := sha256.New()
	h.Write([]byte("cotilla-fingerprint-v1:"))
	h.Write(pubBytes)
	sum := h.Sum(nil)
	hexStr := strings.ToUpper(hex.EncodeToString(sum[:16]))
	var b strings.Builder
	b.Grow(39)
	for i := 0; i < len(hexStr); i += 4 {
		if i > 0 {
			b.WriteByte('-')
		}
		b.WriteString(hexStr[i : i+4])
	}
	return b.String()
}

// DeviceIdentity is a per-installation revocable identity delegated by MasterIdentity.
type DeviceIdentity struct {
	DeviceID string    // 128-bit random hex
	Label    string    // Local human-readable label (NEVER sent to external text rooms)
	ID       *Identity // Ed25519 + X25519 keypair unique to this device
	Cert     *DeviceCert
}

// NewDeviceIdentity generates a fresh per-installation DeviceIdentity.
func NewDeviceIdentity(label string) (*DeviceIdentity, error) {
	id, err := NewIdentity()
	if err != nil {
		return nil, err
	}
	return &DeviceIdentity{
		DeviceID: RandomID(),
		Label:    strings.TrimSpace(label),
		ID:       id,
	}, nil
}

// Zeroize wipes the device private keys from memory.
func (d *DeviceIdentity) Zeroize() {
	if d == nil {
		return
	}
	d.ID.Zeroize()
}

// DeviceCert binds a DeviceIdentity to a MasterIdentity (tag: "cotilla-device-cert-v1").
type DeviceCert struct {
	MasterSignPub string `json:"master_sign_pub"`
	MasterEncPub  string `json:"master_enc_pub"`
	DeviceSignPub string `json:"device_sign_pub"`
	DeviceEncPub  string `json:"device_enc_pub"`
	DeviceID      string `json:"device_id"`
	Label         string `json:"label,omitempty"` // Excluded from canonical signature; stripped by Redacted()
	IssuedAt      int64  `json:"issued_at"`
	Signature     string `json:"signature"` // Signed by MasterIdentity.ID
}

// Redacted returns a shallow copy of DeviceCert with the human-readable Label stripped.
func (c *DeviceCert) Redacted() *DeviceCert {
	if c == nil {
		return nil
	}
	cp := *c
	cp.Label = ""
	return &cp
}

// CanonicalDeviceCert returns length-prefixed canonical bytes for signing DeviceCert (Label excluded).
func CanonicalDeviceCert(c *DeviceCert) []byte {
	return EncodeCanonical(
		"cotilla-device-cert-v1",
		c.MasterSignPub, c.MasterEncPub,
		c.DeviceSignPub, c.DeviceEncPub,
		c.DeviceID, strconv.FormatInt(c.IssuedAt, 10),
	)
}

// SignDeviceCert issues a Master-signed DeviceCert binding deviceSignPub/deviceEncPub/deviceID to master.
func (m *MasterIdentity) SignDeviceCert(deviceID, deviceSignPub, deviceEncPub, label string) (*DeviceCert, error) {
	if m == nil || m.ID == nil {
		return nil, errors.New("cotilla: nil master identity")
	}
	if deviceID == "" || deviceSignPub == "" || deviceEncPub == "" {
		return nil, errors.New("cotilla: invalid device cert fields")
	}
	cert := &DeviceCert{
		MasterSignPub: m.ID.Address(),
		MasterEncPub:  m.ID.EncAddress(),
		DeviceSignPub: deviceSignPub,
		DeviceEncPub:  deviceEncPub,
		DeviceID:      deviceID,
		Label:         label,
		IssuedAt:      time.Now().UnixMilli(),
	}
	cert.Signature = hex.EncodeToString(m.ID.Sign(CanonicalDeviceCert(cert)))
	return cert, nil
}

// VerifyDeviceCert verifies the structural integrity and Master Ed25519 signature of a DeviceCert.
func VerifyDeviceCert(c *DeviceCert) error {
	if c == nil || c.MasterSignPub == "" || c.DeviceSignPub == "" || c.DeviceID == "" || c.Signature == "" {
		return errors.New("cotilla: malformed device cert")
	}
	if !Verify(c.MasterSignPub, CanonicalDeviceCert(c), c.Signature) {
		return errors.New("cotilla: invalid device cert signature")
	}
	return nil
}

// RoomSessionCert binds a per-room ephemeral SessionKey to a DeviceIdentity (tag: "cotilla-session-cert-v1").
type RoomSessionCert struct {
	RoomID         string `json:"room_id"`
	DeviceSignPub  string `json:"device_sign_pub"`
	SessionSignPub string `json:"session_sign_pub"`
	SessionEncPub  string `json:"session_enc_pub"`
	IssuedAt       int64  `json:"issued_at"`
	ExpiresAt      int64  `json:"expires_at"` // Default: IssuedAt + 24h
	Signature      string `json:"signature"`  // Signed by DeviceIdentity.ID
}

// CanonicalRoomSessionCert returns length-prefixed canonical bytes for signing RoomSessionCert.
func CanonicalRoomSessionCert(c *RoomSessionCert) []byte {
	return EncodeCanonical(
		"cotilla-session-cert-v1",
		c.RoomID, c.DeviceSignPub, c.SessionSignPub, c.SessionEncPub,
		strconv.FormatInt(c.IssuedAt, 10), strconv.FormatInt(c.ExpiresAt, 10),
	)
}

// SignRoomSessionCert signs a RoomSessionCert binding sessionID to this DeviceIdentity for roomID.
func (d *DeviceIdentity) SignRoomSessionCert(roomID string, sessionID *Identity, ttl time.Duration) (*RoomSessionCert, error) {
	if d == nil || d.ID == nil || sessionID == nil || roomID == "" {
		return nil, errors.New("cotilla: invalid room session cert parameters")
	}
	if ttl <= 0 {
		ttl = DefaultSessionCertTTL
	}
	now := time.Now().UnixMilli()
	cert := &RoomSessionCert{
		RoomID:         roomID,
		DeviceSignPub:  d.ID.Address(),
		SessionSignPub: sessionID.Address(),
		SessionEncPub:  sessionID.EncAddress(),
		IssuedAt:       now,
		ExpiresAt:      now + ttl.Milliseconds(),
	}
	cert.Signature = hex.EncodeToString(d.ID.Sign(CanonicalRoomSessionCert(cert)))
	return cert, nil
}

// IdentityCertChain proves Master -> Device -> RoomSession inside encrypted payloads.
type IdentityCertChain struct {
	DeviceCert  *DeviceCert      `json:"device_cert"`
	SessionCert *RoomSessionCert `json:"session_cert"`
}

// Redacted returns a copy of IdentityCertChain with DeviceCert.Label stripped.
func (ch *IdentityCertChain) Redacted() *IdentityCertChain {
	if ch == nil {
		return nil
	}
	var sc *RoomSessionCert
	if ch.SessionCert != nil {
		cp := *ch.SessionCert
		sc = &cp
	}
	return &IdentityCertChain{
		DeviceCert:  ch.DeviceCert.Redacted(),
		SessionCert: sc,
	}
}

// DeviceRevocation permanently invalidates a DeviceSignPub across sync and text rooms (tag: "cotilla-device-revoke-v1").
type DeviceRevocation struct {
	MasterSignPub string `json:"master_sign_pub"`
	DeviceSignPub string `json:"device_sign_pub"`
	DeviceID      string `json:"device_id"`
	RevokedAt     int64  `json:"revoked_at"`
	Reason        string `json:"reason,omitempty"`
	Signature     string `json:"signature"` // Signed by MasterIdentity.ID
}

// CanonicalDeviceRevocation returns length-prefixed canonical bytes for signing DeviceRevocation.
func CanonicalDeviceRevocation(r *DeviceRevocation) []byte {
	return EncodeCanonical(
		"cotilla-device-revoke-v1",
		r.MasterSignPub, r.DeviceSignPub, r.DeviceID,
		strconv.FormatInt(r.RevokedAt, 10), r.Reason,
	)
}

// SignDeviceRevocation creates a Master-signed revocation certificate for a device.
func (m *MasterIdentity) SignDeviceRevocation(deviceSignPub, deviceID, reason string) (*DeviceRevocation, error) {
	if m == nil || m.ID == nil || deviceSignPub == "" {
		return nil, errors.New("cotilla: invalid device revocation parameters")
	}
	rev := &DeviceRevocation{
		MasterSignPub: m.ID.Address(),
		DeviceSignPub: deviceSignPub,
		DeviceID:      deviceID,
		RevokedAt:     time.Now().UnixMilli(),
		Reason:        reason,
	}
	rev.Signature = hex.EncodeToString(m.ID.Sign(CanonicalDeviceRevocation(rev)))
	return rev, nil
}

// VerifyDeviceRevocation verifies a DeviceRevocation's Master signature.
func VerifyDeviceRevocation(r *DeviceRevocation) error {
	if r == nil || r.MasterSignPub == "" || r.DeviceSignPub == "" || r.Signature == "" {
		return errors.New("cotilla: malformed device revocation")
	}
	if !Verify(r.MasterSignPub, CanonicalDeviceRevocation(r), r.Signature) {
		return errors.New("cotilla: invalid device revocation signature")
	}
	return nil
}

// VerifyCertChain validates Master -> Device -> RoomSession bindings, expiry, and revocation status.
func VerifyCertChain(chain *IdentityCertChain, expectedRoomID, expectedSessionPub string, now int64, revoked map[string]*DeviceRevocation) (masterPub, devicePub string, err error) {
	if chain == nil || chain.DeviceCert == nil || chain.SessionCert == nil {
		return "", "", errors.New("cotilla: incomplete identity cert chain")
	}
	if err := VerifyDeviceCert(chain.DeviceCert); err != nil {
		return "", "", err
	}
	dc := chain.DeviceCert
	sc := chain.SessionCert

	if rev := revoked[dc.DeviceSignPub]; rev != nil && rev.MasterSignPub == dc.MasterSignPub && VerifyDeviceRevocation(rev) == nil {
		return "", "", fmt.Errorf("cotilla: device %s has been revoked", dc.DeviceSignPub)
	}
	if sc.DeviceSignPub != dc.DeviceSignPub {
		return "", "", errors.New("cotilla: session cert device mismatch")
	}
	if expectedRoomID != "" && sc.RoomID != expectedRoomID {
		return "", "", fmt.Errorf("cotilla: session cert room mismatch (%s vs %s)", sc.RoomID, expectedRoomID)
	}
	if expectedSessionPub != "" && sc.SessionSignPub != expectedSessionPub {
		return "", "", errors.New("cotilla: session cert public key mismatch")
	}
	if now <= 0 {
		now = time.Now().UnixMilli()
	}
	if sc.IssuedAt > now+certClockSkewToleranceMs {
		return "", "", errors.New("cotilla: session cert issued in the future")
	}
	if sc.ExpiresAt <= sc.IssuedAt || now > sc.ExpiresAt+certClockSkewToleranceMs {
		return "", "", errors.New("cotilla: session cert expired")
	}
	if !Verify(dc.DeviceSignPub, CanonicalRoomSessionCert(sc), sc.Signature) {
		return "", "", errors.New("cotilla: invalid session cert signature")
	}
	return dc.MasterSignPub, dc.DeviceSignPub, nil
}

// ClaimUpgradeFrame upgrades an active ephemeral room member into a claimed MasterIdentity in-place (tag: "cotilla-claim-upgrade-v1").
type ClaimUpgradeFrame struct {
	RoomID          string             `json:"room_id"`
	OldEphemeralPub string             `json:"old_ephemeral_pub"`
	CertChain       *IdentityCertChain `json:"cert_chain"`
	Timestamp       int64              `json:"timestamp"`
	OldSignature    string             `json:"old_signature"`    // Signed by OldEphemeralPriv
	MasterSignature string             `json:"master_signature"` // Signed by MasterSignPriv
}

// CanonicalClaimUpgrade returns canonical bytes signed by both OldEphemeralPriv and MasterSignPriv.
func CanonicalClaimUpgrade(f *ClaimUpgradeFrame) []byte {
	var masterPub, devicePub, sessionPub, devSig, sessSig string
	if f.CertChain != nil {
		if f.CertChain.DeviceCert != nil {
			masterPub = f.CertChain.DeviceCert.MasterSignPub
			devicePub = f.CertChain.DeviceCert.DeviceSignPub
			devSig = f.CertChain.DeviceCert.Signature
		}
		if f.CertChain.SessionCert != nil {
			sessionPub = f.CertChain.SessionCert.SessionSignPub
			sessSig = f.CertChain.SessionCert.Signature
		}
	}
	return EncodeCanonical(
		"cotilla-claim-upgrade-v1",
		f.RoomID, f.OldEphemeralPub, masterPub, devicePub, sessionPub,
		devSig, sessSig, strconv.FormatInt(f.Timestamp, 10),
	)
}

// SignClaimUpgrade constructs a dual-signed ClaimUpgradeFrame proving control of both oldSession and master.
func SignClaimUpgrade(roomID string, oldSession *Identity, master *MasterIdentity, chain *IdentityCertChain) (*ClaimUpgradeFrame, error) {
	if roomID == "" || oldSession == nil || master == nil || master.ID == nil || chain == nil {
		return nil, errors.New("cotilla: invalid claim upgrade parameters")
	}
	frame := &ClaimUpgradeFrame{
		RoomID:          roomID,
		OldEphemeralPub: oldSession.Address(),
		CertChain:       chain.Redacted(),
		Timestamp:       time.Now().UnixMilli(),
	}
	canonical := CanonicalClaimUpgrade(frame)
	frame.OldSignature = hex.EncodeToString(oldSession.Sign(canonical))
	frame.MasterSignature = hex.EncodeToString(master.ID.Sign(canonical))
	return frame, nil
}

// VerifyClaimUpgrade validates the cert chain and BOTH Ed25519 signatures on a ClaimUpgradeFrame.
func VerifyClaimUpgrade(f *ClaimUpgradeFrame, expectedRoomID string, now int64, revoked map[string]*DeviceRevocation) (masterPub, devicePub string, err error) {
	if f == nil || f.RoomID == "" || f.OldEphemeralPub == "" || f.OldSignature == "" || f.MasterSignature == "" {
		return "", "", errors.New("cotilla: malformed claim upgrade frame")
	}
	if expectedRoomID != "" && f.RoomID != expectedRoomID {
		return "", "", errors.New("cotilla: claim upgrade room mismatch")
	}
	masterPub, devicePub, err = VerifyCertChain(f.CertChain, f.RoomID, f.OldEphemeralPub, now, revoked)
	if err != nil {
		return "", "", err
	}
	canonical := CanonicalClaimUpgrade(f)
	if !Verify(f.OldEphemeralPub, canonical, f.OldSignature) {
		return "", "", errors.New("cotilla: invalid old ephemeral signature on claim upgrade")
	}
	if !Verify(masterPub, canonical, f.MasterSignature) {
		return "", "", errors.New("cotilla: invalid master signature on claim upgrade")
	}
	return masterPub, devicePub, nil
}
