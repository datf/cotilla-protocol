package cotilla

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	PairingInvitePrefix = "cotilla-pair://v1/"
	PairingInviteTTL    = 5 * time.Minute
)

// PairingInvite is the short-lived, single-use QR/text payload issued by an existing trusted device.
type PairingInvite struct {
	Version      int    `json:"v"` // 1
	SyncRoomID   string `json:"r"` // Binary sync group RoomID
	BootstrapKey string `json:"k"` // Sync group BootstrapKey (base64url)
	MasterPub    string `json:"m"` // Expected MasterSignPub (hex)
	InviterPub   string `json:"i"` // Existing device's current sync-group SessionPub (hex)
	Token        string `json:"t"` // 128-bit random single-use pairing token (hex)
	ExpiresAt    int64  `json:"e"` // UnixMilli (now + 5 minutes)
	Signature    string `json:"s"` // Signed by MasterIdentity.ID (hex, tag: "cotilla-pair-invite-v1")
}

// CanonicalPairingInvite returns canonical bytes for signing PairingInvite.
func CanonicalPairingInvite(inv *PairingInvite) []byte {
	return EncodeCanonical(
		"cotilla-pair-invite-v1",
		strconv.Itoa(inv.Version), inv.SyncRoomID, inv.BootstrapKey,
		inv.MasterPub, inv.InviterPub, inv.Token, strconv.FormatInt(inv.ExpiresAt, 10),
	)
}

// VerifyPairingInvite verifies signature and expiry on a PairingInvite.
func VerifyPairingInvite(inv *PairingInvite, now int64) error {
	if inv == nil || inv.Version != 1 || inv.SyncRoomID == "" || inv.BootstrapKey == "" || inv.MasterPub == "" || inv.Token == "" || inv.Signature == "" {
		return errors.New("cotilla: malformed pairing invite")
	}
	if now <= 0 {
		now = time.Now().UnixMilli()
	}
	if now > inv.ExpiresAt {
		return errors.New("cotilla: pairing invite expired")
	}
	if !Verify(inv.MasterPub, CanonicalPairingInvite(inv), inv.Signature) {
		return errors.New("cotilla: invalid pairing invite signature")
	}
	return nil
}

// EncodePairingURI encodes inv into a compact binary-packed URI (~316 bytes) for instant QR scanning.
// Binary format: [1B version=1][1B len(SyncRoomID)][SyncRoomID][32B BootstrapKey][32B MasterPub][32B InviterPub][16B Token][8B ExpiresAtBE][64B Signature]
func EncodePairingURI(inv *PairingInvite) (string, error) {
	if inv == nil || len(inv.SyncRoomID) == 0 || len(inv.SyncRoomID) > 127 {
		return "", errors.New("cotilla: invalid pairing invite for URI encoding")
	}
	key, err := ParseRoomKey(inv.BootstrapKey)
	if err != nil {
		return "", err
	}
	masterBytes, err := hex.DecodeString(inv.MasterPub)
	if err != nil || len(masterBytes) != 32 {
		return "", errors.New("cotilla: invalid master_pub in pairing invite")
	}
	inviterBytes, err := hex.DecodeString(inv.InviterPub)
	if err != nil || len(inviterBytes) != 32 {
		return "", errors.New("cotilla: invalid inviter_pub in pairing invite")
	}
	tokenBytes, err := hex.DecodeString(inv.Token)
	if err != nil || len(tokenBytes) != 16 {
		return "", errors.New("cotilla: invalid token in pairing invite")
	}
	sigBytes, err := hex.DecodeString(inv.Signature)
	if err != nil || len(sigBytes) != 64 {
		return "", errors.New("cotilla: invalid signature in pairing invite")
	}

	buf := make([]byte, 0, 2+len(inv.SyncRoomID)+32+32+32+16+8+64)
	buf = append(buf, byte(inv.Version), byte(len(inv.SyncRoomID)))
	buf = append(buf, inv.SyncRoomID...)
	buf = append(buf, key[:]...)
	buf = append(buf, masterBytes...)
	buf = append(buf, inviterBytes...)
	buf = append(buf, tokenBytes...)
	buf = binary.BigEndian.AppendUint64(buf, uint64(inv.ExpiresAt))
	buf = append(buf, sigBytes...)
	return PairingInvitePrefix + base64.RawURLEncoding.EncodeToString(buf), nil
}

// DecodePairingURI parses either a compact binary cotilla-pair://v1/... URI or raw PairingInvite JSON.
func DecodePairingURI(input string) (*PairingInvite, error) {
	s := strings.TrimSpace(input)
	if strings.HasPrefix(s, PairingInvitePrefix) {
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(s, PairingInvitePrefix))
		if err != nil {
			return nil, fmt.Errorf("cotilla: invalid pairing URI encoding: %w", err)
		}
		if len(raw) > 0 && raw[0] == '{' {
			var inv PairingInvite
			if err := json.Unmarshal(raw, &inv); err != nil {
				return nil, fmt.Errorf("cotilla: invalid pairing invite JSON: %w", err)
			}
			return &inv, nil
		}
		return decodeBinaryPairingInvite(raw)
	}
	var inv PairingInvite
	if err := json.Unmarshal([]byte(s), &inv); err != nil {
		return nil, fmt.Errorf("cotilla: invalid pairing invite JSON: %w", err)
	}
	return &inv, nil
}

func decodeBinaryPairingInvite(raw []byte) (*PairingInvite, error) {
	const fixedTail = 32 + 32 + 32 + 16 + 8 + 64
	if len(raw) < 2+fixedTail {
		return nil, errors.New("cotilla: truncated binary pairing invite")
	}
	ver := int(raw[0])
	rLen := int(raw[1])
	if len(raw) != 2+rLen+fixedTail {
		return nil, errors.New("cotilla: malformed binary pairing invite length")
	}
	pos := 2
	roomID := string(raw[pos : pos+rLen])
	pos += rLen
	var key RoomKey
	copy(key[:], raw[pos:pos+32])
	pos += 32
	masterPub := hex.EncodeToString(raw[pos : pos+32])
	pos += 32
	inviterPub := hex.EncodeToString(raw[pos : pos+32])
	pos += 32
	token := hex.EncodeToString(raw[pos : pos+16])
	pos += 16
	expiresAt := int64(binary.BigEndian.Uint64(raw[pos : pos+8]))
	pos += 8
	sig := hex.EncodeToString(raw[pos : pos+64])
	return &PairingInvite{
		Version:      ver,
		SyncRoomID:   roomID,
		BootstrapKey: key.String(),
		MasterPub:    masterPub,
		InviterPub:   inviterPub,
		Token:        token,
		ExpiresAt:    expiresAt,
		Signature:    sig,
	}, nil
}

// PairingRequest is sent over PortPairingReq (encrypted with sync group BootstrapKey) by a joining device.
type PairingRequest struct {
	Token          string      `json:"token"`
	NewDevicePub   string      `json:"new_device_pub"`
	NewDeviceEnc   string      `json:"new_device_enc"`
	NewDeviceID    string      `json:"new_device_id"`
	NewDeviceLabel string      `json:"new_device_label"`
	NewSessionPub  string      `json:"new_session_pub"`
	NewSessionEnc  string      `json:"new_session_enc"`
	TransportPub   string      `json:"transport_pub"`
	TransportEnc   string      `json:"transport_enc"`
	KeyPackage     *KeyPackage `json:"key_package"`
	Timestamp      int64       `json:"timestamp"`
	Signature      string      `json:"signature"` // Signed by NewDevicePriv (tag: "cotilla-pair-req-v1")
}

// CanonicalPairingRequest returns canonical bytes for signing PairingRequest.
func CanonicalPairingRequest(req *PairingRequest) []byte {
	return EncodeCanonical(
		"cotilla-pair-req-v1",
		req.Token, req.NewDevicePub, req.NewDeviceEnc, req.NewDeviceID, req.NewDeviceLabel,
		req.NewSessionPub, req.NewSessionEnc, req.TransportPub, req.TransportEnc,
		strconv.FormatInt(req.Timestamp, 10),
	)
}

// ComputePairingSAS computes the 6-digit Short Authentication String (XXX-XXX) identically on both devices.
func ComputePairingSAS(token, masterPub, newDevicePub, inviterPub string) string {
	h := sha256.New()
	h.Write([]byte("cotilla-pair-sas-v1"))
	h.Write([]byte(token))
	h.Write([]byte(masterPub))
	h.Write([]byte(newDevicePub))
	h.Write([]byte(inviterPub))
	sum := h.Sum(nil)
	n := binary.BigEndian.Uint32(sum[:4]) % 1000000
	return fmt.Sprintf("%03d-%03d", n/1000, n%1000)
}

// CreatePairingInvite generates a 5-minute single-use QR/text pairing invite on an existing trusted device.
func (n *Node) CreatePairingInvite() (*PairingInvite, string, error) {
	n.mu.Lock()
	if n.masterID == nil || n.deviceID == nil || n.accountSync == nil {
		n.mu.Unlock()
		return nil, "", errors.New("cotilla: claimed account required to create pairing invite")
	}
	ctrl := n.accountSync
	syncRoomID := ctrl.SyncRoomID()
	ch := n.channelLocked(syncRoomID)
	if ch == nil {
		n.mu.Unlock()
		return nil, "", errors.New("cotilla: sync group not joined")
	}
	needInit := ch.currentEpoch == 0
	inv := &PairingInvite{
		Version:      1,
		SyncRoomID:   syncRoomID,
		BootstrapKey: ch.BootstrapKey.String(),
		MasterPub:    n.masterID.Address(),
		InviterPub:   ch.sessionIdentity(n.ID).Address(),
		Token:        RandomID(),
		ExpiresAt:    time.Now().Add(PairingInviteTTL).UnixMilli(),
	}
	inv.Signature = hex.EncodeToString(n.masterID.ID.Sign(CanonicalPairingInvite(inv)))
	n.mu.Unlock()

	if needInit {
		_ = n.InitChannelMLS(syncRoomID)
	}
	uri, err := EncodePairingURI(inv)
	if err != nil {
		return nil, "", err
	}
	ctrl.mu.Lock()
	ctrl.hostInvites[inv.Token] = &pendingPairingHost{
		invite:   inv,
		requests: make(map[string]*PairingRequest),
	}
	ctrl.mu.Unlock()
	return inv, uri, nil
}

// JoinWithPairingInvite initiates pairing on a new device using a scanned/pasted QR URI or JSON invite.
func (n *Node) JoinWithPairingInvite(uriOrJSON, deviceLabel string) (sasCode, masterPub string, expiresAt int64, err error) {
	inv, err := DecodePairingURI(uriOrJSON)
	if err != nil {
		return "", "", 0, err
	}
	if err := VerifyPairingInvite(inv, time.Now().UnixMilli()); err != nil {
		return "", "", 0, err
	}
	syncKey, err := ParseRoomKey(inv.BootstrapKey)
	if err != nil {
		return "", "", 0, err
	}
	dev, err := NewDeviceIdentity(deviceLabel)
	if err != nil {
		return "", "", 0, err
	}

	n.mu.Lock()
	ch := n.channels[inv.SyncRoomID]
	if ch == nil {
		ch = n.newChannelStateLocked(inv.SyncRoomID, syncKey, ChannelPrivate, GroupTypeBinary)
		n.channels[inv.SyncRoomID] = ch
		n.channelsByHash[ch.ChannelHash] = ch
	}
	sess := ch.sessionIdentity(n.ID)
	kp := ch.myKeyPackage
	ctrl := n.accountSync
	if ctrl == nil {
		ctrl = newAccountSyncController(n, nil)
		n.accountSync = ctrl
	}
	n.mu.Unlock()

	sas := ComputePairingSAS(inv.Token, inv.MasterPub, dev.ID.Address(), inv.InviterPub)
	req := &PairingRequest{
		Token:          inv.Token,
		NewDevicePub:   dev.ID.Address(),
		NewDeviceEnc:   dev.ID.EncAddress(),
		NewDeviceID:    dev.DeviceID,
		NewDeviceLabel: dev.Label,
		NewSessionPub:  sess.Address(),
		NewSessionEnc:  sess.EncAddress(),
		TransportPub:   n.Address(),
		TransportEnc:   n.ID.EncAddress(),
		KeyPackage:     kp,
		Timestamp:      time.Now().UnixMilli(),
	}
	req.Signature = hex.EncodeToString(dev.ID.Sign(CanonicalPairingRequest(req)))

	ctrl.mu.Lock()
	ctrl.activeJoin = &pendingPairingJoin{invite: inv, device: dev, sas: sas, req: req, lastReqAt: time.Now()}
	ctrl.mu.Unlock()

	_ = n.sendBootstrapGroupPacket(ch, BroadcastAddr, PortPairingReq, req)
	n.startGroupDiscovery(ch)
	return sas, inv.MasterPub, inv.ExpiresAt, nil
}

// rebroadcastPendingPairingReq retries an active JoinWithPairingInvite request once
// overlay peers connect, so pairing succeeds even when invoked before mesh convergence.
func (n *Node) rebroadcastPendingPairingReq() {
	if n.isStopped() || n.Transport == nil || len(n.liveNonGatewayPeers()) == 0 {
		return
	}
	n.mu.RLock()
	ctrl := n.accountSync
	n.mu.RUnlock()
	if ctrl == nil {
		return
	}
	ctrl.mu.Lock()
	aj := ctrl.activeJoin
	if aj == nil || aj.invite == nil || aj.device == nil || aj.req == nil {
		ctrl.mu.Unlock()
		return
	}
	now := time.Now()
	if now.UnixMilli() > aj.invite.ExpiresAt || now.Sub(aj.lastReqAt) < 1500*time.Millisecond {
		ctrl.mu.Unlock()
		return
	}
	aj.lastReqAt = now
	reqCopy := *aj.req
	reqCopy.Timestamp = now.UnixMilli()
	reqCopy.Signature = hex.EncodeToString(aj.device.ID.Sign(CanonicalPairingRequest(&reqCopy)))
	syncRoomID := aj.invite.SyncRoomID
	ctrl.mu.Unlock()

	n.mu.RLock()
	ch := n.channels[syncRoomID]
	n.mu.RUnlock()
	if ch == nil {
		return
	}
	_ = n.sendBootstrapGroupPacket(ch, BroadcastAddr, PortPairingReq, &reqCopy)
}

func (n *Node) handlePairingReq(ch *ChannelState, req *PairingRequest) {
	if ch == nil || req == nil || req.Token == "" || req.NewDevicePub == "" || req.KeyPackage == nil {
		return
	}
	if !withinWindow(req.Timestamp, n.Cfg.ReplayWindow) {
		return
	}
	if !Verify(req.NewDevicePub, CanonicalPairingRequest(req), req.Signature) {
		return
	}
	if !req.KeyPackage.Verify() || req.KeyPackage.SignPub != req.NewSessionPub {
		return
	}
	n.mu.RLock()
	ctrl := n.accountSync
	n.mu.RUnlock()
	if ctrl == nil {
		return
	}

	ctrl.mu.Lock()
	host := ctrl.hostInvites[req.Token]
	if host == nil || host.used || time.Now().UnixMilli() > host.invite.ExpiresAt || host.invite.SyncRoomID != ch.RoomID {
		ctrl.mu.Unlock()
		return
	}
	host.requests[req.NewDevicePub] = req
	sas := ComputePairingSAS(req.Token, host.invite.MasterPub, req.NewDevicePub, host.invite.InviterPub)
	ctrl.mu.Unlock()

	if n.Hooks.OnPairingRequest != nil {
		cp := *req
		n.Hooks.OnPairingRequest(&cp, sas)
	}
}

// ApprovePairingRequest approves a pending pairing request after SAS confirmation, signs its DeviceCert,
// admits it into the binary sync group's MLS tree, and sends the encrypted sync snapshot.
func (n *Node) ApprovePairingRequest(token string) error {
	n.mu.RLock()
	ctrl := n.accountSync
	master := n.masterID
	n.mu.RUnlock()
	if ctrl == nil || master == nil {
		return errors.New("cotilla: no active claimed account")
	}

	ctrl.mu.Lock()
	host := ctrl.hostInvites[token]
	if host == nil || host.used || time.Now().UnixMilli() > host.invite.ExpiresAt {
		ctrl.mu.Unlock()
		return errors.New("cotilla: pairing token expired, unknown, or already used")
	}
	var req *PairingRequest
	for _, r := range host.requests {
		req = r
		break
	}
	if req == nil {
		ctrl.mu.Unlock()
		return errors.New("cotilla: no pairing request received for token")
	}
	host.used = true
	syncRoomID := host.invite.SyncRoomID
	ctrl.mu.Unlock()

	cert, err := master.SignDeviceCert(req.NewDeviceID, req.NewDevicePub, req.NewDeviceEnc, req.NewDeviceLabel)
	if err != nil {
		return err
	}

	n.mu.Lock()
	ch := n.channelLocked(syncRoomID)
	if ch == nil {
		n.mu.Unlock()
		return errors.New("cotilla: sync group not joined")
	}
	if err := n.checkCanCommitLocked(ch, syncRoomID); err != nil {
		n.mu.Unlock()
		return err
	}
	ch.peerKeyPackages[req.NewSessionPub] = req.KeyPackage
	ch.sessionToMaster[req.NewSessionPub] = master.Address()
	ch.sessionToDevice[req.NewSessionPub] = req.NewDevicePub
	if req.TransportPub != "" {
		ch.transportBySession[req.NewSessionPub] = req.TransportPub
		ch.sessionByTransport[req.TransportPub] = req.NewSessionPub
	}
	snapshot := n.buildGroupSnapshotLocked(ch)
	mlsCommit, mlsWelcome, err := ch.mlsGroup.CreateAddCommitWithMeta(req.KeyPackage, master.Address(), req.NewDevicePub, nil, snapshot)
	if err != nil {
		n.mu.Unlock()
		return err
	}
	ch.admittedInitKeys[req.NewSessionPub] = req.KeyPackage.InitKey
	commit := n.finalizeLocalCommitLocked(ch, mlsCommit, mlsWelcome, "", req.NewSessionPub, "device pairing")
	n.mu.Unlock()

	n.publishCommit(ch, commit, "")

	now := time.Now().UnixMilli()
	ctrl.mu.Lock()
	if ctrl.account != nil {
		ctrl.account.KnownDevices[req.NewDevicePub] = KnownDeviceRecord{
			DeviceID:      req.NewDeviceID,
			DeviceSignPub: req.NewDevicePub,
			DeviceEncPub:  req.NewDeviceEnc,
			Label:         req.NewDeviceLabel,
			Cert:          cert,
			AddedAt:       now,
			LastSeenAt:    now,
		}
		ctrl.account.UpdatedAt = now
	}
	snapCmd := ctrl.buildSnapshotCmdLocked(req.NewDeviceID, cert, true)
	acctCopy := cloneStoredAccount(ctrl.account)
	ctrl.mu.Unlock()

	raw, err := json.Marshal(snapCmd)
	if err != nil {
		return err
	}
	if _, err := n.SendBinaryMessage(syncRoomID, raw); err != nil {
		return err
	}
	if n.Hooks.OnAccountSyncUpdate != nil && acctCopy != nil {
		n.Hooks.OnAccountSyncUpdate(acctCopy, snapCmd)
	}
	return nil
}

// RejectPairingRequest discards a pending pairing request and burns its single-use token.
func (n *Node) RejectPairingRequest(token string) error {
	n.mu.RLock()
	ctrl := n.accountSync
	n.mu.RUnlock()
	if ctrl == nil {
		return errors.New("cotilla: no active claimed account")
	}
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	host := ctrl.hostInvites[token]
	if host == nil {
		return errors.New("cotilla: unknown pairing token")
	}
	host.used = true
	host.requests = nil
	return nil
}

func (c *AccountSyncController) handlePairingSnapshotLocked(cmd *AccountSyncCmd) {
	join := c.activeJoin
	if join == nil || join.invite == nil || join.device == nil {
		return
	}
	if cmd.TargetDeviceID != "" && cmd.TargetDeviceID != join.device.DeviceID {
		return
	}
	seedBytes, err := base64.RawURLEncoding.DecodeString(cmd.MasterSeedB64)
	if err != nil || len(seedBytes) != 32 {
		return
	}
	var seed [32]byte
	copy(seed[:], seedBytes)
	zeroizeBytes(seedBytes)

	master, err := NewMasterIdentityFromSeed(seed)
	if err != nil {
		zeroizeBytes(seed[:])
		return
	}
	if master.Address() != join.invite.MasterPub {
		master.Zeroize()
		zeroizeBytes(seed[:])
		return
	}
	if cmd.TargetDeviceCert == nil || VerifyDeviceCert(cmd.TargetDeviceCert) != nil ||
		cmd.TargetDeviceCert.MasterSignPub != master.Address() ||
		cmd.TargetDeviceCert.DeviceSignPub != join.device.ID.Address() {
		master.Zeroize()
		zeroizeBytes(seed[:])
		return
	}

	join.device.Cert = cmd.TargetDeviceCert
	now := time.Now().UnixMilli()
	acct := &StoredAccount{
		MasterPub:      master.Address(),
		MasterSeedB64:  base64.RawURLEncoding.EncodeToString(seed[:]),
		DeviceID:       join.device.DeviceID,
		DeviceLabel:    join.device.Label,
		DeviceSignPriv: hex.EncodeToString(join.device.ID.SignPriv),
		DeviceEncPriv:  hex.EncodeToString(join.device.ID.EncPriv[:]),
		DeviceCert:     cmd.TargetDeviceCert,
		SyncRoomID:     join.invite.SyncRoomID,
		SyncBootstrap:  join.invite.BootstrapKey,
		SavedRooms:     make(map[string]SavedRoomRecord),
		SavedDMs:       make(map[string]SavedDMRecord),
		KnownDevices:   make(map[string]KnownDeviceRecord),
		RevokedDevices: make(map[string]*DeviceRevocation),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	zeroizeBytes(seed[:])

	c.account = acct
	c.activeJoin = nil
	c.mergeProfileLocked(cmd.Profile, cmd.AvatarBytes)
	for _, r := range cmd.Rooms {
		c.mergeRoomLocked(r)
	}
	for _, d := range cmd.DMs {
		c.mergeDMLocked(d)
	}
	for _, dev := range cmd.Devices {
		c.mergeDeviceLocked(dev)
	}
	c.mergeRevocationsLocked(cmd.Revocations)

	acctCopy := cloneStoredAccount(c.account)
	devCopy := join.device
	syncRoomID := join.invite.SyncRoomID

	// Tracked goroutine via startBG prevents races with Shutdown/UnloadAccount (ISS-2.5).
	c.node.startBG(func() {
		c.node.mu.Lock()
		if c.node.isStopped() || c.node.accountSync != c {
			c.node.mu.Unlock()
			master.Zeroize()
			devCopy.Zeroize()
			return
		}
		c.node.masterID = master
		c.node.deviceID = devCopy
		if ch := c.node.channelLocked(syncRoomID); ch != nil {
			sessAddr := ch.sessionAddress(c.node.ID)
			ch.admittedMasters[master.Address()] = max(1, ch.currentEpoch)
			ch.sessionToMaster[sessAddr] = master.Address()
			ch.sessionToDevice[sessAddr] = devCopy.ID.Address()
			for k, rev := range acctCopy.RevokedDevices {
				ch.revokedDevices[k] = rev
			}
		}
		c.applyProfileToNodeLocked(acctCopy.Profile, acctCopy.AvatarBytes)
		c.node.mu.Unlock()

		if c.node.Hooks.OnPairingComplete != nil {
			c.node.Hooks.OnPairingComplete(acctCopy)
		}
		if c.node.Hooks.OnAccountSyncUpdate != nil {
			c.node.Hooks.OnAccountSyncUpdate(acctCopy, cmd)
		}
	})
}
