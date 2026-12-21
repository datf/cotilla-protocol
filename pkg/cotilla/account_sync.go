package cotilla

import (
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

const (
	tombstoneRetention     = 30 * 24 * time.Hour
	syncGenesisGraceWindow = 500 * time.Millisecond
)

// AccountSyncOp identifies an account state synchronization operation inside a binary sync group.
type AccountSyncOp string

const (
	SyncOpSnapshotReq      AccountSyncOp = "snapshot_req"
	SyncOpSnapshotRes      AccountSyncOp = "snapshot_res"
	SyncOpProfileUpdate    AccountSyncOp = "profile_update"
	SyncOpRoomUpsert       AccountSyncOp = "room_upsert"
	SyncOpRoomRemove       AccountSyncOp = "room_remove"
	SyncOpDMUpsert         AccountSyncOp = "dm_upsert"
	SyncOpDMRemove         AccountSyncOp = "dm_remove"
	SyncOpDeviceAnnounce   AccountSyncOp = "device_announce"
	SyncOpDeviceRevoke     AccountSyncOp = "device_revoke"
	SyncOpSyncGroupMigrate AccountSyncOp = "sync_group_migrate"
)

// AccountSyncCmd is the JSON-encoded payload sent via PortBinaryMsg on an account's binary sync group.
type AccountSyncCmd struct {
	Op               AccountSyncOp       `json:"op"`
	SenderDeviceID   string              `json:"sender_device_id"`
	UpdatedAt        int64               `json:"updated_at"`
	MasterSeedB64    string              `json:"master_seed_b64,omitempty"` // ONLY populated on initial pairing snapshot_res
	TargetDeviceID   string              `json:"target_device_id,omitempty"`
	TargetDeviceCert *DeviceCert         `json:"target_device_cert,omitempty"`
	Profile          *UserProfile        `json:"profile,omitempty"`
	AvatarBytes      []byte              `json:"avatar_bytes,omitempty"`
	Rooms            []SavedRoomRecord   `json:"rooms,omitempty"`
	RemovedRoomID    string              `json:"removed_room_id,omitempty"`
	DMs              []SavedDMRecord     `json:"dms,omitempty"`
	RemovedDMID      string              `json:"removed_dm_id,omitempty"`
	Devices          []KnownDeviceRecord `json:"devices,omitempty"`
	Revocations      []*DeviceRevocation `json:"revocations,omitempty"`
	NewSyncRoomID    string              `json:"new_sync_room_id,omitempty"`
	NewBootstrapKey  string              `json:"new_bootstrap_key,omitempty"`
}

type pendingPairingJoin struct {
	invite    *PairingInvite
	device    *DeviceIdentity
	sas       string
	req       *PairingRequest
	lastReqAt time.Time
}

type pendingPairingHost struct {
	invite   *PairingInvite
	used     bool
	requests map[string]*PairingRequest // keyed by NewDevicePub
}

// AccountSyncController coordinates multi-device binary sync and QR pairing for a Node.
type AccountSyncController struct {
	mu      sync.Mutex
	node    *Node
	account *StoredAccount

	hostInvites map[string]*pendingPairingHost // token -> host state
	activeJoin  *pendingPairingJoin
	gotSnapshot bool
}

func newAccountSyncController(n *Node, acct *StoredAccount) *AccountSyncController {
	return &AccountSyncController{
		node:        n,
		account:     cloneStoredAccount(acct),
		hostInvites: make(map[string]*pendingPairingHost),
	}
}

// SyncRoomID returns the current binary sync group's RoomID.
func (c *AccountSyncController) SyncRoomID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.account != nil {
		return c.account.SyncRoomID
	}
	if c.activeJoin != nil && c.activeJoin.invite != nil {
		return c.activeJoin.invite.SyncRoomID
	}
	return ""
}

// HasPairedSiblings reports whether the account has more than one known device.
func (c *AccountSyncController) HasPairedSiblings() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.account != nil && len(c.account.KnownDevices) > 1
}

// AccountSnapshot returns a deep copy of the controller's current StoredAccount.
func (c *AccountSyncController) AccountSnapshot() *StoredAccount {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneStoredAccount(c.account)
}

func cloneStoredAccount(a *StoredAccount) *StoredAccount {
	if a == nil {
		return nil
	}
	raw, err := json.Marshal(a)
	if err != nil {
		return nil
	}
	var cp StoredAccount
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil
	}
	if cp.SavedRooms == nil {
		cp.SavedRooms = make(map[string]SavedRoomRecord)
	}
	if cp.SavedDMs == nil {
		cp.SavedDMs = make(map[string]SavedDMRecord)
	}
	if cp.KnownDevices == nil {
		cp.KnownDevices = make(map[string]KnownDeviceRecord)
	}
	if cp.RevokedDevices == nil {
		cp.RevokedDevices = make(map[string]*DeviceRevocation)
	}
	return &cp
}

// GenerateStoredAccount creates a brand-new MasterIdentity (with 24-word BIP-39 mnemonic),
// DeviceIdentity, and random binary sync group credentials.
func GenerateStoredAccount(deviceLabel string) (mnemonic string, acct *StoredAccount, err error) {
	mnemonic, seed, err := GenerateMnemonic24()
	if err != nil {
		return "", nil, err
	}
	acct, err = buildStoredAccountFromSeed(seed, deviceLabel)
	zeroizeBytes(seed[:])
	if err != nil {
		return "", nil, err
	}
	return mnemonic, acct, nil
}

// RestoreStoredAccountFromMnemonic deterministically restores a MasterIdentity from a 24-word BIP-39 phrase.
func RestoreStoredAccountFromMnemonic(mnemonic, deviceLabel string) (*StoredAccount, error) {
	seed, err := SeedFromMnemonic24(mnemonic)
	if err != nil {
		return nil, err
	}
	acct, err := buildStoredAccountFromSeed(seed, deviceLabel)
	zeroizeBytes(seed[:])
	return acct, err
}

func buildStoredAccountFromSeed(seed [32]byte, deviceLabel string) (*StoredAccount, error) {
	master, err := NewMasterIdentityFromSeed(seed)
	if err != nil {
		return nil, err
	}
	defer master.Zeroize()

	device, err := NewDeviceIdentity(deviceLabel)
	if err != nil {
		return nil, err
	}
	defer device.Zeroize()

	cert, err := master.SignDeviceCert(device.DeviceID, device.ID.Address(), device.ID.EncAddress(), device.Label)
	if err != nil {
		return nil, err
	}
	syncKey, err := GenerateRoomKey()
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	syncRoomID := "sync-" + RandomID()
	return &StoredAccount{
		MasterPub:      master.Address(),
		MasterSeedB64:  base64.RawURLEncoding.EncodeToString(seed[:]),
		DeviceID:       device.DeviceID,
		DeviceLabel:    device.Label,
		DeviceSignPriv: hex.EncodeToString(device.ID.SignPriv),
		DeviceEncPriv:  hex.EncodeToString(device.ID.EncPriv[:]),
		DeviceCert:     cert,
		SyncRoomID:     syncRoomID,
		SyncBootstrap:  syncKey.String(),
		SavedRooms:     make(map[string]SavedRoomRecord),
		SavedDMs:       make(map[string]SavedDMRecord),
		KnownDevices: map[string]KnownDeviceRecord{
			device.ID.Address(): {
				DeviceID:      device.DeviceID,
				DeviceSignPub: device.ID.Address(),
				DeviceEncPub:  device.ID.EncAddress(),
				Label:         device.Label,
				Cert:          cert,
				AddedAt:       now,
				LastSeenAt:    now,
			},
		},
		RevokedDevices: make(map[string]*DeviceRevocation),
		CreatedAt:      now,
		UpdatedAt:      now,
	}, nil
}

// LoadAccount loads a StoredAccount into Node, joins its binary sync group without MLS split-brain,
// and triggers automatic reconciliation with online sibling devices.
func (n *Node) LoadAccount(acct *StoredAccount) error {
	if acct == nil || acct.MasterSeedB64 == "" || acct.DeviceCert == nil {
		return errors.New("cotilla: invalid stored account")
	}
	seedBytes, err := base64.RawURLEncoding.DecodeString(acct.MasterSeedB64)
	if err != nil || len(seedBytes) != 32 {
		return errors.New("cotilla: invalid master seed encoding")
	}
	var seed [32]byte
	copy(seed[:], seedBytes)
	zeroizeBytes(seedBytes)

	master, err := NewMasterIdentityFromSeed(seed)
	zeroizeBytes(seed[:])
	if err != nil {
		return err
	}
	if acct.MasterPub != "" && master.Address() != acct.MasterPub {
		master.Zeroize()
		return errors.New("cotilla: stored account master_pub mismatch")
	}

	dev, err := decodeDeviceIdentityFromStored(acct)
	if err != nil {
		master.Zeroize()
		return err
	}

	n.mu.Lock()
	if n.masterID != nil {
		n.masterID.Zeroize()
	}
	if n.deviceID != nil {
		n.deviceID.Zeroize()
	}
	n.masterID = master
	n.deviceID = dev
	ctrl := newAccountSyncController(n, acct)
	n.accountSync = ctrl
	ctrl.applyProfileToNodeLocked(acct.Profile, acct.AvatarBytes)
	channels := n.collectTextChannelsLocked()
	for _, ch := range channels {
		n.seedOwnProfileLocked(ch)
	}
	n.mu.Unlock()

	for _, ch := range channels {
		n.broadcastOwnProfileToChannel(ch)
	}
	n.broadcastOwnProfileToAllDMs()

	if acct.SyncRoomID != "" && acct.SyncBootstrap != "" {
		syncKey, err := ParseRoomKey(acct.SyncBootstrap)
		if err != nil {
			return err
		}
		if err := n.joinSyncGroupNoSplitBrain(acct, syncKey); err != nil {
			return err
		}
	}
	return nil
}

func decodeDeviceIdentityFromStored(acct *StoredAccount) (*DeviceIdentity, error) {
	devSignPriv, err := hex.DecodeString(acct.DeviceSignPriv)
	if err != nil || len(devSignPriv) != ed25519.PrivateKeySize {
		return nil, errors.New("cotilla: invalid device signing private key")
	}
	devEncPrivBytes, err := hex.DecodeString(acct.DeviceEncPriv)
	if err != nil || len(devEncPrivBytes) != 32 {
		zeroizeBytes(devSignPriv)
		return nil, errors.New("cotilla: invalid device encryption private key")
	}
	var devEncPriv [32]byte
	copy(devEncPriv[:], devEncPrivBytes)
	zeroizeBytes(devEncPrivBytes)
	devEncPub, err := ParseEncPub(acct.DeviceCert.DeviceEncPub)
	if err != nil {
		zeroizeBytes(devSignPriv)
		zeroizeBytes(devEncPriv[:])
		return nil, err
	}
	dev := &DeviceIdentity{
		DeviceID: acct.DeviceID,
		Label:    acct.DeviceLabel,
		ID: &Identity{
			SignPriv: ed25519.PrivateKey(devSignPriv),
			SignPub:  ed25519.PrivateKey(devSignPriv).Public().(ed25519.PublicKey),
			EncPriv:  devEncPriv,
			EncPub:   devEncPub,
		},
		Cert: acct.DeviceCert,
	}
	if err := VerifyDeviceCert(dev.Cert); err != nil {
		dev.Zeroize()
		return nil, err
	}
	return dev, nil
}

// joinSyncGroupNoSplitBrain prevents Epoch-1 MLS split-brain when 2+ already-paired devices boot (ISS-2.1).
// Single-device accounts initialize Epoch 1 immediately; multi-device accounts join at Epoch 0, announce
// PeerInfo to discover any online sibling (which admits them via Welcome), and only fall back to deterministic
// Epoch 1 genesis after a short grace window if no sibling welcomes them (tie-breaking by smallest DeviceSignPub).
func (n *Node) joinSyncGroupNoSplitBrain(acct *StoredAccount, syncKey RoomKey) error {
	if len(acct.KnownDevices) <= 1 {
		if err := n.CreateChannelWithProps(acct.SyncRoomID, syncKey, ChannelPrivate, GroupTypeBinary, "Account Sync", ""); err != nil {
			return err
		}
		n.mu.Lock()
		if ch := n.channelLocked(acct.SyncRoomID); ch != nil {
			for k, rev := range acct.RevokedDevices {
				ch.revokedDevices[k] = rev
			}
		}
		n.mu.Unlock()
		return nil
	}

	if err := n.joinBinaryChannelWithRejoin(acct.SyncRoomID, syncKey); err != nil {
		return err
	}
	n.mu.Lock()
	if ch := n.channelLocked(acct.SyncRoomID); ch != nil {
		ch.admittedMasters[acct.MasterPub] = 1
		for k, rev := range acct.RevokedDevices {
			ch.revokedDevices[k] = rev
		}
	}
	n.mu.Unlock()

	syncRoomID := acct.SyncRoomID
	selfDevPub := acct.DeviceCert.DeviceSignPub
	n.startBG(func() {
		// Wait until at least one non-gateway overlay peer connects before starting the
		// genesis grace window so a newly booted browser tab doesn't create a lone-wolf
		// Epoch-1 tree before discovering online sibling devices over WebRTC.
		peerWaitDeadline := time.Now().Add(5 * time.Second)
		for len(n.liveNonGatewayPeers()) == 0 && time.Now().Before(peerWaitDeadline) {
			t := time.NewTimer(100 * time.Millisecond)
			select {
			case <-n.supervisorStop:
				t.Stop()
				return
			case <-t.C:
			}
		}
		if len(n.liveNonGatewayPeers()) > 0 {
			n.mu.RLock()
			chNow := n.channelLocked(syncRoomID)
			needReannounce := chNow != nil && chNow.currentEpoch == 0
			n.mu.RUnlock()
			if needReannounce {
				n.sendPeerInfoTo(chNow, BroadcastAddr)
			}
		}
		half := syncGenesisGraceWindow / 2
		tHalf := time.NewTimer(half)
		select {
		case <-n.supervisorStop:
			tHalf.Stop()
			return
		case <-tHalf.C:
		}
		if len(n.liveNonGatewayPeers()) > 0 {
			n.mu.RLock()
			chMid := n.channelLocked(syncRoomID)
			needMid := chMid != nil && chMid.currentEpoch == 0
			n.mu.RUnlock()
			if needMid {
				n.sendPeerInfoTo(chMid, BroadcastAddr)
			}
		}
		timer := time.NewTimer(syncGenesisGraceWindow - half)
		defer timer.Stop()
		select {
		case <-n.supervisorStop:
			return
		case <-timer.C:
		}
		n.mu.RLock()
		ch := n.channelLocked(syncRoomID)
		if ch == nil || ch.currentEpoch > 0 || n.masterID == nil {
			n.mu.RUnlock()
			return
		}
		// Deterministic tie-breaker: if a sibling with a smaller DeviceSignPub is discovered at Epoch 0,
		// let that sibling initialize Epoch 1 and welcome us; otherwise we initialize Epoch 1.
		hasSmallerSibling := false
		for _, devPub := range ch.sessionToDevice {
			if devPub != "" && devPub < selfDevPub && ch.revokedDevices[devPub] == nil {
				hasSmallerSibling = true
				break
			}
		}
		n.mu.RUnlock()

		if hasSmallerSibling {
			// Wait one extra grace window in case the smaller sibling is still bootstrapping.
			t2 := time.NewTimer(syncGenesisGraceWindow)
			defer t2.Stop()
			select {
			case <-n.supervisorStop:
				return
			case <-t2.C:
			}
			n.mu.RLock()
			stillZero := ch != nil && ch.currentEpoch == 0
			n.mu.RUnlock()
			if !stillZero {
				return
			}
		}
		if err := n.InitChannelMLS(syncRoomID); err == nil {
			n.startBG(func() { n.checkPendingAdmissionsInChannel(syncRoomID) })
		}
	})
	return nil
}

// UnloadAccount zeroizes MasterIdentity and DeviceIdentity from Node RAM.
func (n *Node) UnloadAccount() {
	n.mu.Lock()
	if n.masterID != nil {
		n.masterID.Zeroize()
		n.masterID = nil
	}
	if n.deviceID != nil {
		n.deviceID.Zeroize()
		n.deviceID = nil
	}
	n.accountSync = nil
	n.localStatus = ""
	n.localAvatarHash = ""
	n.localAvatarMIME = ""
	n.localAvatarSize = 0
	n.localProfile = nil
	n.mu.Unlock()
}

// AccountSync returns the active AccountSyncController (or nil if ephemeral and not pairing).
func (n *Node) AccountSync() *AccountSyncController {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.accountSync
}

func (c *AccountSyncController) buildSnapshotCmdLocked(targetDeviceID string, targetCert *DeviceCert, includeSeed bool) *AccountSyncCmd {
	if c.account == nil {
		return nil
	}
	cmd := &AccountSyncCmd{
		Op:               SyncOpSnapshotRes,
		SenderDeviceID:   c.account.DeviceID,
		UpdatedAt:        time.Now().UnixMilli(),
		TargetDeviceID:   targetDeviceID,
		TargetDeviceCert: targetCert,
		Profile:          c.account.Profile.Clone(),
		AvatarBytes:      append([]byte(nil), c.account.AvatarBytes...),
	}
	if includeSeed {
		cmd.MasterSeedB64 = c.account.MasterSeedB64
	}
	for _, r := range c.account.SavedRooms {
		cmd.Rooms = append(cmd.Rooms, r)
	}
	for _, d := range c.account.SavedDMs {
		cmd.DMs = append(cmd.DMs, d)
	}
	for _, dev := range c.account.KnownDevices {
		cmd.Devices = append(cmd.Devices, dev)
	}
	for _, rev := range c.account.RevokedDevices {
		cmd.Revocations = append(cmd.Revocations, rev)
	}
	return cmd
}

// AnnounceDeviceAndRequestSnapshot broadcasts SyncOpDeviceAnnounce and SyncOpSnapshotReq on the binary sync group
// so reconnecting devices immediately reconcile offline profile/room/DM/revocation updates (ISS-2.2).
func (c *AccountSyncController) AnnounceDeviceAndRequestSnapshot() {
	c.mu.Lock()
	if c.account == nil || c.activeJoin != nil {
		c.mu.Unlock()
		return
	}
	syncRoomID := c.account.SyncRoomID
	now := time.Now().UnixMilli()
	var selfDev KnownDeviceRecord
	if c.account.DeviceCert != nil {
		selfDev = KnownDeviceRecord{
			DeviceID:      c.account.DeviceID,
			DeviceSignPub: c.account.DeviceCert.DeviceSignPub,
			DeviceEncPub:  c.account.DeviceCert.DeviceEncPub,
			Label:         c.account.DeviceLabel,
			Cert:          c.account.DeviceCert,
			AddedAt:       c.account.CreatedAt,
			LastSeenAt:    now,
		}
	}
	announceCmd := &AccountSyncCmd{
		Op:             SyncOpDeviceAnnounce,
		SenderDeviceID: c.account.DeviceID,
		UpdatedAt:      now,
		Devices:        []KnownDeviceRecord{selfDev},
	}
	reqCmd := &AccountSyncCmd{
		Op:             SyncOpSnapshotReq,
		SenderDeviceID: c.account.DeviceID,
		UpdatedAt:      now,
	}
	snapCmd := c.buildSnapshotCmdLocked("", nil, false)
	c.mu.Unlock()

	if raw, err := json.Marshal(announceCmd); err == nil {
		_, _ = c.node.SendBinaryMessage(syncRoomID, raw)
	}
	if snapRaw, err := json.Marshal(snapCmd); err == nil {
		_, _ = c.node.SendBinaryMessage(syncRoomID, snapRaw)
	}
	reqRaw, reqErr := json.Marshal(reqCmd)
	if reqErr == nil {
		_, _ = c.node.SendBinaryMessage(syncRoomID, reqRaw)
		c.node.startBG(func() {
			for _, delay := range []time.Duration{2 * time.Second, 3 * time.Second, 5 * time.Second} {
				t := time.NewTimer(delay)
				select {
				case <-c.node.supervisorStop:
					t.Stop()
					return
				case <-t.C:
				}
				c.mu.Lock()
				done := c.gotSnapshot || c.account == nil || c.activeJoin != nil
				curSyncRoom := ""
				if c.account != nil {
					curSyncRoom = c.account.SyncRoomID
				}
				c.mu.Unlock()
				if done || curSyncRoom == "" {
					return
				}
				_, _ = c.node.SendBinaryMessage(curSyncRoom, reqRaw)
			}
		})
	}
}

// BroadcastProfileUpdate syncs an updated profile/avatar across paired devices.
func (c *AccountSyncController) BroadcastProfileUpdate(prof *UserProfile, avatarBytes []byte) error {
	c.mu.Lock()
	if c.account == nil {
		c.mu.Unlock()
		return nil
	}
	c.account.Profile = prof.Clone()
	if avatarBytes != nil {
		c.account.AvatarBytes = append([]byte(nil), avatarBytes...)
	} else if prof != nil && prof.AvatarHash == "" {
		c.account.AvatarBytes = nil
	}
	c.account.UpdatedAt = time.Now().UnixMilli()
	cmd := &AccountSyncCmd{
		Op:             SyncOpProfileUpdate,
		SenderDeviceID: c.account.DeviceID,
		UpdatedAt:      c.account.UpdatedAt,
		Profile:        prof.Clone(),
		AvatarBytes:    append([]byte(nil), c.account.AvatarBytes...),
	}
	syncRoomID := c.account.SyncRoomID
	c.mu.Unlock()

	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	_, err = c.node.SendBinaryMessage(syncRoomID, raw)
	return err
}

// BroadcastRoomUpsert saves a room in the account and syncs it to paired devices.
func (c *AccountSyncController) BroadcastRoomUpsert(rec SavedRoomRecord) error {
	c.mu.Lock()
	if c.account == nil {
		c.mu.Unlock()
		return errors.New("cotilla: no active account")
	}
	if rec.JoinedAt == 0 {
		rec.JoinedAt = time.Now().UnixMilli()
	}
	c.mergeRoomLocked(rec)
	c.account.UpdatedAt = time.Now().UnixMilli()
	cmd := &AccountSyncCmd{
		Op:             SyncOpRoomUpsert,
		SenderDeviceID: c.account.DeviceID,
		UpdatedAt:      c.account.UpdatedAt,
		Rooms:          []SavedRoomRecord{c.account.SavedRooms[rec.RoomID]},
	}
	syncRoomID := c.account.SyncRoomID
	acctCopy := cloneStoredAccount(c.account)
	c.mu.Unlock()

	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	_, err = c.node.SendBinaryMessage(syncRoomID, raw)
	if c.node.Hooks.OnAccountSyncUpdate != nil {
		c.node.Hooks.OnAccountSyncUpdate(acctCopy, cmd)
	}
	return err
}

// BroadcastRoomRemove tombstones a room so it is not auto-rejoined on any device.
func (c *AccountSyncController) BroadcastRoomRemove(roomID string) error {
	c.mu.Lock()
	if c.account == nil {
		c.mu.Unlock()
		return errors.New("cotilla: no active account")
	}
	now := time.Now().UnixMilli()
	rec := c.account.SavedRooms[roomID]
	rec.RoomID = roomID
	rec.RemovedAt = now
	c.account.SavedRooms[roomID] = rec
	c.account.UpdatedAt = now
	cmd := &AccountSyncCmd{
		Op:             SyncOpRoomRemove,
		SenderDeviceID: c.account.DeviceID,
		UpdatedAt:      now,
		RemovedRoomID:  roomID,
	}
	syncRoomID := c.account.SyncRoomID
	acctCopy := cloneStoredAccount(c.account)
	c.mu.Unlock()

	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	_, err = c.node.SendBinaryMessage(syncRoomID, raw)
	if c.node.Hooks.OnAccountSyncUpdate != nil {
		c.node.Hooks.OnAccountSyncUpdate(acctCopy, cmd)
	}
	return err
}

// BroadcastDMUpsert saves and syncs an active 1:1 DM scope across paired devices.
func (c *AccountSyncController) BroadcastDMUpsert(rec SavedDMRecord) error {
	c.mu.Lock()
	if c.account == nil {
		c.mu.Unlock()
		return errors.New("cotilla: no active account")
	}
	if rec.JoinedAt == 0 {
		rec.JoinedAt = time.Now().UnixMilli()
	}
	c.mergeDMLocked(rec)
	c.account.UpdatedAt = time.Now().UnixMilli()
	cmd := &AccountSyncCmd{
		Op:             SyncOpDMUpsert,
		SenderDeviceID: c.account.DeviceID,
		UpdatedAt:      c.account.UpdatedAt,
		DMs:            []SavedDMRecord{c.account.SavedDMs[rec.ScopeID]},
	}
	syncRoomID := c.account.SyncRoomID
	acctCopy := cloneStoredAccount(c.account)
	c.mu.Unlock()

	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	_, err = c.node.SendBinaryMessage(syncRoomID, raw)
	if c.node.Hooks.OnAccountSyncUpdate != nil {
		c.node.Hooks.OnAccountSyncUpdate(acctCopy, cmd)
	}
	return err
}

// BroadcastDMRemove tombstones a 1:1 DM scope across paired devices.
func (c *AccountSyncController) BroadcastDMRemove(scopeID string) error {
	c.mu.Lock()
	if c.account == nil {
		c.mu.Unlock()
		return errors.New("cotilla: no active account")
	}
	now := time.Now().UnixMilli()
	rec := c.account.SavedDMs[scopeID]
	rec.ScopeID = scopeID
	rec.RemovedAt = now
	c.account.SavedDMs[scopeID] = rec
	c.account.UpdatedAt = now
	cmd := &AccountSyncCmd{
		Op:             SyncOpDMRemove,
		SenderDeviceID: c.account.DeviceID,
		UpdatedAt:      now,
		RemovedDMID:    scopeID,
	}
	syncRoomID := c.account.SyncRoomID
	acctCopy := cloneStoredAccount(c.account)
	c.mu.Unlock()

	raw, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	_, err = c.node.SendBinaryMessage(syncRoomID, raw)
	if c.node.Hooks.OnAccountSyncUpdate != nil {
		c.node.Hooks.OnAccountSyncUpdate(acctCopy, cmd)
	}
	return err
}

// RevokeDevice signs a DeviceRevocation, removes that device from the sync group and all joined
// text rooms without evicting MasterPub, and migrates the sync group to a fresh random RoomID/BootstrapKey.
func (n *Node) RevokeDevice(deviceSignPub, reason string) (*DeviceRevocation, error) {
	n.mu.RLock()
	master := n.masterID
	dev := n.deviceID
	ctrl := n.accountSync
	n.mu.RUnlock()
	if master == nil || dev == nil || ctrl == nil {
		return nil, errors.New("cotilla: claimed account required to revoke device")
	}
	if deviceSignPub == "" || deviceSignPub == dev.ID.Address() {
		return nil, errors.New("cotilla: cannot revoke empty or current device")
	}

	ctrl.mu.Lock()
	var targetDevID string
	if kd, ok := ctrl.account.KnownDevices[deviceSignPub]; ok {
		targetDevID = kd.DeviceID
	}
	oldSyncRoomID := ctrl.account.SyncRoomID
	ctrl.mu.Unlock()

	rev, err := master.SignDeviceRevocation(deviceSignPub, targetDevID, reason)
	if err != nil {
		return nil, err
	}

	n.applyDeviceRevocationLocally(oldSyncRoomID, rev)

	n.mu.RLock()
	textChannels := n.collectTextChannelsLocked()
	n.mu.RUnlock()
	for _, ch := range textChannels {
		n.applyDeviceRevocationLocally(ch.RoomID, rev)
		_ = n.sendGroupPacket(ch, BroadcastAddr, PortDeviceRevoke, rev)
	}

	newSyncKey, err := GenerateRoomKey()
	if err != nil {
		return nil, err
	}
	newSyncRoomID := "sync-" + RandomID()
	if err := n.CreateChannelWithProps(newSyncRoomID, newSyncKey, ChannelPrivate, GroupTypeBinary, "Account Sync", ""); err != nil {
		return nil, err
	}

	now := time.Now().UnixMilli()
	ctrl.mu.Lock()
	ctrl.account.RevokedDevices[deviceSignPub] = rev
	delete(ctrl.account.KnownDevices, deviceSignPub)
	ctrl.account.SyncRoomID = newSyncRoomID
	ctrl.account.SyncBootstrap = newSyncKey.String()
	ctrl.account.UpdatedAt = now
	migrateCmd := &AccountSyncCmd{
		Op:              SyncOpSyncGroupMigrate,
		SenderDeviceID:  ctrl.account.DeviceID,
		UpdatedAt:       now,
		Revocations:     []*DeviceRevocation{rev},
		NewSyncRoomID:   newSyncRoomID,
		NewBootstrapKey: newSyncKey.String(),
	}
	acctCopy := cloneStoredAccount(ctrl.account)
	ctrl.mu.Unlock()

	migrateRaw, marshalErr := json.Marshal(migrateCmd)
	if marshalErr == nil {
		_, _ = n.SendBinaryMessage(oldSyncRoomID, migrateRaw)
	}

	n.mu.Lock()
	if newCh := n.channelLocked(newSyncRoomID); newCh != nil {
		for k, r := range acctCopy.RevokedDevices {
			newCh.revokedDevices[k] = r
		}
	}
	n.mu.Unlock()

	// Re-broadcast migrateCmd briefly after the eviction commit propagates, then clean up old sync channel (ISS-2.4).
	n.startBG(func() {
		if marshalErr == nil {
			retryTimer := time.NewTimer(150 * time.Millisecond)
			select {
			case <-n.supervisorStop:
				retryTimer.Stop()
				return
			case <-retryTimer.C:
				_, _ = n.SendBinaryMessage(oldSyncRoomID, migrateRaw)
			}
		}
		t := time.NewTimer(850 * time.Millisecond)
		defer t.Stop()
		select {
		case <-n.supervisorStop:
			return
		case <-t.C:
			n.LeaveChannel(oldSyncRoomID)
		}
	})

	if n.Hooks.OnAccountSyncUpdate != nil {
		n.Hooks.OnAccountSyncUpdate(acctCopy, migrateCmd)
	}
	return rev, nil
}

// HandleBinaryMessage processes an inbound AccountSyncCmd from the account's binary sync group.
func (c *AccountSyncController) HandleBinaryMessage(roomID, fromSession, fromMaster string, data []byte) {
	var cmd AccountSyncCmd
	if err := json.Unmarshal(data, &cmd); err != nil || cmd.Op == "" {
		return
	}

	c.mu.Lock()
	if c.activeJoin != nil && cmd.Op == SyncOpSnapshotRes {
		c.handlePairingSnapshotLocked(&cmd)
		c.mu.Unlock()
		return
	}
	if c.account == nil {
		c.mu.Unlock()
		return
	}
	if cmd.SenderDeviceID == c.account.DeviceID && cmd.Op != SyncOpSnapshotReq {
		c.mu.Unlock()
		return
	}

	profileChanged := false
	switch cmd.Op {
	case SyncOpSnapshotReq:
		snap := c.buildSnapshotCmdLocked("", nil, false)
		syncRoomID := c.account.SyncRoomID
		c.mu.Unlock()
		if raw, err := json.Marshal(snap); err == nil {
			_, _ = c.node.SendBinaryMessage(syncRoomID, raw)
		}
		return

	case SyncOpSnapshotRes, SyncOpProfileUpdate:
		if cmd.Op == SyncOpSnapshotRes {
			c.gotSnapshot = true
		}
		profileChanged = c.mergeProfileLocked(cmd.Profile, cmd.AvatarBytes)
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

	case SyncOpRoomUpsert:
		for _, r := range cmd.Rooms {
			c.mergeRoomLocked(r)
		}

	case SyncOpRoomRemove:
		if cmd.RemovedRoomID != "" {
			rec := c.account.SavedRooms[cmd.RemovedRoomID]
			rec.RoomID = cmd.RemovedRoomID
			if cmd.UpdatedAt > rec.RemovedAt {
				rec.RemovedAt = cmd.UpdatedAt
			}
			c.account.SavedRooms[cmd.RemovedRoomID] = rec
		}

	case SyncOpDMUpsert:
		for _, d := range cmd.DMs {
			c.mergeDMLocked(d)
		}

	case SyncOpDMRemove:
		if cmd.RemovedDMID != "" {
			rec := c.account.SavedDMs[cmd.RemovedDMID]
			rec.ScopeID = cmd.RemovedDMID
			if cmd.UpdatedAt > rec.RemovedAt {
				rec.RemovedAt = cmd.UpdatedAt
			}
			c.account.SavedDMs[cmd.RemovedDMID] = rec
		}

	case SyncOpDeviceAnnounce:
		for _, dev := range cmd.Devices {
			c.mergeDeviceLocked(dev)
		}

	case SyncOpDeviceRevoke:
		c.mergeRevocationsLocked(cmd.Revocations)

	case SyncOpSyncGroupMigrate:
		c.mergeRevocationsLocked(cmd.Revocations)
		newRoom := cmd.NewSyncRoomID
		newKeyStr := cmd.NewBootstrapKey
		oldRoom := c.account.SyncRoomID
		if newRoom != "" && newKeyStr != "" && newRoom != oldRoom {
			c.account.SyncRoomID = newRoom
			c.account.SyncBootstrap = newKeyStr
			c.account.UpdatedAt = time.Now().UnixMilli()
			acctCopy := cloneStoredAccount(c.account)
			c.mu.Unlock()

			if key, err := ParseRoomKey(newKeyStr); err == nil {
				_ = c.node.joinBinaryChannelWithRejoin(newRoom, key)
				c.node.mu.Lock()
				if nch := c.node.channelLocked(newRoom); nch != nil {
					nch.admittedMasters[acctCopy.MasterPub] = 1
					for k, r := range acctCopy.RevokedDevices {
						nch.revokedDevices[k] = r
					}
				}
				c.node.mu.Unlock()
			}
			c.node.LeaveChannel(oldRoom)
			if c.node.Hooks.OnAccountSyncUpdate != nil {
				c.node.Hooks.OnAccountSyncUpdate(acctCopy, &cmd)
			}
			return
		}
	}

	c.account.UpdatedAt = time.Now().UnixMilli()
	c.pruneOldTombstonesLocked()
	acctCopy := cloneStoredAccount(c.account)
	c.mu.Unlock()

	// Propagate synced profile to active Node state and re-broadcast to joined text rooms (ISS-2.3).
	if profileChanged && acctCopy.Profile != nil {
		c.node.mu.Lock()
		c.applyProfileToNodeLocked(acctCopy.Profile, acctCopy.AvatarBytes)
		textChannels := c.node.collectTextChannelsLocked()
		c.node.mu.Unlock()
		for _, ch := range textChannels {
			c.node.broadcastOwnProfileToChannel(ch)
		}
	}

	if c.node.Hooks.OnAccountSyncUpdate != nil {
		c.node.Hooks.OnAccountSyncUpdate(acctCopy, &cmd)
	}
}

func (c *AccountSyncController) applyProfileToNodeLocked(p *UserProfile, avatarBytes []byte) {
	if p == nil {
		return
	}
	c.node.localDisplayName = p.DisplayName
	c.node.localStatus = p.Status
	c.node.localAvatarHash = p.AvatarHash
	c.node.localAvatarMIME = p.AvatarMIME
	c.node.localAvatarSize = p.AvatarSize
	c.node.localProfile = p.Clone()
	if len(avatarBytes) > 0 && p.AvatarHash != "" {
		c.node.avatars.Put(p.AvatarHash, p.AvatarMIME, avatarBytes)
	}
}
