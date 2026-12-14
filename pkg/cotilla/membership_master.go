package cotilla

import (
	"errors"
	"time"
)

// ChannelMemberInfo describes an admitted MLS leaf in a channel, enabling UI deduplication by MasterPub.
type ChannelMemberInfo struct {
	SessionPub   string `json:"session_pub"`
	MasterPub    string `json:"master_pub,omitempty"`
	DevicePub    string `json:"device_pub,omitempty"`
	TransportPub string `json:"transport_pub,omitempty"`
	Fingerprint  string `json:"fingerprint,omitempty"`
	IsClaimed    bool   `json:"is_claimed"`
	IsDirect     bool   `json:"is_direct"`
}

func (n *Node) notifyChannelMembersChanged(roomID string) {
	if roomID != "" && n.Hooks.OnChannelMembersChanged != nil {
		n.Hooks.OnChannelMembersChanged(roomID)
	}
}

// ResolvePeerTransport resolves any peer identifier (transportPub, sessionPub, or masterPub)
// within roomID (or across all joined channels if roomID == "") to a reachable overlay transportPub.
func (n *Node) ResolvePeerTransport(roomID, addr string) string {
	if addr == "" {
		return ""
	}
	n.mu.RLock()
	defer n.mu.RUnlock()

	checkChannel := func(ch *ChannelState) string {
		if ch == nil {
			return ""
		}
		if tp := ch.transportBySession[addr]; tp != "" {
			return tp
		}
		if ch.sessionByTransport[addr] != "" {
			return addr
		}
		var fallbackTP string
		for sessPub, masterPub := range ch.sessionToMaster {
			if masterPub != addr {
				continue
			}
			if ch.evictedPeers[sessPub] > 0 {
				continue
			}
			if ch.mlsGroup != nil && ch.mlsGroup.FindLeafByAddress(sessPub) < 0 {
				continue
			}
			tp := ch.transportBySession[sessPub]
			if tp == "" {
				continue
			}
			if n.overlay != nil && n.overlay.EncKey(tp) != "" {
				return tp
			}
			if fallbackTP == "" {
				fallbackTP = tp
			}
		}
		if fallbackTP != "" {
			return fallbackTP
		}
		return ""
	}

	if roomID != "" {
		if tp := checkChannel(n.channelLocked(roomID)); tp != "" {
			return tp
		}
	}
	for _, ch := range n.channels {
		if tp := checkChannel(ch); tp != "" {
			return tp
		}
	}
	if n.overlay != nil && n.overlay.EncKey(addr) != "" {
		return addr
	}
	return ""
}

// ChannelMembers returns all non-blank MLS members of channelID with their verified Master/Device bindings.
func (n *Node) ChannelMembers(channelID string) []ChannelMemberInfo {
	directPeers := make(map[string]bool)
	if n.Transport != nil {
		for _, p := range n.Transport.Peers() {
			directPeers[p] = true
		}
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		return nil
	}
	seen := make(map[string]bool)
	var out []ChannelMemberInfo
	add := func(sessPub, masterPub, devicePub string) {
		if sessPub == "" || seen[sessPub] || ch.evictedPeers[sessPub] > 0 {
			return
		}
		if masterPub == "" {
			masterPub = ch.sessionToMaster[sessPub]
		}
		if devicePub == "" {
			devicePub = ch.sessionToDevice[sessPub]
		}
		if masterPub != "" && ch.evictedMasters[masterPub] > 0 {
			return
		}
		tp := ch.transportBySession[sessPub]
		if tp == "" && ch.mlsGroup == nil {
			tp = sessPub
		}
		seen[sessPub] = true
		out = append(out, ChannelMemberInfo{
			SessionPub:   sessPub,
			MasterPub:    masterPub,
			DevicePub:    devicePub,
			TransportPub: tp,
			Fingerprint:  MasterFingerprint(masterPub),
			IsClaimed:    masterPub != "",
			IsDirect:     (tp != "" && directPeers[tp]) || directPeers[sessPub],
		})
	}
	if ch.mlsGroup != nil && ch.mlsGroup.Tree != nil {
		for i := 0; i < ch.mlsGroup.Tree.NumLeaves; i++ {
			nd := ch.mlsGroup.Tree.Nodes[2*i]
			if nd != nil && !nd.Blank && nd.SignPubHex != "" {
				add(nd.SignPubHex, nd.MasterPubHex, nd.DevicePubHex)
			}
		}
	}
	for p := range n.channelPeers[ch.RoomID] {
		// If p is an overlay transport key that maps to a known per-room session key,
		// canonicalize to sessionPub so we never emit duplicate rows.
		if sp := ch.sessionByTransport[p]; sp != "" {
			add(sp, "", "")
			continue
		}
		// In MLS rooms with an active tree, ignore raw overlay transport keys that have not
		// yet bound a session key to avoid phantom transport-key rows.
		if ch.mlsGroup != nil && ch.mlsGroup.FindLeafByAddress(p) < 0 && ch.transportBySession[p] == "" {
			continue
		}
		add(p, "", "")
	}
	return out
}

func (n *Node) buildGroupSnapshotLocked(ch *ChannelState) *GroupMembershipSnapshot {
	if ch == nil {
		return nil
	}
	snap := &GroupMembershipSnapshot{
		GroupProps: ch.groupProps.Clone(),
	}
	if len(ch.admittedMasters) > 0 {
		snap.AdmittedMasters = make(map[string]int64, len(ch.admittedMasters))
		for k, v := range ch.admittedMasters {
			snap.AdmittedMasters[k] = v
		}
	}
	if len(ch.evictedMasters) > 0 {
		snap.EvictedMasters = make(map[string]int64, len(ch.evictedMasters))
		for k, v := range ch.evictedMasters {
			snap.EvictedMasters[k] = v
		}
	}
	if len(ch.inviterMasters) > 0 {
		snap.InviterMasters = make(map[string]string, len(ch.inviterMasters))
		for k, v := range ch.inviterMasters {
			snap.InviterMasters[k] = v
		}
	}
	if len(ch.revokedDevices) > 0 {
		snap.RevokedDevices = make(map[string]*DeviceRevocation, len(ch.revokedDevices))
		for k, v := range ch.revokedDevices {
			if v != nil {
				cp := *v
				snap.RevokedDevices[k] = &cp
			}
		}
	}
	if len(ch.profiles) > 0 {
		snap.Profiles = make([]*UserProfile, 0, len(ch.profiles))
		for _, p := range ch.profiles {
			if p != nil {
				snap.Profiles = append(snap.Profiles, p.Clone())
			}
		}
	}
	if snap.GroupProps == nil &&
		len(snap.AdmittedMasters) == 0 &&
		len(snap.EvictedMasters) == 0 &&
		len(snap.InviterMasters) == 0 &&
		len(snap.RevokedDevices) == 0 &&
		len(snap.Profiles) == 0 {
		return nil
	}
	return snap
}

func (n *Node) applyGroupSnapshotLocked(ch *ChannelState, snap *GroupMembershipSnapshot) (*GroupProperties, []*UserProfile) {
	if ch == nil || snap == nil {
		return nil, nil
	}
	for m, ep := range snap.AdmittedMasters {
		if ch.evictedMasters[m] == 0 && (ch.admittedMasters[m] == 0 || ep < ch.admittedMasters[m]) {
			ch.admittedMasters[m] = ep
		}
	}
	for m, ep := range snap.EvictedMasters {
		if ep > ch.evictedMasters[m] {
			ch.evictedMasters[m] = ep
		}
	}
	for m, inv := range snap.InviterMasters {
		if ch.inviterMasters[m] == "" {
			ch.inviterMasters[m] = inv
		}
	}
	for devPub, rev := range snap.RevokedDevices {
		if rev != nil && VerifyDeviceRevocation(rev) == nil {
			cp := *rev
			ch.revokedDevices[devPub] = &cp
		}
	}
	var updatedProps *GroupProperties
	if snap.GroupProps != nil && ValidateGroupPropertiesUpdate(ch.groupProps, snap.GroupProps) == nil {
		ch.groupProps = snap.GroupProps.Clone()
		ch.groupType = snap.GroupProps.Type
		updatedProps = ch.groupProps.Clone()
	}
	var updatedProfiles []*UserProfile
	for _, p := range snap.Profiles {
		if p == nil || VerifyUserProfile(p) != nil {
			continue
		}
		if ch.evictedPeers[p.SessionPub] > 0 || (p.MasterPub != "" && ch.evictedMasters[p.MasterPub] > 0) {
			continue
		}
		key := p.SessionPub
		if p.MasterPub != "" {
			key = p.MasterPub
		}
		if prev := ch.profiles[key]; prev != nil {
			if p.UpdatedAt < prev.UpdatedAt || (p.UpdatedAt == prev.UpdatedAt && p.Signature <= prev.Signature) {
				continue
			}
		}
		ch.profiles[key] = p.Clone()
		updatedProfiles = append(updatedProfiles, p.Clone())
	}
	return updatedProps, updatedProfiles
}

// applyDeviceRevocationLocally records rev in channelID and removes ONLY the revoked device's MLS leaf
// (without adding MasterSignPub to evictedMasters).
func (n *Node) applyDeviceRevocationLocally(channelID string, rev *DeviceRevocation) {
	if rev == nil || VerifyDeviceRevocation(rev) != nil {
		return
	}
	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.Unlock()
		return
	}
	cp := *rev
	ch.revokedDevices[rev.DeviceSignPub] = &cp

	var commit *EpochCommit
	var removedSessions []string
	if ch.mlsGroup != nil && ch.mlsGroup.Tree != nil && !n.isSelfEvictedLocked(ch) {
		leaves := ch.mlsGroup.FindLeavesByDevice(rev.DeviceSignPub)
		var removable []int
		for _, lf := range leaves {
			if lf == ch.mlsGroup.MyLeafIndex {
				continue
			}
			nd := ch.mlsGroup.Tree.Nodes[2*lf]
			if nd != nil && !nd.Blank && nd.MasterPubHex == rev.MasterSignPub {
				removable = append(removable, lf)
				if nd.SignPubHex != "" {
					removedSessions = append(removedSessions, nd.SignPubHex)
				}
			}
		}
		if len(removable) > 0 && n.checkCanCommitLocked(ch, channelID) == nil {
			if mlsCommit, err := ch.mlsGroup.CreateRemoveLeavesCommit(removable); err == nil {
				primary := ""
				if len(removedSessions) > 0 {
					primary = removedSessions[0]
				}
				commit = n.finalizeLocalCommitLocked(ch, mlsCommit, nil, primary, "", "device revoked: "+rev.Reason)
				if len(removedSessions) > 1 {
					commit.EvictedPeers = append([]string(nil), removedSessions...)
				}
				for _, sp := range removedSessions {
					ch.evictedPeers[sp] = commit.EpochID
					delete(ch.peerKeyPackages, sp)
					delete(ch.admittedInitKeys, sp)
				}
			}
		}
	}
	n.mu.Unlock()

	for _, sp := range removedSessions {
		n.notifyCallEpochTransition(channelID, sp)
	}
	if commit != nil {
		_ = n.sendBootstrapGroupPacket(ch, BroadcastAddr, PortEpochCommit, commit)
		if n.Hooks.OnEpochCommit != nil {
			n.Hooks.OnEpochCommit(commit)
		}
		n.notifyChannelMembersChanged(channelID)
	}
}

func (n *Node) handleDeviceRevoke(ch *ChannelState, rev *DeviceRevocation) {
	if ch == nil || rev == nil {
		return
	}
	if err := VerifyDeviceRevocation(rev); err != nil {
		return
	}
	n.applyDeviceRevocationLocally(ch.RoomID, rev)
	if n.Hooks.OnDeviceRevoked != nil {
		cp := *rev
		n.Hooks.OnDeviceRevoked(ch.RoomID, &cp)
	}
}

// ClaimCurrentSession creates a fresh MasterAccount (with 24-word BIP-39 phrase & binary sync group),
// upgrades all active ephemeral rooms in-place, saves them to the sync group, and sets displayName.
func (n *Node) ClaimCurrentSession(deviceLabel, displayName string) (mnemonic string, acct *StoredAccount, err error) {
	mnemonic, acct, err = GenerateStoredAccount(deviceLabel)
	if err != nil {
		return "", nil, err
	}
	if err := n.LoadAccount(acct); err != nil {
		return "", nil, err
	}
	n.mu.RLock()
	master := n.masterID
	dev := n.deviceID
	ctrl := n.accountSync
	n.mu.RUnlock()

	if err := n.ClaimActiveChannels(master, dev); err != nil {
		return "", nil, err
	}
	if displayName != "" {
		_, _ = n.SetUserProfile(displayName, "")
	}

	// Persist all active text rooms into the new account's sync group.
	n.mu.RLock()
	var savedRooms []SavedRoomRecord
	now := time.Now().UnixMilli()
	for _, ch := range n.channels {
		if ch == nil || ch.IsAppDist || ch.groupType == GroupTypeBinary {
			continue
		}
		savedRooms = append(savedRooms, SavedRoomRecord{
			RoomID:       ch.RoomID,
			BootstrapKey: ch.BootstrapKey.String(),
			GroupProps:   ch.groupProps.Clone(),
			JoinedAt:     now,
		})
	}
	n.mu.RUnlock()

	if ctrl != nil {
		for _, r := range savedRooms {
			_ = ctrl.BroadcastRoomUpsert(r)
		}
		acct = ctrl.AccountSnapshot()
	}
	return mnemonic, acct, nil
}

// ClaimActiveChannels upgrades all currently joined private ephemeral channels in-place using dual-signed ClaimUpgradeFrames.
func (n *Node) ClaimActiveChannels(master *MasterIdentity, device *DeviceIdentity) error {
	if master == nil || master.ID == nil || device == nil || device.ID == nil || device.Cert == nil {
		return errors.New("cotilla: invalid master or device identity for claim upgrade")
	}
	if err := VerifyDeviceCert(device.Cert); err != nil {
		return err
	}

	n.mu.Lock()
	n.masterID = master
	n.deviceID = device
	masterPub := master.Address()
	devPub := device.ID.Address()

	type upgradeItem struct {
		ch    *ChannelState
		frame *ClaimUpgradeFrame
		props *GroupProperties
	}
	var items []upgradeItem

	for _, ch := range n.channels {
		if ch == nil || ch.IsAppDist || ch.Kind != ChannelPrivate || ch.groupType == GroupTypeBinary {
			continue
		}
		sess := ch.sessionIdentity(n.ID)
		sessAddr := sess.Address()
		sc, err := device.SignRoomSessionCert(ch.RoomID, sess, DefaultSessionCertTTL)
		if err != nil {
			continue
		}
		chain := &IdentityCertChain{DeviceCert: device.Cert, SessionCert: sc}
		frame, err := SignClaimUpgrade(ch.RoomID, sess, master, chain)
		if err != nil {
			continue
		}

		ep := ch.currentEpoch
		if ep == 0 {
			ep = 1
		}
		ch.admittedMasters[masterPub] = ep
		ch.sessionToMaster[sessAddr] = masterPub
		ch.sessionToDevice[sessAddr] = devPub
		if ch.mlsGroup != nil {
			if lf := ch.mlsGroup.FindLeafByAddress(sessAddr); lf != -1 {
				ch.mlsGroup.SetLeafIdentityMeta(lf, masterPub, devPub)
			}
		}

		// Promote ephemeral creator ownership to CreatorMasterPub and publish updated GroupProperties.
		var promotedProps *GroupProperties
		if ch.groupProps != nil && ch.groupProps.CreatorMasterPub == "" && ch.groupProps.CreatorSessionPub == sessAddr {
			next := ch.groupProps.Clone()
			next.CreatorMasterPub = masterPub
			next.Revision++
			next.UpdatedAt = time.Now().UnixMilli()
			if SignGroupProperties(master.ID, next) == nil {
				ch.groupProps = next
				promotedProps = next.Clone()
			}
		} else if ch.groupProps == nil && ch.creatorPub == sessAddr {
			gp := &GroupProperties{
				RoomID:            ch.RoomID,
				Type:              ch.groupType,
				CreatorMasterPub:  masterPub,
				CreatorSessionPub: sessAddr,
				Revision:          1,
				UpdatedAt:         time.Now().UnixMilli(),
			}
			if SignGroupProperties(master.ID, gp) == nil {
				ch.groupProps = gp
				promotedProps = gp.Clone()
			}
		}
		items = append(items, upgradeItem{ch: ch, frame: frame, props: promotedProps})
	}
	n.mu.Unlock()

	for _, it := range items {
		_ = n.sendGroupPacket(it.ch, BroadcastAddr, PortClaimUpgrade, it.frame)
		if it.props != nil {
			_ = n.sendGroupPacket(it.ch, BroadcastAddr, PortGroupProps, it.props)
			if n.Hooks.OnGroupProperties != nil {
				n.Hooks.OnGroupProperties(it.ch.RoomID, it.props)
			}
		}
		n.broadcastOwnProfileToChannel(it.ch)
	}
	return nil
}

func (n *Node) handleClaimUpgrade(ch *ChannelState, f *ClaimUpgradeFrame) {
	if ch == nil || f == nil {
		return
	}
	n.mu.Lock()
	var revokedCopy map[string]*DeviceRevocation
	if len(ch.revokedDevices) > 0 {
		revokedCopy = make(map[string]*DeviceRevocation, len(ch.revokedDevices))
		for k, v := range ch.revokedDevices {
			revokedCopy[k] = v
		}
	}
	n.mu.Unlock()

	masterPub, devPub, err := VerifyClaimUpgrade(f, ch.RoomID, time.Now().UnixMilli(), revokedCopy)
	if err != nil {
		return
	}

	n.mu.Lock()
	if ch.evictedPeers[f.OldEphemeralPub] > 0 || ch.evictedMasters[masterPub] > 0 {
		n.mu.Unlock()
		return
	}
	// OldEphemeralPub MUST already be an admitted member/leaf of this channel!
	if !n.isAdmittedMemberLocked(ch, f.OldEphemeralPub) {
		n.mu.Unlock()
		return
	}
	ep := ch.currentEpoch
	if ep == 0 {
		ep = 1
	}
	if ch.admittedMasters[masterPub] == 0 {
		ch.admittedMasters[masterPub] = ep
	}
	ch.sessionToMaster[f.OldEphemeralPub] = masterPub
	ch.sessionToDevice[f.OldEphemeralPub] = devPub
	if ch.mlsGroup != nil {
		if lf := ch.mlsGroup.FindLeafByAddress(f.OldEphemeralPub); lf != -1 {
			ch.mlsGroup.SetLeafIdentityMeta(lf, masterPub, devPub)
		}
	}
	// Promote creator ownership if OldEphemeralPub was the ephemeral creator!
	if ch.groupProps != nil && ch.groupProps.CreatorMasterPub == "" && ch.groupProps.CreatorSessionPub == f.OldEphemeralPub {
		ch.groupProps.CreatorMasterPub = masterPub
	}
	roomID := ch.RoomID
	n.mu.Unlock()
	n.notifyChannelMembersChanged(roomID)
}
