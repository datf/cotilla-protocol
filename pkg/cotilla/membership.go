package cotilla

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"time"

	"golang.org/x/crypto/hkdf"
)

func (n *Node) recordEpochKeyLocked(ch *ChannelState, epoch int64, key RoomKey) {
	ch.epochKeys[epoch] = key
	ch.epochTimestamps[epoch] = time.Now().UnixMilli()
	n.pruneExpiredEpochsLocked(ch)
}

const maxRetainedEpochs = 256

func (n *Node) pruneExpiredEpochsLocked(ch *ChannelState) {
	cutoff := time.Now().Add(-n.Cfg.MessageTTL).UnixMilli()
	for ep, ts := range ch.epochTimestamps {
		if ep == 0 || ep == ch.currentEpoch || ep == ch.joinedEpoch {
			continue
		}
		if ts < cutoff {
			if rk, ok := ch.epochKeys[ep]; ok {
				zeroizeBytes(rk[:])
			}
			delete(ch.epochKeys, ep)
			delete(ch.epochTimestamps, ep)
		}
	}
	if len(ch.epochKeys) > maxRetainedEpochs {
		epochs := make([]int64, 0, len(ch.epochKeys))
		for ep := range ch.epochKeys {
			if ep != 0 && ep != ch.currentEpoch && ep != ch.joinedEpoch {
				epochs = append(epochs, ep)
			}
		}
		sort.Slice(epochs, func(i, j int) bool { return epochs[i] < epochs[j] })
		excess := len(ch.epochKeys) - maxRetainedEpochs
		for i := 0; i < excess && i < len(epochs); i++ {
			ep := epochs[i]
			if rk, ok := ch.epochKeys[ep]; ok {
				zeroizeBytes(rk[:])
			}
			delete(ch.epochKeys, ep)
			delete(ch.epochTimestamps, ep)
		}
	}
}

func (n *Node) syncMemberJoinEpochsFromTreeLocked(ch *ChannelState) {
	if ch == nil || ch.mlsGroup == nil || ch.mlsGroup.Tree == nil {
		return
	}
	for i := 0; i < ch.mlsGroup.Tree.NumLeaves; i++ {
		leaf := ch.mlsGroup.Tree.Nodes[2*i]
		if leaf == nil || leaf.Blank || leaf.SignPubHex == "" {
			continue
		}
		if leaf.JoinedEpoch > 0 {
			ch.memberJoinEpoch[leaf.SignPubHex] = int64(leaf.JoinedEpoch)
		} else if ch.memberJoinEpoch[leaf.SignPubHex] == 0 {
			ch.memberJoinEpoch[leaf.SignPubHex] = 1
		}
		if leaf.MasterPubHex != "" {
			ch.sessionToMaster[leaf.SignPubHex] = leaf.MasterPubHex
			if ch.admittedMasters[leaf.MasterPubHex] == 0 && ch.evictedMasters[leaf.MasterPubHex] == 0 {
				ch.admittedMasters[leaf.MasterPubHex] = ch.memberJoinEpoch[leaf.SignPubHex]
			}
		}
		if leaf.DevicePubHex != "" {
			ch.sessionToDevice[leaf.SignPubHex] = leaf.DevicePubHex
		}
	}
}

// InitGenesisEpoch establishes MLS Epoch 1 in the primary room.
func (n *Node) InitGenesisEpoch() error { return n.InitChannelMLS(n.RoomID) }

// InitChannelMLS establishes MLS Epoch 1 in channelID for the room creator.
func (n *Node) InitChannelMLS(channelID string) error {
	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.Unlock()
		return fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	if ch.Kind == ChannelPublic || ch.IsAppDist {
		n.mu.Unlock()
		return errors.New("cotilla: MLS is only used on private channels")
	}
	if ch.currentEpoch > 0 {
		n.mu.Unlock()
		return nil
	}
	sess := ch.sessionIdentity(n.ID)
	sessAddr := sess.Address()
	if ch.creatorPub == "" {
		ch.creatorPub = sessAddr
		ch.peerInviters[sessAddr] = sessAddr
	}
	ch.transportBySession[sessAddr] = n.Address()
	ch.sessionByTransport[n.Address()] = sessAddr
	if n.masterID != nil {
		ch.sessionToMaster[sessAddr] = n.masterID.Address()
		ch.admittedMasters[n.masterID.Address()] = 1
	}
	if n.deviceID != nil && n.deviceID.ID != nil {
		ch.sessionToDevice[sessAddr] = n.deviceID.ID.Address()
	}
	if ch.mlsGroup == nil {
		grp, err := NewMLSGroup(ch.RoomID, sess)
		if err != nil {
			n.mu.Unlock()
			return err
		}
		if n.masterID != nil {
			devPub := ""
			if n.deviceID != nil && n.deviceID.ID != nil {
				devPub = n.deviceID.ID.Address()
			}
			grp.SetLeafIdentityMeta(0, n.masterID.Address(), devPub)
		}
		ch.mlsGroup = grp
		ch.currentEpoch = 1
		ch.joinedEpoch = 1
		ch.memberJoinEpoch[sessAddr] = 1
		var key RoomKey
		appKey := grp.ApplicationSecretBytes()
		copy(key[:], appKey[:])
		zeroizeBytes(appKey[:])
		n.recordEpochKeyLocked(ch, 1, key)
		ch.RoomKey = key
	}
	n.mu.Unlock()

	n.notifyCallEpochTransition(channelID, "")
	go n.checkPendingAdmissionsInChannel(channelID)
	return nil
}

// BroadcastPeerInfo announces this node's credentials, KeyPackage, and redacted invite on joined private channels.
func (n *Node) BroadcastPeerInfo() {
	if n.Transport == nil {
		return
	}

	n.mu.RLock()
	channels := make([]*ChannelState, 0, len(n.channels))
	for _, ch := range n.channels {
		if ch.Kind == ChannelPrivate && !ch.IsAppDist {
			channels = append(channels, ch)
		}
	}
	n.mu.RUnlock()

	for _, ch := range channels {
		n.sendPeerInfoTo(ch, BroadcastAddr)
	}
}

func (n *Node) sendPeerInfoTo(ch *ChannelState, target string) {
	if n.Transport == nil || ch == nil {
		return
	}
	now := time.Now().UnixMilli()
	n.mu.RLock()
	sess := ch.sessionIdentity(n.ID)
	sig := hex.EncodeToString(sess.Sign(CanonicalPeerInfo(sess.Address(), sess.EncAddress(), now)))
	var certChain *IdentityCertChain
	if n.masterID != nil && n.deviceID != nil && n.deviceID.Cert != nil {
		if sc, err := n.deviceID.SignRoomSessionCert(ch.RoomID, sess, DefaultSessionCertTTL); err == nil {
			certChain = (&IdentityCertChain{
				DeviceCert:  n.deviceID.Cert,
				SessionCert: sc,
			}).Redacted()
		}
	}
	pi := PeerInfoFrame{
		RoomID:       ch.RoomID,
		SignPub:      sess.Address(),
		EncPub:       sess.EncAddress(),
		TransportPub: n.Address(),
		TransportEnc: n.ID.EncAddress(),
		CertChain:    certChain,
		Timestamp:    now,
		Signature:    sig,
		Invite:       ch.channelInvite.Redacted(),
		KeyPackage:   ch.myKeyPackage,
	}
	n.mu.RUnlock()
	_ = n.sendBootstrapGroupPacket(ch, target, PortGroupPeerInfo, &pi)
}

func (n *Node) sendBootstrapGroupPacket(ch *ChannelState, to string, port Port, body any) error {
	if ch == nil {
		return nil
	}
	n.mu.RLock()
	if n.channels[ch.RoomID] != ch {
		n.mu.RUnlock()
		return nil
	}
	kind := ch.Kind
	chHash := ch.ChannelHash
	bootstrapKey := ch.BootstrapKey
	n.mu.RUnlock()

	ttl := n.Cfg.GroupTTL(kind)
	pkt, err := NewGroupPacket(n.ID, to, chHash, 0, bootstrapKey, port, ttl, body)
	if err != nil {
		return err
	}
	if to != "" && to != BroadcastAddr {
		return n.sendPacket(to, pkt)
	}
	n.broadcastPacketToChannel(ch, pkt)
	return nil
}

func (n *Node) handlePeerInfo(from string, pi *PeerInfoFrame) {
	if !n.validatePeerInfo(pi) {
		return
	}
	transportPub := pi.TransportPub
	transportEnc := pi.TransportEnc
	if transportPub == "" {
		transportPub = pi.SignPub
		transportEnc = pi.EncPub
	}
	if transportEnc != "" {
		n.overlay.SetEncKey(transportPub, transportEnc)
	}

	targetRoom := pi.RoomID
	if targetRoom == "" && pi.Invite != nil {
		targetRoom = pi.Invite.RoomID
	}
	n.mu.RLock()
	ch := n.channelLocked(targetRoom)
	if ch == nil {
		n.mu.RUnlock()
		return
	}
	evicted := ch.evictedPeers[pi.SignPub] > 0
	var revokedCopy map[string]*DeviceRevocation
	if len(ch.revokedDevices) > 0 {
		revokedCopy = make(map[string]*DeviceRevocation, len(ch.revokedDevices))
		for k, v := range ch.revokedDevices {
			revokedCopy[k] = v
		}
	}
	n.mu.RUnlock()

	if evicted {
		return
	}

	var masterPub, devicePub string
	if pi.CertChain != nil {
		var err error
		masterPub, devicePub, err = VerifyCertChain(pi.CertChain, ch.RoomID, pi.SignPub, time.Now().UnixMilli(), revokedCopy)
		if err != nil {
			n.log("rejecting peer %s with invalid cert chain: %v", pi.SignPub, err)
			return
		}
		n.mu.RLock()
		masterEvicted := ch.evictedMasters[masterPub] > 0
		n.mu.RUnlock()
		if masterEvicted {
			return
		}
	}

	if !n.verifyPeerInfoInvite(ch, pi, masterPub) {
		return
	}

	n.mu.Lock()
	ch.transportBySession[pi.SignPub] = transportPub
	ch.sessionByTransport[transportPub] = pi.SignPub
	if masterPub != "" {
		ch.sessionToMaster[pi.SignPub] = masterPub
	}
	if devicePub != "" {
		ch.sessionToDevice[pi.SignPub] = devicePub
		if masterPub != "" {
			for sp := range ch.peerKeyPackages {
				if sp != pi.SignPub && ch.sessionToMaster[sp] == masterPub && ch.sessionToDevice[sp] == devicePub {
					delete(ch.peerKeyPackages, sp)
					delete(ch.admittedInitKeys, sp)
				}
			}
		}
	}
	selfSess := ch.sessionAddress(n.ID)
	n.mu.Unlock()

	n.addChannelPeer(ch.RoomID, pi.SignPub)
	n.overlay.MarkChannelPeer(transportPub, ch.ChannelHash)
	if n.Hooks.OnChannelDiscovered != nil && transportPub != "" {
		n.Hooks.OnChannelDiscovered(ch.RoomID, transportPub)
	}
	n.notifyChannelMembersChanged(ch.RoomID)
	n.mu.RLock()
	hasActiveCall := n.activeCalls[ch.RoomID] != nil && n.activeCalls[ch.RoomID].Joined
	n.mu.RUnlock()
	if hasActiveCall && transportPub != "" {
		target := transportPub
		n.startBG(func() { n.syncCallPresenceToPeer(target) })
	}
	n.recordPeerKeyPackage(ch, pi)
	if transportPub != n.Address() && !n.shouldSkipDial(transportPub) {
		desc := PeerDescriptor{SignPub: transportPub, EncPub: transportEnc, ChannelHashes: []uint32{ch.ChannelHash}}
		n.overlay.AddPassive(desc)
		if n.overlay.ChannelPeerCount(ch.ChannelHash) < n.Cfg.GroupTargetPeers(ch.Kind) {
			n.dialPriorityCandidate(desc)
		} else {
			n.dialCandidates([]PeerDescriptor{desc})
		}
	}

	inviter := ""
	if pi.Invite != nil {
		inviter = pi.Invite.InviterPub
	}
	n.mu.RLock()
	needWelcomeSync := ch.Kind == ChannelPrivate && !ch.IsAppDist && (ch.channelInvite != nil || n.masterID != nil) && ch.joinedEpoch == 0
	canAdmit := ch.joinedEpoch > 0 || ch.mlsGroup != nil || inviter != "" || (masterPub != "" && ch.admittedMasters[masterPub] > 0)
	n.mu.RUnlock()
	if needWelcomeSync && pi.SignPub != selfSess {
		n.triggerCatchUpForChannel(ch.RoomID)
	}
	if canAdmit {
		roomID, signPub, kp := ch.RoomID, pi.SignPub, pi.KeyPackage
		n.startBG(func() { n.maybeAdmitMemberInChannel(roomID, signPub, kp, inviter) })
	}
}

func (n *Node) validatePeerInfo(pi *PeerInfoFrame) bool {
	if pi == nil || pi.SignPub == "" || pi.EncPub == "" || !withinWindow(pi.Timestamp, n.Cfg.ReplayWindow) {
		return false
	}
	if !Verify(pi.SignPub, CanonicalPeerInfo(pi.SignPub, pi.EncPub, pi.Timestamp), pi.Signature) {
		return false
	}
	if pi.KeyPackage != nil && (!pi.KeyPackage.Verify() || pi.KeyPackage.SignPub != pi.SignPub) {
		return false
	}
	return true
}

func (n *Node) verifyPeerInfoInvite(ch *ChannelState, pi *PeerInfoFrame, masterPub string) bool {
	if masterPub != "" {
		n.mu.RLock()
		evicted := ch.evictedMasters[masterPub] > 0
		admittedMaster := ch.admittedMasters[masterPub] > 0
		n.mu.RUnlock()
		if evicted {
			return false
		}
		if admittedMaster {
			// Returning claimed user or 2nd paired device: auto-admit without requiring a fresh human invite!
			return true
		}
	}
	if pi.Invite == nil {
		return true
	}
	n.mu.RLock()
	already := ch.memberJoinEpoch[pi.SignPub] > 0 || (ch.mlsGroup != nil && ch.mlsGroup.FindLeafByAddress(pi.SignPub) != -1)
	n.mu.RUnlock()
	if already {
		return true
	}
	if err := n.verifyChannelInviteForChannelAndPeer(ch.RoomID, pi.Invite, pi.SignPub, pi.TransportPub); err != nil {
		n.log("rejecting peer %s with invalid invite: %v", pi.SignPub, err)
		return false
	}
	n.mu.Lock()
	recordInviteProvenanceLocked(ch, pi.Invite, pi.SignPub)
	if masterPub != "" {
		if ch.admittedMasters[masterPub] == 0 {
			ep := ch.currentEpoch
			if ep == 0 {
				ep = 1
			}
			ch.admittedMasters[masterPub] = ep
		}
		if pi.Invite.InviterMasterPub != "" {
			ch.inviterMasters[masterPub] = pi.Invite.InviterMasterPub
		}
	}
	n.mu.Unlock()
	return true
}

func recordInviteProvenanceLocked(ch *ChannelState, inv *ChannelInvite, joiner string) {
	for curr := inv; curr != nil; curr = curr.ParentInvite {
		if ch.peerInviters[curr.InviterPub] == "" {
			if curr.ParentInvite != nil {
				ch.peerInviters[curr.InviterPub] = curr.ParentInvite.InviterPub
			} else {
				ch.peerInviters[curr.InviterPub] = curr.InviterPub
			}
		}
		if curr.ParentInvite == nil && ch.creatorPub == "" {
			ch.creatorPub = curr.InviterPub
		}
	}
	if joiner != "" && inv != nil {
		ch.peerInviters[joiner] = inv.InviterPub
	}
}

func (n *Node) recordPeerKeyPackage(ch *ChannelState, pi *PeerInfoFrame) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if pi.KeyPackage == nil {
		return
	}
	if ch.mlsGroup != nil && ch.mlsGroup.FindLeafByAddress(pi.SignPub) != -1 && ch.admittedInitKeys[pi.SignPub] == ([32]byte{}) {
		if prev := ch.peerKeyPackages[pi.SignPub]; prev != nil {
			ch.admittedInitKeys[pi.SignPub] = prev.InitKey
		} else {
			ch.admittedInitKeys[pi.SignPub] = pi.KeyPackage.InitKey
		}
	}
	ch.peerKeyPackages[pi.SignPub] = pi.KeyPackage
}

// CreateChannelInvite generates a signed invitation for the primary room.
func (n *Node) CreateChannelInvite(ttl time.Duration) (*ChannelInvite, error) {
	return n.CreateChannelInviteForChannel(n.RoomID, ttl)
}

// CreateChannelInviteForChannel generates a signed invitation with provenance for channelID.
func (n *Node) CreateChannelInviteForChannel(channelID string, ttl time.Duration, inviteePub ...string) (*ChannelInvite, error) {
	if ttl <= 0 {
		ttl = n.Cfg.InviteTTL
	}
	targetInvitee := ""
	if len(inviteePub) > 0 {
		targetInvitee = inviteePub[0]
	}
	expiresAt := time.Now().UnixMilli() + ttl.Milliseconds()

	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.Unlock()
		return nil, fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	if n.isSelfEvictedLocked(ch) {
		n.mu.Unlock()
		return nil, errors.New("cotilla: evicted peer cannot create channel invites")
	}
	sessAddr := ch.sessionAddress(n.ID)
	isGenesis := ch.creatorPub == "" && len(ch.peerInviters) == 0 && ch.channelInvite == nil
	if !isGenesis && !n.isAdmittedMemberLocked(ch, sessAddr) {
		n.mu.Unlock()
		return nil, errors.New("cotilla: unadmitted peer cannot create channel invites")
	}
	inv := n.signInviteLocked(ch, targetInvitee, expiresAt)
	if ch.creatorPub == "" && ch.channelInvite == nil {
		ch.creatorPub = sessAddr
		ch.peerInviters[sessAddr] = sessAddr
	}
	n.mu.Unlock()
	return inv, nil
}

func (n *Node) signInviteLocked(ch *ChannelState, targetInvitee string, expiresAt int64) *ChannelInvite {
	sess := ch.sessionIdentity(n.ID)
	sessAddr := sess.Address()
	keyHash := InviteKeyCommitment(ch.BootstrapKey.String())
	canonical := CanonicalChannelInviteWithInvitee(ch.RoomID, sessAddr, targetInvitee, keyHash, ch.currentEpoch, expiresAt)
	invMaster := ""
	if n.masterID != nil {
		invMaster = n.masterID.Address()
	}
	return &ChannelInvite{
		RoomID:           ch.RoomID,
		InviterPub:       sessAddr,
		InviterMasterPub: invMaster,
		InviteePub:       targetInvitee,
		RoomKey:          ch.BootstrapKey.String(),
		RoomKeyHash:      keyHash,
		EpochID:          ch.currentEpoch,
		ExpiresAt:        expiresAt,
		GroupProps:       ch.groupProps.Clone(),
		Signature:        hex.EncodeToString(sess.Sign(canonical)),
		ParentInvite:     ch.channelInvite,
	}
}

// VerifyChannelInvite validates a channel invitation's signature, expiry, and delegation chain.
func (n *Node) VerifyChannelInvite(inv *ChannelInvite) error {
	if inv == nil {
		return errors.New("cotilla: nil channel invite")
	}
	roomID := inv.RoomID
	if roomID == "" {
		roomID = n.RoomID
	}
	return n.verifyChannelInviteForChannelAndPeer(roomID, inv, "")
}

func (n *Node) verifyChannelInviteForChannelAndPeer(channelID string, inv *ChannelInvite, peerAddrs ...string) error {
	if inv == nil {
		return errors.New("cotilla: nil channel invite")
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		return fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	return n.verifyChannelInviteLocked(ch, inv, peerAddrs...)
}

func (n *Node) verifyChannelInviteLocked(ch *ChannelState, inv *ChannelInvite, peerAddrs ...string) error {
	if inv.RoomID != ch.RoomID {
		return fmt.Errorf("cotilla: channel invite room mismatch (%s vs %s)", inv.RoomID, ch.RoomID)
	}
	if inv.InviteePub != "" {
		hasAny := false
		matched := false
		for _, a := range peerAddrs {
			if a != "" {
				hasAny = true
				if a == inv.InviteePub {
					matched = true
					break
				}
			}
		}
		if hasAny && !matched {
			return fmt.Errorf("cotilla: channel invite targeted at %s", inv.InviteePub)
		}
	}
	rootCommit := inv.KeyCommitment()
	if rootCommit == "" {
		return errors.New("cotilla: channel invite missing key commitment")
	}
	now := time.Now().UnixMilli()
	foundAdmitted := false
	for curr, depth := inv, 0; curr != nil; curr, depth = curr.ParentInvite, depth+1 {
		if err := n.verifyInviteLinkLocked(ch, curr, rootCommit, now, depth); err != nil {
			return err
		}
		if n.isAdmittedMemberLocked(ch, curr.InviterPub) || (curr.InviterMasterPub != "" && ch.admittedMasters[curr.InviterMasterPub] > 0) {
			foundAdmitted = true
		}
	}
	if !foundAdmitted {
		return errors.New("cotilla: inviter does not trace to an admitted member")
	}
	return nil
}

func (n *Node) verifyInviteLinkLocked(ch *ChannelState, curr *ChannelInvite, rootCommit string, now int64, depth int) error {
	if depth >= 32 {
		return errors.New("cotilla: invite delegation chain exceeds max depth")
	}
	if curr.RoomID != ch.RoomID || now > curr.ExpiresAt || curr.KeyCommitment() != rootCommit {
		return errors.New("cotilla: invite expired or room/key mismatch")
	}
	if ch.evictedPeers[curr.InviterPub] > 0 {
		return fmt.Errorf("cotilla: inviter %s has been evicted", curr.InviterPub)
	}
	if curr.InviterMasterPub != "" && ch.evictedMasters[curr.InviterMasterPub] > 0 {
		return fmt.Errorf("cotilla: inviter master %s has been evicted", curr.InviterMasterPub)
	}
	if invMaster := ch.sessionToMaster[curr.InviterPub]; invMaster != "" && ch.evictedMasters[invMaster] > 0 {
		return fmt.Errorf("cotilla: inviter master %s has been evicted", invMaster)
	}
	if curr.ParentInvite != nil && curr.ParentInvite.InviteePub != "" && curr.ParentInvite.InviteePub != curr.InviterPub {
		return errors.New("cotilla: parent invite invitee mismatch")
	}
	canonical := CanonicalChannelInviteWithInvitee(curr.RoomID, curr.InviterPub, curr.InviteePub, curr.KeyCommitment(), curr.EpochID, curr.ExpiresAt)
	if !Verify(curr.InviterPub, canonical, curr.Signature) {
		return fmt.Errorf("cotilla: invalid invite signature from %s", curr.InviterPub)
	}
	return nil
}

// SetChannelInvite sets this node's invite for the primary channel.
func (n *Node) SetChannelInvite(inv *ChannelInvite) {
	roomID := n.RoomID
	if inv != nil && inv.RoomID != "" {
		roomID = inv.RoomID
	}
	n.SetChannelInviteForChannel(roomID, inv)
}

// SetChannelInviteForChannel associates an invite with channelID and announces PeerInfo.
func (n *Node) SetChannelInviteForChannel(channelID string, inv *ChannelInvite) {
	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if ch != nil {
		ch.channelInvite = inv
		recordInviteProvenanceLocked(ch, inv, "")
	}
	hasTransport := n.Transport != nil
	n.mu.Unlock()
	if inv != nil && hasTransport {
		go n.BroadcastPeerInfo()
	}
}

// ChannelInvite returns the primary channel's active invite.
func (n *Node) ChannelInvite() *ChannelInvite {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.channelInvite
}

// InvitedBy returns the inviter of peerAddr in the primary channel.
func (n *Node) InvitedBy(peerAddr string) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if v := n.peerInviters[peerAddr]; v != "" {
		return v
	}
	if sess := n.sessionByTransport[peerAddr]; sess != "" {
		return n.peerInviters[sess]
	}
	return ""
}

// IsAdmittedMember reports whether addr is admitted in the primary channel.
func (n *Node) IsAdmittedMember(addr string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.isAdmittedMemberLocked(n.ChannelState, addr)
}

func (n *Node) resolveSessionAddrLocked(ch *ChannelState, addr string) string {
	if ch == nil || addr == "" {
		return addr
	}
	if addr == n.Address() {
		return ch.sessionAddress(n.ID)
	}
	if sess := ch.sessionByTransport[addr]; sess != "" {
		return sess
	}
	return addr
}

func (n *Node) isAdmittedMemberLocked(ch *ChannelState, addr string) bool {
	if ch == nil || addr == "" {
		return false
	}
	sess := n.resolveSessionAddrLocked(ch, addr)
	if ch.evictedPeers[addr] > 0 || ch.evictedPeers[sess] > 0 || ch.evictedMasters[addr] > 0 {
		return false
	}
	if master := ch.sessionToMaster[sess]; master != "" && ch.evictedMasters[master] > 0 {
		return false
	}
	if dev := ch.sessionToDevice[sess]; dev != "" && ch.revokedDevices[dev] != nil {
		return false
	}
	if ch.Kind == ChannelPublic || ch.IsAppDist {
		return true
	}
	if ch.admittedMasters[addr] > 0 {
		return true
	}
	if master := ch.sessionToMaster[sess]; master != "" && ch.admittedMasters[master] > 0 {
		return true
	}
	if ch.mlsGroup != nil && ch.mlsGroup.FindLeafByAddress(sess) != -1 {
		return true
	}
	selfSess := ch.sessionAddress(n.ID)
	if ch.creatorPub != "" || len(ch.peerInviters) > 0 || ch.channelInvite != nil || ch.currentEpoch > 0 {
		return sess == ch.creatorPub || ch.peerInviters[sess] != "" ||
			(ch.channelInvite != nil && ch.channelInvite.InviterPub == sess) ||
			(sess == selfSess && ch.channelInvite != nil)
	}
	return true
}

// IsPeerEvicted reports whether addr has been evicted from the primary channel.
func (n *Node) IsPeerEvicted(addr string) bool { return n.IsPeerEvictedInChannel(n.RoomID, addr) }

// IsPeerEvictedInChannel reports whether addr (session, transport, or master) has been evicted from channelID.
func (n *Node) IsPeerEvictedInChannel(channelID, addr string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil || addr == "" {
		return false
	}
	if ch.evictedPeers[addr] > 0 || ch.evictedMasters[addr] > 0 {
		return true
	}
	sess := n.resolveSessionAddrLocked(ch, addr)
	if ch.evictedPeers[sess] > 0 {
		return true
	}
	if master := ch.sessionToMaster[sess]; master != "" && ch.evictedMasters[master] > 0 {
		return true
	}
	return false
}

// CurrentEpoch returns the primary room's current epoch counter.
func (n *Node) CurrentEpoch() int64 { return n.ChannelCurrentEpoch(n.RoomID) }

// ChannelCurrentEpoch returns channelID's current epoch counter.
func (n *Node) ChannelCurrentEpoch(channelID string) int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		return 0
	}
	return ch.currentEpoch
}

// ChannelRingBuffer returns the RingBuffer for channelID.
func (n *Node) ChannelRingBuffer(channelID string) *RingBuffer {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		return nil
	}
	return ch.RingBuffer
}

// JoinedEpoch returns the epoch when this node joined the primary channel.
func (n *Node) JoinedEpoch() int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.joinedEpoch
}

// MemberJoinEpoch returns the epoch at which addr joined the primary channel.
func (n *Node) MemberJoinEpoch(addr string) int64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if ep := n.memberJoinEpoch[addr]; ep > 0 {
		return ep
	}
	sess := n.resolveSessionAddrLocked(n.ChannelState, addr)
	return n.memberJoinEpoch[sess]
}

func (n *Node) ensureMLSGroupLocked(ch *ChannelState) error {
	if ch.mlsGroup != nil {
		return nil
	}
	sess := ch.sessionIdentity(n.ID)
	sessAddr := sess.Address()
	isGenesis := ch.creatorPub == "" && len(ch.peerInviters) == 0 && ch.channelInvite == nil && ch.currentEpoch == 0
	if n.isSelfEvictedLocked(ch) || (!isGenesis && !n.isAdmittedMemberLocked(ch, sessAddr)) {
		return errors.New("cotilla: unadmitted or evicted peer cannot initialize MLS group")
	}
	allAddrs, peerKeys := n.collectGenesisLeavesLocked(ch)
	tree, myLeafIdx := n.buildGenesisTreeLocked(ch, allAddrs, peerKeys)
	var initSecret [32]byte
	if ch.currentEpoch == 0 {
		copy(initSecret[:], hkdf.Extract(sha256.New, ch.RoomKey[:], []byte("cotilla-genesis-init-secret")))
	}
	ch.mlsGroup = &MLSGroup{
		GroupID:       ch.RoomID,
		Epoch:         uint64(ch.currentEpoch),
		MyLeafIndex:   myLeafIdx,
		LocalIdentity: sess,
		Tree:          tree,
		InitSecret:    initSecret,
	}
	return nil
}

func (n *Node) collectGenesisLeavesLocked(ch *ChannelState) ([]string, map[string][32]byte) {
	sess := ch.sessionIdentity(n.ID)
	sessAddr := sess.Address()
	encKeys := n.overlay.EncKeysSnapshot()
	peerKeys := make(map[string][32]byte, 1+len(ch.peerKeyPackages)+len(encKeys))
	if ch.myKeyPackage != nil && ch.myKeyPackage.InitPriv != nil {
		peerKeys[sessAddr] = ch.myKeyPackage.InitKey
	} else {
		peerKeys[sessAddr] = sess.EncPub
	}
	allAddrs := []string{sessAddr}
	seen := map[string]bool{sessAddr: true}
	for peerAddr, kp := range ch.peerKeyPackages {
		if seen[peerAddr] || ch.evictedPeers[peerAddr] > 0 || !n.isAdmittedMemberLocked(ch, peerAddr) {
			continue
		}
		if kp != nil && kp.Verify() && kp.SignPub == peerAddr {
			peerKeys[peerAddr] = kp.InitKey
			allAddrs = append(allAddrs, peerAddr)
			seen[peerAddr] = true
		}
	}
	for peerAddr, encHex := range encKeys {
		if seen[peerAddr] || peerAddr == n.Address() || ch.sessionByTransport[peerAddr] != "" {
			continue
		}
		if ch.evictedPeers[peerAddr] > 0 || !n.isAdmittedMemberLocked(ch, peerAddr) {
			continue
		}
		if parsed, err := ParseEncPub(encHex); err == nil {
			peerKeys[peerAddr] = parsed
			allAddrs = append(allAddrs, peerAddr)
			seen[peerAddr] = true
		}
	}
	sort.Strings(allAddrs)
	return allAddrs, peerKeys
}

func (n *Node) buildGenesisTreeLocked(ch *ChannelState, allAddrs []string, peerKeys map[string][32]byte) (*RatchetTree, int) {
	sess := ch.sessionIdentity(n.ID)
	sessAddr := sess.Address()
	tree := NewRatchetTree(len(allAddrs))
	myLeafIdx := -1
	for idx, addr := range allAddrs {
		leaf := tree.Nodes[2*idx]
		leaf.Blank = false
		leaf.PublicKey = peerKeys[addr]
		leaf.SignPubHex = addr
		leaf.MasterPubHex = ch.sessionToMaster[addr]
		leaf.DevicePubHex = ch.sessionToDevice[addr]
		ch.admittedInitKeys[addr] = peerKeys[addr]
		if addr == sessAddr {
			myLeafIdx = idx
			leaf.Identity = sess
			priv := sess.EncPriv
			if ch.myKeyPackage != nil && ch.myKeyPackage.InitPriv != nil {
				priv = *ch.myKeyPackage.InitPriv
			}
			leaf.PrivateKey = &priv
		} else if ch.memberJoinEpoch[addr] == 0 {
			ch.memberJoinEpoch[addr] = 1
		}
	}
	return tree, myLeafIdx
}
