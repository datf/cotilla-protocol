package cotilla

import (
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"time"
)

// RotateEpochKey ratchets the primary room to a new MLS epoch.
func (n *Node) RotateEpochKey() (*EpochCommit, error) {
	return n.RotateEpochKeyInChannel(n.RoomID)
}

// RotateEpochKeyInChannel ratchets channelID via an MLS Update commit.
func (n *Node) RotateEpochKeyInChannel(channelID string) (*EpochCommit, error) {
	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if err := n.checkCanCommitLocked(ch, channelID); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	mlsCommit, err := ch.mlsGroup.CreateUpdateCommit()
	if err != nil {
		n.mu.Unlock()
		return nil, fmt.Errorf("cotilla: treekem update commit: %w", err)
	}
	commit := n.finalizeLocalCommitLocked(ch, mlsCommit, nil, "", "", "epoch ratchet")
	n.mu.Unlock()

	n.publishCommit(ch, commit, "")
	return commit, nil
}

// EvictPeer locks targetAddr out of the primary room via an MLS Remove commit.
func (n *Node) EvictPeer(targetAddr, reason string) (*EpochCommit, error) {
	return n.EvictPeerInChannel(n.RoomID, targetAddr, reason)
}

// EvictMasterInChannel atomically evicts all devices belonging to targetMasterPub from channelID.
func (n *Node) EvictMasterInChannel(channelID, targetMasterPub, reason string) (*EpochCommit, error) {
	return n.EvictPeerInChannel(channelID, targetMasterPub, reason)
}

// EvictPeerInChannel locks targetAddr (SessionPub, TransportPub, or MasterPub) out of channelID while isolating other channels and DMs.
func (n *Node) EvictPeerInChannel(channelID, targetAddr, reason string) (*EpochCommit, error) {
	if targetAddr == "" {
		return nil, errors.New("cotilla: cannot evict self or empty peer")
	}
	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if err := n.checkCanCommitLocked(ch, channelID); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	selfSess := ch.sessionAddress(n.ID)
	selfMaster := ""
	if n.masterID != nil {
		selfMaster = n.masterID.Address()
	}
	if targetAddr == n.Address() || targetAddr == selfSess || (selfMaster != "" && targetAddr == selfMaster) {
		n.mu.Unlock()
		return nil, errors.New("cotilla: cannot evict self or empty peer")
	}

	resolvedSess := n.resolveSessionAddrLocked(ch, targetAddr)
	targetMaster := ""
	if ch.admittedMasters[targetAddr] > 0 || len(ch.mlsGroup.FindLeavesByMaster(targetAddr)) > 0 {
		targetMaster = targetAddr
	} else if m := ch.sessionToMaster[resolvedSess]; m != "" {
		targetMaster = m
	}
	if selfMaster != "" && targetMaster == selfMaster {
		n.mu.Unlock()
		return nil, errors.New("cotilla: cannot evict own master identity")
	}

	var leavesToRemove []int
	var removedSessions []string
	if targetMaster != "" {
		if ch.evictedMasters[targetMaster] > 0 {
			n.mu.Unlock()
			return nil, errors.New("cotilla: master already evicted")
		}
		leavesToRemove = ch.mlsGroup.FindLeavesByMaster(targetMaster)
		for _, lf := range leavesToRemove {
			if lf >= 0 && lf < ch.mlsGroup.Tree.NumLeaves {
				if sp := ch.mlsGroup.Tree.Nodes[2*lf].SignPubHex; sp != "" {
					removedSessions = append(removedSessions, sp)
				}
			}
		}
		if len(leavesToRemove) == 0 {
			if lf := ch.mlsGroup.FindLeafByAddress(resolvedSess); lf != -1 {
				leavesToRemove = []int{lf}
				removedSessions = []string{resolvedSess}
			}
		}
	} else {
		if ch.evictedPeers[resolvedSess] > 0 || ch.evictedPeers[targetAddr] > 0 {
			n.mu.Unlock()
			return nil, errors.New("cotilla: peer already evicted")
		}
		lf := ch.mlsGroup.FindLeafByAddress(resolvedSess)
		if lf == -1 {
			n.mu.Unlock()
			return nil, fmt.Errorf("cotilla: peer %s not in MLS ratchet tree", targetAddr)
		}
		leavesToRemove = []int{lf}
		removedSessions = []string{resolvedSess}
	}

	if len(leavesToRemove) == 0 {
		n.mu.Unlock()
		return nil, fmt.Errorf("cotilla: peer %s not in MLS ratchet tree", targetAddr)
	}

	mlsCommit, err := ch.mlsGroup.CreateRemoveLeavesCommit(leavesToRemove)
	if err != nil {
		n.mu.Unlock()
		return nil, err
	}

	primaryEvicted := removedSessions[0]
	commit := n.finalizeLocalCommitLocked(ch, mlsCommit, nil, primaryEvicted, "", reason)
	commit.EvictedMaster = targetMaster
	if len(removedSessions) > 1 {
		commit.EvictedPeers = append([]string(nil), removedSessions...)
	}
	// Re-sign after setting EvictedMaster/EvictedPeers? CanonicalEpochCommit uses primary fields; MLSCommit.RemovedLeaves is already in ComputeMLSCommitDigest!
	if targetMaster != "" {
		ch.evictedMasters[targetMaster] = commit.EpochID
	}
	var closeTransports []string
	for _, sp := range removedSessions {
		ch.evictedPeers[sp] = commit.EpochID
		delete(ch.peerKeyPackages, sp)
		delete(ch.admittedInitKeys, sp)
		if tp := ch.transportBySession[sp]; tp != "" && n.isEvictedEverywhereLocked(tp) {
			closeTransports = append(closeTransports, tp)
		}
	}
	n.mu.Unlock()

	for _, sp := range removedSessions {
		n.notifyCallEpochTransition(ch.RoomID, sp)
	}
	_ = n.sendBootstrapGroupPacket(ch, BroadcastAddr, PortEpochCommit, commit)
	if n.Hooks.OnEpochCommit != nil {
		n.Hooks.OnEpochCommit(commit)
	}
	n.notifyChannelMembersChanged(ch.RoomID)
	for _, tp := range closeTransports {
		tp := tp
		n.overlay.RemovePassive(tp)
		if n.Transport != nil {
			time.AfterFunc(150*time.Millisecond, func() { n.Transport.ClosePeer(tp) })
		}
	}
	if n.Hooks.OnMemberEvicted != nil {
		evictedLabel := primaryEvicted
		if targetMaster != "" {
			evictedLabel = targetMaster
		}
		n.Hooks.OnMemberEvicted(evictedLabel, selfSess, reason, commit.EpochID)
	}
	return commit, nil
}

func (n *Node) checkCanCommitLocked(ch *ChannelState, channelID string) error {
	if ch == nil {
		return fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	if ch.Kind == ChannelPublic || ch.IsAppDist {
		return errors.New("cotilla: cannot issue MLS commit on public/app-dist channel")
	}
	sessAddr := ch.sessionAddress(n.ID)
	isGenesis := ch.creatorPub == "" && len(ch.peerInviters) == 0 && ch.channelInvite == nil && ch.currentEpoch == 0
	if n.isSelfEvictedLocked(ch) || (!isGenesis && !n.isAdmittedMemberLocked(ch, sessAddr)) {
		return errors.New("cotilla: evicted or unadmitted peer cannot issue commit")
	}
	return n.ensureMLSGroupLocked(ch)
}

func (n *Node) finalizeLocalCommitLocked(ch *ChannelState, mlsCommit *MLSCommit, mlsWelcome *MLSWelcome, evictedPeer, addedPeer, reason string) *EpochCommit {
	sess := ch.sessionIdentity(n.ID)
	sessAddr := sess.Address()
	newEpoch := int64(mlsCommit.Epoch)
	var newKey RoomKey
	appKey := ch.mlsGroup.ApplicationSecretBytes()
	copy(newKey[:], appKey[:])
	zeroizeBytes(appKey[:])

	commit := &EpochCommit{
		EpochID:         newEpoch,
		RoomID:          ch.RoomID,
		Evictor:         sessAddr,
		EvictorEncPub:   sess.EncAddress(),
		EvictedPeer:     evictedPeer,
		AddedPeer:       addedPeer,
		Reason:          reason,
		MLSCommit:       mlsCommit,
		MLSWelcome:      mlsWelcome,
		CommitterInvite: n.committerProofInviteLocked(ch, sess),
		Timestamp:       time.Now().UnixMilli(),
	}
	commit.Signature = hex.EncodeToString(sess.Sign(CanonicalEpochCommitFromCommit(commit)))

	ch.currentEpoch = newEpoch
	if ch.joinedEpoch == 0 {
		ch.joinedEpoch = 1
	}
	if ch.memberJoinEpoch[sessAddr] == 0 {
		ch.memberJoinEpoch[sessAddr] = 1
	}
	if addedPeer != "" {
		ch.memberJoinEpoch[addedPeer] = newEpoch
	}
	n.recordEpochKeyLocked(ch, newEpoch, newKey)
	ch.RoomKey = newKey
	if ch.peerInviters[sessAddr] == "" {
		ch.peerInviters[sessAddr] = sessAddr
	}
	n.syncMemberJoinEpochsFromTreeLocked(ch)
	appendCommitHistoryLocked(ch, commit)
	return commit
}

func appendCommitHistoryLocked(ch *ChannelState, commit *EpochCommit) {
	ch.commitHistory = append(ch.commitHistory, commit)
	if len(ch.commitHistory) > maxRetainedEpochs {
		excess := len(ch.commitHistory) - maxRetainedEpochs
		copy(ch.commitHistory, ch.commitHistory[excess:])
		clear(ch.commitHistory[len(ch.commitHistory)-excess:])
		ch.commitHistory = ch.commitHistory[:maxRetainedEpochs]
	}
}

func (n *Node) publishCommit(ch *ChannelState, commit *EpochCommit, evictedPeer string) {
	n.notifyCallEpochTransition(ch.RoomID, evictedPeer)
	_ = n.sendBootstrapGroupPacket(ch, BroadcastAddr, PortEpochCommit, commit)
	if n.Hooks.OnEpochCommit != nil {
		n.Hooks.OnEpochCommit(commit)
	}
	n.notifyChannelMembersChanged(ch.RoomID)
}

func (n *Node) isAdmissionCoordinatorInChannel(channelID string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil || n.isSelfEvictedLocked(ch) || ch.currentEpoch == 0 {
		return false
	}
	selfSess := ch.sessionAddress(n.ID)
	if ch.mlsGroup != nil && ch.mlsGroup.Tree != nil {
		connected := make(map[string]bool)
		connected[selfSess] = true
		connected[n.Address()] = true
		if n.Transport != nil {
			roomPeers := n.channelPeers[channelID]
			for _, p := range n.Transport.Peers() {
				connected[p] = true
				if s := ch.sessionByTransport[p]; s != "" && (roomPeers == nil || roomPeers[s]) {
					connected[s] = true
				}
			}
		}
		primaryAddr := ""
		for i := 0; i < ch.mlsGroup.Tree.NumLeaves; i++ {
			idx := 2 * i
			if idx >= len(ch.mlsGroup.Tree.Nodes) {
				break
			}
			node := ch.mlsGroup.Tree.Nodes[idx]
			if node == nil || node.Blank || node.SignPubHex == "" || ch.evictedPeers[node.SignPubHex] > 0 {
				continue
			}
			if kp := ch.peerKeyPackages[node.SignPubHex]; kp != nil &&
				ch.admittedInitKeys[node.SignPubHex] != ([32]byte{}) &&
				ch.admittedInitKeys[node.SignPubHex] != kp.InitKey {
				continue
			}
			if primaryAddr == "" {
				primaryAddr = node.SignPubHex
				if primaryAddr == selfSess {
					return true
				}
				if connected[primaryAddr] {
					return false
				}
				lastTS := ch.epochTimestamps[ch.currentEpoch]
				if lastTS > 0 && time.Now().UnixMilli()-lastTS < 4000 {
					return false
				}
			}
			if connected[node.SignPubHex] {
				return node.SignPubHex == selfSess
			}
		}
	}
	if ch.creatorPub == selfSess {
		return true
	}
	lowest := selfSess
	if n.Transport != nil {
		for _, p := range n.Transport.Peers() {
			ps := ch.sessionByTransport[p]
			if ps == "" {
				ps = p
			}
			if ch.creatorPub != "" && ps == ch.creatorPub {
				return false
			}
			if n.isAdmittedMemberLocked(ch, ps) && ch.evictedPeers[ps] == 0 && ps < lowest {
				lowest = ps
			}
		}
	}
	return lowest == selfSess
}

func (n *Node) maybeAdmitMemberInChannel(channelID, targetAddr string, kp *KeyPackage, inviter string) {
	if targetAddr == "" || targetAddr == n.ChannelSessionAddress(channelID) || !n.isAdmissionCoordinatorInChannel(channelID) {
		return
	}
	go n.checkPendingAdmissionsInChannel(channelID)
}

func (n *Node) checkPendingAdmissionsInChannel(channelID string) {
	if !n.isAdmissionCoordinatorInChannel(channelID) {
		return
	}
	n.admissionMu.Lock()
	defer n.admissionMu.Unlock()

	failed := make(map[string]bool)
	for n.isAdmissionCoordinatorInChannel(channelID) {
		targetAddr, targetKP := n.nextPendingAdmission(channelID, failed)
		if targetAddr == "" {
			return
		}
		if _, err := n.admitMemberToTreeKEMInChannel(channelID, targetAddr, targetKP); err != nil {
			failed[targetAddr] = true
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (n *Node) nextPendingAdmission(channelID string, failed map[string]bool) (string, *KeyPackage) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		return "", nil
	}
	selfSess := ch.sessionAddress(n.ID)
	addrs := make([]string, 0, len(ch.peerKeyPackages))
	for p := range ch.peerKeyPackages {
		addrs = append(addrs, p)
	}
	sort.Strings(addrs)
	for _, p := range addrs {
		if p == selfSess || ch.evictedPeers[p] > 0 || failed[p] || !n.isAdmittedMemberLocked(ch, p) {
			continue
		}
		kp := ch.peerKeyPackages[p]
		if kp == nil || !kp.Verify() || kp.SignPub != p {
			continue
		}
		needs := ch.memberJoinEpoch[p] == 0 || ch.mlsGroup == nil || ch.mlsGroup.FindLeafByAddress(p) == -1 ||
			(ch.admittedInitKeys[p] != ([32]byte{}) && ch.admittedInitKeys[p] != kp.InitKey)
		if needs {
			return p, kp
		}
	}
	return "", nil
}

func (n *Node) admitMemberToTreeKEMInChannel(channelID, targetAddr string, kp *KeyPackage) (*EpochCommit, error) {
	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if err := n.checkCanCommitLocked(ch, channelID); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	if kp == nil || !kp.Verify() || kp.SignPub != targetAddr || ch.evictedPeers[targetAddr] > 0 {
		n.mu.Unlock()
		return nil, errors.New("cotilla: invalid key package or evicted target")
	}
	masterPub := ch.sessionToMaster[targetAddr]
	devicePub := ch.sessionToDevice[targetAddr]
	if masterPub != "" && ch.evictedMasters[masterPub] > 0 {
		n.mu.Unlock()
		return nil, errors.New("cotilla: target master is evicted")
	}
	if devicePub != "" && ch.revokedDevices[devicePub] != nil {
		n.mu.Unlock()
		return nil, errors.New("cotilla: target device is revoked")
	}
	// Prune any stale leaf from the exact same (masterPub, devicePub) so restarting a device
	// never leaks dead leaves in the ratchet tree.
	var staleLeaves []int
	var staleSessions []string
	if masterPub != "" && devicePub != "" && ch.mlsGroup != nil && ch.mlsGroup.Tree != nil {
		for i := 0; i < ch.mlsGroup.Tree.NumLeaves; i++ {
			nd := ch.mlsGroup.Tree.Nodes[2*i]
			if nd != nil && !nd.Blank && nd.MasterPubHex == masterPub && nd.DevicePubHex == devicePub && nd.SignPubHex != targetAddr {
				staleLeaves = append(staleLeaves, i)
				staleSessions = append(staleSessions, nd.SignPubHex)
			}
		}
	}
	snapshot := n.buildGroupSnapshotLocked(ch)
	mlsCommit, mlsWelcome, err := ch.mlsGroup.CreateAddCommitWithMeta(kp, masterPub, devicePub, staleLeaves, snapshot)
	if err != nil {
		n.mu.Unlock()
		return nil, err
	}
	for _, sp := range staleSessions {
		delete(ch.peerKeyPackages, sp)
		delete(ch.admittedInitKeys, sp)
		delete(ch.memberJoinEpoch, sp)
	}
	if masterPub != "" && devicePub != "" {
		for sp := range ch.peerKeyPackages {
			if sp != targetAddr && ch.sessionToMaster[sp] == masterPub && ch.sessionToDevice[sp] == devicePub {
				delete(ch.peerKeyPackages, sp)
				delete(ch.admittedInitKeys, sp)
				delete(ch.memberJoinEpoch, sp)
			}
		}
	}
	ch.admittedInitKeys[targetAddr] = kp.InitKey
	if masterPub != "" && ch.admittedMasters[masterPub] == 0 {
		ch.admittedMasters[masterPub] = int64(mlsCommit.Epoch)
	}
	commit := n.finalizeLocalCommitLocked(ch, mlsCommit, mlsWelcome, "", targetAddr, "member admission")
	n.mu.Unlock()

	n.publishCommit(ch, commit, "")
	return commit, nil
}

func (n *Node) handleEpochCommit(from string, commit *EpochCommit) {
	n.handleEpochCommitInternal(from, commit, n.Cfg.ReplayWindow)
}

func (n *Node) handleEpochCommitInternal(from string, commit *EpochCommit, maxSkew time.Duration) bool {
	if commit == nil || commit.Evictor == "" || commit.Signature == "" || !withinWindow(commit.Timestamp, maxSkew) {
		return false
	}
	if !Verify(commit.Evictor, CanonicalEpochCommitFromCommit(commit), commit.Signature) {
		return false
	}
	n.mu.RLock()
	ch := n.channelLocked(commit.RoomID)
	if ch == nil || ch.IsAppDist || ch.Kind == ChannelPublic || commit.RoomID != ch.RoomID {
		n.mu.RUnlock()
		return false
	}
	evicted := ch.evictedPeers[commit.Evictor] > 0
	if evMaster := ch.sessionToMaster[commit.Evictor]; evMaster != "" && ch.evictedMasters[evMaster] > 0 {
		evicted = true
	}
	admitted := n.isAdmittedMemberLocked(ch, commit.Evictor)
	joinedEpoch := ch.joinedEpoch
	currentEpoch := ch.currentEpoch
	selfSess := ch.sessionAddress(n.ID)
	selfMaster := ""
	if n.masterID != nil {
		selfMaster = n.masterID.Address()
	}
	isBinaryRejoinWelcome := ch.groupType == GroupTypeBinary &&
		commit.MLSWelcome != nil && commit.AddedPeer == selfSess &&
		(commit.EpochID > currentEpoch || (commit.EpochID == currentEpoch && commit.Evictor != "" && commit.Evictor < selfSess))
	n.mu.RUnlock()

	if evicted || (joinedEpoch > 0 && !admitted && !isBinaryRejoinWelcome) {
		return false
	}
	isSelfEvicted := commit.EvictedPeer == selfSess || (selfMaster != "" && commit.EvictedMaster == selfMaster)
	if !isSelfEvicted {
		for _, ep := range commit.EvictedPeers {
			if ep == selfSess {
				isSelfEvicted = true
				break
			}
		}
	}
	if isSelfEvicted {
		n.handleSelfEvictionCommit(ch, commit)
		return false
	}
	if commit.MLSWelcome != nil && ((joinedEpoch == 0 && (commit.AddedPeer == "" || commit.AddedPeer == selfSess)) ||
		(commit.AddedPeer == selfSess && commit.EpochID > currentEpoch) || isBinaryRejoinWelcome) {
		return n.handleWelcomeCommit(from, ch, commit)
	}
	return n.handleMemberCommit(ch, commit)
}

func (n *Node) handleSelfEvictionCommit(ch *ChannelState, commit *EpochCommit) {
	n.mu.Lock()
	err := n.applyMLSCommitLocked(ch, commit)
	// If we missed an intermediate epoch right before eviction, remaining peers will refuse
	// PortSyncReq from us once evicted; a validly signed self-eviction commit from an admitted
	// member at a higher epoch still locks us out immediately.
	isFutureSelfEvict := errors.Is(err, ErrTreeKEMEpochMismatch) && commit.MLSCommit != nil && commit.EpochID > ch.currentEpoch
	if !errors.Is(err, ErrTreeKEMEvictedMember) && !isFutureSelfEvict {
		n.mu.Unlock()
		return
	}
	if isFutureSelfEvict && ch.mlsGroup != nil && ch.mlsGroup.Tree != nil && ch.mlsGroup.MyLeafIndex >= 0 && ch.mlsGroup.MyLeafIndex < ch.mlsGroup.Tree.NumLeaves {
		nd := ch.mlsGroup.Tree.Nodes[2*ch.mlsGroup.MyLeafIndex]
		if nd != nil {
			if nd.PrivateKey != nil {
				zeroizeBytes(nd.PrivateKey[:])
			}
			nd.Blank = true
			nd.PrivateKey = nil
		}
	}
	selfSess := ch.sessionAddress(n.ID)
	ch.evictedPeers[selfSess] = commit.EpochID
	if commit.EvictedMaster != "" {
		ch.evictedMasters[commit.EvictedMaster] = commit.EpochID
	}
	closeAll := n.isEvictedEverywhereLocked(n.Address())
	n.mu.Unlock()

	n.notifyCallEpochTransition(ch.RoomID, selfSess)
	if closeAll && n.Transport != nil {
		time.AfterFunc(100*time.Millisecond, func() {
			for _, p := range n.Transport.Peers() {
				n.Transport.ClosePeer(p)
			}
		})
	}
	if n.Hooks.OnMemberEvicted != nil {
		evLabel := selfSess
		if commit.EvictedMaster != "" {
			evLabel = commit.EvictedMaster
		}
		n.Hooks.OnMemberEvicted(evLabel, commit.Evictor, commit.Reason, commit.EpochID)
	}
}

func (n *Node) handleWelcomeCommit(from string, ch *ChannelState, commit *EpochCommit) bool {
	n.mu.RLock()
	authorized := n.isAuthorizedCommitterLocked(ch, commit)
	sess := ch.sessionIdentity(n.ID)
	var initPriv *[32]byte
	if ch.myKeyPackage != nil {
		initPriv = ch.myKeyPackage.InitPriv
	}
	n.mu.RUnlock()
	if !authorized || commit.MLSWelcome.GroupID != ch.RoomID {
		return false
	}
	grp, err := NewMLSGroupFromWelcome(sess, commit.MLSWelcome, initPriv)
	if err != nil || grp.GroupID != ch.RoomID {
		return false
	}
	drained, ok := n.installWelcomeGroup(ch, grp, commit)
	if !ok {
		return false
	}
	n.notifyCallEpochTransition(ch.RoomID, "")
	if n.Hooks.OnEpochCommit != nil {
		n.Hooks.OnEpochCommit(commit)
		for _, dc := range drained {
			n.Hooks.OnEpochCommit(dc)
		}
	}
	n.notifyChannelMembersChanged(ch.RoomID)
	n.broadcastOwnProfileToChannel(ch)
	if from != "" {
		n.mu.RLock()
		isBinary := ch.groupType == GroupTypeBinary
		isSyncRoom := isBinary && n.accountSync != nil && n.accountSync.SyncRoomID() == ch.RoomID
		var req SyncRequest
		if isBinary {
			req = n.buildSyncRequestLocked(ch)
		}
		n.mu.RUnlock()
		if isBinary {
			_ = n.sendBootstrapGroupPacket(ch, from, PortSyncReq, req)
		}
		if isSyncRoom {
			n.startBG(func() { n.accountSync.AnnounceDeviceAndRequestSnapshot() })
		}
	}
	n.triggerCatchUpForChannel(ch.RoomID)
	go n.checkPendingAdmissionsInChannel(ch.RoomID)
	return true
}

func (n *Node) installWelcomeGroup(ch *ChannelState, grp *MLSGroup, commit *EpochCommit) ([]*EpochCommit, bool) {
	var newKey RoomKey
	appKey := grp.ApplicationSecretBytes()
	copy(newKey[:], appKey[:])
	zeroizeBytes(appKey[:])

	n.mu.Lock()
	selfSess := ch.sessionAddress(n.ID)
	// Re-check under n.mu.Lock() to prevent TOCTOU from concurrent/duplicate Welcomes
	// (e.g. live PortEpochCommit + PortSyncRes) overwriting or regressing an admitted epoch.
	isBinaryTieBreak := ch.groupType == GroupTypeBinary &&
		commit.AddedPeer == selfSess && commit.EpochID == ch.currentEpoch &&
		commit.Evictor != "" && commit.Evictor < selfSess
	if (ch.joinedEpoch != 0 && commit.AddedPeer != selfSess) || (ch.currentEpoch > 0 && commit.EpochID <= ch.currentEpoch && !isBinaryTieBreak) {
		n.mu.Unlock()
		return nil, false
	}
	ch.mlsGroup = grp
	ch.joinedEpoch = commit.EpochID
	ch.currentEpoch = commit.EpochID
	n.recordEpochKeyLocked(ch, commit.EpochID, newKey)
	ch.RoomKey = newKey
	ch.memberJoinEpoch[selfSess] = commit.EpochID
	if ch.channelInvite == nil && commit.CommitterInvite != nil {
		ch.channelInvite = commit.CommitterInvite.Redacted()
	}
	if ch.myKeyPackage != nil {
		ch.admittedInitKeys[selfSess] = ch.myKeyPackage.InitKey
	}
	n.syncMemberJoinEpochsFromTreeLocked(ch)
	var propsUpdated *GroupProperties
	var profilesUpdated []*UserProfile
	if commit.MLSWelcome != nil && commit.MLSWelcome.Snapshot != nil {
		propsUpdated, profilesUpdated = n.applyGroupSnapshotLocked(ch, commit.MLSWelcome.Snapshot)
	}
	appendCommitHistoryLocked(ch, commit)
	drained := n.drainPendingCommitsLocked(ch)
	n.mu.Unlock()

	if propsUpdated != nil && n.Hooks.OnGroupProperties != nil {
		n.Hooks.OnGroupProperties(ch.RoomID, propsUpdated)
	}
	if n.Hooks.OnUserProfile != nil {
		for _, p := range profilesUpdated {
			n.Hooks.OnUserProfile(ch.RoomID, p)
		}
	}
	return drained, true
}

func (n *Node) handleMemberCommit(ch *ChannelState, commit *EpochCommit) bool {
	if commit.MLSCommit == nil {
		return false
	}
	n.mu.Lock()
	if ch.joinedEpoch == 0 && commit.EpochID > 1 {
		if len(ch.pendingCommits) < maxPendingCommitsPerCh {
			ch.pendingCommits[commit.EpochID] = commit
		}
		n.mu.Unlock()
		n.triggerCatchUpForChannel(ch.RoomID)
		return false
	}
	if commit.EpochID <= ch.currentEpoch && ch.currentEpoch > 0 {
		n.mu.Unlock()
		return false
	}
	if commit.EpochID > ch.currentEpoch+1 {
		if len(ch.pendingCommits) < maxPendingCommitsPerCh {
			ch.pendingCommits[commit.EpochID] = commit
		}
		n.mu.Unlock()
		n.triggerCatchUpForChannel(ch.RoomID)
		return false
	}
	if err := n.applyMLSCommitLocked(ch, commit); err != nil {
		n.mu.Unlock()
		return false
	}
	drained := n.drainPendingCommitsLocked(ch)
	newEpoch := ch.currentEpoch
	var evictedSessions []string
	if len(commit.EvictedPeers) > 0 {
		evictedSessions = append(evictedSessions, commit.EvictedPeers...)
	} else if commit.EvictedPeer != "" {
		evictedSessions = []string{commit.EvictedPeer}
	}
	var closeTransports []string
	for _, sp := range evictedSessions {
		if tp := ch.transportBySession[sp]; tp != "" && tp != n.Address() && n.isEvictedEverywhereLocked(tp) {
			closeTransports = append(closeTransports, tp)
		}
	}
	n.mu.Unlock()

	if len(evictedSessions) > 0 {
		for _, sp := range evictedSessions {
			n.notifyCallEpochTransition(ch.RoomID, sp)
		}
	} else {
		n.notifyCallEpochTransition(ch.RoomID, "")
	}
	if (commit.EvictedPeer != "" || commit.EvictedMaster != "") && n.Hooks.OnMemberEvicted != nil {
		evLabel := commit.EvictedPeer
		if commit.EvictedMaster != "" {
			evLabel = commit.EvictedMaster
		}
		n.Hooks.OnMemberEvicted(evLabel, commit.Evictor, commit.Reason, newEpoch)
	}
	if n.Hooks.OnEpochCommit != nil {
		n.Hooks.OnEpochCommit(commit)
		for _, dc := range drained {
			n.Hooks.OnEpochCommit(dc)
		}
	}
	n.notifyChannelMembersChanged(ch.RoomID)
	for _, tp := range closeTransports {
		tp := tp
		n.overlay.RemovePassive(tp)
		if n.Transport != nil {
			time.AfterFunc(150*time.Millisecond, func() { n.Transport.ClosePeer(tp) })
		}
	}
	go n.checkPendingAdmissionsInChannel(ch.RoomID)
	return true
}

func (n *Node) drainPendingCommitsLocked(ch *ChannelState) []*EpochCommit {
	var drained []*EpochCommit
	for {
		next := ch.pendingCommits[ch.currentEpoch+1]
		if next == nil {
			return drained
		}
		delete(ch.pendingCommits, ch.currentEpoch+1)
		if ch.evictedPeers[next.Evictor] > 0 || !n.isAdmittedMemberLocked(ch, next.Evictor) {
			return drained
		}
		if err := n.applyMLSCommitLocked(ch, next); err != nil {
			if errors.Is(err, ErrTreeKEMEvictedMember) {
				selfSess := ch.sessionAddress(n.ID)
				ch.evictedPeers[selfSess] = next.EpochID
				if next.EvictedMaster != "" {
					ch.evictedMasters[next.EvictedMaster] = next.EpochID
				}
			}
			return drained
		}
		drained = append(drained, next)
	}
}

func (n *Node) applyMLSCommitLocked(ch *ChannelState, commit *EpochCommit) error {
	if commit == nil || commit.MLSCommit == nil {
		return errors.New("cotilla: nil MLSCommit")
	}
	if ch.mlsGroup == nil {
		if err := n.ensureMLSGroupLocked(ch); err != nil {
			return err
		}
		if commit.EpochID == ch.currentEpoch+1 {
			ch.mlsGroup.Epoch = uint64(ch.currentEpoch)
		}
	}
	var removedSessions []string
	if ch.mlsGroup != nil && ch.mlsGroup.Tree != nil {
		collectLeaf := func(leafIdx int) {
			if leafIdx >= 0 && leafIdx < ch.mlsGroup.Tree.NumLeaves {
				if nd := ch.mlsGroup.Tree.Nodes[2*leafIdx]; nd != nil && !nd.Blank && nd.SignPubHex != "" {
					removedSessions = append(removedSessions, nd.SignPubHex)
				}
			}
		}
		collectLeaf(commit.MLSCommit.RemovedLeaf)
		for _, li := range commit.MLSCommit.RemovedLeaves {
			collectLeaf(li)
		}
	}
	if err := ch.mlsGroup.ProcessCommit(commit.MLSCommit); err != nil {
		return err
	}
	for _, sp := range removedSessions {
		if sp != commit.AddedPeer {
			delete(ch.peerKeyPackages, sp)
			delete(ch.admittedInitKeys, sp)
			delete(ch.memberJoinEpoch, sp)
		}
	}
	var newKey RoomKey
	appKey := ch.mlsGroup.ApplicationSecretBytes()
	copy(newKey[:], appKey[:])
	zeroizeBytes(appKey[:])

	newEpoch := int64(commit.MLSCommit.Epoch)
	ch.currentEpoch = newEpoch
	if ch.joinedEpoch == 0 {
		ch.joinedEpoch = newEpoch
	}
	n.recordEpochKeyLocked(ch, newEpoch, newKey)
	ch.RoomKey = newKey
	if commit.AddedPeer != "" {
		ch.memberJoinEpoch[commit.AddedPeer] = newEpoch
	}
	if commit.MLSCommit.AddedPackage != nil {
		ch.admittedInitKeys[commit.MLSCommit.AddedPackage.SignPub] = commit.MLSCommit.AddedPackage.InitKey
	}
	if commit.EvictedMaster != "" {
		ch.evictedMasters[commit.EvictedMaster] = newEpoch
	}
	if commit.EvictedPeer != "" {
		ch.evictedPeers[commit.EvictedPeer] = newEpoch
		delete(ch.peerKeyPackages, commit.EvictedPeer)
		delete(ch.admittedInitKeys, commit.EvictedPeer)
	}
	for _, sp := range commit.EvictedPeers {
		ch.evictedPeers[sp] = newEpoch
		delete(ch.peerKeyPackages, sp)
		delete(ch.admittedInitKeys, sp)
	}
	n.syncMemberJoinEpochsFromTreeLocked(ch)
	appendCommitHistoryLocked(ch, commit)
	return nil
}

func (n *Node) committerProofInviteLocked(ch *ChannelState, sess *Identity) *ChannelInvite {
	if ch == nil || ch.channelInvite == nil || sess == nil {
		return nil
	}
	parent := ch.channelInvite.Redacted()
	if parent.InviterPub == sess.Address() {
		return parent
	}
	keyHash := parent.KeyCommitment()
	if keyHash == "" {
		keyHash = InviteKeyCommitment(ch.BootstrapKey.String())
	}
	ttl := n.Cfg.InviteTTL
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	expiresAt := time.Now().UnixMilli() + ttl.Milliseconds()
	inv := &ChannelInvite{
		RoomID:       ch.RoomID,
		RoomKeyHash:  keyHash,
		InviterPub:   sess.Address(),
		EpochID:      ch.currentEpoch,
		ExpiresAt:    expiresAt,
		ParentInvite: parent,
	}
	canonical := CanonicalChannelInviteWithInvitee(inv.RoomID, inv.InviterPub, "", keyHash, inv.EpochID, inv.ExpiresAt)
	inv.Signature = hex.EncodeToString(sess.Sign(canonical))
	return inv
}

func (n *Node) isAuthorizedCommitterLocked(ch *ChannelState, commit *EpochCommit) bool {
	if ch == nil || commit == nil {
		return false
	}
	if ch.creatorPub == "" && ch.channelInvite == nil && len(ch.peerInviters) == 0 {
		return true
	}
	// A peer joining/rejoining by room credentials (no channel invite) has not yet
	// received its initial MLS Welcome; overheard PeerInfoFrames from other joining
	// peers must not populate ch.creatorPub/peerInviters and block its Welcome.
	if ch.joinedEpoch == 0 && ch.channelInvite == nil && commit.MLSWelcome != nil {
		return true
	}
	if n.isAdmittedMemberLocked(ch, commit.Evictor) && ch.evictedPeers[commit.Evictor] == 0 {
		return true
	}
	return commit.CommitterInvite != nil &&
		commit.CommitterInvite.InviterPub == commit.Evictor &&
		commit.CommitterInvite.ParentInvite != nil &&
		n.verifyChannelInviteLocked(ch, commit.CommitterInvite, "") == nil
}
