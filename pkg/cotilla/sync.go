package cotilla

import (
	"fmt"
	mrand "math/rand/v2"
	"time"
)

func recordSeenEnvelopeLocked(ch *ChannelState, id string) {
	if _, exists := ch.seenEnvelopes[id]; exists {
		return
	}
	if len(ch.seenOrder) >= maxSeenEnvelopesTracked {
		oldest := ch.seenOrder[0]
		copy(ch.seenOrder, ch.seenOrder[1:])
		ch.seenOrder[len(ch.seenOrder)-1] = id
		delete(ch.seenEnvelopes, oldest)
		ch.seenEnvelopes[id] = struct{}{}
		ch.lastSeenMsgID = id
		return
	}
	ch.seenEnvelopes[id] = struct{}{}
	ch.seenOrder = append(ch.seenOrder, id)
	ch.lastSeenMsgID = id
}

const syncCoalesceWindow = 250 * time.Millisecond

// RequestCatchUp initiates expanding-ring targeted catch-up sync for the primary channel.
func (n *Node) RequestCatchUp() error {
	return n.RequestCatchUpForChannel(n.RoomID)
}

// triggerCatchUpForChannel starts expanding-ring sync for reactive internal triggers
// (e.g. undecryptable future-epoch packets or out-of-order commits), coalescing bursts
// into the active sync loop so packet bursts cannot cause PortSyncReq amplification storms.
func (n *Node) triggerCatchUpForChannel(channelID string) {
	n.mu.RLock()
	ch := n.channelLocked(channelID)
	n.mu.RUnlock()
	if ch == nil {
		return
	}
	now := time.Now()
	ch.syncMutex.Lock()
	if ch.syncActive || (!ch.syncLastReqAt.IsZero() && now.Sub(ch.syncLastReqAt) < syncCoalesceWindow) {
		ch.syncMutex.Unlock()
		return
	}
	ch.syncBatchSize = 1
	ch.queriedSyncPeers = make(map[string]bool)
	ch.syncLastRespAt = time.Time{}
	ch.syncLastReqAt = now
	ch.syncActive = true
	ch.syncMutex.Unlock()

	if !n.startBG(func() { n.runExpandingSyncLoop(ch) }) {
		ch.syncMutex.Lock()
		ch.syncActive = false
		ch.syncMutex.Unlock()
	}
}

// RequestCatchUpForChannel starts expanding-ring targeted sync (1 -> 2 -> 4 -> 8...) for channelID.
func (n *Node) RequestCatchUpForChannel(channelID string) error {
	n.mu.RLock()
	ch := n.channelLocked(channelID)
	n.mu.RUnlock()
	if ch == nil {
		return fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	now := time.Now()
	ch.syncMutex.Lock()
	alreadyActive := ch.syncActive
	ch.syncBatchSize = 1
	ch.queriedSyncPeers = make(map[string]bool)
	ch.syncLastRespAt = time.Time{}
	ch.syncLastReqAt = now
	ch.syncActive = true
	ch.syncMutex.Unlock()

	if alreadyActive {
		n.startBG(func() { _, _ = n.RequestCatchUpNextBatchForChannel(ch.RoomID) })
		return nil
	}
	if !n.startBG(func() { n.runExpandingSyncLoop(ch) }) {
		ch.syncMutex.Lock()
		ch.syncActive = false
		ch.syncMutex.Unlock()
	}
	return nil
}

func (n *Node) runExpandingSyncLoop(ch *ChannelState) {
	defer func() {
		ch.syncMutex.Lock()
		ch.syncActive = false
		ch.syncMutex.Unlock()
	}()
	for attempt := 0; attempt < 5; attempt++ {
		queried, err := n.RequestCatchUpNextBatchForChannel(ch.RoomID)
		if err != nil || len(queried) == 0 {
			return
		}
		start := time.Now()
		wait := n.Cfg.SyncTimeout
		if wait <= 0 {
			wait = 1500 * time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-n.supervisorStop:
			timer.Stop()
			return
		case <-timer.C:
		}
		ch.syncMutex.Lock()
		gotResp := !ch.syncLastRespAt.IsZero() && ch.syncLastRespAt.After(start)
		ch.syncMutex.Unlock()
		if gotResp && !n.needsMoreEpochSync(ch) {
			return
		}
	}
}

func (n *Node) needsMoreEpochSync(ch *ChannelState) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return ch.Kind == ChannelPrivate && !ch.IsAppDist && (ch.joinedEpoch == 0 || len(ch.pendingCommits) > 0)
}

// RequestCatchUpNextBatch sends the next doubling batch of SyncRequest packets for the primary channel.
func (n *Node) RequestCatchUpNextBatch() ([]string, error) {
	return n.RequestCatchUpNextBatchForChannel(n.RoomID)
}

// RequestCatchUpNextBatchForChannel targets live unqueried peers in doubling batches (1 -> 2 -> 4 -> 8).
func (n *Node) RequestCatchUpNextBatchForChannel(channelID string) ([]string, error) {
	if n.Transport == nil {
		return nil, nil
	}
	n.mu.RLock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.RUnlock()
		return nil, fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	req := n.buildSyncRequestLocked(ch)
	n.mu.RUnlock()

	targets := n.pickSyncTargets(ch)
	if len(targets) > 0 {
		ch.syncMutex.Lock()
		ch.syncLastReqAt = time.Now()
		ch.syncMutex.Unlock()
	}
	for _, peer := range targets {
		_ = n.sendBootstrapGroupPacket(ch, peer, PortSyncReq, req)
	}
	return targets, nil
}

func (n *Node) buildSyncRequestLocked(ch *ChannelState) SyncRequest {
	maxKnown := max(n.Cfg.RingBufferCapacity*2, 400)
	start := 0
	if len(ch.seenOrder) > maxKnown {
		start = len(ch.seenOrder) - maxKnown
	}
	known := make([]string, len(ch.seenOrder)-start)
	copy(known, ch.seenOrder[start:])
	return SyncRequest{
		RoomID:        ch.RoomID,
		SessionPub:    ch.sessionAddress(n.ID),
		LastSeenMsgID: ch.lastSeenMsgID,
		KnownIDs:      known,
		CurrentEpoch:  ch.currentEpoch,
	}
}

func (n *Node) pickSyncTargets(ch *ChannelState) []string {
	live := n.liveNonGatewayPeers()
	if len(live) == 0 {
		return nil
	}
	ch.syncMutex.Lock()
	defer ch.syncMutex.Unlock()

	var unqueried []string
	for _, p := range live {
		if !ch.queriedSyncPeers[p] {
			unqueried = append(unqueried, p)
		}
	}
	if len(unqueried) == 0 {
		ch.queriedSyncPeers = make(map[string]bool)
		ch.syncBatchSize = 1
		unqueried = append(unqueried, live...)
	}
	var chUnqueried, otherUnqueried []string
	for _, p := range unqueried {
		if n.overlay.IsChannelPeer(p, ch.ChannelHash) {
			chUnqueried = append(chUnqueried, p)
		} else {
			otherUnqueried = append(otherUnqueried, p)
		}
	}
	mrand.Shuffle(len(chUnqueried), func(i, j int) { chUnqueried[i], chUnqueried[j] = chUnqueried[j], chUnqueried[i] })
	mrand.Shuffle(len(otherUnqueried), func(i, j int) { otherUnqueried[i], otherUnqueried[j] = otherUnqueried[j], otherUnqueried[i] })
	unqueried = append(chUnqueried, otherUnqueried...)
	batch := ch.syncBatchSize
	if batch <= 0 {
		batch = 1
	}
	if batch > len(unqueried) {
		batch = len(unqueried)
	}
	chosen := unqueried[:batch]
	for _, p := range chosen {
		ch.queriedSyncPeers[p] = true
	}
	ch.syncBatchSize = batch * 2
	return chosen
}

func (n *Node) handleSyncReq(from string, req *SyncRequest) {
	if req == nil || n.Transport == nil {
		return
	}
	n.mu.RLock()
	ch := n.channelLocked(req.RoomID)
	if ch == nil {
		n.mu.RUnlock()
		return
	}
	peerSess := req.SessionPub
	if peerSess == "" {
		peerSess = n.resolveSessionAddrLocked(ch, from)
	}
	if ch.evictedPeers[from] > 0 || ch.evictedPeers[peerSess] > 0 || !n.isAdmittedMemberLocked(ch, peerSess) {
		n.mu.RUnlock()
		return
	}
	res := n.buildSyncResponseLocked(ch, peerSess, req)
	n.mu.RUnlock()

	if len(res.Commits) > 1 {
		for _, c := range res.Commits {
			_ = n.sendBootstrapGroupPacket(ch, from, PortSyncRes, SyncResponse{
				RoomID:  ch.RoomID,
				Commits: []*EpochCommit{c},
			})
		}
		if len(res.Envelopes) > 0 || len(res.BinaryFrames) > 0 || len(res.Offers) > 0 || res.Snapshot != nil {
			_ = n.sendBootstrapGroupPacket(ch, from, PortSyncRes, SyncResponse{
				RoomID:       ch.RoomID,
				Envelopes:    res.Envelopes,
				BinaryFrames: res.BinaryFrames,
				Offers:       res.Offers,
				Snapshot:     res.Snapshot,
			})
		}
		return
	}
	if len(res.Envelopes) > 0 || len(res.BinaryFrames) > 0 || len(res.Offers) > 0 || len(res.Commits) > 0 || res.Snapshot != nil {
		_ = n.sendBootstrapGroupPacket(ch, from, PortSyncRes, res)
	}
}

func (n *Node) buildSyncResponseLocked(ch *ChannelState, peer string, req *SyncRequest) SyncResponse {
	peer = n.resolveSessionAddrLocked(ch, peer)
	minEpoch := ch.memberJoinEpoch[peer]
	var maxEpoch int64
	if evEp := ch.evictedPeers[peer]; evEp > 0 {
		maxEpoch = evEp - 1
	}
	var missing []*Envelope
	var binaryFrames []*BinaryMessageFrame
	var offers []*AttachmentMeta
	var snapshot *GroupMembershipSnapshot
	// Only return encrypted messages/offers to admitted MLS members with a known join epoch
	// (or on public/non-MLS channels where minEpoch == 0 and currentEpoch == 0).
	if ch.Kind != ChannelPrivate || ch.currentEpoch == 0 || minEpoch > 0 {
		if ch.groupType == GroupTypeBinary {
			for _, bf := range ch.binaryFrames {
				if bf == nil {
					continue
				}
				if minEpoch > 0 && bf.EpochID > 0 && bf.EpochID < minEpoch {
					continue
				}
				if maxEpoch > 0 && bf.EpochID > maxEpoch {
					continue
				}
				binaryFrames = append(binaryFrames, bf)
			}
		} else {
			missing = ch.RingBuffer.GetMissingForEpochRange("", req.KnownIDs, minEpoch, maxEpoch)
		}
		for _, meta := range ch.knownOffers {
			if minEpoch > 0 && meta.EpochID > 0 && meta.EpochID < minEpoch {
				continue
			}
			if maxEpoch > 0 && meta.EpochID > maxEpoch {
				continue
			}
			offers = append(offers, meta)
		}
		if req.CurrentEpoch == 0 || req.CurrentEpoch < ch.currentEpoch {
			snapshot = n.buildGroupSnapshotLocked(ch)
		}
	}
	var commits []*EpochCommit
	for _, c := range ch.commitHistory {
		if c.EpochID > req.CurrentEpoch {
			commits = append(commits, c)
		}
	}
	return SyncResponse{
		RoomID:       ch.RoomID,
		Envelopes:    missing,
		BinaryFrames: binaryFrames,
		Offers:       offers,
		Commits:      commits,
		Snapshot:     snapshot,
	}
}

func (n *Node) handleSyncRes(from string, res *SyncResponse) {
	if res == nil {
		return
	}
	n.mu.RLock()
	ch := n.channelLocked(res.RoomID)
	n.mu.RUnlock()
	if ch == nil {
		return
	}
	ch.syncMutex.Lock()
	ch.syncLastRespAt = time.Now()
	ch.syncMutex.Unlock()

	n.mu.RLock()
	epochBefore := ch.currentEpoch
	n.mu.RUnlock()

	for _, c := range res.Commits {
		n.handleEpochCommitInternal(from, c, n.Cfg.MessageTTL)
	}
	if res.Snapshot != nil {
		n.mu.Lock()
		propsUpdated, profilesUpdated := n.applyGroupSnapshotLocked(ch, res.Snapshot)
		n.mu.Unlock()
		if propsUpdated != nil && n.Hooks.OnGroupProperties != nil {
			n.Hooks.OnGroupProperties(ch.RoomID, propsUpdated)
		}
		if n.Hooks.OnUserProfile != nil {
			for _, p := range profilesUpdated {
				n.Hooks.OnUserProfile(ch.RoomID, p)
			}
		}
	}
	for _, env := range res.Envelopes {
		n.processEnvelope(env, n.Cfg.MessageTTL, true)
	}
	for _, bf := range res.BinaryFrames {
		n.handleBinaryMsg(ch, bf, n.Cfg.MessageTTL)
	}
	for _, meta := range res.Offers {
		n.handleAttachMeta(from, meta)
	}

	if len(res.Commits) > 0 {
		n.mu.RLock()
		epochAfter := ch.currentEpoch
		n.mu.RUnlock()
		if epochAfter > epochBefore {
			go func() { _, _ = n.RequestCatchUpNextBatchForChannel(ch.RoomID) }()
		}
	}
}
