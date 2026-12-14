package cotilla

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// SendCallSignal encrypts a pairwise secondary WebRTC signal using Noise_IK and routes it via Packet.
func (n *Node) SendCallSignal(scopeID, target, kind, payload string) error {
	if scopeID == "" {
		scopeID = n.RoomID
	}
	if target == "" || target == n.Address() {
		return errors.New("cotilla: invalid call signal target")
	}
	isDM, epoch, callID, routeTarget, encPubHex, senderFrom, senderSessID, err := n.validateOutboundCallSignal(scopeID, target, kind)
	if err != nil {
		return err
	}
	frame, err := n.buildCallSignalFrame(scopeID, routeTarget, kind, payload, callID, encPubHex, senderFrom, senderSessID, epoch, isDM)
	if err != nil {
		return err
	}
	return n.sendUnicastPacket(routeTarget, encPubHex, PortCallSig, frame)
}

func (n *Node) validateOutboundCallSignal(scopeID, target, kind string) (bool, int64, string, string, string, string, *Identity, error) {
	n.mu.RLock()
	defer n.mu.RUnlock()

	sess := n.activeCalls[scopeID]
	if (sess == nil || !sess.Joined) && kind != "bye" {
		return false, 0, "", "", "", "", nil, fmt.Errorf("cotilla: local node not joined to call in %s", scopeID)
	}
	var isDM bool
	var epoch int64
	var callID string
	if sess != nil {
		isDM, epoch, callID = sess.IsDM, sess.Epoch, sess.CallID
	} else if n.dmScopes[scopeID] != nil {
		isDM = true
	}

	if isDM {
		encPub := n.overlay.EncKey(target)
		if encPub == "" && sess != nil && sess.Peers[target] != nil {
			encPub = sess.Peers[target].SenderEncPub
		}
		if dm := n.dmScopes[scopeID]; dm == nil || !n.isAuthorizedDMPeerLocked(dm, target) {
			return false, 0, "", "", "", "", nil, errors.New("cotilla: call signal target is not the DM partner")
		}
		return true, epoch, callID, target, encPub, n.Address(), n.ID, nil
	}
	ch := n.channelLocked(scopeID)
	if ch == nil || n.isSelfEvictedLocked(ch) {
		return false, 0, "", "", "", "", nil, errors.New("cotilla: unauthorized or evicted call signal participant")
	}
	targetSess := n.resolveSessionAddrLocked(ch, target)
	if ch.evictedPeers[targetSess] > 0 || ch.evictedPeers[target] > 0 {
		return false, 0, "", "", "", "", nil, errors.New("cotilla: unauthorized or evicted call signal participant")
	}
	if ch.mlsGroup != nil && ch.mlsGroup.FindLeafByAddress(targetSess) < 0 {
		return false, 0, "", "", "", "", nil, fmt.Errorf("cotilla: target %s not in MLS group %s", target, scopeID)
	}
	routeTarget := ch.transportBySession[targetSess]
	if routeTarget == "" {
		routeTarget = target
	}
	encPub := n.overlay.EncKey(routeTarget)
	if encPub == "" {
		encPub = n.overlay.EncKey(targetSess)
	}
	if encPub == "" && sess != nil && sess.Peers[targetSess] != nil {
		encPub = sess.Peers[targetSess].SenderEncPub
	}
	sessID := ch.sessionIdentity(n.ID)
	return false, ch.currentEpoch, callID, routeTarget, encPub, sessID.Address(), sessID, nil
}

func canonicalCallSignalBind(scopeID, transportSender, target, callID string, epoch int64) []byte {
	return EncodeCanonical("cotilla-callsig-bind-v1", scopeID, transportSender, target, callID, fmt.Sprintf("%d", epoch))
}

func (n *Node) buildCallSignalFrame(scopeID, target, kind, payload, callID, encPubHex, senderFrom string, senderSessID *Identity, epoch int64, isDM bool) (*CallSignalFrame, error) {
	targetEnc, err := ParseEncPub(encPubHex)
	if err != nil {
		return nil, fmt.Errorf("cotilla: missing or invalid X25519 key for %s: %w", target, err)
	}
	fromSig := ""
	if !isDM && senderSessID != nil {
		fromSig = hex.EncodeToString(senderSessID.Sign(canonicalCallSignalBind(scopeID, n.Address(), target, callID, epoch)))
	}
	innerBytes, err := json.Marshal(CallSignalPayload{
		ScopeID: scopeID, IsDM: isDM, CallID: callID, Epoch: epoch, Kind: kind, Payload: payload, From: senderFrom, FromSig: fromSig,
	})
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	ePub, nonce, ct, err := EncryptDirectInvite(n.ID, targetEnc, innerBytes, CanonicalCallSignalAAD(n.Address(), target, now))
	if err != nil {
		return nil, err
	}
	ePubHex := hex.EncodeToString(ePub[:])
	nonceHex := hex.EncodeToString(nonce)
	ctHex := hex.EncodeToString(ct)
	sig := hex.EncodeToString(n.ID.Sign(CanonicalCallSignal(n.Address(), n.ID.EncAddress(), target, ePubHex, nonceHex, ctHex, now)))
	return &CallSignalFrame{
		From: n.Address(), FromEncPub: n.ID.EncAddress(), Target: target,
		EphemeralPub: ePubHex, Nonce: nonceHex, Ciphertext: ctHex, Timestamp: now, Signature: sig,
	}, nil
}

func (n *Node) handleCallControl(from string, cf *CallControlFrame) {
	if cf == nil || cf.AuthorPub == "" || cf.ScopeID == "" || cf.AuthorPub == n.Address() || !withinWindow(cf.Timestamp, n.Cfg.ReplayWindow) {
		return
	}
	if !Verify(cf.AuthorPub, CanonicalCallControl(cf.ScopeID, cf.AuthorPub, cf.Nonce, cf.Ciphertext, cf.EpochID, cf.Timestamp, cf.IsDM), cf.Signature) {
		return
	}
	if n.packetCache.MarkSeen(fmt.Sprintf("cctrl:%s:%s:%d:%s", cf.ScopeID, cf.AuthorPub, cf.Timestamp, cf.Nonce)) {
		return
	}
	decKey, leafIdx, ok := n.resolveCallControlDecryptKey(cf)
	if !ok {
		return
	}
	payload, err := decryptCallControlFrame(cf, decKey)
	if err != nil {
		return
	}
	n.applyCallPresence(from, cf, payload, leafIdx)
}

func (n *Node) resolveCallControlDecryptKey(cf *CallControlFrame) (RoomKey, int, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if cf.IsDM {
		dm := n.dmScopes[cf.ScopeID]
		if dm == nil || !n.isAuthorizedDMPeerLocked(dm, cf.AuthorPub) {
			return RoomKey{}, -1, false
		}
		return dm.RoomKey, -1, true
	}
	ch := n.channelLocked(cf.ScopeID)
	if ch == nil || cf.AuthorPub == ch.sessionAddress(n.ID) || ch.evictedPeers[cf.AuthorPub] > 0 || !n.isAdmittedMemberLocked(ch, cf.AuthorPub) {
		return RoomKey{}, -1, false
	}
	leafIdx := -1
	if ch.mlsGroup != nil {
		leafIdx = ch.mlsGroup.FindLeafByAddress(cf.AuthorPub)
		if leafIdx < 0 {
			return RoomKey{}, -1, false
		}
	}
	key, ok := ch.epochKeys[cf.EpochID]
	if !ok {
		key = ch.RoomKey
	}
	return key, leafIdx, true
}

func decryptCallControlFrame(cf *CallControlFrame, decKey RoomKey) (*CallPresencePayload, error) {
	nonce, err := hex.DecodeString(cf.Nonce)
	if err != nil {
		return nil, err
	}
	ct, err := hex.DecodeString(cf.Ciphertext)
	if err != nil {
		return nil, err
	}
	pt, err := DecryptRoomPayload(decKey, nonce, ct, CanonicalCallControlAAD(cf.ScopeID, cf.AuthorPub, cf.EpochID, cf.Timestamp, cf.IsDM))
	if err != nil {
		return nil, err
	}
	var payload CallPresencePayload
	if err := json.Unmarshal(pt, &payload); err != nil || payload.ScopeID != cf.ScopeID || payload.IsDM != cf.IsDM {
		return nil, errors.New("cotilla: invalid call presence payload")
	}
	return &payload, nil
}

func (n *Node) applyCallPresence(from string, cf *CallControlFrame, payload *CallPresencePayload, leafIdx int) {
	if payload.SenderEncPub != "" {
		n.overlay.SetEncKey(cf.AuthorPub, payload.SenderEncPub)
		if payload.SenderTransportPub != "" {
			n.overlay.SetEncKey(payload.SenderTransportPub, payload.SenderEncPub)
		}
	}
	n.mu.Lock()
	if !cf.IsDM && payload.SenderTransportPub != "" && cf.AuthorPub != "" {
		if ch := n.channelLocked(cf.ScopeID); ch != nil {
			if ch.transportBySession[cf.AuthorPub] == "" {
				ch.transportBySession[cf.AuthorPub] = payload.SenderTransportPub
			}
			if ch.sessionByTransport[payload.SenderTransportPub] == "" {
				ch.sessionByTransport[payload.SenderTransportPub] = cf.AuthorPub
			}
		}
	}
	if n.callRoster[cf.ScopeID] == nil {
		n.callRoster[cf.ScopeID] = make(map[string]*CallPeerState)
	}
	sess := n.activeCalls[cf.ScopeID]
	var needPeerClose bool
	var replyCF *CallControlFrame
	var replyCh *ChannelState
	var refreshedBundle *SFrameKeyBundle

	if payload.Action == "leave" {
		delete(n.callRoster[cf.ScopeID], cf.AuthorPub)
		if sess != nil && sess.Peers[cf.AuthorPub] != nil {
			delete(sess.Peers, cf.AuthorPub)
			needPeerClose = true
		}
	} else {
		replyCF, replyCh, refreshedBundle = n.upsertCallPeerLocked(from, cf, payload, sess, leafIdx)
	}
	sessJoined := sess != nil && sess.Joined
	n.mu.Unlock()

	if refreshedBundle != nil {
		defer refreshedBundle.Zeroize()
		if n.Hooks.OnSFrameKeysUpdated != nil {
			n.Hooks.OnSFrameKeysUpdated(cf.ScopeID, cf.IsDM, refreshedBundle)
		}
	}
	if needPeerClose && n.Hooks.OnCallPeerClosed != nil {
		n.Hooks.OnCallPeerClosed(cf.ScopeID, cf.AuthorPub)
	}
	if replyCF != nil {
		target := cf.AuthorPub
		if !cf.IsDM && replyCh != nil {
			n.mu.RLock()
			if tp := replyCh.transportBySession[cf.AuthorPub]; tp != "" {
				target = tp
			}
			n.mu.RUnlock()
		}
		n.dispatchCallControl(replyCF, replyCh, cf.IsDM, []string{target})
	}
	if sessJoined && n.Hooks.OnCallPresence != nil {
		n.Hooks.OnCallPresence(cf.ScopeID, cf.IsDM, cf.AuthorPub, payload)
	}
}

func (n *Node) upsertCallPeerLocked(from string, cf *CallControlFrame, payload *CallPresencePayload, sess *callSession, leafIdx int) (*CallControlFrame, *ChannelState, *SFrameKeyBundle) {
	alreadyIn := sess != nil && sess.Peers[cf.AuthorPub] != nil
	resolvedLeaf := payload.LeafIndex
	if leafIdx >= 0 {
		resolvedLeaf = leafIdx
	}
	st := &CallPeerState{
		Address: cf.AuthorPub, CallID: payload.CallID, LeafIndex: resolvedLeaf, Epoch: cf.EpochID,
		SenderEncPub: payload.SenderEncPub, Audio: payload.Audio, Video: payload.Video, Screen: payload.Screen, LastSeen: time.Now(),
	}
	n.callRoster[cf.ScopeID][cf.AuthorPub] = st
	if sess == nil || !sess.Joined {
		return nil, nil, nil
	}
	cp := *st
	sess.Peers[cf.AuthorPub] = &cp

	var refreshed *SFrameKeyBundle
	if !cf.IsDM && sess.Epoch == 0 && !alreadyIn {
		if b, _, err := n.buildScopeSFrameBundleLocked(cf.ScopeID, false); err == nil {
			refreshed = b
		}
	}
	if !alreadyIn || (payload.Action == "join" && from != "") {
		selfPayload := n.buildCallPresencePayload("update", sess)
		cfReply, chReply, _, _ := n.sealCallControlLocked(cf.ScopeID, sess.IsDM, &selfPayload)
		return cfReply, chReply, refreshed
	}
	return nil, nil, refreshed
}

func (n *Node) handleCallSignal(from string, frame *CallSignalFrame) {
	if frame == nil || frame.Target != n.Address() || frame.From == "" || !withinWindow(frame.Timestamp, n.Cfg.ReplayWindow) {
		return
	}
	if !Verify(frame.From, CanonicalCallSignal(frame.From, frame.FromEncPub, frame.Target, frame.EphemeralPub, frame.Nonce, frame.Ciphertext, frame.Timestamp), frame.Signature) {
		return
	}
	if n.packetCache.MarkSeen(fmt.Sprintf("csig:%s:%s:%d:%s", frame.From, frame.Target, frame.Timestamp, frame.Nonce)) {
		return
	}
	sig, err := n.decryptCallSignal(frame)
	if err != nil || !n.isAuthorizedCallSignal(frame.From, sig) {
		return
	}
	if frame.FromEncPub != "" {
		n.overlay.SetEncKey(frame.From, frame.FromEncPub)
	}
	if !sig.IsDM && sig.From != "" && frame.From != "" {
		n.mu.Lock()
		if ch := n.channelLocked(sig.ScopeID); ch != nil {
			if ch.transportBySession[sig.From] == "" {
				ch.transportBySession[sig.From] = frame.From
			}
			if ch.sessionByTransport[frame.From] == "" {
				ch.sessionByTransport[frame.From] = sig.From
			}
		}
		n.mu.Unlock()
	}
	if n.Hooks.OnCallSignal != nil {
		n.Hooks.OnCallSignal(sig)
	}
}

func (n *Node) decryptCallSignal(frame *CallSignalFrame) (*CallSignalPayload, error) {
	ePub, err := ParseEncPub(frame.EphemeralPub)
	if err != nil {
		return nil, err
	}
	senderEnc, err := ParseEncPub(frame.FromEncPub)
	if err != nil {
		return nil, err
	}
	nonce, err := hex.DecodeString(frame.Nonce)
	if err != nil {
		return nil, err
	}
	ct, err := hex.DecodeString(frame.Ciphertext)
	if err != nil {
		return nil, err
	}
	pt, err := DecryptDirectInvite(n.ID, senderEnc, ePub, nonce, ct, CanonicalCallSignalAAD(frame.From, frame.Target, frame.Timestamp))
	if err != nil {
		return nil, err
	}
	var sig CallSignalPayload
	if err := json.Unmarshal(pt, &sig); err != nil || sig.ScopeID == "" {
		return nil, errors.New("cotilla: invalid call signal payload")
	}
	if sig.From == "" {
		sig.From = frame.From
	}
	return &sig, nil
}

func (n *Node) isAuthorizedCallSignal(transportSender string, sig *CallSignalPayload) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	sess := n.activeCalls[sig.ScopeID]
	if sess == nil || !sess.Joined || sig.IsDM != sess.IsDM {
		return false
	}
	if sig.IsDM {
		dm := n.dmScopes[sig.ScopeID]
		return dm != nil && n.isAuthorizedDMPeerLocked(dm, transportSender) && sig.From == transportSender
	}
	ch := n.channelLocked(sig.ScopeID)
	if ch == nil || n.isSelfEvictedLocked(ch) {
		return false
	}
	senderSess := sig.From
	if mapped := ch.sessionByTransport[transportSender]; mapped != "" {
		if senderSess != mapped {
			return false
		}
	} else if ch.transportBySession[senderSess] != "" {
		return false
	} else if transportSender != senderSess {
		if sig.FromSig == "" || !Verify(senderSess, canonicalCallSignalBind(sig.ScopeID, transportSender, n.Address(), sig.CallID, sig.Epoch), sig.FromSig) {
			return false
		}
	}
	if ch.evictedPeers[senderSess] > 0 || !n.isAdmittedMemberLocked(ch, senderSess) || sig.Epoch != ch.currentEpoch {
		return false
	}
	return ch.mlsGroup == nil || ch.mlsGroup.FindLeafByAddress(senderSess) >= 0
}

func (n *Node) syncCallPresenceToPeer(target string) {
	if target == "" || n.IsGatewayPeer(target) {
		return
	}
	n.mu.RLock()
	type item struct {
		cf *CallControlFrame
		ch *ChannelState
		dm bool
	}
	var list []item
	for scopeID, sess := range n.activeCalls {
		if sess == nil || !sess.Joined {
			continue
		}
		if sess.IsDM {
			dm := n.dmScopes[scopeID]
			if dm == nil || !n.isAuthorizedDMPeerLocked(dm, target) {
				continue
			}
		} else {
			ch := n.channelLocked(scopeID)
			if ch == nil {
				continue
			}
			inRoom := n.channelPeers[scopeID][target] || ch.sessionByTransport[target] != ""
			if !inRoom && ch.mlsGroup != nil {
				inRoom = ch.mlsGroup.FindLeafByAddress(target) >= 0
			}
			if !inRoom {
				continue
			}
		}
		payload := n.buildCallPresencePayload("update", sess)
		if cf, ch, _, err := n.sealCallControlLocked(scopeID, sess.IsDM, &payload); err == nil {
			list = append(list, item{cf: cf, ch: ch, dm: sess.IsDM})
		}
	}
	n.mu.RUnlock()
	for _, it := range list {
		if it.dm {
			_ = n.sendUnicastPacket(target, "", PortCallCtrl, it.cf)
		} else if it.ch != nil {
			_ = n.sendGroupPacket(it.ch, target, PortCallCtrl, it.cf)
		}
	}
}

func (n *Node) notifyCallEpochTransition(scopeID, evictedPeer string) {
	if scopeID == "" {
		return
	}
	selfSess := n.ChannelSessionAddress(scopeID)
	if evictedPeer == n.Address() || (evictedPeer != "" && evictedPeer == selfSess) {
		_ = n.LeaveCall(scopeID)
		n.mu.Lock()
		delete(n.callRoster, scopeID)
		n.mu.Unlock()
		if n.Hooks.OnCallPeerClosed != nil {
			n.Hooks.OnCallPeerClosed(scopeID, "")
		}
		return
	}
	var bundle *SFrameKeyBundle
	var isDM bool
	var closePeers []string
	var epochCF *CallControlFrame
	var epochCh *ChannelState

	n.mu.Lock()
	ch := n.channelLocked(scopeID)
	if evictedPeer != "" {
		delete(n.callRoster[scopeID], evictedPeer)
		if sess := n.activeCalls[scopeID]; sess != nil && sess.Peers[evictedPeer] != nil {
			delete(sess.Peers, evictedPeer)
			closePeers = append(closePeers, evictedPeer)
		}
	}
	if ch != nil && ch.mlsGroup != nil {
		if roster := n.callRoster[scopeID]; roster != nil {
			for addr := range roster {
				if ch.mlsGroup.FindLeafByAddress(addr) < 0 {
					delete(roster, addr)
				}
			}
		}
		if sess := n.activeCalls[scopeID]; sess != nil {
			for addr := range sess.Peers {
				if ch.mlsGroup.FindLeafByAddress(addr) < 0 {
					delete(sess.Peers, addr)
					closePeers = append(closePeers, addr)
				}
			}
		}
	}
	if sess := n.activeCalls[scopeID]; sess != nil && sess.Joined {
		if b, resolvedDM, err := n.buildScopeSFrameBundleLocked(scopeID, sess.IsDM); err == nil {
			bundle, isDM = b, resolvedDM
			sess.Epoch, sess.MyLeaf = int64(b.Epoch), b.LeafIndex
		}
		if !sess.IsDM {
			payload := n.buildCallPresencePayload("update", sess)
			if cf, chRef, _, err := n.sealCallControlLocked(scopeID, false, &payload); err == nil {
				epochCF, epochCh = cf, chRef
			}
		}
	}
	n.mu.Unlock()

	if n.Hooks.OnCallPeerClosed != nil {
		for _, p := range closePeers {
			n.Hooks.OnCallPeerClosed(scopeID, p)
		}
	}
	if bundle != nil {
		defer bundle.Zeroize()
		if n.Hooks.OnSFrameKeysUpdated != nil {
			n.Hooks.OnSFrameKeysUpdated(scopeID, isDM, bundle)
		}
	}
	if epochCF != nil && epochCh != nil {
		n.dispatchCallControl(epochCF, epochCh, false, nil)
	}
}
