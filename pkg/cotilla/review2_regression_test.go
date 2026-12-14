package cotilla

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func connectMemoryNodes(nodes []*Node, trs []*memoryTransport) {
	for i := range nodes {
		n := nodes[i]
		trs[i].onData = func(from string, data []byte) { n.HandleWire(from, data) }
	}
	for i := range nodes {
		for j := i + 1; j < len(nodes); j++ {
			trs[i].Connect(trs[j])
			nodes[i].SetPeerEncKey(nodes[j].Address(), nodes[j].ID.EncAddress())
			nodes[j].SetPeerEncKey(nodes[i].Address(), nodes[i].ID.EncAddress())
			nodes[i].AddPeer(nodes[j].Address())
			nodes[j].AddPeer(nodes[i].Address())
		}
	}
}

func TestCallPresenceHeartbeat_KeepsThreePeerCallAlivePastTTL(t *testing.T) {
	rk, _ := GenerateRoomKey()
	const roomID = "room-call-hb"

	var nodes []*Node
	var trs []*memoryTransport
	for range 3 {
		id, _ := NewIdentity()
		tr := newMemoryTransport(id.Address())
		n := NewNode(id, roomID, rk, DefaultConfig(), tr, Hooks{})
		n.callRosterTTLOverride = 180 * time.Millisecond
		n.callHeartbeatOverride = 40 * time.Millisecond
		nodes = append(nodes, n)
		trs = append(trs, tr)
	}
	connectMemoryNodes(nodes, trs)
	defer func() {
		for _, n := range nodes {
			n.StopMeshSupervisor()
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, n := range nodes {
		n.StartMeshSupervisor(ctx, 25*time.Millisecond)
	}

	// Peer 0 and Peer 1 join the call; Peer 2 observes the call roster without joining yet.
	if _, err := nodes[0].JoinCall(roomID, false, CallOptions{Audio: true}); err != nil {
		t.Fatalf("node0 JoinCall: %v", err)
	}
	if _, err := nodes[1].JoinCall(roomID, false, CallOptions{Audio: true}); err != nil {
		t.Fatalf("node1 JoinCall: %v", err)
	}

	// Wait longer than CallRosterTTL (180ms); heartbeats (40ms) must keep both peers alive.
	time.Sleep(260 * time.Millisecond)

	peersSeenBy2 := nodes[2].ActiveCallPeers(roomID)
	if len(peersSeenBy2) < 2 {
		t.Fatalf("expected >=2 active call peers past TTL via heartbeat, got %d", len(peersSeenBy2))
	}

	// Simulate Peer 1 abruptly crashing (stop its supervisor without sending leave).
	nodes[1].StopMeshSupervisor()

	// Wait past TTL so Peer 1 expires while Peer 0 stays alive.
	time.Sleep(240 * time.Millisecond)

	peersSeenBy2 = nodes[2].ActiveCallPeers(roomID)
	found0, found1 := false, false
	sess0 := nodes[0].ChannelSessionAddress(roomID)
	sess1 := nodes[1].ChannelSessionAddress(roomID)
	for _, p := range peersSeenBy2 {
		if p.Address == sess0 || p.Address == nodes[0].Address() {
			found0 = true
		}
		if p.Address == sess1 || p.Address == nodes[1].Address() {
			found1 = true
		}
	}
	if !found0 {
		t.Fatal("expected active peer 0 to remain discoverable past TTL")
	}
	if found1 {
		t.Fatal("expected crashed peer 1 to expire past TTL")
	}
}

func TestRemovePeer_PreservesCallSFrameKeysOnOverlayRotationAndFiresMembersChanged(t *testing.T) {
	rk, _ := GenerateRoomKey()
	const roomID = "room-hyparview-call"

	var mu sync.Mutex
	closedCalls := make([]string, 0)
	membersChanged := 0

	idA, _ := NewIdentity()
	idB, _ := NewIdentity()
	idC, _ := NewIdentity()
	trA := newMemoryTransport(idA.Address())
	trB := newMemoryTransport(idB.Address())
	trC := newMemoryTransport(idC.Address())

	nodeA := NewNode(idA, roomID, rk, DefaultConfig(), trA, Hooks{
		OnCallPeerClosed: func(scopeID, peerAddr string) {
			mu.Lock()
			closedCalls = append(closedCalls, scopeID+":"+peerAddr)
			mu.Unlock()
		},
		OnChannelMembersChanged: func(rid string) {
			if rid == roomID {
				mu.Lock()
				membersChanged++
				mu.Unlock()
			}
		},
	})
	nodeB := NewNode(idB, roomID, rk, DefaultConfig(), trB, Hooks{})
	nodeC := NewNode(idC, roomID, rk, DefaultConfig(), trC, Hooks{})
	connectMemoryNodes([]*Node{nodeA, nodeB, nodeC}, []*memoryTransport{trA, trB, trC})

	if _, err := nodeA.JoinCall(roomID, false, CallOptions{Audio: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeB.JoinCall(roomID, false, CallOptions{Audio: true}); err != nil {
		t.Fatal(err)
	}

	// Simulate an MLS-admitted member mapped in sessionByTransport but not in channelPeers.
	sessB := nodeB.ChannelSessionAddress(roomID)
	nodeA.mu.Lock()
	chA := nodeA.channelLocked(roomID)
	chA.sessionByTransport[nodeB.Address()] = sessB
	chA.transportBySession[sessB] = nodeB.Address()
	delete(nodeA.channelPeers, roomID)
	if nodeA.activeCalls[roomID].Peers[sessB] == nil {
		nodeA.activeCalls[roomID].Peers[sessB] = &CallPeerState{Address: sessB, LastSeen: time.Now()}
	}
	nodeA.mu.Unlock()

	mu.Lock()
	membersChanged = 0
	closedCalls = nil
	mu.Unlock()

	// Overlay rotation removes peer B from active view.
	nodeA.RemovePeer(nodeB.Address())

	mu.Lock()
	gotClosed := len(closedCalls)
	gotMembersChanged := membersChanged
	mu.Unlock()

	if gotClosed != 0 {
		t.Fatalf("RemovePeer must not fire OnCallPeerClosed on overlay rotation, got %v", closedCalls)
	}
	if gotMembersChanged == 0 {
		t.Fatal("expected OnChannelMembersChanged when sessionByTransport[addr] is mapped")
	}

	// Voluntary signed PortLeave MUST fire OnCallPeerClosed.
	lv := nodeB.newLeaveFrame()
	nodeA.handleLeave(nodeB.Address(), &lv)

	mu.Lock()
	gotClosedAfterLeave := len(closedCalls)
	mu.Unlock()
	if gotClosedAfterLeave == 0 {
		t.Fatal("expected signed PortLeave to fire OnCallPeerClosed")
	}
}

func TestDMProfile_SpoofRejectedStaleIgnoredAndInitiatorHydrated(t *testing.T) {
	idAlice, _ := NewIdentity()
	idBob, _ := NewIdentity()
	idMallory, _ := NewIdentity()

	trAlice := newMemoryTransport(idAlice.Address())
	trBob := newMemoryTransport(idBob.Address())

	var mu sync.Mutex
	profileHookCount := 0
	var invitePayloadSeen *InvitePayload
	inviteCh := make(chan *InvitePayload, 4)

	rkDummy, _ := GenerateRoomKey()
	alice := NewNode(idAlice, "dummy-a", rkDummy, DefaultConfig(), trAlice, Hooks{})
	bob := NewNode(idBob, "dummy-b", rkDummy, DefaultConfig(), trBob, Hooks{
		OnDirectInvite: func(_ *DirectInvite, pay *InvitePayload) {
			mu.Lock()
			invitePayloadSeen = pay
			mu.Unlock()
			select {
			case inviteCh <- pay:
			default:
			}
		},
		OnUserProfile: func(_ string, _ *UserProfile) {
			mu.Lock()
			profileHookCount++
			mu.Unlock()
		},
	})
	connectMemoryNodes([]*Node{alice, bob}, []*memoryTransport{trAlice, trBob})

	// 1. Spoof test: Mallory signs a valid UserProfile for Mallory, and Alice embeds it in an invite from Alice.
	malloryProf := &UserProfile{
		SessionPub:  idMallory.Address(),
		DisplayName: "MallorySpoof",
		UpdatedAt:   time.Now().UnixMilli(),
	}
	malloryProf.Signature = hex.EncodeToString(idMallory.Sign(CanonicalUserProfile(malloryProf)))
	if err := VerifyUserProfile(malloryProf); err != nil {
		t.Fatalf("mallory profile should self-verify: %v", err)
	}

	dmKey, _ := GenerateRoomKey()
	spoofPayload := &InvitePayload{
		RoomID:        "dm-spoof-room",
		RoomKey:       hex.EncodeToString(dmKey[:]),
		SenderProfile: malloryProf,
	}
	plainBytes, _ := json.Marshal(spoofPayload)
	bobEnc, _ := ParseEncPub(idBob.EncAddress())
	aad := []byte("cotilla-invite-v2:" + idAlice.Address() + ":" + idBob.Address())
	ePub, nonce, ct, err := EncryptDirectInvite(idAlice, bobEnc, plainBytes, aad)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	inv := &DirectInvite{
		InviteID:     "inv-spoof",
		FromSignPub:  idAlice.Address(),
		FromEncPub:   idAlice.EncAddress(),
		ToSignPub:    idBob.Address(),
		EphemeralPub: hex.EncodeToString(ePub[:]),
		Nonce:        base64.StdEncoding.EncodeToString(nonce),
		Ciphertext:   base64.StdEncoding.EncodeToString(ct),
		Timestamp:    now,
	}
	inv.Signature = hex.EncodeToString(idAlice.Sign(CanonicalDirectInvite(inv.InviteID, inv.FromSignPub, inv.FromEncPub, inv.ToSignPub, inv.EphemeralPub, inv.Nonce, inv.Ciphertext, inv.Timestamp)))
	bob.handleDirectInvite(idAlice.Address(), inv)

	mu.Lock()
	gotSpoofed := invitePayloadSeen != nil && invitePayloadSeen.SenderProfile != nil
	mu.Unlock()
	if gotSpoofed {
		t.Fatal("expected spoofed SenderProfile from mismatched SessionPub to be stripped")
	}

	// 2. Genuine invite: Alice sets profile and sends DM invite; Bob registers DM scope and sees Alice's profile.
	if _, err := alice.SetUserProfile("Alice Real", ""); err != nil {
		t.Fatal(err)
	}
	_, genuinePay, err := alice.SendDirectInvite(idBob.Address(), "dm", "Alice Real")
	if err != nil {
		t.Fatalf("SendDirectInvite: %v", err)
	}
	// Wait for Bob to receive Alice's genuine invite over memoryTransport.
	deadline := time.After(2 * time.Second)
	for {
		select {
		case p := <-inviteCh:
			if p != nil && p.RoomID == genuinePay.RoomID {
				goto inviteReceived
			}
		case <-deadline:
			t.Fatal("timed out waiting for Bob to receive Alice's DM invite")
		}
	}
inviteReceived:
	genuineKey, err := ParseRoomKey(genuinePay.RoomKey)
	if err != nil {
		t.Fatalf("ParseRoomKey: %v", err)
	}
	if err := bob.RegisterDMScope(genuinePay.RoomID, idAlice.Address(), genuineKey); err != nil {
		t.Fatalf("RegisterDMScope: %v", err)
	}
	profs := bob.ChannelProfiles(genuinePay.RoomID)
	if len(profs) == 0 || profs[0].DisplayName != "Alice Real" {
		t.Fatalf("expected Bob's dm.PeerProfile to be hydrated with Alice Real, got %+v", profs)
	}

	// 3. Stale profile in handleDMControl must not spam OnUserProfile.
	mu.Lock()
	profileHookCount = 0
	mu.Unlock()

	staleProf := &UserProfile{
		SessionPub:  idAlice.Address(),
		DisplayName: "Alice Old",
		UpdatedAt:   profs[0].UpdatedAt - 5000,
	}
	staleProf.Signature = hex.EncodeToString(idAlice.Sign(CanonicalUserProfile(staleProf)))
	_ = alice.sendDMControlPayload(genuinePay.RoomID, genuineKey, []string{idBob.Address()}, "profile", staleProf)

	mu.Lock()
	gotHooks := profileHookCount
	mu.Unlock()
	if gotHooks != 0 {
		t.Fatalf("expected stale DM profile not to fire OnUserProfile, got %d calls", gotHooks)
	}
}

func TestNotifyCallEpochTransition_PrunesRotatedMLSLeaves(t *testing.T) {
	rk, _ := GenerateRoomKey()
	const roomID = "room-prune-leaves"
	idA, _ := NewIdentity()

	var mu sync.Mutex
	var closed []string
	nodeA := NewNode(idA, roomID, rk, DefaultConfig(), nil, Hooks{
		OnCallPeerClosed: func(scopeID, peerAddr string) {
			mu.Lock()
			closed = append(closed, peerAddr)
			mu.Unlock()
		},
	})
	if err := nodeA.InitGenesisEpoch(); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeA.JoinCall(roomID, false, CallOptions{Audio: true}); err != nil {
		t.Fatal(err)
	}

	// Inject a stale leaf address that is no longer in ch.mlsGroup.
	const staleLeafAddr = "deadbeef00000000000000000000000000000000000000000000000000000001"
	nodeA.mu.Lock()
	if nodeA.callRoster[roomID] == nil {
		nodeA.callRoster[roomID] = make(map[string]*CallPeerState)
	}
	nodeA.callRoster[roomID][staleLeafAddr] = &CallPeerState{Address: staleLeafAddr, LastSeen: time.Now()}
	nodeA.activeCalls[roomID].Peers[staleLeafAddr] = &CallPeerState{Address: staleLeafAddr, LastSeen: time.Now()}
	nodeA.mu.Unlock()

	// Call transition with evictedPeer == "" (e.g., claimed rejoin leaf replacement).
	nodeA.notifyCallEpochTransition(roomID, "")

	nodeA.mu.RLock()
	_, inRoster := nodeA.callRoster[roomID][staleLeafAddr]
	_, inSess := nodeA.activeCalls[roomID].Peers[staleLeafAddr]
	nodeA.mu.RUnlock()

	if inRoster || inSess {
		t.Fatalf("expected stale rotated leaf to be pruned (inRoster=%v, inSess=%v)", inRoster, inSess)
	}
	mu.Lock()
	gotClosed := len(closed)
	mu.Unlock()
	if gotClosed != 1 || closed[0] != staleLeafAddr {
		t.Fatalf("expected OnCallPeerClosed for stale leaf, got %v", closed)
	}
}

func TestLeaveChannel_CleansStateAndNotifiesMembersChanged(t *testing.T) {
	rk, _ := GenerateRoomKey()
	const roomID = "room-leave-clean"
	id, _ := NewIdentity()

	notified := false
	node := NewNode(id, roomID, rk, DefaultConfig(), nil, Hooks{
		OnChannelMembersChanged: func(rid string) {
			if rid == roomID {
				notified = true
			}
		},
	})
	node.addChannelPeer(roomID, "peer-1")
	node.mu.Lock()
	node.callRoster[roomID] = map[string]*CallPeerState{"peer-1": {Address: "peer-1", LastSeen: time.Now()}}
	node.mu.Unlock()

	node.LeaveChannel(roomID)

	node.mu.RLock()
	_, hasPeers := node.channelPeers[roomID]
	_, hasRoster := node.callRoster[roomID]
	node.mu.RUnlock()

	if hasPeers || hasRoster {
		t.Fatalf("LeaveChannel leaked state: hasPeers=%v hasRoster=%v", hasPeers, hasRoster)
	}
	if !notified {
		t.Fatal("LeaveChannel did not invoke OnChannelMembersChanged")
	}
}

func TestResolvePeerTransport_SkipsEvictedAndPrefersOnlineLeaf(t *testing.T) {
	rk, _ := GenerateRoomKey()
	const roomID = "room-resolve-tp"
	id, _ := NewIdentity()
	node := NewNode(id, roomID, rk, DefaultConfig(), nil, Hooks{})

	const master = "master-pub-1"
	const oldSess = "sess-old"
	const newSess = "sess-new"
	const oldTP = "tp-old"
	const newTP = "tp-new"

	node.mu.Lock()
	ch := node.channelLocked(roomID)
	ch.sessionToMaster[oldSess] = master
	ch.transportBySession[oldSess] = oldTP
	ch.evictedPeers[oldSess] = 1

	ch.sessionToMaster[newSess] = master
	ch.transportBySession[newSess] = newTP
	node.mu.Unlock()
	node.SetPeerEncKey(newTP, id.EncAddress())

	got := node.ResolvePeerTransport(roomID, master)
	if got != newTP {
		t.Fatalf("expected active transport %q, got %q", newTP, got)
	}
}

func TestLoadAccount_OfflineSeedsChannelProfile(t *testing.T) {
	rk, _ := GenerateRoomKey()
	const roomID = "room-offline-seed"
	id, _ := NewIdentity()
	// Transport is nil (offline)
	node := NewNode(id, roomID, rk, DefaultConfig(), nil, Hooks{})

	_, acct, err := GenerateStoredAccount("desktop")
	if err != nil {
		t.Fatalf("GenerateStoredAccount: %v", err)
	}
	acct.Profile = &UserProfile{DisplayName: "OfflineAlice", Status: "away", UpdatedAt: time.Now().UnixMilli()}
	if err := node.LoadAccount(acct); err != nil {
		t.Fatalf("LoadAccount: %v", err)
	}
	profs := node.ChannelProfiles(roomID)
	if len(profs) == 0 || profs[0].DisplayName != "OfflineAlice" {
		t.Fatalf("expected offline LoadAccount to seed ch.profiles with OfflineAlice, got %+v", profs)
	}
}
