package cotilla

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func setupFourPeerMissedWelcomeMesh(t *testing.T, deliverLaterCommitsLive bool) (a, b, c, d *Node, trA, trB, trC, trD *memoryTransport) {
	t.Helper()
	idA, _ := NewIdentityFromSeed([]byte("mls-missed-welcome-seed-peer-00A"))
	idB, _ := NewIdentityFromSeed([]byte("mls-missed-welcome-seed-peer-00B"))
	idC, _ := NewIdentityFromSeed([]byte("mls-missed-welcome-seed-peer-00C"))
	idD, _ := NewIdentityFromSeed([]byte("mls-missed-welcome-seed-peer-00D"))

	roomID := "missed-welcome-room"
	roomKey, _ := GenerateRoomKey()
	cfg := DefaultConfig()
	cfg.SyncTimeout = 150 * time.Millisecond

	trA = newMemoryTransport(idA.Address())
	trB = newMemoryTransport(idB.Address())
	trC = newMemoryTransport(idC.Address())
	trD = newMemoryTransport(idD.Address())

	a = NewNode(idA, roomID, roomKey, cfg, trA, Hooks{})
	if err := a.InitGenesisEpoch(); err != nil {
		t.Fatalf("A InitGenesisEpoch: %v", err)
	}
	invB, err := a.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite B: %v", err)
	}
	invC, err := a.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite C: %v", err)
	}
	invD, err := a.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite D: %v", err)
	}

	b = NewNode(idB, "", RoomKey{}, cfg, trB, Hooks{})
	c = NewNode(idC, "", RoomKey{}, cfg, trC, Hooks{})
	d = NewNode(idD, "", RoomKey{}, cfg, trD, Hooks{})
	if err := b.JoinPrivateChannel(roomID, roomKey, invB); err != nil {
		t.Fatalf("B JoinPrivateChannel: %v", err)
	}
	if err := c.JoinPrivateChannel(roomID, roomKey, invC); err != nil {
		t.Fatalf("C JoinPrivateChannel: %v", err)
	}
	if err := d.JoinPrivateChannel(roomID, roomKey, invD); err != nil {
		t.Fatalf("D JoinPrivateChannel: %v", err)
	}

	trA.onData = a.HandleWire
	trB.onData = b.HandleWire
	trC.onData = c.HandleWire
	trD.onData = d.HandleWire

	t.Cleanup(func() {
		a.StopMeshSupervisor()
		b.StopMeshSupervisor()
		c.StopMeshSupervisor()
		d.StopMeshSupervisor()
	})

	// Connect A<->C, A<->D, C<->D cleanly, while leaving B disconnected during Epoch 2
	// so B deterministically misses its live Epoch 2 MLSWelcome broadcast.
	connectBoth := func(n1, n2 *Node, t1, t2 *memoryTransport) {
		t1.Connect(t2)
		n1.AddPeer(n2.Address())
		n2.AddPeer(n1.Address())
	}
	connectBoth(a, c, trA, trC)
	connectBoth(a, d, trA, trD)
	connectBoth(c, d, trC, trD)

	// Record invite provenance + KeyPackages on A and serialize admissions (Epochs 2, 3, 4)
	// under admissionMu so we get exact Epochs 2(B), 3(C), 4(D) with zero duplicate adds.
	a.admissionMu.Lock()
	a.mu.Lock()
	chA := a.channelLocked(roomID)
	recordInviteProvenanceLocked(chA, invB, b.ChannelSessionAddress(roomID))
	recordInviteProvenanceLocked(chA, invC, c.ChannelSessionAddress(roomID))
	recordInviteProvenanceLocked(chA, invD, d.ChannelSessionAddress(roomID))
	a.mu.Unlock()

	getKeyPkg := func(n *Node) *KeyPackage {
		n.mu.RLock()
		defer n.mu.RUnlock()
		return n.channelLocked(roomID).myKeyPackage
	}

	if _, err := a.admitMemberToTreeKEMInChannel(roomID, b.ChannelSessionAddress(roomID), getKeyPkg(b)); err != nil {
		a.admissionMu.Unlock()
		t.Fatalf("admit B (ep=2): %v", err)
	}
	// Let the Epoch 2 gossip wave finish across A/C/D while B is still offline so B truly misses it.
	time.Sleep(30 * time.Millisecond)
	if deliverLaterCommitsLive {
		// Connect B after Epoch 2 Welcome was missed, right before Epoch 3 & 4 are broadcast.
		connectBoth(a, b, trA, trB)
		connectBoth(c, b, trC, trB)
		connectBoth(d, b, trD, trB)
	}
	if _, err := a.admitMemberToTreeKEMInChannel(roomID, c.ChannelSessionAddress(roomID), getKeyPkg(c)); err != nil {
		a.admissionMu.Unlock()
		t.Fatalf("admit C (ep=3): %v", err)
	}
	if _, err := a.admitMemberToTreeKEMInChannel(roomID, d.ChannelSessionAddress(roomID), getKeyPkg(d)); err != nil {
		a.admissionMu.Unlock()
		t.Fatalf("admit D (ep=4): %v", err)
	}
	a.admissionMu.Unlock()
	if !deliverLaterCommitsLive {
		// Connect B only after Epochs 2, 3, and 4 were all broadcast live.
		connectBoth(a, b, trA, trB)
		connectBoth(c, b, trC, trB)
		connectBoth(d, b, trD, trB)
	}
	return a, b, c, d, trA, trB, trC, trD
}

func waitForEpochConvergence(t *testing.T, roomID string, leader, n *Node, minEpoch int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		want := leader.ChannelCurrentEpoch(roomID)
		got := n.ChannelCurrentEpoch(roomID)
		if want >= minEpoch && got == want {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("peer %s stuck at epoch %d, want leader epoch %d (>= %d)",
		n.Address()[:8], n.ChannelCurrentEpoch(roomID), leader.ChannelCurrentEpoch(roomID), minEpoch)
}

// TestMLS_MissedWelcomeRecoveredViaExpandingSync deterministically reproduces the CI failure:
// A(ep=4), C(ep=4), D(ep=4) while B missed its live Epoch 2 Welcome and only saw Epochs 3 & 4.
// B must trigger catch-up sync, keep expanding if it queries C or D first (whose commitHistory
// starts at Epoch 3/4 and lacks B's Welcome), fetch Epoch 2 from A, and reach Epoch 4.
func TestMLS_MissedWelcomeRecoveredViaExpandingSync(t *testing.T) {
	a, b, c, d, _, _, _, _ := setupFourPeerMissedWelcomeMesh(t, true)
	roomID := "missed-welcome-room"

	if got := a.ChannelCurrentEpoch(roomID); got < 4 {
		t.Fatalf("expected A epoch >= 4, got %d", got)
	}
	waitForEpochConvergence(t, roomID, a, c, 4, 3*time.Second)
	waitForEpochConvergence(t, roomID, a, d, 4, 3*time.Second)
	waitForEpochConvergence(t, roomID, a, b, 4, 3*time.Second)
}

// TestMLS_MissedAllLiveCommitsRecoveredOnPeerInfo verifies that a peer admitted while offline
// (missing Epochs 2, 3, and 4 completely) recovers its Welcome and reaches A's epoch once peers
// exchange PeerInfoFrame after connecting.
func TestMLS_MissedAllLiveCommitsRecoveredOnPeerInfo(t *testing.T) {
	a, b, c, d, _, _, _, _ := setupFourPeerMissedWelcomeMesh(t, false)
	roomID := "missed-welcome-room"

	if got := a.ChannelCurrentEpoch(roomID); got < 4 {
		t.Fatalf("expected A epoch >= 4, got %d", got)
	}
	waitForEpochConvergence(t, roomID, a, c, 4, 3*time.Second)
	waitForEpochConvergence(t, roomID, a, d, 4, 3*time.Second)

	a.BroadcastPeerInfo()
	b.BroadcastPeerInfo()
	c.BroadcastPeerInfo()
	d.BroadcastPeerInfo()

	waitForEpochConvergence(t, roomID, a, b, 4, 3*time.Second)
}

type trackingWebRTCTransport struct {
	mu           sync.Mutex
	peers        map[string]bool
	pendingOffer map[string]bool
	offerCalls   atomic.Int32
}

func newTrackingWebRTCTransport() *trackingWebRTCTransport {
	return &trackingWebRTCTransport{
		peers:        make(map[string]bool),
		pendingOffer: make(map[string]bool),
	}
}

func (t *trackingWebRTCTransport) Send(addr string, data []byte) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.peers[addr] {
		return errors.New("peer not connected")
	}
	return nil
}

func (t *trackingWebRTCTransport) Broadcast(data []byte) {}

func (t *trackingWebRTCTransport) Peers() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, 0, len(t.peers))
	for p := range t.peers {
		out = append(out, p)
	}
	return out
}

func (t *trackingWebRTCTransport) ClosePeer(addr string) {
	t.mu.Lock()
	delete(t.peers, addr)
	delete(t.pendingOffer, addr)
	t.mu.Unlock()
}

func (t *trackingWebRTCTransport) HasActiveOrPending(addr string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.peers[addr] || t.pendingOffer[addr]
}

func (t *trackingWebRTCTransport) CreateOffer(peerAddr string) (string, error) {
	t.offerCalls.Add(1)
	t.mu.Lock()
	t.pendingOffer[peerAddr] = true
	t.mu.Unlock()
	return "v=0-fake-offer", nil
}

func (t *trackingWebRTCTransport) AcceptOffer(peerAddr, offerSDP string) (string, error) {
	return "v=0-fake-answer", nil
}

func (t *trackingWebRTCTransport) AcceptAnswer(peerAddr, answerSDP string) error { return nil }

// TestNode_ZeroPeerRepairDoesNotPoisonPendingOffers verifies that when a node has 0 live
// transport peers, repairMeshFromPassive / superviseMesh never call CreateOffer (which would
// drop the SDP offer and poison HasActiveOrPending for defaultPendingOfferTTL = 3s).
func TestNode_ZeroPeerRepairDoesNotPoisonPendingOffers(t *testing.T) {
	idA, _ := NewIdentityFromSeed([]byte("zero-peer-poison-seed-peer-0000A"))
	idB, _ := NewIdentityFromSeed([]byte("zero-peer-poison-seed-peer-0000B"))
	idC, _ := NewIdentityFromSeed([]byte("zero-peer-poison-seed-peer-0000C"))

	trC := newTrackingWebRTCTransport()
	nodeC := NewNode(idC, "", RoomKey{}, DefaultConfig(), trC, Hooks{})
	defer nodeC.StopMeshSupervisor()

	// Populate C's passive view with A and B while C has 0 open transport peers.
	nodeC.overlay.AddPassive(PeerDescriptor{SignPub: idA.Address(), EncPub: idA.EncAddress()})
	nodeC.overlay.AddPassive(PeerDescriptor{SignPub: idB.Address(), EncPub: idB.EncAddress()})

	nodeC.repairMeshFromPassive()
	nodeC.superviseMesh()
	time.Sleep(40 * time.Millisecond)

	if calls := trC.offerCalls.Load(); calls != 0 {
		t.Fatalf("expected 0 CreateOffer calls when Transport.Peers() is empty, got %d", calls)
	}
	if trC.HasActiveOrPending(idA.Address()) || trC.HasActiveOrPending(idB.Address()) {
		t.Fatalf("pending offer state poisoned for passive peers despite 0 transport peers")
	}
}

// TestNode_LeaveQuiescesRemovePeerRepair verifies that calling RemovePeer after Leave /
// StopMeshSupervisor does not spawn background repairMeshFromPassive / CreateOffer calls.
func TestNode_LeaveQuiescesRemovePeerRepair(t *testing.T) {
	idA, _ := NewIdentityFromSeed([]byte("leave-quiesce-seed-peer-0000000A"))
	idB, _ := NewIdentityFromSeed([]byte("leave-quiesce-seed-peer-0000000B"))
	idC, _ := NewIdentityFromSeed([]byte("leave-quiesce-seed-peer-0000000C"))

	trC := newTrackingWebRTCTransport()
	trC.peers[idA.Address()] = true
	trC.peers[idB.Address()] = true

	nodeC := NewNode(idC, "", RoomKey{}, DefaultConfig(), trC, Hooks{})
	nodeC.AddPeer(idA.Address())
	nodeC.AddPeer(idB.Address())
	nodeC.overlay.AddPassive(PeerDescriptor{SignPub: idB.Address(), EncPub: idB.EncAddress()})

	// Stop supervisor (as Leave does), then simulate a late async OnClose -> RemovePeer(A).
	nodeC.StopMeshSupervisor()
	trC.ClosePeer(idA.Address())
	nodeC.RemovePeer(idA.Address())

	time.Sleep(50 * time.Millisecond)
	if calls := trC.offerCalls.Load(); calls != 0 {
		t.Fatalf("expected 0 CreateOffer calls from RemovePeer after StopMeshSupervisor, got %d", calls)
	}
}
