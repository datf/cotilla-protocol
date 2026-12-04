package cotilla

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/perfcheck"
)

// TestPerf_MLSPrivateGroup_ThousandsOfMessages verifies a multi-peer MLS private group with
// default RingBufferCapacity=200 handles 2,000 (-short) / 5,000 (full) live messages across:
//   - periodic MLS epoch ratchets,
//   - a mid-stream late joiner (verifying pre-join PFS and post-join delivery),
//   - an offline peer catching up 100% of 150 missed messages via RequestCatchUp,
//   - member eviction (verifying post-eviction PCS lockout),
//   - compact SyncRequest wire payload (<= 24 KB), bounded heap growth, and 0 goroutine leaks.
func TestPerf_MLSPrivateGroup_ThousandsOfMessages(t *testing.T) {
	perfcheck.RegisterLeakCheck(t)
	baseG := perfcheck.CaptureGoroutines()

	totalMsgs := 2000
	if !testing.Short() {
		totalMsgs = 5000
	}
	totalMsgs = perfcheck.EnvInt("COTILLA_PERF_MSGS", totalMsgs)

	const initPeers = 5
	roomID := "perf-mls-thousands"
	roomKey, err := GenerateRoomKey()
	if err != nil {
		t.Fatalf("GenerateRoomKey: %v", err)
	}
	cfg := DefaultConfig() // RingBufferCapacity = 200
	cfg.SyncTimeout = 200 * time.Millisecond

	nodes := make([]*Node, initPeers)
	transports := make([]*memoryTransport, initPeers)
	var rxCounts [initPeers]atomic.Int64

	for i := 0; i < initPeers; i++ {
		idx := i
		id, _ := NewIdentity()
		tr := newMemoryTransport(id.Address())
		nodes[i] = NewNode(id, roomID, roomKey, cfg, tr, Hooks{
			OnMessage: func(env *Envelope, plaintext []byte) {
				rxCounts[idx].Add(1)
			},
		})
		tr.onData = nodes[i].HandleWire
		transports[i] = tr
	}
	var lateNode *Node
	t.Cleanup(func() {
		if lateNode != nil {
			lateNode.StopMeshSupervisor()
		}
		for _, n := range nodes {
			n.StopMeshSupervisor()
		}
		baseG.AssertSettled(t, 4, 3*time.Second)
	})

	if err := nodes[0].InitGenesisEpoch(); err != nil {
		t.Fatalf("InitGenesisEpoch: %v", err)
	}
	for i := 0; i < initPeers; i++ {
		for j := i + 1; j < initPeers; j++ {
			transports[i].Connect(transports[j])
			nodes[i].AddPeer(nodes[j].Address())
			nodes[j].AddPeer(nodes[i].Address())
		}
	}
	for i := 1; i < initPeers; i++ {
		inv, err := nodes[0].CreateChannelInvite(15 * time.Minute)
		if err != nil {
			t.Fatalf("CreateChannelInvite(%d): %v", i, err)
		}
		nodes[i].SetChannelInvite(inv)
		nodes[i].BroadcastPeerInfo()
	}

	waitAllEpoch := func(group []*Node, minEpoch int64, timeout time.Duration) int64 {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			target := group[0].CurrentEpoch()
			if target >= minEpoch {
				synced := true
				for _, n := range group[1:] {
					if n.CurrentEpoch() != target {
						synced = false
						break
					}
				}
				if synced {
					return target
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("MLS group failed to converge to epoch >= %d (leader=%d)", minEpoch, group[0].CurrentEpoch())
		return 0
	}
	waitAllEpoch(nodes, int64(initPeers), 5*time.Second)

	heapBefore := perfcheck.TakeHeapSnapshot()
	start := time.Now()
	ratchetEvery := totalMsgs / 5
	if ratchetEvery < 200 {
		ratchetEvery = 200
	}

	// Peer 4 goes offline for the final 150 messages; peer 5 joins mid-stream at totalMsgs/2.
	const missedCount = 150
	offlineStart := totalMsgs - missedCount
	lateJoinAt := totalMsgs / 2

	var lateRx atomic.Int64
	var lateTr *memoryTransport
	var expectedSent [initPeers]int64
	expectedLateRx := int64(0)

	waitSentDrained := func(activeCount int, includeLate bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			done := true
			var totalSent int64
			for i := 0; i < initPeers; i++ {
				totalSent += expectedSent[i]
			}
			for i := 0; i < activeCount; i++ {
				want := totalSent - expectedSent[i]
				if rxCounts[i].Load() < want {
					done = false
					break
				}
			}
			if done && includeLate && lateRx.Load() < expectedLateRx {
				done = false
			}
			if done {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for message batch to drain")
	}

	const batchSize = 100
	for m := 0; m < totalMsgs; m++ {
		if m == lateJoinAt {
			// Drain in-flight messages before admitting late joiner so PFS boundary is exact.
			waitSentDrained(initPeers, false)
			epochBeforeLate := nodes[0].CurrentEpoch()
			lateID, _ := NewIdentity()
			lateTr = newMemoryTransport(lateID.Address())
			lateNode = NewNode(lateID, roomID, roomKey, cfg, lateTr, Hooks{
				OnMessage: func(env *Envelope, plaintext []byte) {
					lateRx.Add(1)
				},
			})
			lateTr.onData = lateNode.HandleWire
			invLate, err := nodes[0].CreateChannelInvite(15 * time.Minute)
			if err != nil {
				t.Fatalf("CreateChannelInvite(late): %v", err)
			}
			lateNode.SetChannelInvite(invLate)
			for j := 0; j < initPeers; j++ {
				lateTr.Connect(transports[j])
				lateNode.AddPeer(nodes[j].Address())
				nodes[j].AddPeer(lateNode.Address())
			}
			lateNode.BroadcastPeerInfo()
			waitAllEpoch(append(append([]*Node(nil), nodes...), lateNode), epochBeforeLate+1, 5*time.Second)
			if got := lateRx.Load(); got != 0 {
				t.Fatalf("PFS violation: late joiner received %d pre-join messages", got)
			}
		}

		if m == offlineStart {
			// Drain before disconnecting peer 4 so peer 4 has received exactly offlineStart messages.
			waitSentDrained(initPeers, true)
			if got := rxCounts[initPeers-1].Load(); got != int64(offlineStart) {
				t.Fatalf("peer 4 pre-offline count=%d, want %d", got, offlineStart)
			}
			for j := 0; j < initPeers-1; j++ {
				transports[initPeers-1].Disconnect(transports[j])
				nodes[initPeers-1].RemovePeer(nodes[j].Address())
				nodes[j].RemovePeer(nodes[initPeers-1].Address())
			}
			if lateNode != nil {
				transports[initPeers-1].Disconnect(lateTr)
				nodes[initPeers-1].RemovePeer(lateNode.Address())
				lateNode.RemovePeer(nodes[initPeers-1].Address())
			}
		}

		if m > 0 && m%ratchetEvery == 0 && m < offlineStart {
			waitSentDrained(initPeers, lateNode != nil)
			commit, err := nodes[0].RotateEpochKey()
			if err != nil {
				t.Fatalf("RotateEpochKey at msg %d: %v", m, err)
			}
			activeGroup := append([]*Node(nil), nodes...)
			if lateNode != nil {
				activeGroup = append(activeGroup, lateNode)
			}
			waitAllEpoch(activeGroup, commit.EpochID, 5*time.Second)
		}

		senderIdx := m % (initPeers - 1) // Only nodes 0..3 send; node 4 receives all messages.
		if _, err := nodes[senderIdx].SendMessage(fmt.Sprintf("mls-msg-%05d", m)); err != nil {
			t.Fatalf("SendMessage(%d): %v", m, err)
		}
		expectedSent[senderIdx]++
		if lateNode != nil {
			expectedLateRx++
		}
		if (m+1)%batchSize == 0 {
			activeCount := initPeers
			if m >= offlineStart {
				activeCount = initPeers - 1
			}
			waitSentDrained(activeCount, lateNode != nil)
		}
	}

	waitSentDrained(initPeers-1, true)
	elapsed := time.Since(start)

	for i := 0; i < initPeers-1; i++ {
		want := int64(totalMsgs) - expectedSent[i]
		if got := rxCounts[i].Load(); got != want {
			t.Fatalf("active peer %d received %d/%d messages", i, got, want)
		}
		if rbLen := nodes[i].RingBuffer.Len(); rbLen != cfg.RingBufferCapacity {
			t.Fatalf("peer %d RingBuffer.Len()=%d, want %d", i, rbLen, cfg.RingBufferCapacity)
		}
	}
	if got := lateRx.Load(); got != expectedLateRx {
		t.Fatalf("late joiner received %d/%d post-join messages", got, expectedLateRx)
	}

	// Verify SyncRequest wire payload stays compact even after thousands of messages.
	nodes[initPeers-1].mu.RLock()
	syncReq := nodes[initPeers-1].buildSyncRequestLocked(nodes[initPeers-1].ChannelState)
	nodes[initPeers-1].mu.RUnlock()
	reqBytes, err := json.Marshal(syncReq)
	if err != nil {
		t.Fatalf("marshal SyncRequest: %v", err)
	}
	if len(reqBytes) > 24*1024 {
		t.Fatalf("SyncRequest too large after %d msgs: %d bytes (limit 24KB)", totalMsgs, len(reqBytes))
	}

	// Reconnect peer 4 and verify it catches up 100% of all 150 missed messages (exact totalMsgs).
	for j := 0; j < initPeers-1; j++ {
		transports[initPeers-1].Connect(transports[j])
		nodes[initPeers-1].AddPeer(nodes[j].Address())
		nodes[j].AddPeer(nodes[initPeers-1].Address())
	}
	if err := nodes[initPeers-1].RequestCatchUp(); err != nil {
		t.Fatalf("RequestCatchUp: %v", err)
	}
	catchUpDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(catchUpDeadline) {
		if rxCounts[initPeers-1].Load() >= int64(totalMsgs) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := rxCounts[initPeers-1].Load(); got != int64(totalMsgs) {
		t.Fatalf("reconnected peer 4 caught up %d/%d messages (missed %d of %d offline messages)",
			got, totalMsgs, int64(totalMsgs)-got, missedCount)
	}

	// Evict peer 3 and verify PCS: peer 3 cannot decrypt post-eviction traffic or send, while peers 0,1,2,4,5 continue.
	evictCommit, err := nodes[0].EvictPeer(nodes[3].Address(), "perf-pcs-check")
	if err != nil {
		t.Fatalf("EvictPeer(3): %v", err)
	}
	survivors := []*Node{nodes[0], nodes[1], nodes[2], nodes[4], lateNode}
	waitAllEpoch(survivors, evictCommit.EpochID, 5*time.Second)

	peer3Before := rxCounts[3].Load()
	peer4Before := rxCounts[4].Load()
	lateBefore := lateRx.Load()
	if _, err := nodes[0].SendMessage("post-eviction-pcs-secret"); err != nil {
		t.Fatalf("post-eviction SendMessage: %v", err)
	}
	pcsDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(pcsDeadline) {
		if rxCounts[4].Load() > peer4Before && lateRx.Load() > lateBefore {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if rxCounts[4].Load() == peer4Before || lateRx.Load() == lateBefore {
		t.Fatalf("surviving peers failed to receive post-eviction message")
	}
	if rxCounts[3].Load() != peer3Before {
		t.Fatalf("PCS violation: evicted peer 3 decrypted post-eviction message")
	}

	heapAfter := perfcheck.TakeHeapSnapshot()
	perfcheck.AssertHeapGrowthBounded(t, heapBefore, heapAfter, 32*1024, "MLS thousands-of-messages")
	t.Logf("MLS %d msgs across %d+1 peers in %v (%.0f msg/s) | RingBuffer=%d | SyncReq=%d B | Heap: %d KB -> %d KB",
		totalMsgs, initPeers, elapsed, float64(totalMsgs)/elapsed.Seconds(),
		cfg.RingBufferCapacity, len(reqBytes), heapBefore.HeapAllocKB, heapAfter.HeapAllocKB)
}

// TestPerf_HyParView_NoIslandsAndSignalingReconnect exercises the REAL Node.StartMeshSupervisor,
// HyParView shuffle, RemovePeer->repairMeshFromPassive, PortWebRTCSignal offer/answer handshakes,
// and OnAnchorDeficit->signaling reconnect over memoryWebRTCTransport (zero duplicated repair logic).
func TestPerf_HyParView_NoIslandsAndSignalingReconnect(t *testing.T) {
	perfcheck.RegisterLeakCheck(t)
	baseG := perfcheck.CaptureGoroutines()

	nodeCount := 24
	if !testing.Short() {
		nodeCount = 80
	}
	nodeCount = perfcheck.EnvInt("COTILLA_PERF_ISLAND_NODES", nodeCount)

	cfg := DefaultConfig()
	cfg.MaxPeers = 12
	cfg.MinActivePeers = 6
	cfg.PassiveViewSize = 30
	cfg.ShuffleInterval = 600 * time.Millisecond
	cfg.ShuffleTTL = 3
	cfg.ShuffleFanout = 2
	cfg.BroadcastHopTimeout = 1 * time.Second
	cfg.PrivateGroupTTL = 6

	bus := newMemoryWebRTCBus()
	roomID := "hyparview-island-test"
	roomKey, _ := GenerateRoomKey()

	// Simulated signaling gateway node speaking the real Cotilla packet protocol
	// (PortRootIntro on open + PortPeerRequest -> PortPeerResponse via Node.HandleWire).
	sigID, _ := NewIdentity()
	sigTr := bus.newTransport(sigID.Address())
	sigNode := NewNode(sigID, "", RoomKey{}, cfg, sigTr, Hooks{})
	sigTr.onData = sigNode.HandleWire
	sigTr.onClose = func(peer string) { sigNode.Overlay().RemoveActive(peer, false) }

	sendRootIntro := func(peer string) {
		sigNode.AddPeer(peer)
		var anchors []string
		for _, p := range sigTr.Peers() {
			if p != peer {
				anchors = append(anchors, p)
			}
		}
		if len(anchors) > 5 {
			anchors = anchors[:5]
		}
		descs := make([]PeerDescriptor, 0, len(anchors))
		for _, a := range anchors {
			descs = append(descs, PeerDescriptor{SignPub: a, EncPub: sigNode.Overlay().EncKey(a)})
		}
		intro := RootIntroFrame{AnchorPeers: anchors, Anchors: descs, Fallback: len(anchors) == 0, IsAnchor: len(anchors) < 4}
		if pkt, err := NewPlainPacket(sigID, peer, PortRootIntro, 1, intro); err == nil {
			if raw, err := MarshalPacket(pkt); err == nil {
				_ = sigTr.Send(peer, raw)
			}
		}
	}

	nodes := make([]*Node, nodeCount)
	transports := make([]*memoryWebRTCTransport, nodeCount)
	var reconnectCount atomic.Int64
	var probeReceived atomic.Int64
	var sameClusterRx atomic.Int64
	half := nodeCount / 2

	supCtx, supCancel := context.WithCancel(context.Background())

	for i := 0; i < nodeCount; i++ {
		idx := i
		id, _ := NewIdentity()
		tr := bus.newTransport(id.Address())
		var n *Node
		var dialMu sync.Mutex
		n = NewNode(id, roomID, roomKey, cfg, tr, Hooks{
			OnMessage: func(env *Envelope, pt []byte) {
				if idx >= half {
					probeReceived.Add(1)
				} else {
					sameClusterRx.Add(1)
				}
			},
			OnAnchorDeficit: func(anchors, active int) {
				if active != 0 || n == nil || supCtx.Err() != nil {
					return
				}
				dialMu.Lock()
				alreadyGW := tr.HasActiveOrPending(sigID.Address())
				if !alreadyGW {
					reconnectCount.Add(1)
					tr.ConnectDirect(sigTr)
					n.AddGatewayPeer(sigID.Address())
					n.AddPeer(sigID.Address())
					sendRootIntro(n.Address())
				}
				dialMu.Unlock()
				n.QueryPeers()
			},
		})
		tr.onData = n.HandleWire
		tr.onOpen = func(peer string) { n.AddPeer(peer) }
		tr.onClose = func(peer string) { n.RemovePeer(peer) }
		nodes[i] = n
		transports[i] = tr
	}

	t.Cleanup(func() {
		supCancel()
		sigNode.StopMeshSupervisor()
		sigTr.Close()
		for i, n := range nodes {
			if n != nil {
				n.StopMeshSupervisor()
				transports[i].Close()
			}
		}
		baseG.AssertSettled(t, 6, 3*time.Second)
	})

	connectPair := func(a, b int) {
		transports[a].ConnectDirect(transports[b])
		nodes[a].AddPeer(nodes[b].Address())
		nodes[b].AddPeer(nodes[a].Address())
	}

	// Seed two separate clusters (0..half-1 and half..nodeCount-1) bridged only by nodes 0,1 <-> half,half+1.
	for c := 0; c < 2; c++ {
		lo, hi := 0, half
		if c == 1 {
			lo, hi = half, nodeCount
		}
		for i := lo; i < hi; i++ {
			for k := 1; k <= 4; k++ {
				j := lo + (i-lo+k)%(hi-lo)
				if i != j {
					connectPair(i, j)
				}
			}
		}
	}
	connectPair(0, half)
	connectPair(1, half+1)

	// Connect two healthy anchors (one per cluster) to the signaling gateway.
	for _, anchorIdx := range []int{2, half + 2} {
		transports[anchorIdx].ConnectDirect(sigTr)
		nodes[anchorIdx].AddGatewayPeer(sigID.Address())
		nodes[anchorIdx].AddPeer(sigID.Address())
		sendRootIntro(nodes[anchorIdx].Address())
	}

	// Start the REAL library mesh supervisor on all nodes to run HyParView shuffles.
	for _, n := range nodes {
		n.StartMeshSupervisor(supCtx, 600*time.Millisecond)
	}
	// Let HyParView shuffles populate passive views across both clusters.
	time.Sleep(600 * time.Millisecond)

	// Kill the bridge nodes (0, 1, half, half+1) and ~40% of remaining nodes (preserving node 5 and anchors 2, half+2).
	killed := map[int]bool{0: true, 1: true, half: true, half + 1: true}
	for i := 6; i < nodeCount; i += 3 {
		if i == half+2 {
			continue
		}
		if len(killed) >= (nodeCount*40)/100 {
			break
		}
		killed[i] = true
	}
	for idx := range killed {
		nodes[idx].StopMeshSupervisor()
		transports[idx].Close()
	}

	// Completely sever node 5 (even in fallbackMode=true) and clear its passive view
	// BEFORE closing its links so RemovePeer cannot immediately re-dial via remaining links.
	// Also clear in-flight pending offers/answers and passive entries referencing node 5 on
	// surviving peers so an in-flight handshake cannot resurrect a link before OnAnchorDeficit fires.
	nodes[5].SetFallbackMode(true)
	node5Addr := nodes[5].Address()
	for pass := 0; pass < 2; pass++ {
		for _, desc := range nodes[5].overlay.PassivePeers() {
			nodes[5].overlay.RemovePassive(desc.SignPub)
		}
		for i, n := range nodes {
			if i == 5 || killed[i] {
				continue
			}
			n.overlay.RemovePassive(node5Addr)
			transports[i].ClosePeer(node5Addr)
		}
		node5Peers := transports[5].Peers()
		transports[5].ClearPending()
		for _, p := range node5Peers {
			transports[5].ClosePeer(p)
		}
		transports[5].ClearPending()
		for _, p := range nodes[5].overlay.ActivePeers() {
			nodes[5].RemovePeer(p)
		}
		for {
			select {
			case <-transports[5].inbox:
			default:
				goto drained
			}
		}
	drained:
		if pass == 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}

	// Wait for the real supervisors + HyParView + PortWebRTCSignal to heal into 1 connected P2P component
	// (excluding the signaling gateway so the P2P mesh itself must be 1 connected component).
	sigAddr := sigID.Address()
	aliveAddrs := make(map[string]bool, nodeCount-len(killed))
	for i, n := range nodes {
		if !killed[i] {
			aliveAddrs[n.Address()] = true
		}
	}
	nonGWPeers := func(n *Node) []string {
		raw := n.overlay.ActivePeers()
		out := make([]string, 0, len(raw))
		for _, p := range raw {
			if p != sigAddr && aliveAddrs[p] {
				out = append(out, p)
			}
		}
		return out
	}

	repairDeadline := time.Now().Add(12 * time.Second)
	var metrics perfcheck.GraphMetrics
	for time.Now().Before(repairDeadline) {
		adj := make(map[string][]string, len(aliveAddrs))
		for i, n := range nodes {
			if killed[i] {
				continue
			}
			adj[n.Address()] = nonGWPeers(n)
		}
		metrics = perfcheck.AnalyzeGraph(adj)
		if metrics.Components == 1 && reconnectCount.Load() > 0 && len(nonGWPeers(nodes[5])) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if metrics.Components != 1 {
		t.Fatalf("HyParView formed %d P2P islands after 40%% churn (giant=%d/%d, isolated=%d)",
			metrics.Components, metrics.GiantSize, metrics.Nodes, metrics.IsolatedNodes)
	}
	if reconnectCount.Load() == 0 || len(nonGWPeers(nodes[5])) == 0 {
		t.Fatalf("isolated node 5 failed to reconnect via signaling (reconnects=%d, p2pActive=%d)",
			reconnectCount.Load(), len(nonGWPeers(nodes[5])))
	}

	// Stop background shuffle/discovery ticks now that the mesh has healed, let in-flight
	// discovery traffic drain so transport inboxes aren't saturated, then prove end-to-end
	// encrypted reachability from reconnected node 5 into the opposite cluster.
	supCancel()
	for i, n := range nodes {
		if !killed[i] {
			n.broadcaster.CancelAll()
		}
	}
	drainDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(drainDeadline) {
		maxQ := 0
		for i, tr := range transports {
			if !killed[i] && len(tr.inbox) > maxQ {
				maxQ = len(tr.inbox)
			}
		}
		if maxQ <= 64 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	probeDeadline := time.Now().Add(6 * time.Second)
	for attempt := 0; attempt < 8 && time.Now().Before(probeDeadline) && probeReceived.Load() == 0; attempt++ {
		if _, err := nodes[5].SendMessage(fmt.Sprintf("post-churn-cross-cluster-probe-%d", attempt)); err != nil {
			t.Fatalf("node 5 SendMessage: %v", err)
		}
		waitUntil := time.Now().Add(250 * time.Millisecond)
		for time.Now().Before(waitUntil) && time.Now().Before(probeDeadline) && probeReceived.Load() == 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
	for time.Now().Before(probeDeadline) && probeReceived.Load() == 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if probeReceived.Load() == 0 {
		maxInbox := 0
		for i, tr := range transports {
			if !killed[i] && len(tr.inbox) > maxInbox {
				maxInbox = len(tr.inbox)
			}
		}
		t.Fatalf("post-churn encrypted message from reconnected node 5 did not reach opposite cluster (sameClusterRx=%d p2pPeers=%d trPeers=%d diam=%d avgDeg=%.2f maxInbox=%d)",
			sameClusterRx.Load(), len(nonGWPeers(nodes[5])), len(transports[5].Peers()), metrics.Diameter, metrics.AvgDegree, maxInbox)
	}

	t.Logf("HyParView Post-Churn Graph: nodes=%d edges=%d components=%d diameter=%d avgPath=%.2f avgDeg=%.2f reconnects=%d crossClusterRx=%d",
		metrics.Nodes, metrics.Edges, metrics.Components, metrics.Diameter, metrics.AvgPathLen, metrics.AvgDegree, reconnectCount.Load(), probeReceived.Load())
}

// TestPerf_MaxHopsAndScaleCapacity verifies:
//   - Part A: Real Node.SendMessage enforces PrivateGroupTTL (3 hops) and PublicGroupTTL (6 hops),
//     plus maxGossipTTL across a 12-hop chain.
//   - Part B: Mesh capacity ladder measuring KB/node, delivery %, and p95 latency with enforced bounds.
func TestPerf_MaxHopsAndScaleCapacity(t *testing.T) {
	perfcheck.RegisterLeakCheck(t)

	// Part A: Hop-limit characterization on a 12-hop linear chain (0 - 1 - 2 - ... - 11).
	const chainLen = 12
	privRoomID := "hop-limit-private"
	pubRoomID := "hop-limit-public"
	privKey, _ := GenerateRoomKey()
	pubKey, _ := GenerateRoomKey()
	chainCfg := DefaultConfig()
	chainCfg.GossipFanout = 2

	chainNodes := make([]*Node, chainLen)
	chainTr := make([]*memoryTransport, chainLen)
	var hopSeen [chainLen]atomic.Int64
	for i := 0; i < chainLen; i++ {
		idx := i
		id, _ := NewIdentity()
		tr := newMemoryTransport(id.Address())
		chainNodes[i] = NewNode(id, privRoomID, privKey, chainCfg, tr, Hooks{
			OnMessage: func(env *Envelope, plaintext []byte) {
				hopSeen[idx].Add(1)
			},
		})
		tr.onData = chainNodes[i].HandleWire
		chainTr[i] = tr
		if i > 0 {
			tr.Connect(chainTr[i-1])
			chainNodes[i].AddPeer(chainNodes[i-1].Address())
			chainNodes[i-1].AddPeer(chainNodes[i].Address())
		}
	}

	measureReach := func(wantHop int, sendFn func()) int {
		for i := range hopSeen {
			hopSeen[i].Store(0)
		}
		sendFn()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if hopSeen[wantHop].Load() > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		// Give one extra hop window to confirm packets did NOT overshoot wantHop.
		time.Sleep(60 * time.Millisecond)
		maxHop := 0
		for i := 1; i < chainLen; i++ {
			if hopSeen[i].Load() > 0 {
				maxHop = i
			}
		}
		return maxHop
	}

	maxPrivate := measureReach(chainCfg.PrivateGroupTTL, func() {
		if _, err := chainNodes[0].SendChannelMessage(privRoomID, "private-ttl-probe"); err != nil {
			t.Fatalf("SendChannelMessage(private): %v", err)
		}
	})
	// Join public channel AFTER the private-TTL probe so JoinPublicChannel's BroadcastPeerInfo
	// does not trigger private-channel catch-up sync across hop 3 -> hop 4.
	for i := 0; i < chainLen; i++ {
		if err := chainNodes[i].JoinPublicChannel(pubRoomID, pubKey); err != nil {
			t.Fatalf("JoinPublicChannel(%d): %v", i, err)
		}
	}
	// Cancel JoinPublicChannel's expanding-ring group discovery and let initial BroadcastPeerInfo
	// settle so handleGroupDiscover -> BroadcastPeerInfo cannot trigger catch-up sync across hop 6 -> 7.
	for _, n := range chainNodes {
		n.broadcaster.CancelAll()
	}
	time.Sleep(50 * time.Millisecond)
	maxPublic := measureReach(chainCfg.PublicGroupTTL, func() {
		if _, err := chainNodes[0].SendChannelMessage(pubRoomID, "public-ttl-probe"); err != nil {
			t.Fatalf("SendChannelMessage(public): %v", err)
		}
	})
	maxCap := measureReach(chainLen-1, func() {
		plain, _ := json.Marshal(ChatPayload{Type: "chat", Text: "max-ttl-probe"})
		env, _ := NewEnvelope(chainNodes[0].ID, privRoomID, privKey, plain)
		pkt, _ := NewGroupPacket(chainNodes[0].ID, BroadcastAddr, chainNodes[0].ChannelHash, 0, privKey, PortChat, maxGossipTTL, env)
		chainNodes[0].broadcastPacketWithFanout(pkt, 2)
	})

	for _, n := range chainNodes {
		n.StopMeshSupervisor()
	}
	if maxPrivate != chainCfg.PrivateGroupTTL || maxPublic != chainCfg.PublicGroupTTL || maxCap != chainLen-1 {
		t.Fatalf("unexpected hop reach: private=%d (want %d), public=%d (want %d), max=%d (want %d)",
			maxPrivate, chainCfg.PrivateGroupTTL, maxPublic, chainCfg.PublicGroupTTL, maxCap, chainLen-1)
	}
	t.Logf("Max Hops Verified via SendChannelMessage: PrivateGroupTTL(%d)=%d hops | PublicGroupTTL(%d)=%d hops | MaxGossipTTL(%d)=%d/%d chain hops",
		chainCfg.PrivateGroupTTL, maxPrivate, chainCfg.PublicGroupTTL, maxPublic, maxGossipTTL, maxCap, chainLen-1)

	// Part B: Client capacity ladder (KB/node, delivery %, p95 broadcast latency).
	tiers := []int{20, 50, 100}
	if !testing.Short() {
		tiers = []int{50, 150, 300}
		if envN := perfcheck.EnvInt("COTILLA_PERF_NODES", 0); envN > 0 {
			tiers = append(tiers, envN)
		}
	}

	for _, nPeers := range tiers {
		t.Run(fmt.Sprintf("Mesh_%d_Nodes", nPeers), func(t *testing.T) {
			baseG := perfcheck.CaptureGoroutines()
			heapStart := perfcheck.TakeHeapSnapshot()

			cfg := DefaultConfig()
			cfg.GossipFanout = 7
			cfg.PrivateGroupTTL = 6
			// Expander graph below has diameter <= 5 at 300 nodes; use 6-hop group TTL without triggering
			// 300 concurrent PortGroupDiscover expanding-ring floods during topology setup.
			roomKey, _ := GenerateRoomKey()
			roomID := fmt.Sprintf("scale-public-%d", nPeers)

			mNodes := make([]*Node, nPeers)
			mTr := make([]*memoryTransport, nPeers)
			var rxMu sync.Mutex
			rxTimes := make(map[int]time.Duration, nPeers)
			var sendStart atomic.Int64 // unix nanos, race-free

			for i := 0; i < nPeers; i++ {
				idx := i
				id, _ := NewIdentity()
				tr := newMemoryTransport(id.Address())
				mNodes[i] = NewNode(id, roomID, roomKey, cfg, tr, Hooks{
					OnMessage: func(env *Envelope, plaintext []byte) {
						d := time.Duration(time.Now().UnixNano() - sendStart.Load())
						rxMu.Lock()
						if _, ok := rxTimes[idx]; !ok {
							rxTimes[idx] = d
						}
						rxMu.Unlock()
					},
				})
				tr.onData = mNodes[i].HandleWire
				mTr[i] = tr
			}

			// Connect degree-8 expander-like ring + chords so graph diameter stays <= 5 at 300+ nodes.
			for i := 0; i < nPeers; i++ {
				for _, step := range []int{1, 2, nPeers/4 + 1, (nPeers/3 + i*7) % nPeers} {
					j := (i + step) % nPeers
					if i != j {
						mTr[i].Connect(mTr[j])
						mNodes[i].AddPeer(mNodes[j].Address())
						mNodes[j].AddPeer(mNodes[i].Address())
					}
				}
			}

			heapWithNodes := perfcheck.TakeHeapSnapshot()
			kbPerNode := float64(int64(heapWithNodes.HeapAllocKB)-int64(heapStart.HeapAllocKB)) / float64(nPeers)

			sendStart.Store(time.Now().UnixNano())
			if _, err := mNodes[0].SendChannelMessage(roomID, "scale-probe"); err != nil {
				t.Fatalf("SendChannelMessage: %v", err)
			}
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				rxMu.Lock()
				got := len(rxTimes)
				rxMu.Unlock()
				if got >= nPeers-1 {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}

			rxMu.Lock()
			latencies := make([]time.Duration, 0, len(rxTimes))
			for _, d := range rxTimes {
				latencies = append(latencies, d)
			}
			rxMu.Unlock()
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			var p95 time.Duration
			if len(latencies) > 0 {
				p95 = latencies[(len(latencies)*95)/100]
			}
			deliveryPct := 100.0 * float64(len(latencies)) / float64(nPeers-1)

			for _, n := range mNodes {
				n.StopMeshSupervisor()
			}
			baseG.AssertSettled(t, 4, 3*time.Second)

			if deliveryPct < 98.0 {
				t.Fatalf("delivery=%.1f%% (< 98%%) at %d nodes", deliveryPct, nPeers)
			}
			if kbPerNode > 128.0 {
				t.Fatalf("memory per node %.1f KB/node exceeded 128 KB/node budget at %d nodes", kbPerNode, nPeers)
			}
			t.Logf("Capacity %d nodes: %.1f KB/node | delivery=%.1f%% (%d/%d) | p95=%v",
				nPeers, kbPerNode, deliveryPct, len(latencies), nPeers-1, p95)
		})
	}
}

func BenchmarkPacketSignVerify(b *testing.B) {
	id, _ := NewIdentity()
	rk, _ := GenerateRoomKey()
	chHash := ComputeChannelHash("bench-room", rk)
	body := ChatPayload{Type: "chat", Text: "benchmark payload"}
	pkt, _ := NewGroupPacket(id, BroadcastAddr, chHash, 1, rk, PortChat, 3, body)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		SignPacket(id, pkt)
		if err := VerifyPacket(pkt, maxGossipTTL, 5*time.Minute); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGroupEncryptDecrypt(b *testing.B) {
	id, _ := NewIdentity()
	rk, _ := GenerateRoomKey()
	chHash := ComputeChannelHash("bench-room", rk)
	body := ChatPayload{Type: "chat", Text: "benchmark encrypted group payload"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pkt, err := NewGroupPacket(id, BroadcastAddr, chHash, 1, rk, PortChat, 3, body)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := OpenGroupPacket(rk, pkt); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRingBufferPush(b *testing.B) {
	id, _ := NewIdentity()
	rk, _ := GenerateRoomKey()
	rb := NewRingBuffer(200, 15*time.Minute)
	envs := make([]*Envelope, 256)
	for i := range envs {
		envs[i], _ = NewEnvelope(id, "bench", rk, []byte(`{"type":"chat","text":"hello"}`))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rb.Push(envs[i&255])
	}
}

func BenchmarkMLSAddAndUpdateCommit(b *testing.B) {
	id0, _ := NewIdentity()
	grp, _ := NewMLSGroup("bench-mls", id0)
	id1, _ := NewIdentity()
	kp1, _ := NewKeyPackage(id1)
	_, _, _ = grp.CreateAddCommit(kp1)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := grp.CreateUpdateCommit(); err != nil {
			b.Fatal(err)
		}
	}
}
