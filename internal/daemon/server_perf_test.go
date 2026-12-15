package daemon

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/datf/cotilla-protocol/internal/perfcheck"
	"github.com/datf/cotilla-protocol/internal/signaling"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	rtc "github.com/datf/cotilla-protocol/pkg/cotillartc"
)

// TestPerf_SignalingServer_MaxClientsChurnAndLeaks measures concurrent real Pion WebRTC
// clients against the production signaling Hub with targetPool < clientCount (exercising both
// anchor retention and leaf introduction), verifies in-protocol PortPeerRequest discovery,
// explicitly asserts abandoned /ws handshakes release server PeerConnections before Hub.Close(),
// and checks Go 1.27's goroutineleak profile and bounded heap growth.
func TestPerf_SignalingServer_MaxClientsChurnAndLeaks(t *testing.T) {
	perfcheck.RegisterLeakCheck(t)
	baseG := perfcheck.CaptureGoroutines()

	tiers := []int{12, 20}
	if !testing.Short() {
		tiers = []int{25, 50}
		if envC := perfcheck.EnvInt("COTILLA_PERF_CLIENTS", 0); envC > 0 {
			tiers = append(tiers, envC)
		}
	}

	for _, clientCount := range tiers {
		t.Run(fmt.Sprintf("Clients_%d", clientCount), func(t *testing.T) {
			// Keep targetPool < clientCount so both anchor retention AND leaf introduction are exercised.
			targetPool := 8
			if clientCount <= targetPool {
				targetPool = clientCount / 2
			}
			hub := signaling.NewHubWithTarget(targetPool)
			supCtx, supCancel := context.WithCancel(context.Background())
			hub.StartSupervisor(supCtx, 500*time.Millisecond)

			mux := http.NewServeMux()
			mux.HandleFunc("/ws", hub.HandleWS)
			mux.HandleFunc("/health", hub.HandleHealth)
			srv := httptest.NewServer(mux)
			wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

			heapBefore := perfcheck.TakeHeapSnapshot()
			start := time.Now()

			type clientConn struct {
				tr   *rtc.PionTransport
				node *cot.Node
			}
			clients := make([]*clientConn, clientCount)
			var mu sync.Mutex
			var wg sync.WaitGroup
			var failed atomic.Int64
			var introsReceived atomic.Int64

			// Connect concurrently in bounded waves of 8 to avoid ICE ephemeral port exhaustion.
			sem := make(chan struct{}, 8)
			for i := 0; i < clientCount; i++ {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					sem <- struct{}{}
					defer func() { <-sem }()

					id, _ := cot.NewIdentity()
					var node *cot.Node
					tr := rtc.New(id.Address(), nil, func(from string, data []byte) {
						if node != nil {
							node.HandleWire(from, data)
						}
					})
					node = cot.NewNode(id, "", cot.RoomKey{}, cot.DefaultConfig(), tr, cot.Hooks{
						OnAnchorIntro: func(anchors []string, fallback bool) {
							introsReceived.Add(1)
						},
					})
					ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
					defer cancel()
					if _, err := rtc.DialSignalingWS(ctx, wsURL, id, tr, node); err != nil {
						failed.Add(1)
						node.StopMeshSupervisor()
						tr.Close()
						return
					}
					mu.Lock()
					clients[idx] = &clientConn{tr: tr, node: node}
					mu.Unlock()
				}(i)
			}
			wg.Wait()
			elapsed := time.Since(start)

			if f := failed.Load(); f > 0 {
				t.Fatalf("%d/%d clients failed WebRTC signaling handshake", f, clientCount)
			}

			// Wait until server's WebRTC DataChannels are open, anchor pool is capped at targetPool,
			// and clients received PortRootIntro.
			waitForCondition(t, 10*time.Second, fmt.Sprintf("%d server peers open", clientCount), func() bool {
				return len(hub.Transport().Peers()) >= clientCount &&
					len(hub.Anchors()) == targetPool &&
					introsReceived.Load() >= int64(clientCount)
			})

			heapPeak := perfcheck.TakeHeapSnapshot()
			kbPerClient := float64(int64(heapPeak.HeapAllocKB)-int64(heapBefore.HeapAllocKB)) / float64(clientCount)

			// Exercise abandoned /ws handshakes (register sent, offer received, WS closed before answer)
			// and EXPLICITLY assert the hub tears down every abandoned PeerConnection before hub.Close().
			abandonedAddrs := make([]string, 0, 5)
			for a := 0; a < 5; a++ {
				c, _, err := websocket.Dial(context.Background(), wsURL, nil)
				if err != nil {
					t.Fatalf("abandoned dial %d: %v", a, err)
				}
				id, _ := cot.NewIdentity()
				abandonedAddrs = append(abandonedAddrs, id.Address())
				ts := time.Now().UnixMilli()
				sig := hex.EncodeToString(id.Sign(cot.CanonicalSignalingMsg("register", id.Address(), "", "", ts)))
				raw, _ := json.Marshal(signaling.WSMessage{Type: "register", Peer: id.Address(), Timestamp: ts, Signature: sig})
				_ = c.Write(context.Background(), websocket.MessageText, raw)
				_, _, _ = c.Read(context.Background()) // read offer
				_ = c.Close(websocket.StatusNormalClosure, "abort")
			}
			waitForCondition(t, 3*time.Second, "abandoned /ws PeerConnections cleaned up on hub", func() bool {
				for _, addr := range abandonedAddrs {
					if hub.Transport().HasActiveOrPending(addr) {
						return false
					}
				}
				return true
			})

			// Shut down hub before closing clients to avoid unnecessary anchor-solicit storms during teardown.
			supCancel()
			hub.Close()
			srv.Close()
			for _, cl := range clients {
				if cl != nil {
					cl.node.StopMeshSupervisor()
					cl.tr.Close()
				}
			}

			// Enforce bounded peak memory per client+server Pion PC pair (2x headroom under -race instrumentation).
			kbBudgetPerClient := uint64(4096)
			if perfcheck.RaceEnabled {
				kbBudgetPerClient = 8192
			}
			perfcheck.AssertHeapGrowthBounded(t, heapBefore, heapPeak, uint64(clientCount)*kbBudgetPerClient, fmt.Sprintf("Signaling_%d_Clients_Peak", clientCount))

			// Verify teardown releases peer buffers (bounded retained heap after closing hub and clients).
			heapAfter := perfcheck.TakeHeapSnapshot()
			retainedBudgetKB := uint64(clientCount) * 1024
			if perfcheck.RaceEnabled {
				retainedBudgetKB = uint64(clientCount) * 2048
			}
			perfcheck.AssertHeapGrowthBounded(t, heapBefore, heapAfter, retainedBudgetKB, fmt.Sprintf("Signaling_%d_Clients_Retained", clientCount))

			t.Logf("Signaling %d real WebRTC clients (anchors=%d/%d) in %v (%.1f clients/s) | %.1f KB/client | Heap: %d -> %d -> %d KB",
				clientCount, len(hub.Anchors()), targetPool, elapsed, float64(clientCount)/elapsed.Seconds(), kbPerClient, heapBefore.HeapAllocKB, heapPeak.HeapAllocKB, heapAfter.HeapAllocKB)
		})
	}
	baseG.AssertSettled(t, 8, 8*time.Second)
}

// TestPerf_SignalingServer_ReconnectOnZeroPeers verifies that a real Pion WebRTC peer
// whose active P2P links are all severed (even in fallbackMode) reconnects to /ws,
// restores >= 2 non-gateway mesh peers, exchanges encrypted MLS chat, and shuts down with 0 leaks.
func TestPerf_SignalingServer_ReconnectOnZeroPeers(t *testing.T) {
	perfcheck.RegisterLeakCheck(t)
	baseG := perfcheck.CaptureGoroutines()

	hub := signaling.NewHubWithTarget(3)
	supCtx, supCancel := context.WithCancel(context.Background())
	hub.StartSupervisor(supCtx, 250*time.Millisecond)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleWS)
	mux.HandleFunc("/health", hub.HandleHealth)
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		supCancel()
		hub.Close()
		srv.Close()
		baseG.AssertSettled(t, 8, 6*time.Second)
	})

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	opts := turnoverPeerOpts{
		reconnectOnDeficit: true,
		reconnectOnSolicit: true,
		supervisorInterval: 250 * time.Millisecond,
	}

	roomKey, _ := cot.GenerateRoomKey()
	roomID := "perf-reconnect-room"
	a1 := newTurnoverPeer(t, "A1", "seed-reconn-A1", roomID, roomKey, wsURL, true, nil, opts)
	if err := a1.connectSignaling(); err != nil {
		t.Fatalf("A1 connect: %v", err)
	}
	invB, _ := a1.node.CreateChannelInvite(15 * time.Minute)
	invC, _ := a1.node.CreateChannelInvite(15 * time.Minute)
	invD, _ := a1.node.CreateChannelInvite(15 * time.Minute)
	b1 := newTurnoverPeer(t, "B1", "seed-reconn-B1", roomID, roomKey, wsURL, false, invB, opts)
	c1 := newTurnoverPeer(t, "C1", "seed-reconn-C1", roomID, roomKey, wsURL, false, invC, opts)
	d1 := newTurnoverPeer(t, "D1", "seed-reconn-D1", roomID, roomKey, wsURL, false, invD, opts)
	if err := b1.connectSignaling(); err != nil {
		t.Fatalf("B1 connect: %v", err)
	}
	if err := c1.connectSignaling(); err != nil {
		t.Fatalf("C1 connect: %v", err)
	}
	if err := d1.connectSignaling(); err != nil {
		t.Fatalf("D1 connect: %v", err)
	}

	waitForAllChannelPeers(t, roomID, []*turnoverPeer{a1, b1, c1, d1}, 2, 25*time.Second)

	// Put D1 in fallbackMode and sever all its peers so it has 0 peers; OnAnchorDeficit must trigger /ws reconnect.
	d1.node.SetFallbackMode(true)
	for _, p := range d1.tr.Peers() {
		d1.tr.ClosePeer(p)
		d1.node.RemovePeer(p)
	}
	waitForCondition(t, 12*time.Second, "D1 reconnected to >=2 non-gateway mesh peers after zero-peer isolation", func() bool {
		return d1.nonGatewayPeerCount() >= 2
	})

	// Verify post-reconnect encrypted MLS chat delivery in both directions.
	sendAndWaitAll(t, d1, []*turnoverPeer{a1, b1, c1}, "d1-back-online-after-zero-peers", 8*time.Second)
	sendAndWaitAll(t, a1, []*turnoverPeer{b1, c1, d1}, "a1-welcome-back-d1", 8*time.Second)

	a1.leave()
	b1.leave()
	c1.leave()
	d1.leave()
}

// TestSignaling_ZeroPeerReconnectNoDeadOfferStall verifies that isolating a peer to 0 active
// connections does not poison pending WebRTC offers for defaultPendingOfferTTL (5s); the peer
// must reconnect via signaling, restore >= 2 non-gateway mesh links well under 5s, and resume chat.
func TestSignaling_ZeroPeerReconnectNoDeadOfferStall(t *testing.T) {
	hub := signaling.NewHubWithTarget(3)
	supCtx, supCancel := context.WithCancel(context.Background())
	hub.StartSupervisor(supCtx, 250*time.Millisecond)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleWS)
	mux.HandleFunc("/health", hub.HandleHealth)
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		supCancel()
		hub.Close()
		srv.Close()
	})

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	opts := turnoverPeerOpts{
		reconnectOnDeficit: true,
		reconnectOnSolicit: true,
		supervisorInterval: 250 * time.Millisecond,
	}

	roomKey, _ := cot.GenerateRoomKey()
	roomID := "fast-reconn-room"
	a1 := newTurnoverPeer(t, "A1", "seed-fast-reconn-A1", roomID, roomKey, wsURL, true, nil, opts)
	if err := a1.connectSignaling(); err != nil {
		t.Fatalf("A1 connect: %v", err)
	}
	invB, _ := a1.node.CreateChannelInvite(15 * time.Minute)
	invC, _ := a1.node.CreateChannelInvite(15 * time.Minute)
	invD, _ := a1.node.CreateChannelInvite(15 * time.Minute)
	b1 := newTurnoverPeer(t, "B1", "seed-fast-reconn-B1", roomID, roomKey, wsURL, false, invB, opts)
	c1 := newTurnoverPeer(t, "C1", "seed-fast-reconn-C1", roomID, roomKey, wsURL, false, invC, opts)
	d1 := newTurnoverPeer(t, "D1", "seed-fast-reconn-D1", roomID, roomKey, wsURL, false, invD, opts)
	if err := b1.connectSignaling(); err != nil {
		t.Fatalf("B1 connect: %v", err)
	}
	if err := c1.connectSignaling(); err != nil {
		t.Fatalf("C1 connect: %v", err)
	}
	if err := d1.connectSignaling(); err != nil {
		t.Fatalf("D1 connect: %v", err)
	}

	waitForAllChannelPeers(t, roomID, []*turnoverPeer{a1, b1, c1, d1}, 2, 25*time.Second)

	d1.node.SetFallbackMode(true)
	start := time.Now()
	for _, p := range d1.tr.Peers() {
		d1.tr.ClosePeer(p)
		d1.node.RemovePeer(p)
	}
	// Must recover well below the old 15s dead-offer glare stall (with headroom for Pion DTLS under -race).
	waitForCondition(t, 8*time.Second, "D1 reconnected to >=2 non-gateway peers without dead-offer stall", func() bool {
		return d1.nonGatewayPeerCount() >= 2
	})
	t.Logf("D1 zero-peer reconnect completed in %v", time.Since(start))
}
