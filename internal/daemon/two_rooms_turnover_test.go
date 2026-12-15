package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/signaling"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	rtc "github.com/datf/cotilla-protocol/pkg/cotillartc"
)

type turnoverPeerOpts struct {
	reconnectOnDeficit bool
	reconnectOnSolicit bool
	supervisorInterval time.Duration
}

type turnoverPeer struct {
	t      *testing.T
	name   string
	roomID string
	wsURL  string
	opts   turnoverPeerOpts

	id   *cot.Identity
	tr   *rtc.PionTransport
	node *cot.Node

	ctx    context.Context
	cancel context.CancelFunc

	logClosed   atomic.Bool
	dialMu      sync.Mutex
	mu          sync.Mutex
	gatewayAddr string
	msgs        []string
	left        bool
}

func (p *turnoverPeer) logf(format string, args ...any) {
	if !p.logClosed.Load() {
		p.t.Logf(format, args...)
	}
}

func newTurnoverPeer(
	t *testing.T,
	name string,
	seed string,
	roomID string,
	roomKey cot.RoomKey,
	wsURL string,
	isCreator bool,
	invite *cot.ChannelInvite,
	opts turnoverPeerOpts,
) *turnoverPeer {
	t.Helper()

	seedBytes := []byte(fmt.Sprintf("%-32s", seed))[:32]
	id, err := cot.NewIdentityFromSeed(seedBytes)
	if err != nil {
		t.Fatalf("%s identity: %v", name, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &turnoverPeer{
		t:      t,
		name:   name,
		roomID: roomID,
		wsURL:  wsURL,
		opts:   opts,
		id:     id,
		ctx:    ctx,
		cancel: cancel,
	}

	p.tr = rtc.New(id.Address(), nil, func(from string, data []byte) {
		if p.node != nil {
			p.node.HandleWire(from, data)
		}
	})

	p.node = cot.NewNode(id, roomID, roomKey, cot.DefaultConfig(), p.tr, cot.Hooks{
		OnMessage: func(env *cot.Envelope, plaintext []byte) {
			var chat cot.ChatPayload
			if err := json.Unmarshal(plaintext, &chat); err == nil && chat.Text != "" {
				p.mu.Lock()
				p.msgs = append(p.msgs, chat.Text)
				p.mu.Unlock()
			}
		},
		OnAnchorIntro: func(anchors []string, fallback bool) {
			p.maybeCloseLeafGateway()
		},
		OnAnchorDeficit: func(currentAnchors, activePeers int) {
			if !opts.reconnectOnDeficit || p.ctx.Err() != nil {
				return
			}
			p.logf("[%s] OnAnchorDeficit triggered (anchors=%d activePeers=%d)", p.name, currentAnchors, activePeers)
			go func() {
				_ = p.connectSignaling()
			}()
		},
		OnAnchorSolicit: func(needed int) {
			if !opts.reconnectOnSolicit || p.ctx.Err() != nil {
				return
			}
			p.mu.Lock()
			hasGW := p.gatewayAddr != "" && p.tr.HasActiveOrPending(p.gatewayAddr)
			p.mu.Unlock()
			if hasGW {
				return
			}
			p.logf("[%s] OnAnchorSolicit triggered (needed=%d)", p.name, needed)
			go func() {
				_ = p.connectSignaling()
			}()
		},
		Log: func(msg string) {
			p.logf("[%s] %s", name, msg)
		},
	})

	p.tr.OnOpen(func(addr string) {
		p.node.AddPeer(addr)
		if p.node.IsGatewayPeer(addr) {
			return
		}
		_ = p.node.RequestCatchUp()
		go p.node.BroadcastPeerInfo()
		go func() {
			_ = p.node.JoinChannel(p.roomID)
		}()
		p.maybeCloseLeafGateway()
	})
	p.tr.OnClose(func(addr string) {
		p.node.RemovePeer(addr)
	})

	if isCreator {
		if err := p.node.InitGenesisEpoch(); err != nil {
			t.Fatalf("%s InitGenesisEpoch: %v", name, err)
		}
	}
	if invite != nil {
		p.node.SetChannelInvite(invite)
	}
	supInterval := opts.supervisorInterval
	if supInterval <= 0 {
		supInterval = 2 * time.Second
	}
	p.node.StartMeshSupervisor(ctx, supInterval)

	t.Cleanup(func() {
		p.logClosed.Store(true)
		p.leave()
	})
	return p
}

func (p *turnoverPeer) connectSignaling() error {
	p.dialMu.Lock()
	defer p.dialMu.Unlock()

	p.mu.Lock()
	if p.left {
		p.mu.Unlock()
		return nil
	}
	hasGW := p.gatewayAddr != "" && p.tr.HasActiveOrPending(p.gatewayAddr)
	p.mu.Unlock()
	if hasGW {
		// Already connected to the gateway DataChannel: query peers in-protocol instead of no-oping.
		p.node.QueryPeers()
		return nil
	}

	serverAddr, err := rtc.DialSignalingWS(p.ctx, p.wsURL, p.id, p.tr, p.node)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.gatewayAddr = serverAddr
	p.mu.Unlock()
	p.maybeCloseLeafGateway()
	return nil
}

func (p *turnoverPeer) nonGatewayPeerCount() int {
	count := 0
	for _, peer := range p.tr.Peers() {
		if !p.node.IsGatewayPeer(peer) {
			count++
		}
	}
	return count
}

func (p *turnoverPeer) maybeCloseLeafGateway() {
	p.mu.Lock()
	gw := p.gatewayAddr
	p.mu.Unlock()
	if gw == "" || p.node.IsAnchorPeer(p.id.Address()) {
		return
	}
	if p.nonGatewayPeerCount() >= 2 {
		p.tr.ClosePeer(gw)
		p.mu.Lock()
		if p.gatewayAddr == gw {
			p.gatewayAddr = ""
		}
		p.mu.Unlock()
	}
}

func (p *turnoverPeer) leave() {
	p.mu.Lock()
	if p.left {
		p.mu.Unlock()
		return
	}
	p.left = true
	gw := p.gatewayAddr
	p.gatewayAddr = ""
	p.mu.Unlock()

	p.cancel()
	if p.node != nil {
		p.node.StopMeshSupervisor()
		_ = p.node.Leave()
	}
	if p.tr != nil {
		if gw != "" {
			p.tr.ClosePeer(gw)
		}
		p.tr.Close()
	}
}

func (p *turnoverPeer) hasMsg(substr string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, m := range p.msgs {
		if strings.Contains(m, substr) {
			return true
		}
	}
	return false
}

func (p *turnoverPeer) role() string {
	if p.node != nil && p.node.IsAnchorPeer(p.id.Address()) {
		return "root"
	}
	return "leaf"
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func waitForAllChannelPeers(t *testing.T, roomID string, peers []*turnoverPeer, minDirect int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		maxEpoch := int64(0)
		for _, p := range peers {
			if ep := p.node.CurrentEpoch(); ep > maxEpoch {
				maxEpoch = ep
			}
		}
		if maxEpoch > 0 {
			allReady := true
			for _, p := range peers {
				if p.node.CurrentEpoch() < maxEpoch || p.nonGatewayPeerCount() < minDirect {
					allReady = false
					break
				}
				for _, other := range peers {
					if other == p {
						continue
					}
					found := false
					for _, live := range p.tr.Peers() {
						if live == other.id.Address() {
							found = true
							break
						}
					}
					if !found {
						allReady = false
						break
					}
				}
				if !allReady {
					break
				}
			}
			if allReady {
				return
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	var diag []string
	for _, p := range peers {
		var missing []string
		for _, other := range peers {
			if other == p {
				continue
			}
			found := false
			for _, live := range p.tr.Peers() {
				if live == other.id.Address() {
					found = true
					break
				}
			}
			if !found {
				missing = append(missing, fmt.Sprintf("%s(hap=%v,plo=%v)",
					other.name, p.tr.HasActiveOrPending(other.id.Address()), p.tr.PendingLocalOffer(other.id.Address()) != ""))
			}
		}
		diag = append(diag, fmt.Sprintf("%s(ep=%d nonGW=%d trPeers=%d active=%d missing=%v)",
			p.name, p.node.CurrentEpoch(), p.nonGatewayPeerCount(), len(p.tr.Peers()), len(p.node.Peers()), missing))
	}
	t.Fatalf("timed out after %v waiting for all %d peers in %s to reach equal maxEpoch>0 and >=%d direct peers: %s",
		timeout, len(peers), roomID, minDirect, strings.Join(diag, ", "))
}

func sendAndWaitAll(t *testing.T, sender *turnoverPeer, receivers []*turnoverPeer, text string, timeout time.Duration) {
	t.Helper()
	if _, err := sender.node.SendMessage(text); err != nil {
		t.Fatalf("%s SendMessage(%q): %v", sender.name, text, err)
	}
	waitForCondition(t, timeout, fmt.Sprintf("all receivers get %q from %s", text, sender.name), func() bool {
		for _, r := range receivers {
			if !r.hasMsg(text) {
				return false
			}
		}
		return true
	})
}

// TestTwoRooms_Turnover_FullRootLossAndLateJoin verifies that when all initial root anchors
// (Room 1: A1, B1, C1) leave simultaneously, Room 2 leaves (A2, B2, C2) replenish the anchor pool,
// keep chatting with cryptographic isolation, and admit a late joiner (D2).
func TestTwoRooms_Turnover_FullRootLossAndLateJoin(t *testing.T) {
	opts := turnoverPeerOpts{
		reconnectOnDeficit: true,
		reconnectOnSolicit: true,
		supervisorInterval: 500 * time.Millisecond,
	}

	hub := signaling.NewHubWithTarget(3)
	hub.SetQueryCooldown(50 * time.Millisecond)
	supCtx, supCancel := context.WithCancel(context.Background())
	hub.StartSupervisor(supCtx, 100*time.Millisecond)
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

	// 1. A1 creates Room 1, invites B1 & C1, they join and chat.
	key1, err := cot.GenerateRoomKey()
	if err != nil {
		t.Fatalf("GenerateRoomKey room-1: %v", err)
	}
	room1 := "room-alpha-1"
	a1 := newTurnoverPeer(t, "A1", "seed-turnover-A1-unique", room1, key1, wsURL, true, nil, opts)
	if err := a1.connectSignaling(); err != nil {
		t.Fatalf("A1 connect: %v", err)
	}
	invB1, err := a1.node.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("A1 CreateChannelInvite for B1: %v", err)
	}
	invC1, err := a1.node.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("A1 CreateChannelInvite for C1: %v", err)
	}
	b1 := newTurnoverPeer(t, "B1", "seed-turnover-B1-unique", room1, key1, wsURL, false, invB1, opts)
	c1 := newTurnoverPeer(t, "C1", "seed-turnover-C1-unique", room1, key1, wsURL, false, invC1, opts)
	if err := b1.connectSignaling(); err != nil {
		t.Fatalf("B1 connect: %v", err)
	}
	if err := c1.connectSignaling(); err != nil {
		t.Fatalf("C1 connect: %v", err)
	}

	waitForAllChannelPeers(t, room1, []*turnoverPeer{a1, b1, c1}, 2, 20*time.Second)
	sendAndWaitAll(t, a1, []*turnoverPeer{b1, c1}, "r1-hello-from-A1", 10*time.Second)
	sendAndWaitAll(t, b1, []*turnoverPeer{a1, c1}, "r1-reply-from-B1", 10*time.Second)
	t.Logf("[PHASE 1 OK] A1(%s), B1(%s), C1(%s) chatting in %s (epochs=%d/%d/%d)",
		a1.role(), b1.role(), c1.role(), room1, a1.node.CurrentEpoch(), b1.node.CurrentEpoch(), c1.node.CurrentEpoch())

	// 2. A2 creates Room 2, invites B2 & C2, they join, chat, and prepare D2's invite.
	key2, err := cot.GenerateRoomKey()
	if err != nil {
		t.Fatalf("GenerateRoomKey room-2: %v", err)
	}
	room2 := "room-beta-2"
	a2 := newTurnoverPeer(t, "A2", "seed-turnover-A2-unique", room2, key2, wsURL, true, nil, opts)
	if err := a2.connectSignaling(); err != nil {
		t.Fatalf("A2 connect: %v", err)
	}
	invB2, err := a2.node.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("A2 CreateChannelInvite for B2: %v", err)
	}
	invC2, err := a2.node.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("A2 CreateChannelInvite for C2: %v", err)
	}
	b2 := newTurnoverPeer(t, "B2", "seed-turnover-B2-unique", room2, key2, wsURL, false, invB2, opts)
	c2 := newTurnoverPeer(t, "C2", "seed-turnover-C2-unique", room2, key2, wsURL, false, invC2, opts)
	if err := b2.connectSignaling(); err != nil {
		t.Fatalf("B2 connect: %v", err)
	}
	if err := c2.connectSignaling(); err != nil {
		t.Fatalf("C2 connect: %v", err)
	}

	waitForAllChannelPeers(t, room2, []*turnoverPeer{a2, b2, c2}, 2, 20*time.Second)
	sendAndWaitAll(t, a2, []*turnoverPeer{b2, c2}, "r2-hello-from-A2", 10*time.Second)
	sendAndWaitAll(t, c2, []*turnoverPeer{a2, b2}, "r2-reply-from-C2", 10*time.Second)

	if a1.hasMsg("r2-hello-from-A2") || b1.hasMsg("r2-reply-from-C2") {
		t.Fatalf("cryptographic isolation broken: room-1 decrypted room-2 messages")
	}

	invD2, err := b2.node.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("B2 CreateChannelInvite for D2: %v", err)
	}

	// 3. A1, B1, and C1 leave; wait for Room 2 peers to replenish the anchor pool.
	a1.leave()
	b1.leave()
	c1.leave()

	waitForCondition(t, 10*time.Second, "anchor pool replenished by Room 2 peers after Room 1 left", func() bool {
		return hub.HasAnchor(a2.id.Address()) || hub.HasAnchor(b2.id.Address()) || hub.HasAnchor(c2.id.Address())
	})

	// 4. A2, B2, and C2 continue chatting.
	sendAndWaitAll(t, b2, []*turnoverPeer{a2, c2}, "r2-after-room1-left-B2", 10*time.Second)
	sendAndWaitAll(t, a2, []*turnoverPeer{b2, c2}, "r2-after-room1-left-A2", 10*time.Second)

	// 5. D2 joins late and chats with A2, B2, C2.
	d2 := newTurnoverPeer(t, "D2", "seed-turnover-D2-unique", room2, key2, wsURL, false, invD2, opts)
	if err := d2.connectSignaling(); err != nil {
		t.Fatalf("D2 connect: %v", err)
	}

	waitForAllChannelPeers(t, room2, []*turnoverPeer{a2, b2, c2, d2}, 3, 20*time.Second)
	sendAndWaitAll(t, d2, []*turnoverPeer{a2, b2, c2}, "r2-late-hello-from-D2", 10*time.Second)
	sendAndWaitAll(t, a2, []*turnoverPeer{b2, c2, d2}, "r2-welcome-D2-from-A2", 10*time.Second)
}

// TestTwoRooms_Turnover_PartialRootLossReplenishedByServerPeerQuery proves that
// when anchorPool drops from 3 to 2 (leaving >=1 anchor so OnAnchorDeficit does NOT trigger
// on leaves), the signaling server solicits connected peers (PortAnchorSolicit) -> a Room 2
// leaf reconnects to /ws -> anchorPool refills to 3.
func TestTwoRooms_Turnover_PartialRootLossReplenishedByServerPeerQuery(t *testing.T) {
	hub := signaling.NewHubWithTarget(3)
	hub.SetQueryCooldown(50 * time.Millisecond)
	supCtx, supCancel := context.WithCancel(context.Background())
	hub.StartSupervisor(supCtx, 100*time.Millisecond)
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
		supervisorInterval: 500 * time.Millisecond,
	}

	key1, _ := cot.GenerateRoomKey()
	room1 := "room-partial-1"
	a1 := newTurnoverPeer(t, "A1", "seed-partial-A1-unique", room1, key1, wsURL, true, nil, opts)
	if err := a1.connectSignaling(); err != nil {
		t.Fatalf("A1 connect: %v", err)
	}
	invB1, _ := a1.node.CreateChannelInvite(15 * time.Minute)
	invC1, _ := a1.node.CreateChannelInvite(15 * time.Minute)
	b1 := newTurnoverPeer(t, "B1", "seed-partial-B1-unique", room1, key1, wsURL, false, invB1, opts)
	c1 := newTurnoverPeer(t, "C1", "seed-partial-C1-unique", room1, key1, wsURL, false, invC1, opts)
	if err := b1.connectSignaling(); err != nil {
		t.Fatalf("B1 connect: %v", err)
	}
	if err := c1.connectSignaling(); err != nil {
		t.Fatalf("C1 connect: %v", err)
	}
	waitForAllChannelPeers(t, room1, []*turnoverPeer{a1, b1, c1}, 2, 20*time.Second)

	key2, _ := cot.GenerateRoomKey()
	room2 := "room-partial-2"
	a2 := newTurnoverPeer(t, "A2", "seed-partial-A2-unique", room2, key2, wsURL, true, nil, opts)
	if err := a2.connectSignaling(); err != nil {
		t.Fatalf("A2 connect: %v", err)
	}
	invB2, _ := a2.node.CreateChannelInvite(15 * time.Minute)
	invC2, _ := a2.node.CreateChannelInvite(15 * time.Minute)
	b2 := newTurnoverPeer(t, "B2", "seed-partial-B2-unique", room2, key2, wsURL, false, invB2, opts)
	c2 := newTurnoverPeer(t, "C2", "seed-partial-C2-unique", room2, key2, wsURL, false, invC2, opts)
	if err := b2.connectSignaling(); err != nil {
		t.Fatalf("B2 connect: %v", err)
	}
	if err := c2.connectSignaling(); err != nil {
		t.Fatalf("C2 connect: %v", err)
	}
	waitForAllChannelPeers(t, room2, []*turnoverPeer{a2, b2, c2}, 2, 20*time.Second)

	invD2, _ := b2.node.CreateChannelInvite(15 * time.Minute)

	// Wait until A2, B2, C2 have closed their leaf gateway channels.
	waitForCondition(t, 10*time.Second, "leaf gateway channels closed leaving 3 anchors", func() bool {
		a2.maybeCloseLeafGateway()
		b2.maybeCloseLeafGateway()
		c2.maybeCloseLeafGateway()
		return len(hub.Transport().Peers()) == 3 && len(hub.Anchors()) == 3
	})

	// Only A1 leaves! B1 & C1 remain anchors (liveAnchors >= 1 on leaves so OnAnchorDeficit does NOT fire).
	a1.leave()

	// Signaling server MUST solicit B1/C1 -> WebRTC AnchorSolicit -> Room 2 leaf refills anchorPool to 3.
	waitForCondition(t, 8*time.Second, "anchorPool refilled to 3 via server peer query before B1/C1 leave", func() bool {
		return len(hub.Anchors()) == 3 &&
			(hub.HasAnchor(a2.id.Address()) || hub.HasAnchor(b2.id.Address()) || hub.HasAnchor(c2.id.Address()))
	})

	// Now B1 and C1 leave too -> D2 joins smoothly and chats.
	b1.leave()
	c1.leave()

	d2 := newTurnoverPeer(t, "D2", "seed-partial-D2-unique", room2, key2, wsURL, false, invD2, opts)
	if err := d2.connectSignaling(); err != nil {
		t.Fatalf("D2 connect: %v", err)
	}
	waitForAllChannelPeers(t, room2, []*turnoverPeer{a2, b2, c2, d2}, 3, 20*time.Second)
	sendAndWaitAll(t, d2, []*turnoverPeer{a2, b2, c2}, "r2-partial-hello-from-D2", 10*time.Second)
	sendAndWaitAll(t, a2, []*turnoverPeer{b2, c2, d2}, "r2-partial-welcome-from-A2", 10*time.Second)
}
