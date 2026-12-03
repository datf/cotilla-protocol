// Package signaling implements the Cotilla zero-knowledge 1:1 WebRTC signaling gateway hub.
//
// In accordance with the pure WebRTC signaling isolation architecture:
//   - /ws strictly handles the 1:1 authenticated WebRTC negotiation (register -> offer -> answer -> ok)
//     to establish a direct WebRTC DataChannel connection between the newcomer and the server.
//   - Once the WebRTC DataChannel is opened, /ws is immediately closed.
//   - All peer discovery (PortPeerRequest -> PortPeerResponse / PortRootIntro) and WebRTC overlay peering
//     (PortWebRTCSignal) happen exclusively through the Cotilla Packet protocol over WebRTC DataChannels.
package signaling

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	mrand "math/rand/v2"
	"net/http"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	"github.com/datf/cotilla-protocol/pkg/cotillartc"
)

const (
	DefaultMinAnchors        = 50
	DefaultIntroFanout       = 5
	DefaultAnchorQueryPeriod = 2 * time.Second
	closeWaitTimeout         = 3 * time.Second
)

// WSMessage is the JSON wire envelope exchanged strictly during the 1:1 /ws handshake.
type WSMessage struct {
	Type       string                  `json:"type"`                  // "register" | "offer" | "answer" | "ok" | "error"
	Peer       string                  `json:"peer"`                  // sender Ed25519 public address
	Target     string                  `json:"target,omitempty"`      // target Ed25519 address (for "offer" / "answer")
	SDP        string                  `json:"sdp,omitempty"`         // bundled WebRTC SDP offer/answer description
	Timestamp  int64                   `json:"timestamp,omitempty"`   // unix ms for replay protection
	Signature  string                  `json:"signature,omitempty"`   // Ed25519 hex signature over CanonicalSignalingMsg
	Error      string                  `json:"error,omitempty"`       // error description
	ICEServers *[]cotillartc.ICEServer `json:"ice_servers,omitempty"` // explicit STUN/TURN hints advertised on "offer" (including empty [] when disabled)
}

func writeWS(ctx context.Context, conn *websocket.Conn, msg WSMessage) error {
	if conn == nil {
		return nil
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return conn.Write(wctx, websocket.MessageText, raw)
}

// Hub is the zero-knowledge signaling rendezvous hub and overlay anchor pool manager.
type Hub struct {
	mu             sync.Mutex
	id             *cot.Identity
	selfAddr       string
	node           *cot.Node
	transport      *cotillartc.PionTransport
	iceServers     []cotillartc.ICEServer
	anchorPool     map[string]bool
	targetPool     int
	introFanout    int
	queryCooldown  time.Duration
	lastQueryAt    time.Time
	lastRegisterTS map[string]int64
	replayWindow   time.Duration
	closed         atomic.Bool
	stopCh         chan struct{}
	stopOnce       sync.Once
	bgWG           sync.WaitGroup
}

// NewHub creates a signaling Hub with production defaults (50 anchors, 5 intro fanout).
func NewHub() *Hub {
	return NewHubWithTarget(DefaultMinAnchors)
}

// NewHubWithTarget creates a signaling Hub targeting targetPool active anchors.
func NewHubWithTarget(targetPool int) *Hub {
	return NewHubWithConfig(targetPool, DefaultIntroFanout, nil)
}

// NewHubWithConfig creates a signaling Hub with custom pool target, intro fanout, and STUN URLs.
func NewHubWithConfig(targetPool, introFanout int, stunURLs []string) *Hub {
	hub, err := NewHubWithOptions(targetPool, introFanout, cotillartc.TransportOptions{
		ICEServers: cotillartc.STUNURLsToICEServers(stunURLs),
	})
	if err != nil {
		log.Fatalf("failed to initialize signaling hub: %v", err)
	}
	return hub
}

// NewHubWithOptions creates a signaling Hub with full PionTransport options.
func NewHubWithOptions(targetPool, introFanout int, trOpts cotillartc.TransportOptions) (*Hub, error) {
	if targetPool <= 0 {
		targetPool = DefaultMinAnchors
	}
	if introFanout <= 0 {
		introFanout = DefaultIntroFanout
	}
	id, err := cot.NewIdentity()
	if err != nil {
		return nil, fmt.Errorf("generate signaling server identity: %w", err)
	}
	selfAddr := id.Address()

	hub := &Hub{
		id:             id,
		selfAddr:       selfAddr,
		iceServers:     cotillartc.CloneICEServers(trOpts.ICEServers),
		anchorPool:     make(map[string]bool),
		targetPool:     targetPool,
		introFanout:    introFanout,
		queryCooldown:  DefaultAnchorQueryPeriod,
		lastRegisterTS: make(map[string]int64),
		replayWindow:   cot.DefaultConfig().ReplayWindow,
		stopCh:         make(chan struct{}),
	}

	tr, err := cotillartc.NewWithOptions(selfAddr, trOpts, func(from string, data []byte) {
		if hub.node != nil {
			hub.node.HandleWire(from, data)
		}
	})
	if err != nil {
		return nil, err
	}
	cfg := cot.DefaultConfig()
	cfg.MaxPeers = targetPool
	cfg.GossipFanout = introFanout
	hub.node = cot.NewNode(id, "", cot.RoomKey{}, cfg, tr, cot.Hooks{})

	tr.OnOpen(func(peerAddr string) {
		hub.HandlePeerOpen(peerAddr)
	})
	tr.OnClose(func(peerAddr string) {
		hub.HandlePeerClose(peerAddr)
	})
	hub.transport = tr

	return hub, nil
}

func (h *Hub) SelfAddr() string                     { return h.selfAddr }
func (h *Hub) TargetPool() int                      { return h.targetPool }
func (h *Hub) IntroFanout() int                     { return h.introFanout }
func (h *Hub) Node() *cot.Node                      { return h.node }
func (h *Hub) Transport() *cotillartc.PionTransport { return h.transport }

// SetQueryCooldown overrides the minimum interval between anchor solicitations.
func (h *Hub) SetQueryCooldown(d time.Duration) {
	h.mu.Lock()
	h.queryCooldown = d
	h.mu.Unlock()
}

// Anchors returns a sorted snapshot of the current anchor pool.
func (h *Hub) Anchors() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.anchorPool))
	for a := range h.anchorPool {
		out = append(out, a)
	}
	sort.Strings(out)
	return out
}

// HasAnchor reports whether addr is currently in the anchor pool.
func (h *Hub) HasAnchor(addr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.anchorPool[addr]
}

// SeedAnchor inserts addr directly into the anchor pool (used in unit tests).
func (h *Hub) SeedAnchor(addr string) {
	h.mu.Lock()
	h.anchorPool[addr] = true
	h.mu.Unlock()
}

// LastRegisterTS returns the last accepted register timestamp for peerAddr.
func (h *Hub) LastRegisterTS(peerAddr string) int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lastRegisterTS[peerAddr]
}

func (h *Hub) verifyMessage(msg *WSMessage) error {
	if msg == nil {
		return errors.New("empty signaling message")
	}
	if msg.Type != "register" && msg.Type != "offer" && msg.Type != "answer" {
		return errors.New("unsupported signaling message type; only register, offer, and answer allowed on /ws")
	}
	if msg.Peer == "" || msg.Signature == "" {
		return errors.New("missing peer address or signature")
	}
	now := time.Now().UnixMilli()
	diff := now - msg.Timestamp
	if diff < 0 {
		diff = -diff
	}
	if diff > h.replayWindow.Milliseconds() {
		return errors.New("signaling message timestamp outside replay window")
	}
	canonical := cot.CanonicalSignalingMsg(msg.Type, msg.Peer, msg.Target, msg.SDP, msg.Timestamp)
	if !cot.Verify(msg.Peer, canonical, msg.Signature) {
		return errors.New("invalid Ed25519 signature on signaling message")
	}
	if (msg.Type == "offer" || msg.Type == "answer") && (msg.Target == "" || msg.SDP == "") {
		return errors.New("missing target or sdp on offer/answer")
	}
	return nil
}

func (h *Hub) selectAnchorCandidatesLocked(max int, exclude string) []string {
	addrs := make([]string, 0, len(h.anchorPool))
	for a := range h.anchorPool {
		if a != exclude {
			addrs = append(addrs, a)
		}
	}
	mrand.Shuffle(len(addrs), func(i, j int) { addrs[i], addrs[j] = addrs[j], addrs[i] })
	if max > 0 && len(addrs) > max {
		addrs = addrs[:max]
	}
	return addrs
}

// HandlePeerOpen registers a peer in the overlay and anchor pool and sends PortRootIntro.
func (h *Hub) HandlePeerOpen(peerAddr string) {
	if h.closed.Load() {
		return
	}
	h.node.AddPeer(peerAddr)

	h.mu.Lock()
	isAnchor := false
	if len(h.anchorPool) < h.targetPool {
		h.anchorPool[peerAddr] = true
		isAnchor = true
		log.Printf("[signaling] retained peer %s in anchor pool (active pool size: %d/%d)", short(peerAddr), len(h.anchorPool), h.targetPool)
	}
	anchors := h.selectAnchorCandidatesLocked(h.introFanout, peerAddr)
	h.mu.Unlock()

	descs := make([]cot.PeerDescriptor, 0, len(anchors))
	for _, a := range anchors {
		descs = append(descs, cot.PeerDescriptor{SignPub: a, EncPub: h.node.Overlay().EncKey(a)})
	}
	intro := cot.RootIntroFrame{
		AnchorPeers: anchors,
		Anchors:     descs,
		Fallback:    len(anchors) == 0,
		IsAnchor:    isAnchor,
	}
	if pkt, err := cot.NewPlainPacket(h.id, peerAddr, cot.PortRootIntro, 1, intro); err == nil {
		if data, err := cot.MarshalPacket(pkt); err == nil {
			_ = h.transport.Send(peerAddr, data)
		}
	}
}

// HandlePeerClose removes a disconnected peer, promotes connected leaves if needed, and triggers anchor solicitation.
func (h *Hub) HandlePeerClose(peerAddr string) {
	if h.closed.Load() {
		return
	}
	// Ignore stale async close notifications if the peer already reconnected on a new DataChannel.
	for _, p := range h.transport.Peers() {
		if p == peerAddr {
			return
		}
	}
	// Signaling server never dials disconnected clients back from passive view; clients reconnect via /ws.
	h.node.Overlay().RemoveActive(peerAddr, false)

	h.mu.Lock()
	if h.closed.Load() {
		h.mu.Unlock()
		return
	}
	wasAnchor := h.anchorPool[peerAddr]
	delete(h.anchorPool, peerAddr)
	if wasAnchor {
		log.Printf("[signaling] Anchor Node %s disconnected (remaining anchors: %d/%d)", short(peerAddr), len(h.anchorPool), h.targetPool)
		peers := h.transport.Peers()
		for _, p := range peers {
			if len(h.anchorPool) >= h.targetPool {
				break
			}
			if !h.anchorPool[p] && p != peerAddr && p != h.selfAddr {
				h.anchorPool[p] = true
				log.Printf("[signaling] promoted connected peer %s to anchor pool (active pool size: %d/%d)", short(p), len(h.anchorPool), h.targetPool)
			}
		}
	}
	needReplenish := len(h.anchorPool) < h.targetPool && !h.closed.Load()
	if needReplenish {
		h.bgWG.Add(1)
	}
	h.mu.Unlock()

	if needReplenish {
		go func() {
			defer h.bgWG.Done()
			h.SolicitAnchors()
		}()
	}
}

// SolicitAnchors broadcasts PortAnchorSolicit over DataChannels if anchorPool is below targetPool.
func (h *Hub) SolicitAnchors() {
	if h.closed.Load() {
		return
	}
	h.mu.Lock()
	if h.closed.Load() {
		h.mu.Unlock()
		return
	}
	needed := h.targetPool - len(h.anchorPool)
	if needed <= 0 {
		h.mu.Unlock()
		return
	}
	if !h.lastQueryAt.IsZero() && time.Since(h.lastQueryAt) < h.queryCooldown {
		h.mu.Unlock()
		return
	}
	h.lastQueryAt = time.Now()
	allAnchors := make([]string, 0, len(h.anchorPool))
	for a := range h.anchorPool {
		allAnchors = append(allAnchors, a)
	}
	h.mu.Unlock()

	if h.closed.Load() {
		return
	}
	h.node.SolicitAnchors(needed, allAnchors)
}

// StartSupervisor runs the periodic replay-cache pruner and anchor replenishment loop.
func (h *Hub) StartSupervisor(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = DefaultAnchorQueryPeriod
	}
	h.mu.Lock()
	if h.closed.Load() {
		h.mu.Unlock()
		return
	}
	h.bgWG.Add(1)
	h.mu.Unlock()

	go func() {
		defer h.bgWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-h.stopCh:
				return
			case <-ticker.C:
				h.mu.Lock()
				h.pruneLastRegisterTSLocked()
				h.mu.Unlock()
				h.SolicitAnchors()
			}
		}
	}()
}

func (h *Hub) pruneLastRegisterTSLocked() {
	cutoff := time.Now().Add(-h.replayWindow).UnixMilli()
	for peer, ts := range h.lastRegisterTS {
		if ts < cutoff {
			delete(h.lastRegisterTS, peer)
		}
	}
}

// Close shuts down the hub, stops background goroutines, and waits boundedly for them to exit.
func (h *Hub) Close() {
	h.mu.Lock()
	h.closed.Store(true)
	h.stopOnce.Do(func() { close(h.stopCh) })
	h.mu.Unlock()

	if h.node != nil {
		h.node.StopMeshSupervisor()
	}
	if h.transport != nil {
		h.transport.Close()
	}

	done := make(chan struct{})
	go func() {
		h.bgWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(closeWaitTimeout):
		buf := make([]byte, 64*1024)
		n := runtime.Stack(buf, true)
		log.Printf("[signaling] ERROR: Hub.Close() timed out waiting for background goroutines after %v:\n%s", closeWaitTimeout, string(buf[:n]))
	}
}

// HandleWS handles the 1:1 authenticated WebRTC DataChannel handshake on /ws.
func (h *Hub) HandleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		InsecureSkipVerify: true,
	})
	if err != nil {
		return
	}
	conn.SetReadLimit(1 << 20)
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	defer conn.Close(websocket.StatusNormalClosure, "")

	// 1. Read register from client
	_, data, err := conn.Read(ctx)
	if err != nil {
		return
	}
	var regMsg WSMessage
	if err := json.Unmarshal(data, &regMsg); err != nil || regMsg.Type != "register" {
		_ = writeWS(ctx, conn, WSMessage{Type: "error", Peer: h.selfAddr, Error: "expected register message"})
		return
	}
	if err := h.verifyMessage(&regMsg); err != nil {
		_ = writeWS(ctx, conn, WSMessage{Type: "error", Peer: h.selfAddr, Error: err.Error()})
		return
	}
	clientAddr := regMsg.Peer

	h.mu.Lock()
	if len(h.lastRegisterTS) >= 4096 {
		h.pruneLastRegisterTSLocked()
	}
	prevTS := h.lastRegisterTS[clientAddr]
	if prevTS > 0 && regMsg.Timestamp <= prevTS {
		h.mu.Unlock()
		_ = writeWS(ctx, conn, WSMessage{Type: "error", Peer: h.selfAddr, Error: "replay detected on register"})
		return
	}
	h.lastRegisterTS[clientAddr] = regMsg.Timestamp
	h.mu.Unlock()

	handshakeOK := false
	defer func() {
		if !handshakeOK {
			h.transport.ClosePeer(clientAddr)
		}
	}()

	// If client already has an active or pending connection (e.g. rapid page refresh or reconnect),
	// close the stale peer connection first so CreateOffer succeeds immediately.
	if h.transport.HasActiveOrPending(clientAddr) {
		h.transport.ClosePeer(clientAddr)
	}

	// 2. Server creates WebRTC offer for client
	offerSDP, err := h.transport.CreateOffer(clientAddr)
	if err != nil {
		_ = writeWS(ctx, conn, WSMessage{Type: "error", Peer: h.selfAddr, Error: fmt.Sprintf("create offer: %v", err)})
		return
	}
	now := time.Now().UnixMilli()
	canonical := cot.CanonicalSignalingMsg("offer", h.selfAddr, clientAddr, offerSDP, now)
	sig := hex.EncodeToString(h.id.Sign(canonical))
	offerICEServers := cotillartc.CloneICEServers(h.iceServers)
	if offerICEServers == nil {
		offerICEServers = []cotillartc.ICEServer{}
	}
	offerMsg := WSMessage{
		Type:       "offer",
		Peer:       h.selfAddr,
		Target:     clientAddr,
		SDP:        offerSDP,
		Timestamp:  now,
		Signature:  sig,
		ICEServers: &offerICEServers,
	}
	if err := writeWS(ctx, conn, offerMsg); err != nil {
		return
	}

	// 3. Read answer from client
	_, ansData, err := conn.Read(ctx)
	if err != nil {
		return
	}
	var ansMsg WSMessage
	if err := json.Unmarshal(ansData, &ansMsg); err != nil || ansMsg.Type != "answer" {
		_ = writeWS(ctx, conn, WSMessage{Type: "error", Peer: h.selfAddr, Error: "expected answer message"})
		return
	}
	if ansMsg.Peer != clientAddr || ansMsg.Target != h.selfAddr {
		_ = writeWS(ctx, conn, WSMessage{Type: "error", Peer: h.selfAddr, Error: "peer or target mismatch on answer"})
		return
	}
	if err := h.verifyMessage(&ansMsg); err != nil {
		_ = writeWS(ctx, conn, WSMessage{Type: "error", Peer: h.selfAddr, Error: err.Error()})
		return
	}

	// 4. Server accepts answer from client
	if err := h.transport.AcceptAnswer(clientAddr, ansMsg.SDP); err != nil {
		_ = writeWS(ctx, conn, WSMessage{Type: "error", Peer: h.selfAddr, Error: fmt.Sprintf("accept answer: %v", err)})
		return
	}

	// 5. Send ok and complete WebSocket handshake. WebRTC DataChannel handles everything from here!
	handshakeOK = true
	_ = writeWS(ctx, conn, WSMessage{Type: "ok", Peer: h.selfAddr})
	_ = conn.Close(websocket.StatusNormalClosure, "handshake complete")
}

// HandleHealth serves the JSON health & anchor-pool status endpoint.
func (h *Hub) HandleHealth(w http.ResponseWriter, r *http.Request) {
	anchors := h.Anchors()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":         "ok",
		"self":           h.selfAddr,
		"anchors":        anchors,
		"anchors_count":  len(anchors),
		"target_anchors": h.targetPool,
		"fallback":       len(anchors) == 0,
	})
}

func short(s string) string {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}
