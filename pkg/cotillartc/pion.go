//go:build !js && !wasip1

// Package cotillartc provides the WebRTC transport for Cotilla ephemeral burner rooms, built on pion/webrtc.
// Primary connections (PionTransport) carry strictly DataChannel overlay/protocol traffic;
// secondary per-call media connections (CallMediaTransport) carry MLS-scoped SFrame audio/video tracks.
package cotillartc

import (
	"fmt"
	"sync"
	"time"

	"github.com/pion/webrtc/v4"
)

// PionTransport is a DataChannel-only cotilla.Transport backed by pion/webrtc.
type PionTransport struct {
	self   string
	config webrtc.Configuration

	mu     sync.Mutex
	closed bool
	conns  map[string]*peerConn

	onData        func(from string, data []byte)
	onOpen        func(addr string)
	onClose       func(addr string)
	onStateChange func(addr string, state webrtc.PeerConnectionState)

	overlayPlatform
}

// TransportOptions configures ICE servers, single-port UDP multiplexing, and public IP hints.
type TransportOptions struct {
	ICEServers []ICEServer
	UDPPort    int
	NAT1To1IPs []string
}

func toWebRTCICEServers(servers []ICEServer) []webrtc.ICEServer {
	cleaned := CloneICEServers(servers)
	if len(cleaned) == 0 {
		return nil
	}
	out := make([]webrtc.ICEServer, 0, len(cleaned))
	for _, s := range cleaned {
		entry := webrtc.ICEServer{URLs: s.URLs}
		if s.Username != "" {
			entry.Username = s.Username
		}
		if s.Credential != "" {
			entry.Credential = s.Credential
			entry.CredentialType = webrtc.ICECredentialTypePassword
		}
		out = append(out, entry)
	}
	return out
}

type peerConn struct {
	pc              *webrtc.PeerConnection
	dc              *webrtc.DataChannel
	open            bool
	offerReady      bool
	lastRemoteOffer string
	state           webrtc.PeerConnectionState
	createdAt       time.Time
	closedCh        chan struct{}
	closeOnce       sync.Once
}

func (c *peerConn) signalClosed() {
	if c != nil {
		c.closeOnce.Do(func() { close(c.closedCh) })
	}
}

// New creates a DataChannel-only WebRTC overlay transport for the local address `self`.
func New(self string, stunURLs []string, onData func(from string, data []byte)) *PionTransport {
	t, _ := NewWithOptions(self, TransportOptions{
		ICEServers: STUNURLsToICEServers(stunURLs),
	}, onData)
	return t
}

// NewWithOptions creates a DataChannel-only WebRTC overlay transport with full ICE/TURN and UDP mux options.
func NewWithOptions(self string, opts TransportOptions, onData func(from string, data []byte)) (*PionTransport, error) {
	cfg := webrtc.Configuration{
		BundlePolicy: webrtc.BundlePolicyMaxBundle,
		ICEServers:   toWebRTCICEServers(opts.ICEServers),
	}

	t := &PionTransport{
		self:   self,
		config: cfg,
		conns:  map[string]*peerConn{},
		onData: onData,
	}
	if err := t.initPlatformWithOptions(opts); err != nil {
		return nil, err
	}
	return t, nil
}

// SetICEServers updates the STUN/TURN servers used for subsequent PeerConnections.
func (t *PionTransport) SetICEServers(servers []ICEServer) {
	t.mu.Lock()
	t.config.ICEServers = toWebRTCICEServers(servers)
	t.mu.Unlock()
}

// OnOpen registers a callback fired when a peer's data channel opens.
func (t *PionTransport) OnOpen(f func(addr string)) {
	t.mu.Lock()
	t.onOpen = f
	t.mu.Unlock()
}

// OnClose registers a callback fired when a peer's data channel or connection closes.
func (t *PionTransport) OnClose(f func(addr string)) {
	t.mu.Lock()
	t.onClose = f
	t.mu.Unlock()
}

// OnStateChange registers a callback fired when a peer's connection state transitions.
func (t *PionTransport) OnStateChange(f func(addr string, state webrtc.PeerConnectionState)) {
	t.mu.Lock()
	t.onStateChange = f
	t.mu.Unlock()
}

func isPeerActiveOrPending(c *peerConn) bool {
	if c == nil {
		return false
	}
	if c.state == webrtc.PeerConnectionStateFailed ||
		c.state == webrtc.PeerConnectionStateClosed ||
		c.state == webrtc.PeerConnectionStateDisconnected {
		return false
	}
	if !c.open && c.state != webrtc.PeerConnectionStateConnected && !c.createdAt.IsZero() && time.Since(c.createdAt) > defaultPendingOfferTTL {
		return false
	}
	return true
}

// HasActiveOrPending returns true if addr currently has an open or in-progress connection.
func (t *PionTransport) HasActiveOrPending(addr string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return isPeerActiveOrPending(t.conns[addr])
}

// PendingLocalOffer returns the local SDP offer if addr currently has a pending outbound
// HaveLocalOffer connection, allowing impolite glare handlers to re-transmit lost offers.
func (t *PionTransport) PendingLocalOffer(addr string) string {
	t.mu.Lock()
	c := t.conns[addr]
	if !isPeerActiveOrPending(c) || c.open || !c.offerReady || c.pc == nil || c.pc.SignalingState() != webrtc.SignalingStateHaveLocalOffer {
		t.mu.Unlock()
		return ""
	}
	pc := c.pc
	t.mu.Unlock()
	if ld := pc.LocalDescription(); ld != nil {
		return ld.SDP
	}
	return ""
}

// ClosePeer closes and cleans up an existing connection to addr.
func (t *PionTransport) ClosePeer(addr string) {
	t.closePeerInternal(addr, true)
}

func (t *PionTransport) closePeerIfMatches(addr string, target *peerConn) {
	if target == nil {
		return
	}
	t.mu.Lock()
	if t.conns[addr] == target {
		delete(t.conns, addr)
	}
	dc := target.dc
	pc := target.pc
	target.open = false
	t.mu.Unlock()
	target.signalClosed()

	if dc != nil {
		_ = dc.Close()
	}
	if pc != nil {
		_ = pc.Close()
	}
}

func (t *PionTransport) closePeerInternal(addr string, notifyClose bool) {
	t.mu.Lock()
	c := t.conns[addr]
	delete(t.conns, addr)
	wasOpen := c != nil && c.open
	var dc *webrtc.DataChannel
	var pc *webrtc.PeerConnection
	if c != nil {
		c.open = false
		dc = c.dc
		pc = c.pc
	}
	onClose := t.onClose
	t.mu.Unlock()
	c.signalClosed()

	if dc != nil {
		_ = dc.Close()
	}
	if pc != nil {
		_ = pc.Close()
	}

	if notifyClose && wasOpen && onClose != nil {
		go onClose(addr)
	}
}

func (t *PionTransport) newPC(addr string, replaceExisting bool, remoteOffer string) (*peerConn, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, fmt.Errorf("cotillartc: transport closed")
	}
	if remoteOffer != "" && isPeerActiveOrPending(t.conns[addr]) && t.conns[addr].lastRemoteOffer == remoteOffer {
		t.mu.Unlock()
		return nil, fmt.Errorf("cotillartc: duplicate offer from %s already accepted", addr)
	}
	if !replaceExisting && isPeerActiveOrPending(t.conns[addr]) {
		t.mu.Unlock()
		return nil, fmt.Errorf("cotillartc: peer %s already has active or pending connection", addr)
	}
	pcCfg := t.config
	t.mu.Unlock()

	pc, err := t.createPeerConnection(pcCfg)
	if err != nil {
		return nil, err
	}

	c := &peerConn{pc: pc, lastRemoteOffer: remoteOffer, createdAt: time.Now(), closedCh: make(chan struct{})}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = pc.Close()
		return nil, fmt.Errorf("cotillartc: transport closed")
	}
	if remoteOffer != "" && isPeerActiveOrPending(t.conns[addr]) && t.conns[addr].lastRemoteOffer == remoteOffer {
		t.mu.Unlock()
		_ = pc.Close()
		return nil, fmt.Errorf("cotillartc: duplicate offer from %s already accepted", addr)
	}
	if !replaceExisting && isPeerActiveOrPending(t.conns[addr]) {
		t.mu.Unlock()
		_ = pc.Close()
		return nil, fmt.Errorf("cotillartc: peer %s already has active or pending connection", addr)
	}
	prev := t.conns[addr]
	t.conns[addr] = c
	t.mu.Unlock()
	if prev != nil {
		prev.signalClosed()
		if prev.dc != nil {
			_ = prev.dc.Close()
		}
		if prev.pc != nil {
			_ = prev.pc.Close()
		}
	}

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		t.mu.Lock()
		// Only apply state change if this is still the active connection for addr
		if t.conns[addr] != c {
			t.mu.Unlock()
			return
		}
		c.state = state
		wasOpen := c.open
		shouldClosePC := false
		if state == webrtc.PeerConnectionStateFailed || state == webrtc.PeerConnectionStateClosed {
			c.open = false
			delete(t.conns, addr)
			shouldClosePC = true
		}
		onClose := t.onClose
		onStateChange := t.onStateChange
		t.mu.Unlock()

		if shouldClosePC {
			c.signalClosed()
			go func(p *webrtc.PeerConnection) { _ = p.Close() }(pc)
		}
		if wasOpen && (state == webrtc.PeerConnectionStateFailed || state == webrtc.PeerConnectionStateClosed) {
			if onClose != nil {
				go onClose(addr)
			}
		}

		if onStateChange != nil {
			onStateChange(addr, state)
		}
	})

	return c, nil
}

func (t *PionTransport) bindChannel(addr string, c *peerConn, dc *webrtc.DataChannel) {
	t.mu.Lock()
	if t.closed || t.conns[addr] != c {
		t.mu.Unlock()
		_ = dc.Close()
		return
	}
	c.dc = dc
	t.mu.Unlock()
	dc.OnOpen(func() {
		t.mu.Lock()
		if t.closed || t.conns[addr] != c {
			t.mu.Unlock()
			return
		}
		c.open = true
		onOpen := t.onOpen
		t.mu.Unlock()
		if onOpen != nil {
			onOpen(addr)
		}
	})
	dc.OnClose(func() {
		t.mu.Lock()
		if t.closed || t.conns[addr] != c {
			t.mu.Unlock()
			return
		}
		delete(t.conns, addr)
		wasOpen := c.open
		c.open = false
		onClose := t.onClose
		t.mu.Unlock()
		c.signalClosed()
		go func(p *webrtc.PeerConnection) { _ = p.Close() }(c.pc)
		if wasOpen && onClose != nil {
			go onClose(addr)
		}
	})
	dc.OnMessage(func(msg webrtc.DataChannelMessage) {
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			return
		}
		onData := t.onData
		t.mu.Unlock()
		if onData != nil {
			onData(addr, msg.Data)
		}
	})
}

// CreateOffer starts a connection to peerAddr and returns the local SDP offer (with ICE candidates gathered).
func (t *PionTransport) CreateOffer(peerAddr string) (string, error) {
	c, err := t.newPC(peerAddr, false, "")
	if err != nil {
		return "", err
	}
	dc, err := c.pc.CreateDataChannel("cotilla", nil)
	if err != nil {
		t.closePeerIfMatches(peerAddr, c)
		return "", err
	}
	t.bindChannel(peerAddr, c, dc)

	offer, err := c.pc.CreateOffer(nil)
	if err != nil {
		t.closePeerIfMatches(peerAddr, c)
		return "", err
	}
	t.mu.Lock()
	hasTURN := hasWebRTCTURNServer(t.config.ICEServers)
	t.mu.Unlock()
	if err := gatherLocalDescription(c.pc, offer, c.closedCh, hasTURN, defaultICEGatherTimeout); err != nil {
		t.closePeerIfMatches(peerAddr, c)
		return "", err
	}
	t.mu.Lock()
	stillCurrent := !t.closed && t.conns[peerAddr] == c && !c.open && c.pc.SignalingState() == webrtc.SignalingStateHaveLocalOffer
	if stillCurrent {
		c.createdAt = time.Now()
		c.offerReady = true
	}
	t.mu.Unlock()
	if !stillCurrent {
		return "", fmt.Errorf("cotillartc: offer for %s superseded", peerAddr)
	}
	ld := c.pc.LocalDescription()
	if ld == nil {
		t.closePeerIfMatches(peerAddr, c)
		return "", fmt.Errorf("cotillartc: missing local offer SDP for %s", peerAddr)
	}
	return ld.SDP, nil
}

// AcceptOffer handles an inbound offer from peerAddr and returns the local answer SDP.
func (t *PionTransport) AcceptOffer(peerAddr, offerSDP string) (string, error) {
	t.mu.Lock()
	existing := t.conns[peerAddr]
	duplicateOffer := isPeerActiveOrPending(existing) && existing.lastRemoteOffer != "" && existing.lastRemoteOffer == offerSDP
	var existingPC *webrtc.PeerConnection
	if duplicateOffer {
		existingPC = existing.pc
	}
	alreadyStable := isPeerActiveOrPending(existing) &&
		existing.pc != nil &&
		!existing.open &&
		existing.pc.SignalingState() == webrtc.SignalingStateStable &&
		existing.pc.RemoteDescription() != nil
	glareImpolite := isPeerActiveOrPending(existing) &&
		existing.pc != nil &&
		!existing.open &&
		existing.pc.SignalingState() == webrtc.SignalingStateHaveLocalOffer &&
		t.self != "" &&
		t.self > peerAddr
	t.mu.Unlock()
	if duplicateOffer {
		if existingPC != nil {
			if ld := existingPC.LocalDescription(); ld != nil && ld.SDP != "" {
				return ld.SDP, nil
			}
		}
		return "", fmt.Errorf("cotillartc: duplicate offer from %s already accepted", peerAddr)
	}
	if alreadyStable {
		return "", fmt.Errorf("cotillartc: handshake with %s already in stable state", peerAddr)
	}
	if glareImpolite {
		return "", fmt.Errorf("cotillartc: offer glare with %s (keeping local offer)", peerAddr)
	}

	c, err := t.newPC(peerAddr, true, offerSDP)
	if err != nil {
		return "", err
	}
	c.pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		t.bindChannel(peerAddr, c, dc)
	})

	if err := c.pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer, SDP: offerSDP,
	}); err != nil {
		t.closePeerIfMatches(peerAddr, c)
		return "", err
	}
	answer, err := c.pc.CreateAnswer(nil)
	if err != nil {
		t.closePeerIfMatches(peerAddr, c)
		return "", err
	}
	t.mu.Lock()
	hasTURN := hasWebRTCTURNServer(t.config.ICEServers)
	t.mu.Unlock()
	if err := gatherLocalDescription(c.pc, answer, c.closedCh, hasTURN, defaultICEGatherTimeout); err != nil {
		t.closePeerIfMatches(peerAddr, c)
		return "", err
	}
	t.mu.Lock()
	stillCurrent := !t.closed && t.conns[peerAddr] == c
	if stillCurrent {
		c.createdAt = time.Now()
	}
	t.mu.Unlock()
	if !stillCurrent {
		return "", fmt.Errorf("cotillartc: answer for %s superseded", peerAddr)
	}
	ld := c.pc.LocalDescription()
	if ld == nil {
		t.closePeerIfMatches(peerAddr, c)
		return "", fmt.Errorf("cotillartc: missing local answer SDP for %s", peerAddr)
	}
	return ld.SDP, nil
}

// AcceptAnswer completes the handshake for an offered connection.
func (t *PionTransport) AcceptAnswer(peerAddr, answerSDP string) error {
	t.mu.Lock()
	c := t.conns[peerAddr]
	t.mu.Unlock()
	if c == nil || c.pc == nil {
		return fmt.Errorf("cotillartc: no pending offer for %s", peerAddr)
	}
	if err := c.pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer, SDP: answerSDP,
	}); err != nil {
		return err
	}
	t.mu.Lock()
	if t.conns[peerAddr] == c {
		c.createdAt = time.Now()
	}
	t.mu.Unlock()
	return nil
}

// Send delivers data to one peer over its data channel.
func (t *PionTransport) Send(addr string, data []byte) error {
	t.mu.Lock()
	c := t.conns[addr]
	var dc *webrtc.DataChannel
	open := false
	if c != nil {
		dc = c.dc
		open = c.open
	}
	t.mu.Unlock()
	if dc == nil || !open {
		return fmt.Errorf("cotillartc: no open channel to %s", addr)
	}
	return dc.Send(data)
}

// Broadcast delivers to every open peer channel.
func (t *PionTransport) Broadcast(data []byte) {
	for _, addr := range t.Peers() {
		_ = t.Send(addr, data)
	}
}

// Peers returns addresses with an open data channel.
func (t *PionTransport) Peers() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []string
	for addr, c := range t.conns {
		if c.open {
			out = append(out, addr)
		}
	}
	return out
}

// PeerTransceiverCount returns the number of RTP transceivers on the primary overlay connection to addr,
// or -1 if not connected. Overlay connections must remain DataChannel-only (0 transceivers).
func (t *PionTransport) PeerTransceiverCount(addr string) int {
	t.mu.Lock()
	c := t.conns[addr]
	t.mu.Unlock()
	if c == nil || c.pc == nil {
		return -1
	}
	return len(c.pc.GetTransceivers())
}

// Close tears down all connections.
func (t *PionTransport) Close() {
	t.mu.Lock()
	t.closed = true
	t.onData = nil
	t.onOpen = nil
	t.onClose = nil
	t.onStateChange = nil
	conns := make([]*peerConn, 0, len(t.conns))
	for _, c := range t.conns {
		c.open = false
		conns = append(conns, c)
	}
	t.conns = map[string]*peerConn{}
	t.mu.Unlock()

	for _, c := range conns {
		c.signalClosed()
		if c.dc != nil {
			_ = c.dc.Close()
		}
		if c.pc != nil {
			_ = c.pc.Close()
		}
	}
	t.closePlatform()
}
