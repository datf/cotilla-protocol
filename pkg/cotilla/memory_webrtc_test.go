package cotilla

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// memoryWebRTCBus coordinates in-memory WebRTCTransport peers so pkg/cotilla tests can
// exercise the real Node.StartMeshSupervisor, dialCandidates, initiateWebRTCOffer,
// handleWebRTCSignal, and repairMeshFromPassive code paths without real UDP sockets.
type memoryWebRTCBus struct {
	mu    sync.RWMutex
	peers map[string]*memoryWebRTCTransport
}

func newMemoryWebRTCBus() *memoryWebRTCBus {
	return &memoryWebRTCBus{
		peers: make(map[string]*memoryWebRTCTransport),
	}
}

func (b *memoryWebRTCBus) newTransport(addr string) *memoryWebRTCTransport {
	tr := &memoryWebRTCTransport{
		bus:             b,
		addr:            addr,
		openPeers:       make(map[string]*memoryWebRTCTransport),
		pendingOffers:   make(map[string]memPendingOffer),
		pendingAnswers:  make(map[string]time.Time),
		pendingOfferTTL: 5 * time.Second,
		inbox:           make(chan memFrame, 2048),
		closeCh:         make(chan struct{}),
	}
	b.mu.Lock()
	b.peers[addr] = tr
	b.mu.Unlock()
	tr.wg.Add(1)
	go tr.deliveryLoop()
	return tr
}

type memFrame struct {
	from string
	data []byte
}

func (b *memoryWebRTCBus) get(addr string) *memoryWebRTCTransport {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.peers[addr]
}

type memPendingOffer struct {
	sdp       string
	createdAt time.Time
}

type memoryWebRTCTransport struct {
	bus             *memoryWebRTCBus
	addr            string
	mu              sync.RWMutex
	closed          bool
	openPeers       map[string]*memoryWebRTCTransport
	pendingOffers   map[string]memPendingOffer
	pendingAnswers  map[string]time.Time
	pendingOfferTTL time.Duration
	onData          func(from string, data []byte)
	onOpen          func(addr string)
	onClose         func(addr string)
	inbox           chan memFrame
	closeCh         chan struct{}
	wg              sync.WaitGroup
}

func (t *memoryWebRTCTransport) deliveryLoop() {
	defer t.wg.Done()
	for {
		select {
		case <-t.closeCh:
			return
		case f := <-t.inbox:
			t.mu.RLock()
			closed := t.closed
			onData := t.onData
			_, back := t.openPeers[f.from]
			t.mu.RUnlock()
			if closed || !back || onData == nil {
				continue
			}
			onData(f.from, f.data)
		}
	}
}

func (t *memoryWebRTCTransport) isPendingLocked(addr string) bool {
	po, ok := t.pendingOffers[addr]
	if !ok {
		return false
	}
	if time.Since(po.createdAt) > t.pendingOfferTTL {
		delete(t.pendingOffers, addr)
		return false
	}
	return true
}

func (t *memoryWebRTCTransport) HasActiveOrPending(addr string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	if _, open := t.openPeers[addr]; open {
		return true
	}
	return t.isPendingLocked(addr)
}

func (t *memoryWebRTCTransport) PendingLocalOffer(addr string) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ""
	}
	if _, open := t.openPeers[addr]; open {
		return ""
	}
	if !t.isPendingLocked(addr) {
		return ""
	}
	return t.pendingOffers[addr].sdp
}

func (t *memoryWebRTCTransport) CreateOffer(peerAddr string) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return "", errors.New("memrtc: transport closed")
	}
	if _, open := t.openPeers[peerAddr]; open || t.isPendingLocked(peerAddr) {
		return "", fmt.Errorf("memrtc: peer %s already active or pending", peerAddr)
	}
	sdp := fmt.Sprintf("mem-offer:%s->%s", t.addr, peerAddr)
	t.pendingOffers[peerAddr] = memPendingOffer{sdp: sdp, createdAt: time.Now()}
	return sdp, nil
}

func (t *memoryWebRTCTransport) AcceptOffer(peerAddr, offerSDP string) (string, error) {
	remote := t.bus.get(peerAddr)
	if remote == nil {
		return "", fmt.Errorf("memrtc: unknown peer %s", peerAddr)
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return "", errors.New("memrtc: transport closed")
	}
	if _, open := t.openPeers[peerAddr]; !open && t.isPendingLocked(peerAddr) && t.addr > peerAddr {
		t.mu.Unlock()
		return "", fmt.Errorf("memrtc: offer glare with %s", peerAddr)
	}
	delete(t.pendingOffers, peerAddr)
	// Like real WebRTC, the DataChannel is NOT open yet until the offerer calls AcceptAnswer;
	// leaving openPeers unset ensures the answer signal is relayed through the mesh.
	t.pendingAnswers[peerAddr] = time.Now()
	t.mu.Unlock()

	return fmt.Sprintf("mem-answer:%s->%s", t.addr, peerAddr), nil
}

func (t *memoryWebRTCTransport) AcceptAnswer(peerAddr, answerSDP string) error {
	remote := t.bus.get(peerAddr)
	if remote == nil {
		return fmt.Errorf("memrtc: unknown peer %s", peerAddr)
	}

	first, second := t, remote
	if remote.addr < t.addr {
		first, second = remote, t
	}
	first.mu.Lock()
	second.mu.Lock()
	if t.closed || remote.closed {
		second.mu.Unlock()
		first.mu.Unlock()
		return fmt.Errorf("memrtc: peer %s closed", peerAddr)
	}
	if _, pending := t.pendingOffers[peerAddr]; !pending {
		if _, open := t.openPeers[peerAddr]; open {
			second.mu.Unlock()
			first.mu.Unlock()
			return nil
		}
		second.mu.Unlock()
		first.mu.Unlock()
		return fmt.Errorf("memrtc: no pending offer for %s", peerAddr)
	}
	if _, answered := remote.pendingAnswers[t.addr]; !answered {
		delete(t.pendingOffers, peerAddr)
		second.mu.Unlock()
		first.mu.Unlock()
		return fmt.Errorf("memrtc: remote %s no longer has pending answer", peerAddr)
	}
	delete(t.pendingOffers, peerAddr)
	delete(remote.pendingOffers, t.addr)
	delete(remote.pendingAnswers, t.addr)
	t.openPeers[peerAddr] = remote
	remote.openPeers[t.addr] = t
	onOpenLocal := t.onOpen
	onOpenRemote := remote.onOpen
	second.mu.Unlock()
	first.mu.Unlock()

	if onOpenLocal != nil {
		go func() {
			t.mu.RLock()
			_, stillOpen := t.openPeers[peerAddr]
			t.mu.RUnlock()
			if stillOpen {
				onOpenLocal(peerAddr)
			}
		}()
	}
	if onOpenRemote != nil {
		go func() {
			remote.mu.RLock()
			_, stillOpen := remote.openPeers[t.addr]
			remote.mu.RUnlock()
			if stillOpen {
				onOpenRemote(t.addr)
			}
		}()
	}
	return nil
}

// ConnectDirect opens a symmetric link directly (for initial mesh seeding or /ws gateway links).
func (t *memoryWebRTCTransport) ConnectDirect(other *memoryWebRTCTransport) {
	if other == nil || t == other {
		return
	}
	first, second := t, other
	if other.addr < t.addr {
		first, second = other, t
	}
	first.mu.Lock()
	second.mu.Lock()
	if first.closed || second.closed {
		second.mu.Unlock()
		first.mu.Unlock()
		return
	}
	delete(first.pendingOffers, second.addr)
	delete(second.pendingOffers, first.addr)
	first.openPeers[second.addr] = second
	second.openPeers[first.addr] = first
	second.mu.Unlock()
	first.mu.Unlock()
}

func (t *memoryWebRTCTransport) Send(addr string, data []byte) error {
	t.mu.RLock()
	if t.closed {
		t.mu.RUnlock()
		return errNoPeer
	}
	other, ok := t.openPeers[addr]
	t.mu.RUnlock()
	if !ok || other == nil {
		return errNoPeer
	}
	cp := append([]byte(nil), data...)
	select {
	case other.inbox <- memFrame{from: t.addr, data: cp}:
	case <-other.closeCh:
		return errNoPeer
	default:
		// Drop if remote inbox is saturated (matches real UDP/SCTP backpressure).
	}
	return nil
}

func (t *memoryWebRTCTransport) Broadcast(data []byte) {
	for _, p := range t.Peers() {
		_ = t.Send(p, data)
	}
}

func (t *memoryWebRTCTransport) Peers() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.closed {
		return nil
	}
	out := make([]string, 0, len(t.openPeers))
	for addr := range t.openPeers {
		out = append(out, addr)
	}
	return out
}

func (t *memoryWebRTCTransport) ClearPending() {
	t.mu.Lock()
	t.pendingOffers = make(map[string]memPendingOffer)
	t.pendingAnswers = make(map[string]time.Time)
	t.mu.Unlock()
}

func (t *memoryWebRTCTransport) ClosePeer(addr string) {
	t.mu.Lock()
	other, wasOpen := t.openPeers[addr]
	delete(t.openPeers, addr)
	delete(t.pendingOffers, addr)
	delete(t.pendingAnswers, addr)
	onClose := t.onClose
	t.mu.Unlock()

	if wasOpen && onClose != nil {
		go onClose(addr)
	}
	if other != nil {
		other.mu.Lock()
		_, otherOpen := other.openPeers[t.addr]
		delete(other.openPeers, t.addr)
		delete(other.pendingOffers, t.addr)
		delete(other.pendingAnswers, t.addr)
		otherOnClose := other.onClose
		other.mu.Unlock()
		if otherOpen && otherOnClose != nil {
			go otherOnClose(t.addr)
		}
	}
}

func (t *memoryWebRTCTransport) Close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	close(t.closeCh)
	t.onData = nil
	t.onOpen = nil
	t.onClose = nil
	remotes := make([]*memoryWebRTCTransport, 0, len(t.openPeers))
	for _, r := range t.openPeers {
		remotes = append(remotes, r)
	}
	t.openPeers = make(map[string]*memoryWebRTCTransport)
	t.pendingOffers = make(map[string]memPendingOffer)
	t.mu.Unlock()

	for _, r := range remotes {
		r.mu.Lock()
		_, wasOpen := r.openPeers[t.addr]
		delete(r.openPeers, t.addr)
		delete(r.pendingOffers, t.addr)
		otherOnClose := r.onClose
		r.mu.Unlock()
		if wasOpen && otherOnClose != nil {
			go otherOnClose(t.addr)
		}
	}
	t.wg.Wait()
}
