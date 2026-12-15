package daemon

import (
	"context"
	"log"
	"runtime"
	"sync"
	"time"

	"github.com/datf/cotilla-protocol/internal/buildinfo"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	rtc "github.com/datf/cotilla-protocol/pkg/cotillartc"
)

// NodeDaemon runs a headless Cotilla P2P overlay node.
type NodeDaemon struct {
	id         *cot.Identity
	signaling  string
	node       *cot.Node
	transport  *rtc.PionTransport
	media      *rtc.CallMediaTransport
	solicitCh  chan struct{}
	mu         sync.Mutex
	loopCancel context.CancelFunc
	loopWG     sync.WaitGroup
	closed     bool
}

// NewNodeDaemon initializes a headless P2P overlay node with WebRTC transport and call media support.
func NewNodeDaemon(id *cot.Identity, signalingURL string, trOpts rtc.TransportOptions, roomID string, roomKey cot.RoomKey, hooks cot.Hooks) (*NodeDaemon, error) {
	cfg := cot.DefaultConfig()
	var node *cot.Node
	solicitCh := make(chan struct{}, 1)

	tr, err := rtc.NewWithOptions(id.Address(), trOpts, func(from string, data []byte) {
		if node != nil {
			node.HandleWire(from, data)
		}
	})
	if err != nil {
		return nil, err
	}

	media := rtc.NewCallMediaTransport(id.Address(), nil, func(scopeID, target, kind, payload string) error {
		if node == nil {
			return nil
		}
		return node.SendCallSignal(scopeID, target, kind, payload)
	})
	media.SetICEServers(trOpts.ICEServers)

	tr.OnOpen(func(addr string) {
		if node != nil {
			node.AddPeer(addr)
			_ = node.RequestCatchUp()
			go node.BroadcastPeerInfo()
		}
	})
	tr.OnClose(func(addr string) {
		if node != nil {
			node.RemovePeer(addr)
		}
	})

	if hooks.OnAnchorIntro == nil {
		hooks.OnAnchorIntro = func(anchors []string, fallback bool) {
			log.Printf("[%s] received anchor intro: %d anchors, fallback=%v", id.Address()[:8], len(anchors), fallback)
		}
	}
	if hooks.OnAnchorDeficit == nil {
		hooks.OnAnchorDeficit = func(currentAnchors, activePeers int) {
			log.Printf("[%s] anchor deficit detected: %d anchors, %d active peers", id.Address()[:8], currentAnchors, activePeers)
			select {
			case solicitCh <- struct{}{}:
			default:
			}
		}
	}
	if hooks.Log == nil {
		hooks.Log = func(msg string) {
			log.Printf("[%s] %s", id.Address()[:8], msg)
		}
	}

	d := &NodeDaemon{
		id:        id,
		signaling: signalingURL,
		transport: tr,
		media:     media,
		solicitCh: solicitCh,
	}
	if hooks.OnAnchorSolicit == nil {
		hooks.OnAnchorSolicit = func(needed int) {
			select {
			case d.solicitCh <- struct{}{}:
			default:
			}
		}
	}

	hooks = media.AttachNode(nil, hooks)
	node = cot.NewNode(id, roomID, roomKey, cfg, tr, hooks)
	d.node = node
	return d, nil
}

// Node returns the underlying cotilla.Node.
func (d *NodeDaemon) Node() *cot.Node { return d.node }

// Transport returns the underlying PionTransport.
func (d *NodeDaemon) Transport() *rtc.PionTransport { return d.transport }

// Identity returns the node's Ed25519 identity.
func (d *NodeDaemon) Identity() *cot.Identity { return d.id }

// HealthStatus returns a JSON-serializable snapshot of node health.
func (d *NodeDaemon) HealthStatus() map[string]any {
	return map[string]any{
		"status":     "ok",
		"address":    d.id.Address(),
		"peers":      d.transport.Peers(),
		"anchors":    d.node.AnchorPeers(),
		"fallback":   d.node.IsFallbackMode(),
		"call_stats": d.media.Stats(),
	}
}

// Start launches the signaling bootstrap loop and mesh supervisor.
func (d *NodeDaemon) Start(ctx context.Context, supervisorInterval time.Duration) {
	if supervisorInterval <= 0 {
		supervisorInterval = 3 * time.Second
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	loopCtx, cancel := context.WithCancel(ctx)
	d.loopCancel = cancel
	d.loopWG.Add(1)
	d.mu.Unlock()

	go func() {
		defer d.loopWG.Done()
		d.bootstrapLoop(loopCtx)
	}()
	d.node.StartMeshSupervisor(loopCtx, supervisorInterval)
}

// Close shuts down the node daemon cleanly and waits boundedly for background loops.
func (d *NodeDaemon) Close() {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	cancel := d.loopCancel
	d.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if d.node != nil {
		d.node.StopMeshSupervisor()
	}
	if d.media != nil {
		d.media.Close()
	}
	if d.transport != nil {
		d.transport.Close()
	}
	done := make(chan struct{})
	go func() {
		d.loopWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		buf := make([]byte, 64*1024)
		n := runtime.Stack(buf, true)
		log.Printf("[NodeDaemon] ERROR: Close() timed out waiting for bootstrapLoop after 3s:\n%s", string(buf[:n]))
	}
}

func (d *NodeDaemon) hasGatewayConn() bool {
	if d.node == nil || d.transport == nil {
		return false
	}
	for _, p := range d.transport.Peers() {
		if d.node.IsGatewayPeer(p) {
			return true
		}
	}
	return false
}

func (d *NodeDaemon) bootstrapLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if d.hasGatewayConn() {
			select {
			case <-ctx.Done():
				return
			case <-d.solicitCh:
				d.node.QueryPeers()
				continue
			case <-time.After(3 * time.Second):
				continue
			}
		}

		if len(d.transport.Peers()) > 0 {
			select {
			case <-ctx.Done():
				return
			case <-d.solicitCh:
			case <-time.After(3 * time.Second):
				continue
			}
		}

		serverAddr, err := rtc.DialSignalingWS(
			ctx,
			d.signaling,
			d.id,
			d.transport,
			d.node,
			rtc.WithUserAgent(buildinfo.UserAgent("cotilla")),
		)
		if err != nil {
			log.Printf("[%s] signaling connection error (will retry): %v", d.id.Address()[:8], err)
		} else {
			log.Printf("[%s] connected to signaling gateway %s via WebRTC DataChannel", d.id.Address()[:8], serverAddr[:8])
			d.node.AddPeer(serverAddr)
			d.node.QueryPeers()
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}
