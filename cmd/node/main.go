// Command node runs a headless Cotilla node daemon.
//
// In accordance with ADR-0014:
//   - All nodes operate symmetrically in the P2P overlay mesh.
//   - Nodes bootstrap through the signaling server, acquire anchor links, and join channels
//     via epidemic gossip.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/datf/cotilla-protocol/internal/buildinfo"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	rtc "github.com/datf/cotilla-protocol/pkg/cotillartc"
)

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

func newNodeDaemon(id *cot.Identity, signalingURL string, stuns []string, roomID string, roomKey cot.RoomKey, hooks cot.Hooks) *NodeDaemon {
	d, err := newNodeDaemonWithOptions(id, signalingURL, rtc.TransportOptions{
		ICEServers: rtc.STUNURLsToICEServers(stuns),
	}, roomID, roomKey, hooks)
	if err != nil {
		log.Fatalf("failed to initialize node transport: %v", err)
	}
	return d
}

func newNodeDaemonWithOptions(id *cot.Identity, signalingURL string, trOpts rtc.TransportOptions, roomID string, roomKey cot.RoomKey, hooks cot.Hooks) (*NodeDaemon, error) {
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

func main() {
	showVersion := flag.Bool("version", false, "print build version and exit")
	signalingURL := flag.String("signaling", "ws://localhost:8080/ws", "signaling WebSocket URL")
	port := flag.String("port", "8081", "HTTP health/status listen port")
	defaultSTUN := rtc.DefaultSTUNCSV
	if envSTUN, ok := os.LookupEnv("COTILLA_STUN"); ok {
		defaultSTUN = envSTUN
	}
	stunServer := flag.String("stun", defaultSTUN, "comma-separated STUN server URLs (empty disables STUN)")
	turnServer := flag.String("turn", os.Getenv("COTILLA_TURN"), "optional comma-separated TURN server URLs")
	turnUser := flag.String("turn-username", os.Getenv("COTILLA_TURN_USERNAME"), "optional TURN username")
	turnCred := flag.String("turn-credential", os.Getenv("COTILLA_TURN_CREDENTIAL"), "optional TURN credential")
	iceUDPPort := flag.Int("ice-udp-port", 0, "optional single UDP port for WebRTC ICE multiplexing (0 = ephemeral)")
	nat1to1IP := flag.String("nat-1to1-ip", os.Getenv("COTILLA_NAT_1TO1_IP"), "optional comma-separated public IP(s) for ICE host candidates")
	seed := flag.String("seed", "", "identity seed (optional hex)")
	pprofAddr := flag.String("pprof", "", "optional pprof HTTP listen address (e.g. 127.0.0.1:6062)")
	flag.Parse()

	if *showVersion {
		fmt.Printf("cotilla-node %s\n", buildinfo.String())
		return
	}

	if *pprofAddr != "" {
		go func() {
			mux := http.NewServeMux()
			mux.HandleFunc("/debug/pprof/", pprof.Index)
			mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
			mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
			mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
			mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
			log.Printf("Cotilla node pprof listening on %s", *pprofAddr)
			_ = http.ListenAndServe(*pprofAddr, mux)
		}()
	}

	var id *cot.Identity
	var err error
	if *seed != "" {
		seedBytes, errHex := hex.DecodeString(*seed)
		if errHex != nil {
			seedBytes = []byte(*seed)
		}
		id, err = cot.NewIdentityFromSeed(seedBytes)
	} else {
		id, err = cot.NewIdentity()
	}
	if err != nil {
		log.Fatalf("failed to initialize identity: %v", err)
	}

	trOpts := rtc.TransportOptions{
		ICEServers: rtc.ParseICEServers(*stunServer, *turnServer, *turnUser, *turnCred),
		UDPPort:    *iceUDPPort,
		NAT1To1IPs: rtc.ParseCSV(*nat1to1IP),
	}

	dummyKey, _ := cot.GenerateRoomKey()
	daemon, err := newNodeDaemonWithOptions(id, *signalingURL, trOpts, "network-mesh", dummyKey, cot.Hooks{})
	if err != nil {
		log.Fatalf("failed to initialize node daemon: %v", err)
	}
	node := daemon.node
	tr := daemon.transport

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start signaling bootstrap loop & mesh supervisor
	daemon.Start(ctx, 3*time.Second)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":     "ok",
			"address":    id.Address(),
			"peers":      tr.Peers(),
			"anchors":    node.AnchorPeers(),
			"fallback":   node.IsFallbackMode(),
			"call_stats": daemon.media.Stats(),
		})
	})

	server := &http.Server{
		Addr:    ":" + *port,
		Handler: mux,
	}

	go func() {
		log.Printf("Cotilla daemon [%s] listening on :%s", id.Address()[:8], *port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	log.Println("Shutting down node daemon...")
	cancel()
	daemon.Close()
	_ = server.Shutdown(context.Background())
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

		// Skip reconnecting to signaling while healthy P2P mesh links are active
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
			rtc.WithUserAgent(buildinfo.UserAgent("cotilla-node")),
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
