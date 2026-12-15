package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/perfcheck"
	"github.com/datf/cotilla-protocol/internal/signaling"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	rtc "github.com/datf/cotilla-protocol/pkg/cotillartc"
)

// TestPerf_NodeDaemon_PeerExhaustionReconnectAndLeaks verifies against the production
// signaling.Hub that a NodeDaemon whose active WebRTC peers are all closed (even in fallbackMode)
// automatically reconnects via /ws, rejoins the mesh with >= 2 non-gateway peers, maintains a
// single connected component (Components == 1), delivers encrypted chat, and shuts down with 0 leaks.
func TestPerf_NodeDaemon_PeerExhaustionReconnectAndLeaks(t *testing.T) {
	perfcheck.RegisterLeakCheck(t)
	baseG := perfcheck.CaptureGoroutines()

	hub := signaling.NewHubWithTarget(4)
	supCtx, supCancel := context.WithCancel(context.Background())
	hub.StartSupervisor(supCtx, 250*time.Millisecond)
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleWS)
	mux.HandleFunc("/health", hub.HandleHealth)
	srv := httptest.NewServer(mux)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

	roomID := "node-perf-reconnect"
	roomKey, _ := cot.GenerateRoomKey()

	ctx, cancel := context.WithCancel(context.Background())

	const count = 4
	daemons := make([]*NodeDaemon, count)
	var postReconnectRx [count]atomic.Int64
	const probeText = "node-daemon-post-reconnect-probe"

	for i := 0; i < count; i++ {
		idx := i
		id, _ := cot.NewIdentity()
		d, err := NewNodeDaemon(id, wsURL, rtc.TransportOptions{}, roomID, roomKey, cot.Hooks{
			OnMessage: func(env *cot.Envelope, plaintext []byte) {
				var chat cot.ChatPayload
				if json.Unmarshal(plaintext, &chat) == nil && chat.Text == probeText {
					postReconnectRx[idx].Add(1)
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		d.Start(ctx, 250*time.Millisecond)
		daemons[i] = d
	}
	t.Cleanup(func() {
		cancel()
		for _, d := range daemons {
			if d != nil {
				d.Close()
			}
		}
		supCancel()
		hub.Close()
		srv.Close()
		baseG.AssertSettled(t, 8, 8*time.Second)
	})

	nonGWPeers := func(d *NodeDaemon) []string {
		var out []string
		for _, p := range d.transport.Peers() {
			if !d.node.IsGatewayPeer(p) {
				out = append(out, p)
			}
		}
		return out
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if len(nonGWPeers(daemons[3])) >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if got := len(nonGWPeers(daemons[3])); got < 2 {
		t.Fatalf("daemon[3] initial non-gateway peers=%d, want >=2", got)
	}

	// Sever all peers on daemon[3] and put it in fallbackMode -> must reconnect via /ws and heal.
	daemons[3].node.SetFallbackMode(true)
	for _, p := range daemons[3].transport.Peers() {
		daemons[3].transport.ClosePeer(p)
		daemons[3].node.RemovePeer(p)
	}

	healDeadline := time.Now().Add(20 * time.Second)
	var metrics perfcheck.GraphMetrics
	for time.Now().Before(healDeadline) {
		adj := make(map[string][]string, count)
		for _, d := range daemons {
			adj[d.id.Address()] = nonGWPeers(d)
		}
		metrics = perfcheck.AnalyzeGraph(adj)
		if len(nonGWPeers(daemons[3])) >= 2 && metrics.Components == 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(nonGWPeers(daemons[3])) < 2 || metrics.Components != 1 {
		t.Fatalf("daemon[3] failed to rejoin single connected mesh after peer exhaustion (nonGW=%d, components=%d)",
			len(nonGWPeers(daemons[3])), metrics.Components)
	}

	// Verify encrypted message sent by daemon[3] reaches all other 3 daemons.
	if _, err := daemons[3].node.SendMessage(probeText); err != nil {
		t.Fatalf("daemon[3] SendMessage: %v", err)
	}
	msgDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(msgDeadline) {
		if postReconnectRx[0].Load() > 0 && postReconnectRx[1].Load() > 0 && postReconnectRx[2].Load() > 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	for i := 0; i < 3; i++ {
		if postReconnectRx[i].Load() == 0 {
			t.Fatalf("daemon[%d] did not receive post-reconnect message from daemon[3]", i)
		}
	}
}
