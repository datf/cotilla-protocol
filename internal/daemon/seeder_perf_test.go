package daemon

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/perfcheck"
	"github.com/datf/cotilla-protocol/internal/signaling"
	"github.com/datf/cotilla-protocol/pkg/cotilla"
	"github.com/datf/cotilla-protocol/pkg/cotillartc"
)

// TestPerf_Seeder_ConcurrentWavesAndLeaks benchmarks SeederDaemon serving a ~320 KB bundle
// to concurrent multi-peer leecher waves over real Pion WebRTC DataChannels against the
// production signaling.Hub, lets the library's own BootstrapApp + ExpandingBroadcaster drive
// manifest discovery, verifies swarm failover after SeederDaemon stops, and checks bounded
// heap growth and 0 goroutine leaks.
func TestPerf_Seeder_ConcurrentWavesAndLeaks(t *testing.T) {
	perfcheck.RegisterLeakCheck(t)
	baseG := perfcheck.CaptureGoroutines()

	bundleSize := 320 * 1024 // matches cotilla-svelte.html single-file bundle
	waves := 2
	peersPerWave := 3
	if !testing.Short() {
		waves = 3
		peersPerWave = 4
	}

	tmpDir := t.TempDir()
	pubHex, privHex, err := cotilla.GeneratePublisherKeypair()
	if err != nil {
		t.Fatalf("GeneratePublisherKeypair: %v", err)
	}
	bundleBytes := make([]byte, bundleSize)
	_, _ = rand.Read(bundleBytes)
	bundlePath := filepath.Join(tmpDir, "app.html")
	if err := os.WriteFile(bundlePath, bundleBytes, 0600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}

	manifest, err := cotilla.SignAppBundle(privHex, "cotilla-svelte", "stable", "1.0.0", 1, bundleBytes, "text/html", cotilla.FormatSingleHTMLV1, 24*time.Hour)
	if err != nil {
		t.Fatalf("SignAppBundle: %v", err)
	}
	manifestBytes, _ := json.Marshal(manifest)
	manifestPath := filepath.Join(tmpDir, "app.manifest.json")
	if err := os.WriteFile(manifestPath, manifestBytes, 0600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	hub := signaling.NewHubWithTarget(8)
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleWS)
	mux.HandleFunc("/health", hub.HandleHealth)
	sigSrv := httptest.NewServer(mux)
	t.Cleanup(func() {
		hub.Close()
		sigSrv.Close()
		baseG.AssertSettled(t, 8, 8*time.Second)
	})
	wsURL := "ws" + strings.TrimPrefix(sigSrv.URL, "http") + "/ws"

	seeder, err := NewSeederDaemon(SeederOptions{
		SignalingURL: wsURL,
		BundlePath:   bundlePath,
		ManifestPath: manifestPath,
	})
	if err != nil {
		t.Fatalf("NewSeederDaemon: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		seeder.Close()
	})
	seeder.Start(ctx)

	// Wait for seeder to connect to signaling.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && len(seeder.transport.Peers()) == 0 {
		time.Sleep(30 * time.Millisecond)
	}
	if len(seeder.transport.Peers()) == 0 {
		t.Fatal("seeder failed to connect to signaling gateway")
	}

	heapStart := perfcheck.TakeHeapSnapshot()
	var totalBytes atomic.Int64
	totalStart := time.Now()

	type leecherHandle struct {
		node *cotilla.Node
		tr   *cotillartc.PionTransport
	}
	var swarmHolders []*leecherHandle
	t.Cleanup(func() {
		for _, h := range swarmHolders {
			h.node.StopMeshSupervisor()
			h.tr.Close()
		}
	})

	runWave := func(waveIdx int, keepAlive bool) {
		waveStart := time.Now()
		var wg sync.WaitGroup
		var errs atomic.Int64
		var holdersMu sync.Mutex

		for p := 0; p < peersPerWave; p++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				id, _ := cotilla.NewIdentity()
				doneCh := make(chan []byte, 1)

				var node *cotilla.Node
				tr := cotillartc.New(id.Address(), nil, func(from string, data []byte) {
					if node != nil {
						node.HandleWire(from, data)
					}
				})
				cfg := cotilla.DefaultConfig()
				cfg.BroadcastHopTimeout = 120 * time.Millisecond
				node = cotilla.NewNode(id, cotilla.DefaultAppDistRoomID, cotilla.AppDistRoomKeyFor(cotilla.DefaultAppDistRoomID), cfg, tr, cotilla.Hooks{
					OnAppBundleReady: func(m *cotilla.AppManifest, data []byte) {
						if err := cotilla.VerifyAppBundleWithKeys(m, data, []string{pubHex}, "cotilla-svelte", "1.0.0", "stable", 1, time.Now().UnixMilli()); err == nil {
							select {
							case doneCh <- data:
							default:
							}
						}
					},
				})
				cleanupPeer := func() {
					node.StopMeshSupervisor()
					tr.Close()
				}
				tr.OnOpen(func(addr string) {
					node.AddPeer(addr)
					if node.IsGatewayPeer(addr) {
						node.QueryPeers()
					} else {
						// Kick manifest discovery once the first mesh peer opens; ExpandingBroadcaster handles retries.
						node.RequestAppManifest(cotilla.DefaultAppDistRoomID, "cotilla-svelte", "stable", 1)
					}
				})
				tr.OnClose(func(addr string) { node.RemovePeer(addr) })

				if _, err := node.BootstrapApp(cotilla.AppBootstrapConfig{
					AppName:         "cotilla-svelte",
					Version:         "1.0.0",
					MinSeq:          1,
					ValidSignatures: []string{pubHex},
					SeederGroup:     cotilla.SeederGroupConfig{Name: cotilla.DefaultAppDistRoomID, Channel: "stable"},
				}); err != nil {
					errs.Add(1)
					cleanupPeer()
					return
				}

				dCtx, dCancel := context.WithTimeout(ctx, 15*time.Second)
				defer dCancel()
				if _, err := cotillartc.DialSignalingWS(dCtx, wsURL, id, tr, node); err != nil {
					errs.Add(1)
					cleanupPeer()
					return
				}

				select {
				case got := <-doneCh:
					if !bytes.Equal(got, bundleBytes) {
						errs.Add(1)
						cleanupPeer()
						return
					}
					totalBytes.Add(int64(len(got)))
					if keepAlive {
						holdersMu.Lock()
						swarmHolders = append(swarmHolders, &leecherHandle{node: node, tr: tr})
						holdersMu.Unlock()
					} else {
						cleanupPeer()
					}
				case <-time.After(20 * time.Second):
					errs.Add(1)
					cleanupPeer()
				}
			}()
		}
		wg.Wait()
		if e := errs.Load(); e > 0 {
			t.Fatalf("wave %d had %d failed leecher(s)", waveIdx, e)
		}
		t.Logf("Seeder Wave %d (%d concurrent peers x %d KB, keepAlive=%v) completed in %v",
			waveIdx+1, peersPerWave, bundleSize/1024, keepAlive, time.Since(waveStart))
	}

	for w := 0; w < waves; w++ {
		// Keep the final seeder-backed wave online so they act as swarm seeders after SeederDaemon stops.
		runWave(w, w == waves-1)
	}

	// Stop SeederDaemon and verify a fresh swarm-only failover wave downloads purely from prior leechers.
	cancel()
	seeder.Close()
	// Reset context for the swarm-only wave's signaling dials.
	ctx, cancel = context.WithCancel(context.Background())
	runWave(waves, false)

	elapsed := time.Since(totalStart)
	heapEnd := perfcheck.TakeHeapSnapshot()
	mbps := float64(totalBytes.Load()) / (1024 * 1024) / elapsed.Seconds()

	for _, h := range swarmHolders {
		h.node.StopMeshSupervisor()
		h.tr.Close()
	}
	swarmHolders = nil
	cancel()
	hub.Close()
	sigSrv.Close()

	perfcheck.AssertHeapGrowthBounded(t, heapStart, heapEnd, 48*1024, "Seeder concurrent waves")
	t.Logf("Seeder Total (incl. swarm failover wave): %d waves x %d peers = %.2f MB in %v (%.2f MB/s) | Heap: %d -> %d KB",
		waves+1, peersPerWave, float64(totalBytes.Load())/(1024*1024), elapsed, mbps, heapStart.HeapAllocKB, heapEnd.HeapAllocKB)
}
