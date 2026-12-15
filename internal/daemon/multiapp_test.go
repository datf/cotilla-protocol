package daemon

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/appsign"
	"github.com/datf/cotilla-protocol/internal/perfcheck"
	"github.com/datf/cotilla-protocol/pkg/cotilla"
	"github.com/datf/cotilla-protocol/pkg/cotillartc"
)

func TestAppsHandler_MultiSubfolderRoutingManifestAndFallback(t *testing.T) {
	root := t.TempDir()
	appsDir := filepath.Join(root, "apps")
	stateDir := filepath.Join(root, "state")

	// bootstrap/
	bootDir := filepath.Join(appsDir, "bootstrap")
	_ = os.MkdirAll(bootDir, 0755)
	_ = os.WriteFile(filepath.Join(bootDir, "index.html"), []byte("<html>bootstrap-page</html>"), 0644)
	_ = os.WriteFile(filepath.Join(bootDir, "app.json"), []byte(`{"app_id":"bootstrap","seedable":false}`), 0644)

	// webchat/
	wcDir := filepath.Join(appsDir, "webchat")
	_ = os.MkdirAll(wcDir, 0755)
	_ = os.WriteFile(filepath.Join(wcDir, "index.html"), []byte("<html>webchat-spa</html>"), 0644)
	_ = os.WriteFile(filepath.Join(wcDir, "cotilla.wasm"), []byte("\x00asm\x01\x00\x00\x00testwasm"), 0644)
	_ = os.WriteFile(filepath.Join(wcDir, "bundle.html"), []byte("<html>webchat-bundle</html>"), 0644)
	_ = os.WriteFile(filepath.Join(wcDir, "app.json"), []byte(`{"app_id":"cotilla-webchat","version":"0.5.0","entry_bundle":"bundle.html","seedable":true}`), 0644)

	reg, err := appsign.NewAppRegistry(appsign.RegistryOptions{
		AppsDir:          appsDir,
		PublisherKeyPath: filepath.Join(stateDir, "publisher.json"),
		AutoSign:         true,
		ManifestTTL:      time.Hour,
	})
	if err != nil {
		t.Fatalf("NewAppRegistry: %v", err)
	}

	h := NewAppsHandler(reg, "webchat")

	// 1. GET / serves webchat (default-app)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "webchat-spa") {
		t.Fatalf("GET /: code=%d body=%q", rec.Code, rec.Body.String())
	}

	// 2. GET /cotilla.wasm serves webchat/cotilla.wasm gzipped when Accept-Encoding: gzip
	reqWasm := httptest.NewRequest(http.MethodGet, "/cotilla.wasm", nil)
	reqWasm.Header.Set("Accept-Encoding", "gzip")
	recWasm := httptest.NewRecorder()
	h.ServeHTTP(recWasm, reqWasm)
	if recWasm.Code != http.StatusOK || recWasm.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("GET /cotilla.wasm: code=%d encoding=%q", recWasm.Code, recWasm.Header().Get("Content-Encoding"))
	}
	gz, err := gzip.NewReader(recWasm.Body)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	rawWasm, _ := io.ReadAll(gz)
	_ = gz.Close()
	if !strings.HasPrefix(string(rawWasm), "\x00asm") {
		t.Fatalf("unexpected wasm payload: %q", string(rawWasm))
	}

	// 3. GET /bootstrap/ still serves bootstrap
	recBoot := httptest.NewRecorder()
	h.ServeHTTP(recBoot, httptest.NewRequest(http.MethodGet, "/bootstrap/", nil))
	if recBoot.Code != http.StatusOK || !strings.Contains(recBoot.Body.String(), "bootstrap-page") {
		t.Fatalf("GET /bootstrap/: code=%d body=%q", recBoot.Code, recBoot.Body.String())
	}

	// 4. GET /webchat/manifest.json returns auto-signed manifest JSON
	recMan := httptest.NewRecorder()
	h.ServeHTTP(recMan, httptest.NewRequest(http.MethodGet, "/webchat/manifest.json", nil))
	if recMan.Code != http.StatusOK {
		t.Fatalf("GET /webchat/manifest.json: code=%d", recMan.Code)
	}
	var m cotilla.AppManifest
	if err := json.Unmarshal(recMan.Body.Bytes(), &m); err != nil {
		t.Fatalf("decode manifest: %v", err)
	}
	if m.AppID != "cotilla-webchat" || m.Version != "0.5.0" || m.PubKey != reg.PublisherPubKey() {
		t.Fatalf("unexpected manifest: %+v", m)
	}

	// 5. Missing default-app gracefully falls back to bootstrap
	h.SetDefaultApp("nonexistent")
	recFallback := httptest.NewRecorder()
	h.ServeHTTP(recFallback, httptest.NewRequest(http.MethodGet, "/", nil))
	if recFallback.Code != http.StatusOK || !strings.Contains(recFallback.Body.String(), "bootstrap-page") {
		t.Fatalf("fallback GET /: code=%d body=%q", recFallback.Code, recFallback.Body.String())
	}
}

func TestAllInOneServerAndSeeder_3PeerBootstrapAndZeroGatewayRelay(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-peer WebRTC all-in-one test in -short mode")
	}

	root := t.TempDir()
	appsDir := filepath.Join(root, "apps")
	stateDir := filepath.Join(root, "state")

	bootDir := filepath.Join(appsDir, "bootstrap")
	_ = os.MkdirAll(bootDir, 0755)
	_ = os.WriteFile(filepath.Join(bootDir, "index.html"), []byte("<html>boot</html>"), 0644)
	_ = os.WriteFile(filepath.Join(bootDir, "app.json"), []byte(`{"app_id":"bootstrap","seedable":false}`), 0644)

	wcDir := filepath.Join(appsDir, "webchat")
	_ = os.MkdirAll(wcDir, 0755)
	bundlePayload := []byte("<!doctype html><html><body>" + strings.Repeat("COTILLA-WEBCHAT-ALL-IN-ONE-", 512) + "</body></html>")
	_ = os.WriteFile(filepath.Join(wcDir, "index.html"), []byte("<html>spa</html>"), 0644)
	_ = os.WriteFile(filepath.Join(wcDir, "bundle.html"), bundlePayload, 0644)
	_ = os.WriteFile(filepath.Join(wcDir, "app.json"), []byte(`{"app_id":"cotilla-webchat","version":"1.0.0","entry_bundle":"bundle.html","seedable":true}`), 0644)

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	cfg := DefaultConfig()
	cfg.Addr = addr
	cfg.AppsDir = appsDir
	cfg.DefaultApp = "webchat"
	cfg.SeedApps = true
	cfg.PublisherKey = filepath.Join(stateDir, "publisher.json")
	cfg.AutoSign = true
	cfg.STUN = ""

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(ctx, cfg, map[string]bool{})
	}()

	// Wait for /health and /webchat/manifest.json
	var manifest cotilla.AppManifest
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(fmt.Sprintf("http://%s/webchat/manifest.json", addr))
		if err == nil && resp.StatusCode == http.StatusOK {
			_ = json.NewDecoder(resp.Body).Decode(&manifest)
			_ = resp.Body.Close()
			if manifest.PubKey != "" {
				break
			}
		} else if resp != nil {
			_ = resp.Body.Close()
		}
		time.Sleep(50 * time.Millisecond)
	}
	if manifest.PubKey == "" {
		cancel()
		<-runDone
		t.Fatal("timed out waiting for auto-signed /webchat/manifest.json")
	}

	// Spin up 3 bootstrap peers (per AGENTS.md §1: never test only 2 peers) and verify all 3 download the bundle.
	wsURL := fmt.Sprintf("ws://%s/ws", addr)
	const numPeers = 3
	type peerState struct {
		id   *cotilla.Identity
		tr   *cotillartc.PionTransport
		node *cotilla.Node
		got  chan []byte
	}
	peers := make([]*peerState, numPeers)
	var gatewayChannelRelayErr sync.Mutex
	var relayedErr error

	for i := 0; i < numPeers; i++ {
		id, _ := cotilla.NewIdentity()
		ps := &peerState{id: id, got: make(chan []byte, 1)}
		tr, err := cotillartc.NewWithOptions(id.Address(), cotillartc.TransportOptions{}, func(from string, data []byte) {
			if ps.node != nil {
				if ps.node.IsGatewayPeer(from) {
					if pkt, err := cotilla.UnmarshalPacket(data); err == nil && pkt.ChannelHash != 0 {
						gatewayChannelRelayErr.Lock()
						relayedErr = fmt.Errorf("gateway %s relayed ChannelHash=%d packet (port=%s)", from[:8], pkt.ChannelHash, pkt.Port)
						gatewayChannelRelayErr.Unlock()
					}
				}
				ps.node.HandleWire(from, data)
			}
		})
		if err != nil {
			t.Fatalf("peer %d transport: %v", i, err)
		}
		ps.tr = tr
		distKey := cotilla.AppDistRoomKeyFor(cotilla.DefaultAppDistRoomID)
		ps.node = cotilla.NewNode(id, cotilla.DefaultAppDistRoomID, distKey, cotilla.DefaultConfig(), tr, cotilla.Hooks{
			OnAppBundleReady: func(m *cotilla.AppManifest, data []byte) {
				select {
				case ps.got <- data:
				default:
				}
			},
		})
		tr.OnOpen(func(peerAddr string) {
			ps.node.AddPeer(peerAddr)
			if !ps.node.IsGatewayPeer(peerAddr) {
				ps.node.RequestAppManifest(cotilla.DefaultAppDistRoomID, "cotilla-webchat", "stable", 1)
			}
		})
		tr.OnClose(func(peerAddr string) {
			ps.node.RemovePeer(peerAddr)
		})
		if _, err := ps.node.BootstrapApp(cotilla.AppBootstrapConfig{
			AppName:         "cotilla-webchat",
			ValidSignatures: []string{manifest.PubKey},
			MinSeq:          1,
			SeederGroup: cotilla.SeederGroupConfig{
				Name:    cotilla.DefaultAppDistRoomID,
				Channel: "stable",
			},
		}); err != nil {
			t.Fatalf("peer %d BootstrapApp: %v", i, err)
		}
		peers[i] = ps
	}

	// Wait briefly for the embedded seeder to connect to local gateway, then dial all 3 peers.
	time.Sleep(500 * time.Millisecond)
	for i, ps := range peers {
		srvAddr, err := cotillartc.DialSignalingWS(ctx, wsURL, ps.id, ps.tr, ps.node)
		if err != nil {
			t.Fatalf("peer %d DialSignalingWS: %v", i, err)
		}
		ps.node.AddPeer(srvAddr)
		ps.node.QueryPeers()
		ps.node.StartMeshSupervisor(ctx, time.Second)
	}

	// Periodically prod manifest requests until all 3 peers complete download.
	prodStop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(400 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-prodStop:
				return
			case <-ticker.C:
				for _, ps := range peers {
					ps.node.RequestAppManifest(cotilla.DefaultAppDistRoomID, "cotilla-webchat", "stable", 1)
				}
			}
		}
	}()

	for i, ps := range peers {
		select {
		case got := <-ps.got:
			if string(got) != string(bundlePayload) {
				t.Fatalf("peer %d got mismatched bundle bytes (%d vs %d)", i, len(got), len(bundlePayload))
			}
		case <-time.After(15 * time.Second):
			close(prodStop)
			for _, p := range peers {
				p.node.StopMeshSupervisor()
				p.tr.Close()
			}
			cancel()
			<-runDone
			t.Fatalf("peer %d timed out waiting for app bundle download", i)
		}
	}
	close(prodStop)

	for _, ps := range peers {
		ps.node.StopMeshSupervisor()
		ps.tr.Close()
	}
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	gatewayChannelRelayErr.Lock()
	defer gatewayChannelRelayErr.Unlock()
	if relayedErr != nil {
		t.Fatal(relayedErr)
	}

	perfcheck.AssertNoGoroutineLeaks(t)
}
