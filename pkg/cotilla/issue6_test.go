package cotilla

import (
	"bytes"
	"crypto/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type countingWebRTCTransport struct {
	*memoryWebRTCTransport
	acceptOfferCalls atomic.Int32
}

func (t *countingWebRTCTransport) AcceptOffer(peerAddr, offerSDP string) (string, error) {
	t.acceptOfferCalls.Add(1)
	return t.memoryWebRTCTransport.AcceptOffer(peerAddr, offerSDP)
}

// TestHandleWebRTCSignal_DuplicateOfferPreservesOpenPeer3Peers verifies across a 3-peer mesh
// that delivering a late/duplicate PortWebRTCSignal offer for an already-connected peer does
// not call AcceptOffer or tear down the open DataChannel.
func TestHandleWebRTCSignal_DuplicateOfferPreservesOpenPeer3Peers(t *testing.T) {
	bus := newMemoryWebRTCBus()
	roomKey, err := GenerateRoomKey()
	if err != nil {
		t.Fatalf("GenerateRoomKey: %v", err)
	}

	makeNode := func(seed string) (*Node, *countingWebRTCTransport) {
		id, err := NewIdentityFromSeed([]byte(seed))
		if err != nil {
			t.Fatalf("NewIdentityFromSeed: %v", err)
		}
		rawTr := bus.newTransport(id.Address())
		tr := &countingWebRTCTransport{memoryWebRTCTransport: rawTr}
		cfg := DefaultConfig()
		n := NewNode(id, "dup-offer-room", roomKey, cfg, tr, Hooks{})
		rawTr.onData = func(from string, data []byte) { n.HandleWire(from, data) }
		rawTr.onClose = func(addr string) { n.RemovePeer(addr) }
		t.Cleanup(func() {
			n.StopMeshSupervisor()
			rawTr.Close()
		})
		return n, tr
	}

	nA, trA := makeNode("issue6-dupoffer-peer-a-000000000001")
	nB, trB := makeNode("issue6-dupoffer-peer-b-000000000002")
	nC, trC := makeNode("issue6-dupoffer-peer-c-000000000003")

	// Connect 3-peer mesh: A <-> B, B <-> C, A <-> C.
	trA.ConnectDirect(trB.memoryWebRTCTransport)
	trB.ConnectDirect(trC.memoryWebRTCTransport)
	trA.ConnectDirect(trC.memoryWebRTCTransport)
	nA.AddPeer(nB.Address())
	nA.AddPeer(nC.Address())
	nB.AddPeer(nA.Address())
	nB.AddPeer(nC.Address())
	nC.AddPeer(nA.Address())
	nC.AddPeer(nB.Address())

	// Deliver a late/duplicate offer from B -> A while A <-> B is already open.
	dupOffer := WebRTCSignalPayload{Kind: "offer", SDP: "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\n"}
	if err := nB.sendUnicastPacket(nA.Address(), nA.ID.EncAddress(), PortWebRTCSignal, dupOffer); err != nil {
		t.Fatalf("sendUnicastPacket: %v", err)
	}

	// Give delivery and any mistakenly spawned background goroutine time to execute.
	time.Sleep(80 * time.Millisecond)

	if calls := trA.acceptOfferCalls.Load(); calls != 0 {
		t.Fatalf("expected AcceptOffer not to be called for already-open peer, got %d calls", calls)
	}
	if !nA.hasConnectedPeer(nB.Address()) {
		t.Fatal("expected A <-> B to remain open after duplicate offer")
	}
	if !nA.hasConnectedPeer(nC.Address()) {
		t.Fatal("expected A <-> C to remain open")
	}
}

// TestAppDistribution_DeferredMultiHopDiscovery3Peers verifies RC-5 across a 3-peer chain
// (Client <-> Relay <-> Seeder): calling BootstrapApp() while Client has 0 peers must NOT
// start a phantom expanding-ring broadcast that traps the first real peer at ttl=1.
func TestAppDistribution_DeferredMultiHopDiscovery3Peers(t *testing.T) {
	pubHex, privHex, err := GeneratePublisherKeypair()
	if err != nil {
		t.Fatalf("GeneratePublisherKeypair: %v", err)
	}

	bundleBytes := make([]byte, 96*1024)
	if _, err := rand.Read(bundleBytes); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	copy(bundleBytes, []byte("<!DOCTYPE html><html><body>multi-hop-test</body></html>"))

	manifest, err := SignAppBundle(privHex, "cotilla-chat", "stable", "1.0.0", 1, bundleBytes, "text/html; charset=utf-8", FormatSingleHTMLV1, 24*time.Hour)
	if err != nil {
		t.Fatalf("SignAppBundle: %v", err)
	}

	seeder, seederTr, err := createTestNode(t, "issue6-multihop-seeder-00000000001")
	if err != nil {
		t.Fatalf("create seeder: %v", err)
	}
	relay, relayTr, err := createTestNode(t, "issue6-multihop-relay-000000000002")
	if err != nil {
		t.Fatalf("create relay: %v", err)
	}
	client, clientTr, err := createTestNode(t, "issue6-multihop-client-00000000003")
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	// Speed up expanding-ring hop interval so test runs briskly while still exercising ttl 1 -> 2.
	client.Cfg.BroadcastHopTimeout = 100 * time.Millisecond

	distRoomKey := DefaultAppDistRoomKey()
	if err := seeder.RegisterAppBundle(DefaultAppDistRoomID, distRoomKey, manifest, bundleBytes, pubHex); err != nil {
		t.Fatalf("RegisterAppBundle: %v", err)
	}

	// Relay <-> Seeder are connected; Client has 0 peers initially.
	seederTr.Connect(relayTr)
	seeder.AddPeer(relay.Address())
	relay.AddPeer(seeder.Address())

	var readyWG sync.WaitGroup
	readyWG.Add(1)
	var gotBundle []byte
	var gotMu sync.Mutex
	client.Hooks.OnAppBundleReady = func(m *AppManifest, data []byte) {
		gotMu.Lock()
		defer gotMu.Unlock()
		if gotBundle == nil {
			gotBundle = append([]byte(nil), data...)
			readyWG.Done()
		}
	}

	// BootstrapApp while Client has 0 connected peers (mirrors bootstrap main.js at t=0).
	_, err = client.BootstrapApp(AppBootstrapConfig{
		AppName:         "cotilla-chat",
		MinSeq:          1,
		ValidSignatures: []string{pubHex},
		SeederGroup: SeederGroupConfig{
			Name:    DefaultAppDistRoomID,
			Channel: "stable",
		},
	})
	if err != nil {
		t.Fatalf("BootstrapApp: %v", err)
	}

	// Wait longer than initial ring step; no phantom broadcast should be active.
	time.Sleep(250 * time.Millisecond)

	// Now connect Client <-> Relay (Seeder is 2 hops away, NOT directly connected to Client).
	clientTr.Connect(relayTr)
	client.AddPeer(relay.Address())
	relay.AddPeer(client.Address())

	// Trigger manifest request on peer open.
	client.RequestAppManifest(DefaultAppDistRoomID, "cotilla-chat", "stable", 1)

	done := make(chan struct{})
	go func() {
		readyWG.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Client to discover manifest and download bundle across 2 hops")
	}

	gotMu.Lock()
	defer gotMu.Unlock()
	if !bytes.Equal(gotBundle, bundleBytes) {
		t.Fatal("downloaded bundle bytes do not match signed seeder bundle")
	}
}
