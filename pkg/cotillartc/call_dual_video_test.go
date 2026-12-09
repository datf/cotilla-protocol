//go:build !js && !wasip1

package cotillartc

import (
	"bytes"
	"sync"
	"testing"
	"time"

	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	"github.com/pion/webrtc/v4"
)

func TestCallMediaTransport_DualVideoCamAndScreenThreePeers(t *testing.T) {
	// Verify simultaneous WriteVideoFrame (cam) + WriteScreenFrame (screen) SFrame round-trip
	// across a 3-peer mesh using the 3-transceiver layout (audio, cam, screen).
	scopeID := "room-dual-video-3p"
	roomKey, err := cot.GenerateRoomKey()
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]*cot.Identity, 3)
	trs := make([]*CallMediaTransport, 3)
	for i := 0; i < 3; i++ {
		id, err := cot.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}

	var mu sync.Mutex
	receivedCam := make(map[string]bool)
	receivedScreen := make(map[string]bool)
	allDone := make(chan struct{}, 1)

	checkDone := func() {
		if len(receivedCam) == 2 && len(receivedScreen) == 2 {
			select {
			case allDone <- struct{}{}:
			default:
			}
		}
	}

	for i := 0; i < 3; i++ {
		idx := i
		trs[idx] = NewCallMediaTransport(ids[idx].Address(), nil, func(sc, target, kind, payload string) error {
			for j := 0; j < 3; j++ {
				if ids[j].Address() == target {
					go trs[j].HandleSignal(&cot.CallSignalPayload{
						ScopeID: sc,
						From:    ids[idx].Address(),
						Kind:    kind,
						Payload: payload,
					})
					return nil
				}
			}
			return nil
		})
		defer trs[idx].Close()
	}

	// Install matching SFrame keys for all 3 peers.
	for i := 0; i < 3; i++ {
		other1 := ids[(i+1)%3].Address()
		other2 := ids[(i+2)%3].Address()
		bundle, err := cot.BuildDMSFrameBundle(scopeID, roomKey, ids[i].Address(), other1)
		if err != nil {
			t.Fatal(err)
		}
		// Add third peer receiver entry using the same open-room derivation.
		bundle2, err := cot.BuildDMSFrameBundle(scopeID, roomKey, other2, ids[i].Address())
		if err != nil {
			t.Fatal(err)
		}
		bundle.Receivers = append(bundle.Receivers, bundle2.Sender)
		if err := trs[i].UpdateSFrameBundle(bundle, 5*time.Second); err != nil {
			t.Fatal(err)
		}
		bundle.Zeroize()
		bundle2.Zeroize()
	}

	// Listen on peers 1 and 2 for both MediaKindVideo (cam) and MediaKindScreen (screen) from peer 0.
	camPayload := []byte{0x10, 0x00, 0x00, 0x9d, 0x01, 0x2a, 0x40, 0x01, 0xf0, 0x00, 'C', 'A', 'M', '1'}
	screenPayload := []byte{0x10, 0x00, 0x00, 0x9d, 0x01, 0x2a, 0x80, 0x02, 0xe0, 0x01, 'S', 'C', 'R', '2'}

	for i := 1; i < 3; i++ {
		peerName := ids[i].Address()
		trs[i].OnMediaFrame(func(sc, from, mediaKind string, kid uint64, pt []byte) {
			if sc != scopeID || from != ids[0].Address() {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if mediaKind == MediaKindVideo && bytes.Equal(pt, camPayload) {
				receivedCam[peerName] = true
			}
			if mediaKind == MediaKindScreen && bytes.Equal(pt, screenPayload) {
				receivedScreen[peerName] = true
			}
			checkDone()
		})
	}

	connectedCh := make(chan struct{}, 6)
	for i := 0; i < 3; i++ {
		trs[i].OnPeerState(func(sc, peerAddr string, state webrtc.PeerConnectionState) {
			if state == webrtc.PeerConnectionStateConnected {
				select {
				case connectedCh <- struct{}{}:
				default:
				}
			}
		})
	}

	// Establish secondary PCs between peer 0 and peers 1 & 2.
	for i := 1; i < 3; i++ {
		offerSDP, err := trs[0].CreateOffer(scopeID, ids[i].Address())
		if err != nil {
			t.Fatalf("CreateOffer 0->%d: %v", i, err)
		}
		ansSDP, err := trs[i].AcceptOffer(scopeID, ids[0].Address(), offerSDP)
		if err != nil {
			t.Fatalf("AcceptOffer %d<-0: %v", i, err)
		}
		if err := trs[0].AcceptAnswer(scopeID, ids[i].Address(), ansSDP); err != nil {
			t.Fatalf("AcceptAnswer 0<-%d: %v", i, err)
		}
	}

	// Wait until peer 0 has 2 connected peers.
	deadline := time.After(8 * time.Second)
	for len(trs[0].ConnectedPeers(scopeID)) < 2 {
		select {
		case <-connectedCh:
		case <-deadline:
			t.Fatalf("timed out waiting for 2 connected peers, got %d", len(trs[0].ConnectedPeers(scopeID)))
		}
	}

	// Write both cam and screen frames periodically until both peers receive both kinds.
	ticker := time.NewTicker(40 * time.Millisecond)
	defer ticker.Stop()
	sendDeadline := time.After(6 * time.Second)
	for {
		_ = trs[0].WriteVideoFrame(scopeID, camPayload, 33*time.Millisecond)
		_ = trs[0].WriteScreenFrame(scopeID, screenPayload, 33*time.Millisecond)
		select {
		case <-allDone:
			return
		case <-sendDeadline:
			mu.Lock()
			t.Fatalf("timed out waiting for simultaneous cam+screen frames: cam=%d/2 screen=%d/2", len(receivedCam), len(receivedScreen))
			mu.Unlock()
		case <-ticker.C:
		}
	}
}
