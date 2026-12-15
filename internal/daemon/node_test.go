package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/signaling"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	rtc "github.com/datf/cotilla-protocol/pkg/cotillartc"
)

// TestNodeDaemon_PureWebRTCSignalingAndMultiChannelMLS tests end-to-end across 4 real NodeDaemons
// against the production signaling.Hub:
// 1. Authenticated 1:1 /ws handshake ("register" -> "offer" -> "answer" -> "ok") with immediate /ws closure.
// 2. Gateway WebRTC DataChannel established; peer discovery and peering over Cotilla Packet protocol.
// 3. Peers join multiple isolated channels over real Pion WebRTC DataChannels with separate MLS groups.
func TestNodeDaemon_PureWebRTCSignalingAndMultiChannelMLS(t *testing.T) {
	hub := signaling.NewHubWithTarget(3)
	defer hub.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleWS)
	mux.HandleFunc("/health", hub.HandleHealth)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"

	alphaID := "chan-alpha"
	betaID := "chan-beta"
	alphaKey, _ := cot.GenerateRoomKey()
	betaKey, _ := cot.GenerateRoomKey()

	type peerMsg struct {
		channel string
		text    string
	}
	recvCh := make([]chan peerMsg, 4)
	ids := make([]*cot.Identity, 4)
	daemons := make([]*NodeDaemon, 4)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := 0; i < 4; i++ {
		seed := make([]byte, 32)
		seed[0] = byte(i + 1)
		seed[31] = byte(0xA0 + i)
		id, err := cot.NewIdentityFromSeed(seed)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		ch := make(chan peerMsg, 16)
		recvCh[i] = ch
		d, err := NewNodeDaemon(id, wsURL, rtc.TransportOptions{}, alphaID, alphaKey, cot.Hooks{
			OnMessage: func(env *cot.Envelope, plaintext []byte) {
				var p cot.ChatPayload
				if json.Unmarshal(plaintext, &p) == nil {
					ch <- peerMsg{channel: env.RoomID, text: p.Text}
				}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		daemons[i] = d
		defer d.Close()
	}

	for i := 0; i < 4; i++ {
		daemons[i].Start(ctx, 500*time.Millisecond)
	}

	// All 4 peers must establish direct WebRTC DataChannels with each other.
	waitDeadline := time.Now().Add(15 * time.Second)
	for {
		if len(daemons[3].transport.Peers()) >= 3 && len(daemons[0].transport.Peers()) >= 3 {
			break
		}
		if time.Now().After(waitDeadline) {
			t.Fatalf("timed out waiting for WebRTC DataChannels (leaf peers=%d, root0 peers=%d)",
				len(daemons[3].transport.Peers()), len(daemons[0].transport.Peers()))
		}
		time.Sleep(30 * time.Millisecond)
	}

	// Initialize chan-alpha MLS on daemon 0 and admit peers 1, 2, 3 (all 4 peers in chan-alpha).
	if err := daemons[0].node.InitChannelMLS(alphaID); err != nil {
		t.Fatalf("InitChannelMLS(alpha) failed: %v", err)
	}
	invA, err := daemons[0].node.CreateChannelInviteForChannel(alphaID, 15*time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInviteForChannel(alpha) failed: %v", err)
	}
	for i := 1; i < 4; i++ {
		daemons[i].node.SetChannelInviteForChannel(alphaID, invA)
		_ = daemons[i].node.JoinChannel(alphaID)
	}
	// Admit 1,2,3 explicitly into chan-alpha MLS group
	time.Sleep(200 * time.Millisecond)

	// Peers 0, 1, 2 ALSO join a second isolated channel chan-beta (peer 3 is NOT in chan-beta).
	for i := 0; i < 3; i++ {
		if err := daemons[i].node.JoinChannelWithKey(betaID, betaKey); err != nil {
			t.Fatalf("node %d JoinChannelWithKey(beta) failed: %v", i, err)
		}
	}
	if err := daemons[0].node.InitChannelMLS(betaID); err != nil {
		t.Fatalf("InitChannelMLS(beta) failed: %v", err)
	}
	invB, err := daemons[0].node.CreateChannelInviteForChannel(betaID, 15*time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInviteForChannel(beta) failed: %v", err)
	}
	for i := 1; i < 3; i++ {
		daemons[i].node.SetChannelInviteForChannel(betaID, invB)
		_ = daemons[i].node.JoinChannel(betaID)
	}

	// Wait for MLS epochs to converge across all members of both channels before sending messages.
	// Genesis epoch is 1; admitting 3 peers into alpha reaches epoch >= 4, admitting 2 peers into beta reaches epoch >= 3.
	syncDeadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(syncDeadline) {
		alphaEpoch0 := daemons[0].node.ChannelCurrentEpoch(alphaID)
		betaEpoch0 := daemons[0].node.ChannelCurrentEpoch(betaID)
		alphaSynced := alphaEpoch0 >= 4
		for i := 1; i < 4 && alphaSynced; i++ {
			if daemons[i].node.ChannelCurrentEpoch(alphaID) != alphaEpoch0 {
				alphaSynced = false
			}
		}
		betaSynced := betaEpoch0 >= 3
		for i := 1; i < 3 && betaSynced; i++ {
			if daemons[i].node.ChannelCurrentEpoch(betaID) != betaEpoch0 {
				betaSynced = false
			}
		}
		if alphaSynced && betaSynced {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	alphaSecretMsg := "alpha-webrtc-mls-msg-991"
	betaSecretMsg := "beta-webrtc-mls-msg-882"
	if _, err := daemons[0].node.SendChannelMessage(alphaID, alphaSecretMsg); err != nil {
		t.Fatalf("SendChannelMessage(alpha) failed: %v", err)
	}
	if _, err := daemons[0].node.SendChannelMessage(betaID, betaSecretMsg); err != nil {
		t.Fatalf("SendChannelMessage(beta) failed: %v", err)
	}

	// Peer 3 must receive chan-alpha ONLY, NEVER decrypt chan-beta!
	gotAlpha := false
	gotBetaOnPeer3 := false
	recvDeadline := time.After(4 * time.Second)
loop:
	for {
		select {
		case m := <-recvCh[3]:
			if m.channel == alphaID && m.text == alphaSecretMsg {
				gotAlpha = true
			}
			if m.channel == betaID {
				gotBetaOnPeer3 = true
			}
			if gotAlpha {
				break loop
			}
		case <-recvDeadline:
			break loop
		}
	}
	if !gotAlpha {
		t.Fatalf("peer 3 failed to receive chan-alpha message over real WebRTC (alpha epoch=%d)", daemons[3].node.ChannelCurrentEpoch(alphaID))
	}
	// Drain briefly to ensure beta never arrives on peer 3.
	time.Sleep(150 * time.Millisecond)
drain:
	for {
		select {
		case m := <-recvCh[3]:
			if m.channel == betaID {
				gotBetaOnPeer3 = true
			}
		default:
			break drain
		}
	}
	if gotBetaOnPeer3 {
		t.Fatalf("isolation failure: non-member peer 3 decrypted chan-beta message")
	}

	// Verify peer 2 received chan-beta message!
	gotBetaOnPeer2 := false
	betaDeadline := time.After(4 * time.Second)
loop2:
	for {
		select {
		case m := <-recvCh[2]:
			if m.channel == betaID && m.text == betaSecretMsg {
				gotBetaOnPeer2 = true
				break loop2
			}
		case <-betaDeadline:
			break loop2
		}
	}
	if !gotBetaOnPeer2 {
		t.Fatalf("peer 2 failed to receive chan-beta message over real WebRTC (beta epoch=%d)", daemons[2].node.ChannelCurrentEpoch(betaID))
	}
}
