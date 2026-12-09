package cotilla

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"testing"
	"time"
)

func TestJoinCall_ZeroizingHookPreservesReturnedBundle(t *testing.T) {
	id, err := NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	roomKey, err := GenerateRoomKey()
	if err != nil {
		t.Fatal(err)
	}

	var hookZeroized bool
	node := NewNode(id, "room-sframe-zeroize", roomKey, DefaultConfig(), nil, Hooks{
		OnSFrameKeysUpdated: func(scopeID string, isDM bool, bundle *SFrameKeyBundle) {
			if bundle != nil {
				bundle.Zeroize()
				hookZeroized = true
			}
		},
	})
	if err := node.InitGenesisEpoch(); err != nil {
		t.Fatal(err)
	}

	bundle, err := node.JoinCall("room-sframe-zeroize", false, CallOptions{Audio: true})
	if err != nil {
		t.Fatalf("JoinCall failed: %v", err)
	}
	defer bundle.Zeroize()

	if !hookZeroized {
		t.Fatal("expected OnSFrameKeysUpdated hook to run")
	}

	expected, err := node.ExportSFrameKeys("room-sframe-zeroize")
	if err != nil {
		t.Fatalf("ExportSFrameKeys failed: %v", err)
	}
	defer expected.Zeroize()

	var allZeroKey [sframeKeySize]byte
	if bytes.Equal(bundle.Sender.Key[:], allZeroKey[:]) {
		t.Fatal("returned SFrameKeyBundle sender key was wiped to all zeros by hook")
	}
	if bundle.Sender.Key != expected.Sender.Key || bundle.Sender.Salt != expected.Sender.Salt {
		t.Fatal("returned SFrameKeyBundle does not match ExportSFrameKeys")
	}
}

func TestCallControl_SelfEchoAndOverlayIsolationThreePeers(t *testing.T) {
	// 3 peers in the mesh: A and B share room-alpha, C is an unrelated overlay peer in room-beta.
	rkAlpha, _ := GenerateRoomKey()
	rkBeta, _ := GenerateRoomKey()

	idA, _ := NewIdentity()
	idB, _ := NewIdentity()
	idC, _ := NewIdentity()

	var mu sync.Mutex
	seenByA := make(map[string]bool)
	seenByC := make(map[string]bool)

	trA := newMemoryTransport(idA.Address())
	trB := newMemoryTransport(idB.Address())
	trC := newMemoryTransport(idC.Address())

	nodeA := NewNode(idA, "room-alpha", rkAlpha, DefaultConfig(), trA, Hooks{
		OnCallPresence: func(scopeID string, isDM bool, from string, payload *CallPresencePayload) {
			mu.Lock()
			seenByA[from] = true
			mu.Unlock()
		},
	})
	nodeB := NewNode(idB, "room-alpha", rkAlpha, DefaultConfig(), trB, Hooks{})
	nodeC := NewNode(idC, "room-beta", rkBeta, DefaultConfig(), trC, Hooks{
		OnCallPresence: func(scopeID string, isDM bool, from string, payload *CallPresencePayload) {
			mu.Lock()
			seenByC[from] = true
			mu.Unlock()
		},
	})
	trA.onData = func(from string, data []byte) { nodeA.HandleWire(from, data) }
	trB.onData = func(from string, data []byte) { nodeB.HandleWire(from, data) }
	trC.onData = func(from string, data []byte) { nodeC.HandleWire(from, data) }

	if err := nodeA.InitGenesisEpoch(); err != nil {
		t.Fatal(err)
	}
	if err := nodeC.InitGenesisEpoch(); err != nil {
		t.Fatal(err)
	}

	nodes := []*Node{nodeA, nodeB, nodeC}
	trs := []*memoryTransport{trA, trB, trC}
	for i := 0; i < len(trs); i++ {
		for j := i + 1; j < len(trs); j++ {
			trs[i].Connect(trs[j])
			nodes[i].AddPeer(nodes[j].Address())
			nodes[j].AddPeer(nodes[i].Address())
			nodes[i].SetPeerEncKey(nodes[j].Address(), nodes[j].ID.EncAddress())
			nodes[j].SetPeerEncKey(nodes[i].Address(), nodes[i].ID.EncAddress())
		}
	}

	bundleA, err := nodeA.JoinCall("room-alpha", false, CallOptions{Audio: true})
	if err != nil {
		t.Fatalf("nodeA.JoinCall: %v", err)
	}
	defer bundleA.Zeroize()

	// Simulate a looped-back CallControlFrame authored by A's own session key.
	nodeA.mu.RLock()
	sessA := nodeA.activeCalls["room-alpha"]
	payload := nodeA.buildCallPresencePayload("join", sessA)
	cf, _, _, err := nodeA.sealCallControlLocked("room-alpha", false, &payload)
	nodeA.mu.RUnlock()
	if err != nil {
		t.Fatalf("sealCallControlLocked: %v", err)
	}
	nodeA.handleCallControl(idB.Address(), cf)

	mu.Lock()
	if len(seenByA) != 0 {
		t.Fatalf("expected zero self-echoed call presence events on A, got %v", seenByA)
	}
	if len(seenByC) != 0 {
		t.Fatalf("expected unrelated peer C to receive zero call presence events, got %v", seenByC)
	}
	mu.Unlock()

	for _, p := range nodeA.ActiveCallPeers("room-alpha") {
		if p.Address == idA.Address() || p.Address == nodeA.ChannelSessionAddress("room-alpha") || p.Address == idC.Address() {
			t.Fatalf("unexpected peer in A's active call peers: %s", p.Address)
		}
	}
}

func TestDMProfileAndOnDemandAvatarThreeNodeMesh(t *testing.T) {
	rk, _ := GenerateRoomKey()
	idA, _ := NewIdentity()
	idB, _ := NewIdentity()
	idC, _ := NewIdentity()

	var mu sync.Mutex
	var gotDMProfile *UserProfile
	var gotAvatarHash string
	var gotAvatarBytes []byte
	gotProfileCh := make(chan struct{}, 4)
	gotAvatarCh := make(chan struct{}, 2)

	trA := newMemoryTransport(idA.Address())
	trB := newMemoryTransport(idB.Address())
	trC := newMemoryTransport(idC.Address())

	nodeA := NewNode(idA, "room-dm-prof", rk, DefaultConfig(), trA, Hooks{})
	nodeB := NewNode(idB, "room-dm-prof", rk, DefaultConfig(), trB, Hooks{
		OnUserProfile: func(roomID string, profile *UserProfile) {
			mu.Lock()
			if profile != nil && profile.DisplayName == "Alice" {
				gotDMProfile = profile.Clone()
				select {
				case gotProfileCh <- struct{}{}:
				default:
				}
			}
			mu.Unlock()
		},
		OnAvatarReady: func(avatarHash, mime string, data []byte) {
			mu.Lock()
			gotAvatarHash = avatarHash
			gotAvatarBytes = append([]byte(nil), data...)
			select {
			case gotAvatarCh <- struct{}{}:
			default:
			}
			mu.Unlock()
		},
	})
	nodeC := NewNode(idC, "room-dm-prof", rk, DefaultConfig(), trC, Hooks{})
	trA.onData = func(from string, data []byte) { nodeA.HandleWire(from, data) }
	trB.onData = func(from string, data []byte) { nodeB.HandleWire(from, data) }
	trC.onData = func(from string, data []byte) { nodeC.HandleWire(from, data) }

	_, acctA, err := GenerateStoredAccount("alice-dev")
	if err != nil {
		t.Fatal(err)
	}
	if err := nodeA.LoadAccount(acctA); err != nil {
		t.Fatal(err)
	}
	if _, err := nodeA.SetUserProfile("Alice", "Online"); err != nil {
		t.Fatal(err)
	}
	avatarData := []byte("fake-webp-avatar-bytes-for-alice-dm-test")
	profA, err := nodeA.SetUserAvatar("image/webp", avatarData)
	if err != nil {
		t.Fatal(err)
	}
	expectedSum := sha256.Sum256(avatarData)
	expectedHash := hex.EncodeToString(expectedSum[:])
	if profA.AvatarHash != expectedHash {
		t.Fatalf("unexpected avatar hash: %s != %s", profA.AvatarHash, expectedHash)
	}

	nodes := []*Node{nodeA, nodeB, nodeC}
	trs := []*memoryTransport{trA, trB, trC}
	for i := 0; i < len(trs); i++ {
		for j := i + 1; j < len(trs); j++ {
			trs[i].Connect(trs[j])
			nodes[i].AddPeer(nodes[j].Address())
			nodes[j].AddPeer(nodes[i].Address())
			nodes[i].SetPeerEncKey(nodes[j].Address(), nodes[j].ID.EncAddress())
			nodes[j].SetPeerEncKey(nodes[i].Address(), nodes[i].ID.EncAddress())
		}
	}

	_, pay, err := nodeA.SendDirectInvite(idB.Address(), "dm", "Direct Message")
	if err != nil {
		t.Fatalf("SendDirectInvite: %v", err)
	}
	if pay.SenderProfile == nil || pay.SenderProfile.DisplayName != "Alice" {
		t.Fatalf("expected InvitePayload.SenderProfile with DisplayName=Alice, got %+v", pay.SenderProfile)
	}

	dmKey, err := ParseRoomKey(pay.RoomKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := nodeA.RegisterDMScope(pay.RoomID, idB.Address(), dmKey); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.RegisterDMScope(pay.RoomID, idA.Address(), dmKey); err != nil {
		t.Fatal(err)
	}

	select {
	case <-gotProfileCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for DM peer profile")
	}

	mu.Lock()
	if gotDMProfile == nil || gotDMProfile.AvatarHash != expectedHash {
		t.Fatalf("expected DM profile with avatar hash %s, got %+v", expectedHash, gotDMProfile)
	}
	mu.Unlock()

	if err := nodeB.RequestAvatar(pay.RoomID, expectedHash); err != nil {
		t.Fatalf("RequestAvatar over DM failed: %v", err)
	}
	select {
	case <-gotAvatarCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for on-demand DM avatar response")
	}
	mu.Lock()
	if gotAvatarHash != expectedHash || !bytes.Equal(gotAvatarBytes, avatarData) {
		t.Fatalf("avatar mismatch: hash=%s bytes=%q", gotAvatarHash, string(gotAvatarBytes))
	}
	mu.Unlock()
}
