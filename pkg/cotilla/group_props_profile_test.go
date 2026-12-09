package cotilla

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"testing"
	"time"
)

func TestGroupProperties_ImmutableTypeCreatorOnlyAndMonotonicRevision(t *testing.T) {
	roomID := "room-props-3peer"
	roomKey, _ := GenerateRoomKey()
	cfg := DefaultConfig()

	var mu sync.Mutex
	seenPropsB := make([]*GroupProperties, 0)
	seenPropsC := make([]*GroupProperties, 0)

	alice, trA := newTestNode(t, "props-alice-1", roomID, roomKey, cfg, Hooks{})
	bob, trB := newTestNode(t, "props-bob-2", roomID, roomKey, cfg, Hooks{
		OnGroupProperties: func(r string, gp *GroupProperties) {
			mu.Lock()
			seenPropsB = append(seenPropsB, gp)
			mu.Unlock()
		},
	})
	charlie, trC := newTestNode(t, "props-charlie-3", roomID, roomKey, cfg, Hooks{
		OnGroupProperties: func(r string, gp *GroupProperties) {
			mu.Lock()
			seenPropsC = append(seenPropsC, gp)
			mu.Unlock()
		},
	})
	defer alice.StopMeshSupervisor()
	defer bob.StopMeshSupervisor()
	defer charlie.StopMeshSupervisor()

	connectFullMesh([]*Node{alice, bob, charlie}, []*memoryTransport{trA, trB, trC})

	if err := alice.CreateChannelWithProps(roomID, roomKey, ChannelPrivate, GroupTypeText, "Design Sync", "Initial topic"); err != nil {
		t.Fatalf("CreateChannelWithProps: %v", err)
	}
	inv, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite: %v", err)
	}
	bob.SetChannelInvite(inv)
	charlie.SetChannelInvite(inv)
	bob.BroadcastPeerInfo()
	charlie.BroadcastPeerInfo()

	waitCond(t, 4*time.Second, "3-peer MLS admission", func() bool {
		return alice.CurrentEpoch() >= 3 && bob.CurrentEpoch() >= 3 && charlie.CurrentEpoch() >= 3
	})

	// Creator Alice updates name & description (rev 2)
	gp2, err := alice.UpdateGroupProperties(roomID, "Design Sync v2", "Updated topic")
	if err != nil {
		t.Fatalf("UpdateGroupProperties: %v", err)
	}
	if gp2.Revision != 2 {
		t.Fatalf("expected revision 2, got %d", gp2.Revision)
	}

	waitCond(t, 3*time.Second, "Bob and Charlie receive rev 2 props", func() bool {
		pb := bob.ChannelGroupProperties(roomID)
		pc := charlie.ChannelGroupProperties(roomID)
		return pb != nil && pb.Name == "Design Sync v2" && pc != nil && pc.Name == "Design Sync v2"
	})

	// Non-creator Bob MUST NOT be allowed to edit properties
	if _, err := bob.UpdateGroupProperties(roomID, "Hijacked", "Bad"); err == nil {
		t.Fatal("expected non-creator Bob UpdateGroupProperties to fail")
	}

	// Immutable GroupType check: mutating text -> binary must be rejected by ValidateGroupPropertiesUpdate
	mutated := gp2.Clone()
	mutated.Type = GroupTypeBinary
	mutated.Revision = 3
	_ = SignGroupProperties(alice.channelLocked(roomID).sessionIdentity(alice.ID), mutated)
	if err := ValidateGroupPropertiesUpdate(gp2, mutated); err == nil {
		t.Fatal("expected GroupType mutation text->binary to be rejected")
	}

	// Replay of older revision must be rejected
	stale := gp2.Clone()
	stale.Revision = 1
	_ = SignGroupProperties(alice.channelLocked(roomID).sessionIdentity(alice.ID), stale)
	if err := ValidateGroupPropertiesUpdate(gp2, stale); err == nil {
		t.Fatal("expected non-monotonic revision replay to be rejected")
	}

	// SendBinaryMessage on text group MUST be rejected
	if _, err := alice.SendBinaryMessage(roomID, []byte{1, 2, 3}); err == nil {
		t.Fatal("expected SendBinaryMessage on text group to be rejected")
	}
}

func TestUserProfile_EphemeralLimitsAndOnDemandAvatarFetch(t *testing.T) {
	roomID := "room-profile-avatar-3peer"
	roomKey, _ := GenerateRoomKey()
	cfg := DefaultConfig()

	avatarCh := make(chan []byte, 2)
	alice, trA := newTestNode(t, "prof-alice-1", roomID, roomKey, cfg, Hooks{})
	bob, trB := newTestNode(t, "prof-bob-2", roomID, roomKey, cfg, Hooks{})
	charlie, trC := newTestNode(t, "prof-charlie-3", roomID, roomKey, cfg, Hooks{
		OnAvatarReady: func(hash, mime string, data []byte) {
			avatarCh <- data
		},
	})
	defer alice.StopMeshSupervisor()
	defer bob.StopMeshSupervisor()
	defer charlie.StopMeshSupervisor()

	// Ephemeral Alice cannot set status or avatar
	if _, err := alice.SetUserProfile("Alice", "I am ephemeral"); err == nil {
		t.Fatal("expected ephemeral user SetUserProfile with non-empty status to fail")
	}
	if _, err := alice.SetUserAvatar("image/png", []byte{0x89, 0x50, 0x4e, 0x47}); err == nil {
		t.Fatal("expected ephemeral user SetUserAvatar to fail")
	}
	if _, err := alice.SetUserProfile("Ephemeral Alice", ""); err != nil {
		t.Fatalf("ephemeral display name should succeed: %v", err)
	}

	// Load claimed account on Alice
	_, acctA, err := GenerateStoredAccount("Alice Workstation")
	if err != nil {
		t.Fatalf("GenerateStoredAccount: %v", err)
	}
	if err := alice.LoadAccount(acctA); err != nil {
		t.Fatalf("LoadAccount: %v", err)
	}

	// Oversized avatar (>64KB) MUST be rejected
	if _, err := alice.SetUserAvatar("image/png", bytes.Repeat([]byte{0x42}, MaxAvatarBytes+1)); err == nil {
		t.Fatal("expected >64KB avatar to be rejected")
	}

	connectFullMesh([]*Node{alice, bob, charlie}, []*memoryTransport{trA, trB, trC})

	if err := alice.InitChannelMLS(roomID); err != nil {
		t.Fatalf("InitChannelMLS: %v", err)
	}
	inv, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite: %v", err)
	}
	bob.SetChannelInvite(inv)
	charlie.SetChannelInvite(inv)
	bob.BroadcastPeerInfo()
	charlie.BroadcastPeerInfo()

	waitCond(t, 4*time.Second, "3-peer admission", func() bool {
		return alice.CurrentEpoch() >= 3 && bob.CurrentEpoch() >= 3 && charlie.CurrentEpoch() >= 3
	})

	// Claimed Alice sets status + 2 KB avatar
	avatarBytes := bytes.Repeat([]byte{0xAA, 0x55}, 1024)
	if _, err := alice.SetUserProfile("Alice Pro", "Building Cotilla"); err != nil {
		t.Fatalf("SetUserProfile: %v", err)
	}
	prof, err := alice.SetUserAvatar("image/webp", avatarBytes)
	if err != nil {
		t.Fatalf("SetUserAvatar: %v", err)
	}
	sum := sha256.Sum256(avatarBytes)
	expectedHash := hex.EncodeToString(sum[:])
	if prof.AvatarHash != expectedHash {
		t.Fatalf("avatar hash mismatch: got %s want %s", prof.AvatarHash, expectedHash)
	}

	// Charlie receives profile, then fetches avatar on-demand
	waitCond(t, 3*time.Second, "Charlie receives Alice profile", func() bool {
		for _, p := range charlie.ChannelProfiles(roomID) {
			if p.MasterPub == alice.MasterAddress() && p.AvatarHash == expectedHash && p.Status == "Building Cotilla" {
				return true
			}
		}
		return false
	})

	// Verify tampered AvatarResponse is rejected before valid request
	charlie.handleAvatarRes(charlie.channelLocked(roomID), &AvatarResponse{
		RoomID:     roomID,
		AvatarHash: expectedHash,
		MIME:       "image/webp",
		Data:       []byte("tampered-bytes"),
	})
	if _, _, ok := charlie.GetAvatar(expectedHash); ok {
		t.Fatal("tampered avatar bytes must not be cached")
	}

	if err := charlie.RequestAvatar(roomID, expectedHash); err != nil {
		t.Fatalf("RequestAvatar: %v", err)
	}
	select {
	case got := <-avatarCh:
		if !bytes.Equal(got, avatarBytes) {
			t.Fatal("fetched avatar bytes mismatch")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for on-demand avatar delivery")
	}
}
