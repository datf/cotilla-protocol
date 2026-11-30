package cotilla

import (
	"sync"
	"testing"
	"time"
)

// TestRepro_SendGroupPacketVsWelcomeInstallRace deterministically reproduces the
// data race where sendGroupPacket reads ch.RoomKey/ch.currentEpoch without n.mu.RLock()
// concurrently with installWelcomeGroup / applyMLSCommitLocked updating epoch state.
func TestRepro_SendGroupPacketVsWelcomeInstallRace(t *testing.T) {
	roomID := "room-repro-send-vs-commit"
	roomKey, err := GenerateRoomKey()
	if err != nil {
		t.Fatalf("GenerateRoomKey: %v", err)
	}
	cfg := DefaultConfig()

	alice, trA := newTestNode(t, "repro-send-alice", roomID, roomKey, cfg, Hooks{})
	bob, trB := newTestNode(t, "repro-send-bob", roomID, roomKey, cfg, Hooks{})

	inv, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite: %v", err)
	}
	bob.SetChannelInvite(inv)
	connectFullMesh([]*Node{alice, bob}, []*memoryTransport{trA, trB})

	if err := alice.InitGenesisEpoch(); err != nil {
		t.Fatalf("InitGenesisEpoch: %v", err)
	}
	for start := time.Now(); time.Since(start) < 2*time.Second; {
		if alice.CurrentEpoch() >= 2 && bob.CurrentEpoch() >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if bob.CurrentEpoch() < 2 {
		t.Fatalf("bob not admitted: alice=%d bob=%d", alice.CurrentEpoch(), bob.CurrentEpoch())
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = bob.SendMessage("concurrent-chat-during-epoch-transition")
			}
		}
	}()

	for i := 0; i < 15; i++ {
		if _, err := alice.RotateEpochKey(); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("RotateEpochKey %d: %v", i, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
}

// TestRepro_DuplicateWelcomeDoesNotRegressEpochOrOverwriteKey deterministically reproduces
// the TOCTOU bug in handleWelcomeCommit/installWelcomeGroup: when two goroutines both observe
// joinedEpoch == 0 for the same Welcome (e.g. live PortEpochCommit + PortSyncRes), the second
// goroutine finishes NewMLSGroupFromWelcome after the node has already installed Epoch 2 and
// ratcheted to Epoch 3, overwriting ch.mlsGroup/ch.currentEpoch/ch.RoomKey backwards to Epoch 2.
func TestRepro_DuplicateWelcomeDoesNotRegressEpochOrOverwriteKey(t *testing.T) {
	roomID := "room-repro-dup-welcome"
	roomKey, err := GenerateRoomKey()
	if err != nil {
		t.Fatalf("GenerateRoomKey: %v", err)
	}
	cfg := DefaultConfig()

	alice, trA := newTestNode(t, "repro-wel-alice", roomID, roomKey, cfg, Hooks{})
	bob, trB := newTestNode(t, "repro-wel-bob", roomID, roomKey, cfg, Hooks{})

	inv, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite: %v", err)
	}
	bob.SetChannelInvite(inv)
	connectFullMesh([]*Node{alice, bob}, []*memoryTransport{trA, trB})

	if err := alice.InitGenesisEpoch(); err != nil {
		t.Fatalf("InitGenesisEpoch: %v", err)
	}
	for start := time.Now(); time.Since(start) < 2*time.Second; {
		if alice.CurrentEpoch() >= 2 && bob.CurrentEpoch() >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if bob.CurrentEpoch() != 2 {
		t.Fatalf("expected bob at epoch 2, got %d", bob.CurrentEpoch())
	}

	// Capture Bob's Epoch 2 Welcome commit from Alice's commit history.
	alice.mu.RLock()
	var welcomeCommit *EpochCommit
	for _, c := range alice.channels[roomID].commitHistory {
		if c.EpochID == 2 && c.MLSWelcome != nil {
			welcomeCommit = c
			break
		}
	}
	alice.mu.RUnlock()
	if welcomeCommit == nil {
		t.Fatal("missing Epoch 2 Welcome commit in alice history")
	}

	// Advance both Alice and Bob to Epoch 3.
	if _, err := alice.RotateEpochKey(); err != nil {
		t.Fatalf("RotateEpochKey: %v", err)
	}
	for start := time.Now(); time.Since(start) < 2*time.Second; {
		if bob.CurrentEpoch() >= 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if bob.CurrentEpoch() != 3 {
		t.Fatalf("expected bob at epoch 3, got %d", bob.CurrentEpoch())
	}
	bob.mu.RLock()
	keyEpoch3 := bob.channels[roomID].RoomKey
	bobCh := bob.channels[roomID]
	bob.mu.RUnlock()

	// Simulate the second goroutine that already passed joinedEpoch == 0 before Epoch 2 installed
	// and now completes handleWelcomeCommit with the stale Epoch 2 Welcome.
	bob.handleWelcomeCommit(bobCh, welcomeCommit)

	if got := bob.CurrentEpoch(); got != 3 {
		t.Fatalf("duplicate Welcome regressed Bob's epoch from 3 to %d", got)
	}
	bob.mu.RLock()
	gotKey := bob.channels[roomID].RoomKey
	bob.mu.RUnlock()
	if gotKey != keyEpoch3 {
		t.Fatalf("duplicate Welcome overwrote Bob's Epoch 3 RoomKey")
	}
}
