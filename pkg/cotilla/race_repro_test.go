package cotilla

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestRepro_SendGroupPacketVsWelcomeInstallRace verifies under -race across a 4-peer mesh
// that concurrent SendMessage calls on both admitted peers and newly-joining peers do not race
// with installWelcomeGroup or applyMLSCommitLocked during concurrent admissions and epoch ratchets.
func TestRepro_SendGroupPacketVsWelcomeInstallRace(t *testing.T) {
	roomID := "room-repro-send-vs-commit"
	roomKey, err := GenerateRoomKey()
	if err != nil {
		t.Fatalf("GenerateRoomKey: %v", err)
	}
	cfg := DefaultConfig()

	var aliceRx, bobRx, charlieRx, daveRx atomic.Int64
	alice, trA := newTestNode(t, "repro-send-alice", roomID, roomKey, cfg, Hooks{
		OnMessage: func(*Envelope, []byte) { aliceRx.Add(1) },
	})
	bob, trB := newTestNode(t, "repro-send-bob", roomID, roomKey, cfg, Hooks{
		OnMessage: func(*Envelope, []byte) { bobRx.Add(1) },
	})
	charlie, trC := newTestNode(t, "repro-send-charlie", roomID, roomKey, cfg, Hooks{
		OnMessage: func(*Envelope, []byte) { charlieRx.Add(1) },
	})
	dave, trD := newTestNode(t, "repro-send-dave", roomID, roomKey, cfg, Hooks{
		OnMessage: func(*Envelope, []byte) { daveRx.Add(1) },
	})

	if err := alice.InitGenesisEpoch(); err != nil {
		t.Fatalf("InitGenesisEpoch: %v", err)
	}
	invB, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite(bob): %v", err)
	}
	invC, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite(charlie): %v", err)
	}
	invD, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite(dave): %v", err)
	}
	bob.SetChannelInvite(invB)
	charlie.SetChannelInvite(invC)
	connectFullMesh([]*Node{alice, bob, charlie}, []*memoryTransport{trA, trB, trC})

	for start := time.Now(); time.Since(start) < 3*time.Second; {
		ep := alice.CurrentEpoch()
		if ep >= 3 && bob.CurrentEpoch() == ep && charlie.CurrentEpoch() == ep {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if bob.CurrentEpoch() < 3 || charlie.CurrentEpoch() < 3 {
		t.Fatalf("initial 3-peer admission failed: alice=%d bob=%d charlie=%d",
			alice.CurrentEpoch(), bob.CurrentEpoch(), charlie.CurrentEpoch())
	}

	// Start concurrent SendMessage loops on bob, charlie, AND not-yet-admitted dave so
	// sendGroupPacket races concurrently with both installWelcomeGroup (on dave) and
	// applyMLSCommitLocked (on bob & charlie) during live ratchets.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, sender := range []*Node{bob, charlie, dave} {
		s := sender
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = s.SendMessage("concurrent-chat-during-epoch-transition")
					time.Sleep(time.Millisecond)
				}
			}
		}()
	}

	// Connect and admit dave mid-storm to race installWelcomeGroup against dave's SendMessage loop.
	dave.SetChannelInvite(invD)
	for _, pair := range []struct {
		n  *Node
		tr *memoryTransport
	}{{alice, trA}, {bob, trB}, {charlie, trC}} {
		trD.Connect(pair.tr)
		dave.AddPeer(pair.n.Address())
		pair.n.AddPeer(dave.Address())
	}
	dave.BroadcastPeerInfo()

	for i := 0; i < 10; i++ {
		if _, err := alice.RotateEpochKey(); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("RotateEpochKey %d: %v", i, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	// Verify all 4 peers converge to alice's final epoch and can exchange a clean message.
	finalEpoch := alice.CurrentEpoch()
	for start := time.Now(); time.Since(start) < 4*time.Second; {
		finalEpoch = alice.CurrentEpoch()
		if bob.CurrentEpoch() == finalEpoch && charlie.CurrentEpoch() == finalEpoch && dave.CurrentEpoch() == finalEpoch {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if bob.CurrentEpoch() != finalEpoch || charlie.CurrentEpoch() != finalEpoch || dave.CurrentEpoch() != finalEpoch {
		t.Fatalf("post-race epoch divergence: alice=%d bob=%d charlie=%d dave=%d",
			finalEpoch, bob.CurrentEpoch(), charlie.CurrentEpoch(), dave.CurrentEpoch())
	}
	if aliceRx.Load() == 0 || bobRx.Load() == 0 || charlieRx.Load() == 0 {
		t.Fatalf("expected live message delivery during ratchets: A=%d B=%d C=%d D=%d",
			aliceRx.Load(), bobRx.Load(), charlieRx.Load(), daveRx.Load())
	}
}

// TestRepro_DuplicateWelcomeDoesNotRegressEpochOrOverwriteKey verifies across a 3-peer mesh
// that concurrent duplicate Epoch 2 Welcome deliveries over HandleWire (simulating simultaneous
// live PortEpochCommit + PortSyncRes) never regress an already-ratcheted epoch or overwrite RoomKey.
func TestRepro_DuplicateWelcomeDoesNotRegressEpochOrOverwriteKey(t *testing.T) {
	roomID := "room-repro-dup-welcome"
	roomKey, err := GenerateRoomKey()
	if err != nil {
		t.Fatalf("GenerateRoomKey: %v", err)
	}
	cfg := DefaultConfig()

	alice, trA := newTestNode(t, "repro-wel-alice", roomID, roomKey, cfg, Hooks{})
	bob, trB := newTestNode(t, "repro-wel-bob", roomID, roomKey, cfg, Hooks{})
	charlie, trC := newTestNode(t, "repro-wel-charlie", roomID, roomKey, cfg, Hooks{})

	if err := alice.InitGenesisEpoch(); err != nil {
		t.Fatalf("InitGenesisEpoch: %v", err)
	}
	invB, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite(bob): %v", err)
	}
	invC, err := alice.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite(charlie): %v", err)
	}
	bob.SetChannelInvite(invB)
	charlie.SetChannelInvite(invC)
	connectFullMesh([]*Node{alice, bob, charlie}, []*memoryTransport{trA, trB, trC})

	for start := time.Now(); time.Since(start) < 3*time.Second; {
		ep := alice.CurrentEpoch()
		if ep >= 3 && bob.CurrentEpoch() == ep && charlie.CurrentEpoch() == ep {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if bob.CurrentEpoch() < 3 || charlie.CurrentEpoch() < 3 {
		t.Fatalf("expected 3 peers at epoch >= 3, got A=%d B=%d C=%d",
			alice.CurrentEpoch(), bob.CurrentEpoch(), charlie.CurrentEpoch())
	}

	// Capture Bob's Welcome commit from Alice's commit history.
	alice.mu.RLock()
	var welcomeCommit *EpochCommit
	bobSess := bob.ChannelSessionAddress(roomID)
	for _, c := range alice.channels[roomID].commitHistory {
		if c.AddedPeer == bobSess && c.MLSWelcome != nil {
			welcomeCommit = c
			break
		}
	}
	alice.mu.RUnlock()
	if welcomeCommit == nil {
		t.Fatal("missing Bob Welcome commit in alice history")
	}

	// Advance all 3 peers one more epoch.
	rotCommit, err := alice.RotateEpochKey()
	if err != nil {
		t.Fatalf("RotateEpochKey: %v", err)
	}
	for start := time.Now(); time.Since(start) < 3*time.Second; {
		if bob.CurrentEpoch() >= rotCommit.EpochID && charlie.CurrentEpoch() >= rotCommit.EpochID {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if bob.CurrentEpoch() != rotCommit.EpochID {
		t.Fatalf("expected bob at epoch %d, got %d", rotCommit.EpochID, bob.CurrentEpoch())
	}

	bob.mu.RLock()
	keyLatest := bob.channels[roomID].RoomKey
	bob.mu.RUnlock()

	// Concurrently deliver stale Welcome packets via both PortEpochCommit and PortSyncRes on HandleWire.
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	for i := 0; i < 4; i++ {
		useSyncRes := i%2 == 1
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			if useSyncRes {
				raw := mustMarshalGroupPacket(t, alice, PortSyncRes, &SyncResponse{
					RoomID:  roomID,
					Commits: []*EpochCommit{welcomeCommit},
				})
				bob.HandleWire(alice.Address(), raw)
			} else {
				raw := mustMarshalGroupPacket(t, alice, PortEpochCommit, welcomeCommit)
				bob.HandleWire(alice.Address(), raw)
			}
		}()
	}
	close(startGate)
	wg.Wait()

	if got := bob.CurrentEpoch(); got != rotCommit.EpochID {
		t.Fatalf("duplicate Welcome regressed Bob's epoch from %d to %d", rotCommit.EpochID, got)
	}
	bob.mu.RLock()
	gotKey := bob.channels[roomID].RoomKey
	bob.mu.RUnlock()
	if gotKey != keyLatest {
		t.Fatalf("duplicate Welcome overwrote Bob's latest RoomKey")
	}
}
