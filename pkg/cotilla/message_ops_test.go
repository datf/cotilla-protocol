package cotilla

import (
	"encoding/json"
	"sync"
	"testing"
	"time"
)

type recordedChatEvents struct {
	mu      sync.Mutex
	msgs    map[string]string
	edits   map[string][]string
	deletes map[string]int
}

func newRecordedChatEvents() *recordedChatEvents {
	return &recordedChatEvents{
		msgs:    make(map[string]string),
		edits:   make(map[string][]string),
		deletes: make(map[string]int),
	}
}

func (r *recordedChatEvents) hooks() Hooks {
	return Hooks{
		OnMessage: func(env *Envelope, plaintext []byte) {
			chat := parseChatPayload(plaintext)
			r.mu.Lock()
			r.msgs[env.ID()] = chat.Text
			r.mu.Unlock()
		},
		OnMessageEdit: func(env *Envelope, targetMsgID, newText string) {
			r.mu.Lock()
			r.edits[targetMsgID] = append(r.edits[targetMsgID], newText)
			r.mu.Unlock()
		},
		OnMessageDelete: func(env *Envelope, targetMsgID string) {
			r.mu.Lock()
			r.deletes[targetMsgID]++
			r.mu.Unlock()
		},
	}
}

func setupThreePeerMLSMesh(t *testing.T, roomID string) ([]*Node, []*memoryTransport, []*recordedChatEvents) {
	t.Helper()
	seeds := []string{
		"cotilla-msgops-seed-alice-000001",
		"cotilla-msgops-seed-bob-00000002",
		"cotilla-msgops-seed-charlie-0003",
	}
	roomKey, err := GenerateRoomKey()
	if err != nil {
		t.Fatal(err)
	}
	nodes := make([]*Node, 3)
	trs := make([]*memoryTransport, 3)
	recs := make([]*recordedChatEvents, 3)

	for i, s := range seeds {
		id, err := NewIdentityFromSeed([]byte(s))
		if err != nil {
			t.Fatal(err)
		}
		trs[i] = newMemoryTransport(id.Address())
		recs[i] = newRecordedChatEvents()
		nodes[i] = NewNode(id, roomID, roomKey, DefaultConfig(), trs[i], recs[i].hooks())
		idx := i
		trs[i].onData = func(from string, data []byte) { nodes[idx].HandleWire(from, data) }
	}
	for i := 0; i < 3; i++ {
		for j := i + 1; j < 3; j++ {
			trs[i].Connect(trs[j])
			nodes[i].AddPeer(nodes[j].Address())
			nodes[j].AddPeer(nodes[i].Address())
			nodes[i].SetPeerEncKey(nodes[j].Address(), nodes[j].ID.EncAddress())
			nodes[j].SetPeerEncKey(nodes[i].Address(), nodes[i].ID.EncAddress())
		}
	}
	if err := nodes[0].InitChannelMLS(roomID); err != nil {
		t.Fatal(err)
	}
	inv, err := nodes[0].CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range nodes[1:] {
		n.SetChannelInvite(inv)
		n.BroadcastPeerInfo()
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if nodes[0].CurrentEpoch() >= 3 && nodes[1].CurrentEpoch() >= 3 && nodes[2].CurrentEpoch() >= 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if nodes[1].CurrentEpoch() < 3 || nodes[2].CurrentEpoch() < 3 {
		t.Fatalf("MLS epochs did not converge: A=%d B=%d C=%d",
			nodes[0].CurrentEpoch(), nodes[1].CurrentEpoch(), nodes[2].CurrentEpoch())
	}
	return nodes, trs, recs
}

func waitCond(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func TestMessageEditDeleteThreePeerMLSAndSecurity(t *testing.T) {
	nodes, _, recs := setupThreePeerMLSMesh(t, "room-msgops-1")
	alice, bob, charlie := nodes[0], nodes[1], nodes[2]
	recB, recC := recs[1], recs[2]

	// 1. Alice sends a message; canonical MsgID is serialized in JSON.
	env1, err := alice.SendMessage("hello mesh")
	if err != nil {
		t.Fatalf("alice SendMessage: %v", err)
	}
	rawJSON, err := json.Marshal(env1)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Envelope
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.MsgID != env1.ID() {
		t.Fatalf("expected canonical msg_id %q in JSON, got %q", env1.ID(), decoded.MsgID)
	}
	// Spoofed msg_id must be overwritten by Verify().
	decoded.MsgID = "spoofed-id-1234"
	if err := decoded.Verify(alice.RoomID, 5*time.Minute); err != nil {
		t.Fatalf("Verify failed: %v", err)
	}
	if decoded.MsgID != env1.ID() {
		t.Fatalf("Verify did not recompute canonical msg_id: got %q, want %q", decoded.MsgID, env1.ID())
	}

	// 2. Alice edits her message -> Bob & Charlie receive OnMessageEdit.
	waitCond(t, 2*time.Second, "bob and charlie receive original message", func() bool {
		recB.mu.Lock()
		bGot := recB.msgs[env1.ID()] == "hello mesh"
		recB.mu.Unlock()
		recC.mu.Lock()
		cGot := recC.msgs[env1.ID()] == "hello mesh"
		recC.mu.Unlock()
		return bGot && cGot
	})
	time.Sleep(5 * time.Millisecond)
	if _, err := alice.EditMessage(env1.ID(), "hello edited"); err != nil {
		t.Fatalf("alice EditMessage: %v", err)
	}
	waitCond(t, 2*time.Second, "bob and charlie receive edit", func() bool {
		recB.mu.Lock()
		bEdits := recB.edits[env1.ID()]
		recB.mu.Unlock()
		recC.mu.Lock()
		cEdits := recC.edits[env1.ID()]
		recC.mu.Unlock()
		return len(bEdits) == 1 && bEdits[0] == "hello edited" && len(cEdits) == 1 && cEdits[0] == "hello edited"
	})

	// 3. Forged edit & delete from Bob targeting Alice's message MUST fail both locally and remotely.
	if _, err := bob.EditMessage(env1.ID(), "hacked by bob"); err == nil {
		t.Fatal("expected local bob.EditMessage on alice's message to fail")
	}
	if _, err := bob.DeleteMessage(env1.ID()); err == nil {
		t.Fatal("expected local bob.DeleteMessage on alice's message to fail")
	}
	// Manually forge signed edit & delete envelopes with Bob's identity and inject directly into Charlie.
	bobKey, bobEpoch := bob.activeKeyAndEpoch()
	forgedEditPlain, _ := json.Marshal(ChatPayload{Type: ChatTypeEdit, TargetMsgID: env1.ID(), Text: "forged!"})
	forgedEditEnv, _ := NewEnvelopeWithEpoch(bob.ID, bob.RoomID, bobKey, bobEpoch, forgedEditPlain)
	if charlie.processEnvelope(forgedEditEnv, 5*time.Minute, false) {
		t.Fatal("charlie accepted forged edit envelope from non-author bob")
	}
	forgedDelPlain, _ := json.Marshal(ChatPayload{Type: ChatTypeDelete, TargetMsgID: env1.ID()})
	forgedDelEnv, _ := NewEnvelopeWithEpoch(bob.ID, bob.RoomID, bobKey, bobEpoch, forgedDelPlain)
	if charlie.processEnvelope(forgedDelEnv, 5*time.Minute, false) {
		t.Fatal("charlie accepted forged delete envelope from non-author bob")
	}

	// 4. Cross-epoch edit: Alice rotates epoch key, then edits her earlier message.
	if _, err := alice.RotateEpochKey(); err != nil {
		t.Fatalf("RotateEpochKey: %v", err)
	}
	waitCond(t, 2*time.Second, "bob converges to rotated epoch", func() bool {
		return bob.CurrentEpoch() >= alice.CurrentEpoch()
	})
	time.Sleep(5 * time.Millisecond)
	if _, err := alice.EditMessage(env1.ID(), "edited in new epoch"); err != nil {
		t.Fatalf("cross-epoch EditMessage: %v", err)
	}
	waitCond(t, 2*time.Second, "bob receives cross-epoch edit", func() bool {
		recB.mu.Lock()
		bEdits := recB.edits[env1.ID()]
		recB.mu.Unlock()
		return len(bEdits) == 2 && bEdits[1] == "edited in new epoch"
	})

	// 5. Alice deletes her message -> purged from RingBuffer, tombstone retained, subsequent edit rejected.
	if _, err := alice.DeleteMessage(env1.ID()); err != nil {
		t.Fatalf("alice DeleteMessage: %v", err)
	}
	waitCond(t, 2*time.Second, "bob receives delete tombstone", func() bool {
		recB.mu.Lock()
		bDel := recB.deletes[env1.ID()]
		recB.mu.Unlock()
		return bDel == 1
	})
	for _, item := range alice.RingBuffer.All() {
		if item.ID() == env1.ID() {
			t.Fatal("expected deleted original message to be purged from RingBuffer")
		}
	}
	if _, err := alice.EditMessage(env1.ID(), "resurrect"); err == nil {
		t.Fatal("expected editing a deleted message to be rejected")
	}

	// 6. Evicted peer (Charlie) cannot edit/delete his own earlier message.
	envC, err := charlie.SendMessage("charlie msg")
	if err != nil {
		t.Fatalf("charlie SendMessage: %v", err)
	}
	if _, err := alice.EvictPeer(charlie.Address(), "bye"); err != nil {
		t.Fatalf("EvictPeer: %v", err)
	}
	waitCond(t, 2*time.Second, "charlie learns of eviction", func() bool {
		charlie.mu.RLock()
		ev := charlie.evictedPeers[charlie.Address()] > 0
		charlie.mu.RUnlock()
		return ev
	})
	if _, err := charlie.EditMessage(envC.ID(), "post-evict edit"); err == nil {
		t.Fatal("expected evicted charlie EditMessage to fail")
	}
}

func TestMessageEditDeleteOutOfOrderAndReconnectSync(t *testing.T) {
	nodes, _, recs := setupThreePeerMLSMesh(t, "room-msgops-ooo")
	alice, bob, charlie := nodes[0], nodes[1], nodes[2]
	recB, recC := recs[1], recs[2]

	// Build an original message + valid edit + forged edit, then deliver edits BEFORE original to Bob.
	key, epoch := alice.activeKeyAndEpoch()
	origPlain, _ := json.Marshal(ChatPayload{Type: ChatTypeMessage, Text: "original"})
	origEnv, _ := NewEnvelopeWithEpoch(alice.ID, alice.RoomID, key, epoch, origPlain)

	time.Sleep(2 * time.Millisecond)
	editPlain, _ := json.Marshal(ChatPayload{Type: ChatTypeEdit, TargetMsgID: origEnv.ID(), Text: "ooo-valid-edit"})
	editEnv, _ := NewEnvelopeWithEpoch(alice.ID, alice.RoomID, key, epoch, editPlain)

	forgedPlain, _ := json.Marshal(ChatPayload{Type: ChatTypeEdit, TargetMsgID: origEnv.ID(), Text: "ooo-forged"})
	forgedEnv, _ := NewEnvelopeWithEpoch(charlie.ID, charlie.RoomID, key, epoch, forgedPlain)

	// Out-of-order arrival: neither edit emits until original arrives.
	if bob.processEnvelope(forgedEnv, 5*time.Minute, false) {
		t.Fatal("forged out-of-order edit should not emit immediately")
	}
	if bob.processEnvelope(editEnv, 5*time.Minute, false) {
		t.Fatal("valid out-of-order edit should wait for original before emitting")
	}
	// Original arrives -> emits original AND drains ONLY the valid author edit (forged dropped).
	if !bob.processEnvelope(origEnv, 5*time.Minute, false) {
		t.Fatal("original envelope should be accepted")
	}
	recB.mu.Lock()
	gotOrig := recB.msgs[origEnv.ID()]
	gotEdits := append([]string(nil), recB.edits[origEnv.ID()]...)
	recB.mu.Unlock()
	if gotOrig != "original" || len(gotEdits) != 1 || gotEdits[0] != "ooo-valid-edit" {
		t.Fatalf("unexpected out-of-order drain result: orig=%q edits=%v", gotOrig, gotEdits)
	}

	// Reconnect sync tombstone propagation vs. brand-new joiner privacy:
	// Alice sends msg2, Charlie sees it, then Alice deletes it while a late joiner never saw msg2.
	msg2, err := alice.SendMessage("ephemeral secret")
	if err != nil {
		t.Fatal(err)
	}
	waitCond(t, 2*time.Second, "charlie receives msg2 before delete", func() bool {
		recC.mu.Lock()
		got := recC.msgs[msg2.ID()] == "ephemeral secret"
		recC.mu.Unlock()
		return got
	})
	delEnv, err := alice.DeleteMessage(msg2.ID())
	if err != nil {
		t.Fatal(err)
	}
	// Charlie already saw msg2 -> received delete tombstone.
	waitCond(t, 2*time.Second, "charlie receives delete tombstone", func() bool {
		recC.mu.Lock()
		cDel := recC.deletes[msg2.ID()]
		recC.mu.Unlock()
		return cDel == 1
	})

	// Brand-new node Dave joins and replays Alice's RingBuffer -> must NOT see msg2 or emit phantom delete.
	idD, _ := NewIdentityFromSeed([]byte("cotilla-msgops-seed-dave-0000004"))
	trD := newMemoryTransport(idD.Address())
	recD := newRecordedChatEvents()
	dave := NewNode(idD, alice.RoomID, alice.RoomKey, DefaultConfig(), trD, recD.hooks())
	dave.mu.Lock()
	dave.epochKeys[delEnv.EpochID] = alice.RoomKey
	dave.mu.Unlock()
	for _, env := range alice.RingBuffer.All() {
		dave.processEnvelope(env, 15*time.Minute, true)
	}
	recD.mu.Lock()
	_, daveSawSecret := recD.msgs[msg2.ID()]
	davePhantomDel := recD.deletes[msg2.ID()]
	recD.mu.Unlock()
	if daveSawSecret || davePhantomDel > 0 {
		t.Fatalf("late joiner leaked deleted msg or phantom delete: saw=%v del=%d", daveSawSecret, davePhantomDel)
	}
}

func TestDMMessageEditDeleteAndAuthorVerification(t *testing.T) {
	idA, _ := NewIdentityFromSeed([]byte("cotilla-dm-ops-seed-alice-000001"))
	idB, _ := NewIdentityFromSeed([]byte("cotilla-dm-ops-seed-bob-00000002"))
	roomKey, _ := GenerateRoomKey()
	dmKey, _ := GenerateRoomKey()
	dmRoomID := "dm-alice-bob"

	trA := newMemoryTransport(idA.Address())
	trB := newMemoryTransport(idB.Address())

	var dmMu sync.Mutex
	var gotB []ChatPayload
	var gotA []ChatPayload
	var nodeA, nodeB *Node

	nodeA = NewNode(idA, "main-room", roomKey, DefaultConfig(), trA, Hooks{
		OnRelayPayload: func(from, relayType string, payload []byte) {
			if relayType == "dm" {
				if _, chat, ok := nodeA.ProcessDMEnvelope(from, payload); ok {
					dmMu.Lock()
					gotA = append(gotA, chat)
					dmMu.Unlock()
				}
			}
		},
	})
	nodeB = NewNode(idB, "main-room", roomKey, DefaultConfig(), trB, Hooks{
		OnRelayPayload: func(from, relayType string, payload []byte) {
			if relayType == "dm" {
				if _, chat, ok := nodeB.ProcessDMEnvelope(from, payload); ok {
					dmMu.Lock()
					gotB = append(gotB, chat)
					dmMu.Unlock()
				}
			}
		},
	})
	trA.onData = func(from string, data []byte) { nodeA.HandleWire(from, data) }
	trB.onData = func(from string, data []byte) { nodeB.HandleWire(from, data) }
	trA.Connect(trB)
	nodeA.AddPeer(nodeB.Address())
	nodeB.AddPeer(nodeA.Address())
	nodeA.SetPeerEncKey(nodeB.Address(), nodeB.ID.EncAddress())
	nodeB.SetPeerEncKey(nodeA.Address(), nodeA.ID.EncAddress())

	if err := nodeA.RegisterDMScope(dmRoomID, nodeB.Address(), dmKey); err != nil {
		t.Fatal(err)
	}
	if err := nodeB.RegisterDMScope(dmRoomID, nodeA.Address(), dmKey); err != nil {
		t.Fatal(err)
	}

	env1, err := nodeA.SendDMMessage(nodeB.Address(), dmRoomID, "dm hello")
	if err != nil {
		t.Fatalf("SendDMMessage: %v", err)
	}
	waitCond(t, 2*time.Second, "bob receives initial DM", func() bool {
		dmMu.Lock()
		n := len(gotB)
		dmMu.Unlock()
		return n == 1
	})
	time.Sleep(2 * time.Millisecond)
	if _, err := nodeA.EditDMMessage(nodeB.Address(), dmRoomID, env1.ID(), "dm edited"); err != nil {
		t.Fatalf("EditDMMessage: %v", err)
	}
	waitCond(t, 2*time.Second, "bob receives DM edit", func() bool {
		dmMu.Lock()
		n := len(gotB)
		dmMu.Unlock()
		return n == 2
	})
	// Bob attempts to forge an edit targeting Alice's DM message.
	forgedPlain, _ := json.Marshal(ChatPayload{Type: ChatTypeEdit, TargetMsgID: env1.ID(), Text: "forged dm"})
	forgedEnv, _ := NewEnvelope(nodeB.ID, dmRoomID, dmKey, forgedPlain)
	forgedRaw, _ := json.Marshal(forgedEnv)
	if _, _, ok := nodeA.ProcessDMEnvelope(nodeB.Address(), forgedRaw); ok {
		t.Fatal("alice accepted forged DM edit from bob")
	}

	if _, err := nodeA.DeleteDMMessage(nodeB.Address(), dmRoomID, env1.ID()); err != nil {
		t.Fatalf("DeleteDMMessage: %v", err)
	}
	waitCond(t, 2*time.Second, "bob receives all 3 DM events", func() bool {
		dmMu.Lock()
		n := len(gotB)
		dmMu.Unlock()
		return n == 3
	})
	dmMu.Lock()
	bSnap := append([]ChatPayload(nil), gotB...)
	aSnap := append([]ChatPayload(nil), gotA...)
	dmMu.Unlock()
	if len(bSnap) != 3 || bSnap[0].Type != ChatTypeMessage || bSnap[1].Type != ChatTypeEdit || bSnap[1].Text != "dm edited" || bSnap[2].Type != ChatTypeDelete {
		t.Fatalf("unexpected DM events on Bob: %+v", bSnap)
	}
	if len(aSnap) != 0 {
		t.Fatalf("expected 0 accepted forged events on Alice, got %+v", aSnap)
	}
}
