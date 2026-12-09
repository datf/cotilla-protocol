package cotilla

import (
	"sync/atomic"
	"testing"
	"time"
)

func makePairedDeviceAccount(t *testing.T, base *StoredAccount, label string) *StoredAccount {
	t.Helper()
	cp := cloneStoredAccount(base)
	dev, err := NewDeviceIdentity(label)
	if err != nil {
		t.Fatalf("NewDeviceIdentity: %v", err)
	}
	seedBytes, err := ParseRoomKey(base.MasterSeedB64)
	if err != nil {
		t.Fatalf("ParseRoomKey seed: %v", err)
	}
	master, err := NewMasterIdentityFromSeed(seedBytes)
	if err != nil {
		t.Fatalf("NewMasterIdentityFromSeed: %v", err)
	}
	defer master.Zeroize()
	cert, err := master.SignDeviceCert(dev.DeviceID, dev.ID.Address(), dev.ID.EncAddress(), label)
	if err != nil {
		t.Fatalf("SignDeviceCert: %v", err)
	}
	cp.DeviceID = dev.DeviceID
	cp.DeviceLabel = label
	cp.DeviceSignPriv = ""
	cp.DeviceEncPriv = ""
	// Encode private keys
	cp.DeviceSignPriv = bytesToHex(dev.ID.SignPriv)
	cp.DeviceEncPriv = bytesToHex(dev.ID.EncPriv[:])
	cp.DeviceCert = cert
	dev.Zeroize()
	return cp
}

func bytesToHex(b []byte) string {
	const hextable = "0123456789abcdef"
	dst := make([]byte, len(b)*2)
	for i, v := range b {
		dst[i*2] = hextable[v>>4]
		dst[i*2+1] = hextable[v&0x0f]
	}
	return string(dst)
}

func TestMasterMembership_AutoRejoinMultiDeviceStaleLeafAndAtomicEviction(t *testing.T) {
	roomID := "room-master-4peer"
	roomKey, _ := GenerateRoomKey()
	cfg := DefaultConfig()

	_, acctAliceDesktop, err := GenerateStoredAccount("Alice Desktop")
	if err != nil {
		t.Fatalf("GenerateStoredAccount: %v", err)
	}
	acctAlicePhone := makePairedDeviceAccount(t, acctAliceDesktop, "Alice Phone")

	bob, trB := newTestNode(t, "mm-bob-1", roomID, roomKey, cfg, Hooks{})
	charlie, trC := newTestNode(t, "mm-charlie-2", roomID, roomKey, cfg, Hooks{})
	aliceDesk, trAD := newTestNode(t, "mm-alice-desk-3", roomID, roomKey, cfg, Hooks{})
	defer bob.StopMeshSupervisor()
	defer charlie.StopMeshSupervisor()
	defer aliceDesk.StopMeshSupervisor()

	if err := aliceDesk.LoadAccount(acctAliceDesktop); err != nil {
		t.Fatalf("LoadAccount desktop: %v", err)
	}

	connectFullMesh([]*Node{bob, charlie, aliceDesk}, []*memoryTransport{trB, trC, trAD})

	if err := bob.InitChannelMLS(roomID); err != nil {
		t.Fatalf("InitChannelMLS: %v", err)
	}
	inv, err := bob.CreateChannelInvite(15 * time.Minute)
	if err != nil {
		t.Fatalf("CreateChannelInvite: %v", err)
	}
	charlie.SetChannelInvite(inv)
	aliceDesk.SetChannelInvite(inv)
	charlie.BroadcastPeerInfo()
	aliceDesk.BroadcastPeerInfo()

	waitCond(t, 4*time.Second, "3-peer initial MLS admission", func() bool {
		return charlie.CurrentEpoch() >= 2 && aliceDesk.CurrentEpoch() >= 2 && bob.CurrentEpoch() >= 3
	})

	// 1. Multi-device presence: Alice Phone joins WITHOUT a fresh human invite (admittedMasters auto-rejoin!)
	alicePhone, trAP := newTestNode(t, "mm-alice-phone-4", roomID, roomKey, cfg, Hooks{})
	defer alicePhone.StopMeshSupervisor()
	if err := alicePhone.LoadAccount(acctAlicePhone); err != nil {
		t.Fatalf("LoadAccount phone: %v", err)
	}
	connectFullMesh([]*Node{bob, charlie, aliceDesk, alicePhone}, []*memoryTransport{trB, trC, trAD, trAP})
	alicePhone.BroadcastPeerInfo()

	waitCond(t, 4*time.Second, "Alice Phone auto-admitted without invite", func() bool {
		return alicePhone.CurrentEpoch() >= 4 && bob.CurrentEpoch() >= 4
	})

	// Verify 2 MLS leaves map to Alice's single MasterPub
	bob.mu.RLock()
	aliceLeaves := bob.channelLocked(roomID).mlsGroup.FindLeavesByMaster(acctAliceDesktop.MasterPub)
	bob.mu.RUnlock()
	if len(aliceLeaves) != 2 {
		t.Fatalf("expected 2 MLS leaves for Alice (Desktop + Phone), got %d", len(aliceLeaves))
	}

	// 2. Restart Alice Phone with fresh overlay + fresh room session key -> stale leaf MUST be replaced (still 2 leaves!)
	alicePhone.StopMeshSupervisor()
	alicePhone2, trAP2 := newTestNode(t, "mm-alice-phone-restarted-5", roomID, roomKey, cfg, Hooks{})
	defer alicePhone2.StopMeshSupervisor()
	if err := alicePhone2.LoadAccount(acctAlicePhone); err != nil {
		t.Fatalf("LoadAccount phone2: %v", err)
	}
	connectFullMesh([]*Node{bob, charlie, aliceDesk, alicePhone2}, []*memoryTransport{trB, trC, trAD, trAP2})
	alicePhone2.BroadcastPeerInfo()

	waitCond(t, 4*time.Second, "restarted Alice Phone auto-rejoined", func() bool {
		ep := bob.CurrentEpoch()
		return ep >= 5 && alicePhone2.CurrentEpoch() == ep && charlie.CurrentEpoch() == ep && aliceDesk.CurrentEpoch() == ep
	})
	bob.mu.RLock()
	aliceLeavesAfterRestart := bob.channelLocked(roomID).mlsGroup.FindLeavesByMaster(acctAliceDesktop.MasterPub)
	bob.mu.RUnlock()
	if len(aliceLeavesAfterRestart) != 2 {
		t.Fatalf("expected stale Phone leaf to be replaced (still 2 Alice leaves), got %d", len(aliceLeavesAfterRestart))
	}

	// Register 1:1 DM between Bob and Alice Desktop to verify DM isolation on room eviction
	dmKey, _ := GenerateRoomKey()
	dmRoom := "dm-bob-alice-isolation"
	if err := bob.RegisterDMScope(dmRoom, aliceDesk.Address(), dmKey); err != nil {
		t.Fatalf("RegisterDMScope bob: %v", err)
	}
	if err := aliceDesk.RegisterDMScope(dmRoom, bob.Address(), dmKey); err != nil {
		t.Fatalf("RegisterDMScope alice: %v", err)
	}

	// 3. Atomic Master eviction: Bob evicts Alice by MasterPub -> BOTH Desktop and Phone removed in 1 commit!
	epochBeforeEvict := bob.CurrentEpoch()
	evictCommit, err := bob.EvictMasterInChannel(roomID, acctAliceDesktop.MasterPub, "master eviction test")
	if err != nil {
		t.Fatalf("EvictMasterInChannel: %v", err)
	}
	if evictCommit.EpochID != epochBeforeEvict+1 {
		t.Fatalf("expected single atomic epoch ratchet (%d), got %d", epochBeforeEvict+1, evictCommit.EpochID)
	}

	waitCond(t, 3*time.Second, "both Alice devices learn of eviction", func() bool {
		return aliceDesk.IsPeerEvictedInChannel(roomID, acctAliceDesktop.MasterPub) &&
			alicePhone2.IsPeerEvictedInChannel(roomID, acctAliceDesktop.MasterPub) &&
			charlie.CurrentEpoch() >= evictCommit.EpochID
	})

	bob.mu.RLock()
	remainingAliceLeaves := bob.channelLocked(roomID).mlsGroup.FindLeavesByMaster(acctAliceDesktop.MasterPub)
	bob.mu.RUnlock()
	if len(remainingAliceLeaves) != 0 {
		t.Fatalf("expected 0 Alice leaves after Master eviction, got %d", len(remainingAliceLeaves))
	}

	// 4. 3rd paired device of evicted Alice MUST NOT be admitted
	acctAliceTablet := makePairedDeviceAccount(t, acctAliceDesktop, "Alice Tablet")
	aliceTablet, trAT := newTestNode(t, "mm-alice-tablet-6", roomID, roomKey, cfg, Hooks{})
	defer aliceTablet.StopMeshSupervisor()
	if err := aliceTablet.LoadAccount(acctAliceTablet); err != nil {
		t.Fatalf("LoadAccount tablet: %v", err)
	}
	connectFullMesh([]*Node{bob, charlie, aliceTablet}, []*memoryTransport{trB, trC, trAT})
	aliceTablet.BroadcastPeerInfo()
	time.Sleep(250 * time.Millisecond)
	if aliceTablet.CurrentEpoch() > 0 {
		t.Fatalf("evicted master's 3rd device must not be admitted, got epoch %d", aliceTablet.CurrentEpoch())
	}

	// 5. DM isolation: Bob -> Alice Desktop 1:1 DM still works!
	var dmGot atomic.Bool
	aliceDesk.Hooks.OnRelayPayload = func(from, kind string, payload []byte) {
		if _, chat, ok := aliceDesk.ProcessDMEnvelope(from, payload); ok && chat.Text == "still friends in DM" {
			dmGot.Store(true)
		}
	}
	if _, err := bob.SendDMMessage(aliceDesk.Address(), dmRoom, "still friends in DM"); err != nil {
		t.Fatalf("SendDMMessage after room eviction failed: %v", err)
	}
	waitCond(t, 2*time.Second, "DM delivered despite group eviction", func() bool {
		return dmGot.Load()
	})
}

func TestMasterMembership_InPlaceClaimUpgradeAndSingleDeviceRevocation(t *testing.T) {
	roomID := "room-claim-upgrade-3peer"
	roomKey, _ := GenerateRoomKey()
	cfg := DefaultConfig()

	alice, trA := newTestNode(t, "cu-alice-1", roomID, roomKey, cfg, Hooks{})
	bob, trB := newTestNode(t, "cu-bob-2", roomID, roomKey, cfg, Hooks{})
	charlie, trC := newTestNode(t, "cu-charlie-3", roomID, roomKey, cfg, Hooks{})
	defer alice.StopMeshSupervisor()
	defer bob.StopMeshSupervisor()
	defer charlie.StopMeshSupervisor()

	connectFullMesh([]*Node{alice, bob, charlie}, []*memoryTransport{trA, trB, trC})

	// Ephemeral Alice creates room with properties
	if err := alice.CreateChannelWithProps(roomID, roomKey, ChannelPrivate, GroupTypeText, "Ephemeral Room", "Desc"); err != nil {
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

	waitCond(t, 4*time.Second, "3-peer admission", func() bool {
		return bob.CurrentEpoch() >= 2 && charlie.CurrentEpoch() >= 2
	})

	// Alice claims her account in-place while active in the room!
	mnemonic, acctA, err := alice.ClaimCurrentSession("Alice Laptop", "Alice Claimed")
	if err != nil {
		t.Fatalf("ClaimCurrentSession: %v", err)
	}
	if mnemonic == "" || acctA == nil {
		t.Fatal("expected mnemonic and StoredAccount from ClaimCurrentSession")
	}

	waitCond(t, 3*time.Second, "Bob and Charlie see Alice upgraded CreatorMasterPub", func() bool {
		pb := bob.ChannelGroupProperties(roomID)
		pc := charlie.ChannelGroupProperties(roomID)
		return pb != nil && pb.CreatorMasterPub == acctA.MasterPub && pc != nil && pc.CreatorMasterPub == acctA.MasterPub
	})

	// Alice pairs a 2nd device (Phone) which auto-joins the room, then Laptop revokes Phone!
	acctPhone := makePairedDeviceAccount(t, acctA, "Alice Phone")
	alicePhone, trAP := newTestNode(t, "cu-alice-phone-4", roomID, roomKey, cfg, Hooks{})
	defer alicePhone.StopMeshSupervisor()
	if err := alicePhone.LoadAccount(acctPhone); err != nil {
		t.Fatalf("LoadAccount phone: %v", err)
	}
	connectFullMesh([]*Node{alice, bob, charlie, alicePhone}, []*memoryTransport{trA, trB, trC, trAP})
	alicePhone.BroadcastPeerInfo()

	waitCond(t, 4*time.Second, "Alice Phone joins upgraded room", func() bool {
		return alicePhone.CurrentEpoch() >= 4
	})

	// Alice Laptop revokes lost Phone -> ONLY Phone is removed; Laptop stays admitted and can still edit room!
	if _, err := alice.RevokeDevice(acctPhone.DeviceCert.DeviceSignPub, "lost phone"); err != nil {
		t.Fatalf("RevokeDevice: %v", err)
	}

	waitCond(t, 3*time.Second, "Bob and Charlie see Phone removed while Alice Laptop remains", func() bool {
		bob.mu.RLock()
		ch := bob.channelLocked(roomID)
		leaves := ch.mlsGroup.FindLeavesByMaster(acctA.MasterPub)
		evM := ch.evictedMasters[acctA.MasterPub]
		bobEp := ch.currentEpoch
		bob.mu.RUnlock()
		return len(leaves) == 1 && evM == 0 && charlie.CurrentEpoch() >= bobEp
	})

	// Alice Laptop can still edit group properties after revoking Phone!
	if _, err := alice.UpdateGroupProperties(roomID, "Post-Claim Renamed", "Still creator"); err != nil {
		t.Fatalf("UpdateGroupProperties after claim+revoke: %v", err)
	}
	waitCond(t, 3*time.Second, "Charlie sees renamed room", func() bool {
		pc := charlie.ChannelGroupProperties(roomID)
		return pc != nil && pc.Name == "Post-Claim Renamed"
	})
}

func TestMasterMembership_MultiDeviceDirectInviteAndDM(t *testing.T) {
	roomID := "room-multidev-dm"
	roomKey, _ := GenerateRoomKey()
	cfg := DefaultConfig()

	_, acctAliceDesk, err := GenerateStoredAccount("Alice Desktop")
	if err != nil {
		t.Fatalf("GenerateStoredAccount Alice: %v", err)
	}
	acctAlicePhone := makePairedDeviceAccount(t, acctAliceDesk, "Alice Phone")
	_, acctBob, err := GenerateStoredAccount("Bob Desktop")
	if err != nil {
		t.Fatalf("GenerateStoredAccount Bob: %v", err)
	}

	bob, trB := newTestNode(t, "mddm-bob-1", roomID, roomKey, cfg, Hooks{})
	aliceDesk, trAD := newTestNode(t, "mddm-alice-d-2", roomID, roomKey, cfg, Hooks{})
	alicePhone, trAP := newTestNode(t, "mddm-alice-p-3", roomID, roomKey, cfg, Hooks{})
	defer bob.StopMeshSupervisor()
	defer aliceDesk.StopMeshSupervisor()
	defer alicePhone.StopMeshSupervisor()

	_ = bob.LoadAccount(acctBob)
	_ = aliceDesk.LoadAccount(acctAliceDesk)
	_ = alicePhone.LoadAccount(acctAlicePhone)

	_ = bob.InitChannelMLS(roomID)
	connectFullMesh([]*Node{bob, aliceDesk, alicePhone}, []*memoryTransport{trB, trAD, trAP})

	inv, err := bob.CreateChannelInviteForChannel(roomID, 0)
	if err != nil {
		t.Fatalf("CreateChannelInvite: %v", err)
	}
	aliceDesk.SetChannelInviteForChannel(roomID, inv)
	aliceDesk.BroadcastPeerInfo()
	alicePhone.BroadcastPeerInfo()

	waitCond(t, 4*time.Second, "both Alice devices admitted to shared room", func() bool {
		return aliceDesk.CurrentEpoch() >= 2 && alicePhone.CurrentEpoch() >= 3
	})

	var gotMasterPub atomic.Value
	aliceDesk.Hooks.OnDirectInvite = func(_ *DirectInvite, payload *InvitePayload) {
		gotMasterPub.Store(payload.SenderMasterPub)
	}
	_, dmPayload, err := bob.SendDirectInvite(aliceDesk.Address(), "dm", "Bob")
	if err != nil {
		t.Fatalf("SendDirectInvite: %v", err)
	}
	waitCond(t, 2*time.Second, "Alice Desktop received verified DirectInvite", func() bool {
		v, _ := gotMasterPub.Load().(string)
		return v == acctBob.MasterPub
	})

	dmKey, err := ParseRoomKey(dmPayload.RoomKey)
	if err != nil {
		t.Fatalf("ParseRoomKey: %v", err)
	}
	if err := bob.RegisterDMScopeWithMaster(dmPayload.RoomID, aliceDesk.Address(), acctAliceDesk.MasterPub, dmKey); err != nil {
		t.Fatalf("RegisterDMScopeWithMaster bob: %v", err)
	}
	if err := aliceDesk.RegisterDMScopeWithMaster(dmPayload.RoomID, bob.Address(), acctBob.MasterPub, dmKey); err != nil {
		t.Fatalf("RegisterDMScopeWithMaster aliceDesk: %v", err)
	}
	if err := alicePhone.RegisterDMScopeWithMaster(dmPayload.RoomID, bob.Address(), acctBob.MasterPub, dmKey); err != nil {
		t.Fatalf("RegisterDMScopeWithMaster alicePhone: %v", err)
	}

	var deskGot, phoneGot atomic.Bool
	aliceDesk.Hooks.OnRelayPayload = func(from, kind string, payload []byte) {
		if _, chat, ok := aliceDesk.ProcessDMEnvelope(from, payload); ok && chat.Text == "hello both devices" {
			deskGot.Store(true)
		}
	}
	alicePhone.Hooks.OnRelayPayload = func(from, kind string, payload []byte) {
		if _, chat, ok := alicePhone.ProcessDMEnvelope(from, payload); ok && chat.Text == "hello both devices" {
			phoneGot.Store(true)
		}
	}

	if _, err := bob.SendDMMessage(aliceDesk.Address(), dmPayload.RoomID, "hello both devices"); err != nil {
		t.Fatalf("SendDMMessage: %v", err)
	}
	waitCond(t, 3*time.Second, "both Alice Desktop and Alice Phone received DM", func() bool {
		return deskGot.Load() && phoneGot.Load()
	})
}
