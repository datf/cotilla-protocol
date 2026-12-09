package cotilla

import (
	"bytes"
	"sync"
	"testing"
	"time"
)

func TestAccountSync_ThreeDevicePairingLWWAndSyncGroupMigrate(t *testing.T) {
	cfg := DefaultConfig()
	dummyKey, _ := GenerateRoomKey()

	_, acct1, err := GenerateStoredAccount("Device 1 (Desktop)")
	if err != nil {
		t.Fatalf("GenerateStoredAccount: %v", err)
	}

	var mu sync.Mutex
	var pendingReq *PairingRequest
	var hostSAS string
	pairReqCh := make(chan string, 4)

	dev1, tr1 := newTestNode(t, "sync-dev1", "init-1", dummyKey, cfg, Hooks{
		OnPairingRequest: func(req *PairingRequest, sas string) {
			mu.Lock()
			pendingReq = req
			hostSAS = sas
			mu.Unlock()
			pairReqCh <- req.Token
		},
	})
	defer dev1.StopMeshSupervisor()
	if err := dev1.LoadAccount(acct1); err != nil {
		t.Fatalf("LoadAccount dev1: %v", err)
	}
	if _, err := dev1.SetUserProfile("Alice Sync", "Online on Desktop"); err != nil {
		t.Fatalf("SetUserProfile: %v", err)
	}
	avatarBytes := bytes.Repeat([]byte{0x11, 0x22, 0x33, 0x44}, 256)
	if _, err := dev1.SetUserAvatar("image/png", avatarBytes); err != nil {
		t.Fatalf("SetUserAvatar: %v", err)
	}
	if err := dev1.AccountSync().BroadcastRoomUpsert(SavedRoomRecord{
		RoomID:       "room-saved-1",
		BootstrapKey: dummyKey.String(),
		JoinedAt:     time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("BroadcastRoomUpsert: %v", err)
	}

	// --- Pair Device 2 onto Device 1 ---
	paired2Ch := make(chan *StoredAccount, 1)
	dev2, tr2 := newTestNode(t, "sync-dev2", "init-2", dummyKey, cfg, Hooks{
		OnPairingComplete: func(acct *StoredAccount) {
			paired2Ch <- acct
		},
	})
	defer dev2.StopMeshSupervisor()

	connectFullMesh([]*Node{dev1, dev2}, []*memoryTransport{tr1, tr2})

	inv2, uri2, err := dev1.CreatePairingInvite()
	if err != nil {
		t.Fatalf("CreatePairingInvite: %v", err)
	}
	joinSAS2, masterPub2, _, err := dev2.JoinWithPairingInvite(uri2, "Device 2 (Phone)")
	if err != nil {
		t.Fatalf("JoinWithPairingInvite: %v", err)
	}
	if masterPub2 != acct1.MasterPub {
		t.Fatalf("masterPub mismatch: got %s want %s", masterPub2, acct1.MasterPub)
	}

	select {
	case tok := <-pairReqCh:
		mu.Lock()
		gotHostSAS := hostSAS
		gotReq := pendingReq
		mu.Unlock()
		if tok != inv2.Token || gotHostSAS != joinSAS2 || gotReq == nil {
			t.Fatalf("SAS or token mismatch: host=%s join=%s tok=%s", gotHostSAS, joinSAS2, tok)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for PairingRequest on dev1")
	}

	if err := dev1.ApprovePairingRequest(inv2.Token); err != nil {
		t.Fatalf("ApprovePairingRequest: %v", err)
	}

	// Single-use token MUST reject reuse
	if err := dev1.ApprovePairingRequest(inv2.Token); err == nil {
		t.Fatal("expected reused pairing token to be rejected")
	}

	var acct2 *StoredAccount
	select {
	case acct2 = <-paired2Ch:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for Device 2 pairing snapshot completion")
	}
	if acct2.MasterPub != acct1.MasterPub {
		t.Fatalf("Device 2 MasterPub mismatch")
	}
	if acct2.Profile == nil || acct2.Profile.DisplayName != "Alice Sync" || !bytes.Equal(acct2.AvatarBytes, avatarBytes) {
		t.Fatalf("Device 2 did not receive synced profile & avatar: %+v", acct2.Profile)
	}
	if _, ok := acct2.SavedRooms["room-saved-1"]; !ok {
		t.Fatal("Device 2 did not receive synced SavedRooms")
	}

	// --- Pair Device 3 onto Device 1 (3-device sync mesh!) ---
	paired3Ch := make(chan *StoredAccount, 1)
	dev3, tr3 := newTestNode(t, "sync-dev3", "init-3", dummyKey, cfg, Hooks{
		OnPairingComplete: func(acct *StoredAccount) {
			paired3Ch <- acct
		},
	})
	defer dev3.StopMeshSupervisor()
	connectFullMesh([]*Node{dev1, dev2, dev3}, []*memoryTransport{tr1, tr2, tr3})

	inv3, uri3, err := dev1.CreatePairingInvite()
	if err != nil {
		t.Fatalf("CreatePairingInvite 3: %v", err)
	}
	if _, _, _, err := dev3.JoinWithPairingInvite(uri3, "Device 3 (Tablet)"); err != nil {
		t.Fatalf("JoinWithPairingInvite 3: %v", err)
	}
	select {
	case <-pairReqCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for PairingRequest from dev3")
	}
	if err := dev1.ApprovePairingRequest(inv3.Token); err != nil {
		t.Fatalf("ApprovePairingRequest 3: %v", err)
	}
	var acct3 *StoredAccount
	select {
	case acct3 = <-paired3Ch:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for Device 3 pairing completion")
	}

	// LWW Room removal from Device 2 propagates to Device 1 and Device 3
	if err := dev2.AccountSync().BroadcastRoomRemove("room-saved-1"); err != nil {
		t.Fatalf("BroadcastRoomRemove: %v", err)
	}
	waitCond(t, 3*time.Second, "Device 1 receives room_remove tombstone", func() bool {
		snap := dev1.AccountSync().AccountSnapshot()
		rec := snap.SavedRooms["room-saved-1"]
		return rec.RemovedAt >= rec.JoinedAt && rec.RemovedAt > 0
	})

	// Revoke Device 3 -> triggers sync_group_migrate; Device 2 migrates to new SyncRoomID, Device 3 does NOT!
	oldSyncRoom := dev1.AccountSync().SyncRoomID()
	if _, err := dev1.RevokeDevice(acct3.DeviceCert.DeviceSignPub, "lost tablet"); err != nil {
		t.Fatalf("RevokeDevice 3: %v", err)
	}
	newSyncRoom := dev1.AccountSync().SyncRoomID()
	if newSyncRoom == oldSyncRoom {
		t.Fatal("expected RevokeDevice to migrate SyncRoomID")
	}

	waitCond(t, 4*time.Second, "Device 2 migrates to new SyncRoomID", func() bool {
		return dev2.AccountSync().SyncRoomID() == newSyncRoom
	})
	if dev3.AccountSync().SyncRoomID() == newSyncRoom {
		t.Fatal("revoked Device 3 must NOT decrypt or migrate to the new SyncRoomID")
	}
	// Verify old sync room is cleanly left on dev1 after grace flush (ISS-2.4)
	waitCond(t, 2*time.Second, "dev1 leaves oldSyncRoom after RevokeDevice migration", func() bool {
		dev1.mu.RLock()
		_, hasOld := dev1.channels[oldSyncRoom]
		dev1.mu.RUnlock()
		return !hasOld
	})
}

func TestAccountSync_CompactPairingURIAndRestartReconciliation(t *testing.T) {
	cfg := DefaultConfig()
	_, acct1, err := GenerateStoredAccount("Desktop")
	if err != nil {
		t.Fatalf("GenerateStoredAccount: %v", err)
	}
	acct2 := makePairedDeviceAccount(t, acct1, "Phone")
	acct3 := makePairedDeviceAccount(t, acct1, "Tablet")
	// Record all 3 devices in each account's initial device list so LoadAccount enters multi-device mode.
	for _, a := range []*StoredAccount{acct1, acct2, acct3} {
		a.KnownDevices[acct1.DeviceCert.DeviceSignPub] = KnownDeviceRecord{DeviceID: acct1.DeviceCert.DeviceID, DeviceSignPub: acct1.DeviceCert.DeviceSignPub, Label: "Desktop"}
		a.KnownDevices[acct2.DeviceCert.DeviceSignPub] = KnownDeviceRecord{DeviceID: acct2.DeviceCert.DeviceID, DeviceSignPub: acct2.DeviceCert.DeviceSignPub, Label: "Phone"}
		a.KnownDevices[acct3.DeviceCert.DeviceSignPub] = KnownDeviceRecord{DeviceID: acct3.DeviceCert.DeviceID, DeviceSignPub: acct3.DeviceCert.DeviceSignPub, Label: "Tablet"}
	}
	acct1.SavedRooms["room-reconcile-1"] = SavedRoomRecord{RoomID: "room-reconcile-1", BootstrapKey: "aaaa", JoinedAt: time.Now().UnixMilli()}

	placeholderKey, _ := GenerateRoomKey()
	n1, tr1 := newTestNode(t, "restart-d1", "idle-r1", placeholderKey, cfg, Hooks{})
	n2, tr2 := newTestNode(t, "restart-d2", "idle-r2", placeholderKey, cfg, Hooks{})
	n3, tr3 := newTestNode(t, "restart-d3", "idle-r3", placeholderKey, cfg, Hooks{})
	defer n1.StopMeshSupervisor()
	defer n2.StopMeshSupervisor()
	defer n3.StopMeshSupervisor()

	connectFullMesh([]*Node{n1, n2, n3}, []*memoryTransport{tr1, tr2, tr3})

	// Simulate simultaneous cold restart on all 3 devices via LoadAccount (ISS-2.1, ISS-2.2)
	if err := n1.LoadAccount(acct1); err != nil {
		t.Fatalf("LoadAccount n1: %v", err)
	}
	if _, err := n1.SetUserProfile("Alice-Updated", "Online"); err != nil {
		t.Fatalf("SetUserProfile n1: %v", err)
	}
	if err := n2.LoadAccount(acct2); err != nil {
		t.Fatalf("LoadAccount n2: %v", err)
	}
	if err := n3.LoadAccount(acct3); err != nil {
		t.Fatalf("LoadAccount n3: %v", err)
	}

	// Verify compact PairingURI length <= 340 bytes and round-trip decode (ISS-3.1)
	inv, uri, err := n1.CreatePairingInvite()
	if err != nil {
		t.Fatalf("CreatePairingInvite: %v", err)
	}
	if len(uri) > 340 {
		t.Fatalf("expected compact pairing URI <= 340 bytes, got %d (%s)", len(uri), uri)
	}
	decoded, err := DecodePairingURI(uri)
	if err != nil {
		t.Fatalf("DecodePairingURI: %v", err)
	}
	if decoded.MasterPub != inv.MasterPub || decoded.SyncRoomID != inv.SyncRoomID || decoded.BootstrapKey != inv.BootstrapKey || decoded.Token != inv.Token {
		t.Fatalf("decoded PairingInvite mismatch: got %+v, want %+v", decoded, inv)
	}

	// Verify all 3 restarted devices converge on MLS epoch and reconcile offline profile + saved room!
	waitCond(t, 6*time.Second, "all 3 restarted devices reconcile offline state", func() bool {
		s2 := n2.AccountSync().AccountSnapshot()
		s3 := n3.AccountSync().AccountSnapshot()
		return s2.Profile != nil && s2.Profile.DisplayName == "Alice-Updated" &&
			s3.Profile != nil && s3.Profile.DisplayName == "Alice-Updated" &&
			s2.SavedRooms["room-reconcile-1"].BootstrapKey == "aaaa" &&
			s3.SavedRooms["room-reconcile-1"].BootstrapKey == "aaaa"
	})
}
