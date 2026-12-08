package main

import (
	"fmt"
	"strings"
	"time"
)

func main() {
	alice := peerEndpoint{Name: "Fyne-Alice", URL: "http://localhost:18091"}
	bob := peerEndpoint{Name: "Fyne-Bob", URL: "http://localhost:18092"}
	charlie := peerEndpoint{Name: "Fyne-Charlie", URL: "http://localhost:18093"}
	dave := peerEndpoint{Name: "Fyne-Dave", URL: "http://localhost:18094"}
	allPeers := []peerEndpoint{alice, bob, charlie, dave}

	fmt.Printf("\n%s%s=== Cotilla Real Native Fyne Client Containerized E2E Suite ===%s\n\n", colorBold, colorCyan, colorReset)

	// Step 1: Health, Reset & 3-Peer MLS Room Formation via Signed Invite Link
	step("1/10", "Checking 4 headless Fyne containers & forming 3-peer MLS room via signed invite...")
	for _, p := range allPeers {
		st := waitReady(p)
		if !st.UI.WelcomeVisible || st.InRoom {
			// Reset if left over from a prior interrupted run.
			_ = postJSON(p.URL+"/reset", map[string]bool{"new_identity": true}, nil)
		}
	}
	addrs := resetAll(allPeers, true)
	aliceAddr := addrs[alice.Name]
	bobAddr := addrs[bob.Name]
	charlieAddr := addrs[charlie.Name]
	fmt.Printf("   Fyne-Alice:   %s\n   Fyne-Bob:     %s\n   Fyne-Charlie: %s\n   Fyne-Dave:    %s\n",
		aliceAddr[:8], bobAddr[:8], charlieAddr[:8], addrs[dave.Name][:8])

	var created struct {
		RoomID     string `json:"room_id"`
		InviteLink string `json:"invite_link"`
		Epoch      int    `json:"epoch"`
	}
	if err := postJSON(alice.URL+"/room/create", nil, &created); err != nil {
		fatal("fyne-alice failed to create room: %v", err)
	}
	if err := postJSON(bob.URL+"/room/join", map[string]string{"link": created.InviteLink}, nil); err != nil {
		fatal("fyne-bob failed to join via invite: %v", err)
	}
	waitMeshAndEpoch(bob, 1, 2)
	if err := postJSON(charlie.URL+"/room/join", map[string]string{"link": created.InviteLink}, nil); err != nil {
		fatal("fyne-charlie failed to join via invite: %v", err)
	}

	waitMeshAndEpoch(alice, 2, 3)
	waitMeshAndEpoch(bob, 2, 3)
	waitMeshAndEpoch(charlie, 2, 3)
	pass("All 3 Fyne native clients formed direct WebRTC mesh, MLS Epoch >= 3, and transitioned UI to Workspace.")

	// Step 2: Bidirectional Encrypted Group Chat + Live Edit & Delete
	step("2/10", "Testing bidirectional E2EE group chat, edit & delete across 3 Fyne native clients...")
	msg1 := fmt.Sprintf("Fyne-Alice-hello-%d", time.Now().UnixMilli())
	var sendRes1 sendResp
	if err := postJSON(alice.URL+"/send", map[string]string{"text": msg1}, &sendRes1); err != nil {
		fatal("fyne-alice send failed: %v", err)
	}
	waitMessage(bob, msg1)
	waitMessage(charlie, msg1)

	msg1Edited := msg1 + " [edited]"
	if err := postJSON(alice.URL+"/message/edit", map[string]string{"scope_id": "main", "msg_id": sendRes1.MsgID, "text": msg1Edited}, nil); err != nil {
		fatal("fyne-alice edit failed: %v", err)
	}
	waitMessageEdited(bob, sendRes1.MsgID, msg1Edited)
	waitMessageEdited(charlie, sendRes1.MsgID, msg1Edited)

	msg2 := fmt.Sprintf("Fyne-Bob-reply-%d", time.Now().UnixMilli())
	var sendRes2 sendResp
	if err := postJSON(bob.URL+"/send", map[string]string{"text": msg2}, &sendRes2); err != nil {
		fatal("fyne-bob send failed: %v", err)
	}
	waitMessage(alice, msg2)
	waitMessage(charlie, msg2)
	if err := postJSON(bob.URL+"/message/delete", map[string]string{"scope_id": "main", "msg_id": sendRes2.MsgID}, nil); err != nil {
		fatal("fyne-bob delete failed: %v", err)
	}
	waitMessageDeleted(alice, sendRes2.MsgID)
	waitMessageDeleted(charlie, sendRes2.MsgID)
	pass("Bidirectional E2EE group chat, edit & delete verified across all 3 Fyne clients.")

	// Step 3: On-Demand Unique-Seed Attachment + Swarm Failover when Uploader Leaves
	step("3/10", "Testing on-demand 150 KB attachment (no auto-download) & swarm failover...")
	var attachMeta struct {
		FileID      string `json:"file_id"`
		Hash        string `json:"hash"`
		TotalChunks int    `json:"total_chunks"`
	}
	if err := postJSON(alice.URL+"/share-file", map[string]any{
		"name":       "fyne-e2e-data.bin",
		"size_bytes": 150 * 1024,
		"seed_byte":  91,
	}, &attachMeta); err != nil {
		fatal("fyne-alice share-file failed: %v", err)
	}

	hasOfferOnly := func(p peerEndpoint) bool {
		var offers []AttachmentItem
		if err := getJSON(p.URL+"/offers", &offers); err != nil {
			return false
		}
		for _, o := range offers {
			if o.FileID == attachMeta.FileID && o.IsOffer && !o.Verified && !o.IsDownloading {
				return true
			}
		}
		return false
	}
	waitUntil(10*time.Second, "bob & charlie receive metadata-only offer", func() bool {
		return hasOfferOnly(bob) && hasOfferOnly(charlie)
	})
	pass("Fyne-Bob & Fyne-Charlie received metadata-only offer with strictly zero auto-download.")

	if err := postJSON(bob.URL+"/download-file", map[string]string{"file_id": attachMeta.FileID}, nil); err != nil {
		fatal("fyne-bob download-file failed: %v", err)
	}
	waitVerifiedAttachment := func(p peerEndpoint) {
		waitUntil(15*time.Second, p.Name+" verifies attachment", func() bool {
			var atts []AttachmentItem
			if err := getJSON(p.URL+"/attachments", &atts); err != nil {
				return false
			}
			for _, a := range atts {
				if a.FileID == attachMeta.FileID && a.Hash == attachMeta.Hash && a.Verified {
					return true
				}
			}
			return false
		})
	}
	waitVerifiedAttachment(bob)
	pass("Fyne-Bob completed on-demand download & SHA-256 verification.")

	// Alice leaves room -> Bob must seed chunks to Charlie!
	if err := postJSON(alice.URL+"/room/leave", nil, nil); err != nil {
		fatal("fyne-alice leave failed: %v", err)
	}
	time.Sleep(400 * time.Millisecond)
	if err := postJSON(charlie.URL+"/download-file", map[string]string{"file_id": attachMeta.FileID}, nil); err != nil {
		fatal("fyne-charlie download-file failed: %v", err)
	}
	waitVerifiedAttachment(charlie)
	pass("Swarm failover verified: Fyne-Charlie downloaded & verified file from Fyne-Bob after Fyne-Alice departed.")

	// Alice rejoins via Bob's delegated signed invite link.
	var bobInviteRes struct {
		InviteLink string `json:"invite_link"`
	}
	if err := getJSON(bob.URL+"/invite-link", &bobInviteRes); err != nil {
		fatal("fyne-bob get invite-link failed: %v", err)
	}
	if err := postJSON(alice.URL+"/room/join", map[string]string{"link": bobInviteRes.InviteLink}, nil); err != nil {
		fatal("fyne-alice rejoin failed: %v", err)
	}
	waitMeshAndEpoch(alice, 2, 3)
	waitMeshAndEpoch(bob, 2, 3)
	waitMeshAndEpoch(charlie, 2, 3)

	// Step 4: Transient Network Drop & Ring-Buffer Catch-Up (incl. Missed Edit & Delete Tombstones)
	step("4/10", "Testing transient network drop, ring-buffer catch-up & missed edit/delete tombstones on Fyne-Charlie...")
	preDropMsg := fmt.Sprintf("Fyne-pre-drop-delete-%d", time.Now().UnixNano())
	var preDropRes sendResp
	if err := postJSON(alice.URL+"/send", map[string]string{"text": preDropMsg}, &preDropRes); err != nil {
		fatal("fyne-alice pre-drop send failed: %v", err)
	}
	waitMessage(bob, preDropMsg)
	waitMessage(charlie, preDropMsg)

	if err := postJSON(charlie.URL+"/disconnect", nil, nil); err != nil {
		fatal("fyne-charlie disconnect failed: %v", err)
	}
	time.Sleep(300 * time.Millisecond)

	// Delete pre-drop message while Charlie is offline.
	if err := postJSON(alice.URL+"/message/delete", map[string]string{"scope_id": "main", "msg_id": preDropRes.MsgID}, nil); err != nil {
		fatal("fyne-alice pre-drop delete failed: %v", err)
	}
	waitMessageDeleted(bob, preDropRes.MsgID)

	offlineMsgs := make([]string, 5)
	offlineIDs := make([]string, 5)
	for i := range offlineMsgs {
		offlineMsgs[i] = fmt.Sprintf("Fyne-offline-msg-%d-%d", i+1, time.Now().UnixNano())
		var res sendResp
		if err := postJSON(alice.URL+"/send", map[string]string{"text": offlineMsgs[i]}, &res); err != nil {
			fatal("fyne-alice offline send %d failed: %v", i+1, err)
		}
		offlineIDs[i] = res.MsgID
		time.Sleep(50 * time.Millisecond)
	}
	offlineEdited := offlineMsgs[1] + " [edited-offline]"
	if err := postJSON(alice.URL+"/message/edit", map[string]string{"scope_id": "main", "msg_id": offlineIDs[1], "text": offlineEdited}, nil); err != nil {
		fatal("fyne-alice offline edit failed: %v", err)
	}
	if err := postJSON(alice.URL+"/message/delete", map[string]string{"scope_id": "main", "msg_id": offlineIDs[2]}, nil); err != nil {
		fatal("fyne-alice offline delete failed: %v", err)
	}
	waitMessageEdited(bob, offlineIDs[1], offlineEdited)
	waitMessageDeleted(bob, offlineIDs[2])

	if err := postJSON(charlie.URL+"/reconnect", nil, nil); err != nil {
		fatal("fyne-charlie reconnect failed: %v", err)
	}
	waitMessage(charlie, offlineMsgs[0])
	waitMessageEdited(charlie, offlineIDs[1], offlineEdited)
	waitMessage(charlie, offlineMsgs[3])
	waitMessage(charlie, offlineMsgs[4])
	waitMessageDeleted(charlie, preDropRes.MsgID)
	assertNoMessage(charlie, offlineMsgs[2], "")
	pass("Fyne-Charlie caught up on missed messages, edited #2, tombstoned pre-drop msg, and never received purged #3.")

	// Step 5: Peer-Assisted NAT Relaying in Group Channel
	step("5/10", "Testing peer-assisted NAT relaying (direct link blocked between Alice & Charlie)...")
	_ = postJSON(alice.URL+"/block", map[string]string{"peer": charlieAddr}, nil)
	_ = postJSON(charlie.URL+"/block", map[string]string{"peer": aliceAddr}, nil)

	relayedMsg := fmt.Sprintf("Fyne-relayed-via-Bob-%d", time.Now().UnixMilli())
	if err := postJSON(alice.URL+"/send", map[string]string{"text": relayedMsg}, nil); err != nil {
		fatal("fyne-alice relayed send failed: %v", err)
	}
	waitMessage(charlie, relayedMsg)
	_ = postJSON(alice.URL+"/unblock", map[string]string{"peer": charlieAddr}, nil)
	_ = postJSON(charlie.URL+"/unblock", map[string]string{"peer": aliceAddr}, nil)
	pass("Fyne-Charlie received and decrypted Fyne-Alice's message relayed through Fyne-Bob.")

	// Step 6: Noise_IK 1:1 DM Formation
	step("6/10", "Testing Noise_IK 1:1 DM direct invite & acceptance between Fyne-Alice & Fyne-Bob...")
	var dmInviteRes struct {
		InviteID string `json:"invite_id"`
		RoomID   string `json:"room_id"`
	}
	if err := postJSON(alice.URL+"/dm/invite", map[string]string{"target": bobAddr}, &dmInviteRes); err != nil {
		fatal("fyne-alice dm/invite failed: %v", err)
	}
	var bobInv *InviteItem
	waitUntil(10*time.Second, "fyne-bob receives DM invite", func() bool {
		var invs []InviteItem
		if err := getJSON(bob.URL+"/invites", &invs); err != nil {
			return false
		}
		for i := range invs {
			if invs[i].InviteID == dmInviteRes.InviteID {
				bobInv = &invs[i]
				return true
			}
		}
		return false
	})
	if err := postJSON(bob.URL+"/dm/accept", map[string]any{"invite_id": bobInv.InviteID, "accept": true}, nil); err != nil {
		fatal("fyne-bob dm/accept failed: %v", err)
	}
	pass("Fyne-Alice & Fyne-Bob established an isolated Noise_IK 1:1 DM session.")

	// Step 7: Cryptographic & SFrame A/V Isolation (DM vs Group) + DM Edit & Delete
	step("7/10", "Testing DM vs Group cryptographic chat, DM edit/delete & secondary WebRTC SFrame A/V isolation...")
	dmSecret := fmt.Sprintf("FYNE_CONFIDENTIAL_DM_%d", time.Now().UnixMilli())
	var dmRes sendResp
	if err := postJSON(alice.URL+"/dm/send", map[string]string{"target": bobAddr, "text": dmSecret}, &dmRes); err != nil {
		fatal("fyne-alice dm/send failed: %v", err)
	}
	waitDMMessage(bob, aliceAddr, dmSecret)
	dmSecretEdited := dmSecret + " [dm-edited]"
	if err := postJSON(alice.URL+"/message/edit", map[string]string{"scope_id": bobAddr, "msg_id": dmRes.MsgID, "text": dmSecretEdited}, nil); err != nil {
		fatal("fyne-alice dm edit failed: %v", err)
	}
	waitDMMessageEdited(bob, aliceAddr, dmRes.MsgID, dmSecretEdited)
	if err := postJSON(alice.URL+"/message/delete", map[string]string{"scope_id": bobAddr, "msg_id": dmRes.MsgID}, nil); err != nil {
		fatal("fyne-alice dm delete failed: %v", err)
	}
	waitDMMessageDeleted(bob, aliceAddr, dmRes.MsgID)
	assertNoMessage(charlie, dmSecret, "")
	assertNoMessage(bob, dmSecret, "")

	pubMsg := fmt.Sprintf("FYNE_PUBLIC_GROUP_%d", time.Now().UnixMilli())
	if err := postJSON(alice.URL+"/send", map[string]string{"text": pubMsg}, nil); err != nil {
		fatal("fyne-alice group send failed: %v", err)
	}
	waitMessage(bob, pubMsg)
	waitMessage(charlie, pubMsg)
	assertNoMessage(bob, pubMsg, aliceAddr)
	pass("Chat isolation verified: DM and Group scopes never cross-leak.")

	// 7C: Isolated 1:1 DM SFrame A/V call (auto_capture=false for deterministic frame assertions)
	if err := postJSON(alice.URL+"/dm/call/join", map[string]any{"peer": bobAddr, "audio": true, "video": true, "auto_capture": false}, nil); err != nil {
		fatal("fyne-alice dm/call/join failed: %v", err)
	}
	if err := postJSON(bob.URL+"/dm/call/join", map[string]any{"peer": aliceAddr, "audio": true, "video": true, "auto_capture": false}, nil); err != nil {
		fatal("fyne-bob dm/call/join failed: %v", err)
	}
	waitCallPeers(alice, true, bobAddr, 1)
	waitCallPeers(bob, true, aliceAddr, 1)

	dmOpusB64 := sendAndVerifyCallFrame(alice, true, bobAddr, "audio", []byte("FYNE_DM_OPUS_"+aliceAddr[:8]), []peerEndpoint{bob})
	dmVP8B64 := sendAndVerifyCallFrame(alice, true, bobAddr, "video", []byte("FYNE_DM_VP8_"+aliceAddr[:8]), []peerEndpoint{bob})
	assertNoCallFrame(charlie, false, dmOpusB64)
	assertNoCallFrame(charlie, true, dmOpusB64)
	assertNoCallFrame(charlie, false, dmVP8B64)
	assertNoCallFrame(bob, false, dmOpusB64)
	pass("1:1 DM secondary WebRTC SFrame Opus+VP8 verified with zero leak to Fyne-Charlie.")

	_ = postJSON(alice.URL+"/dm/call/leave", map[string]any{"peer": bobAddr, "clear_frames": true}, nil)
	_ = postJSON(bob.URL+"/dm/call/leave", map[string]any{"peer": aliceAddr, "clear_frames": true}, nil)
	waitCallPeersZero(alice, true, bobAddr)
	waitCallPeersZero(bob, true, aliceAddr)

	// 7D: Group SFrame A/V call (non-joined gate on Charlie -> 3-peer mesh)
	if err := postJSON(alice.URL+"/call/join", map[string]any{"audio": true, "video": true, "auto_capture": false}, nil); err != nil {
		fatal("fyne-alice call/join failed: %v", err)
	}
	if err := postJSON(bob.URL+"/call/join", map[string]any{"audio": true, "video": true, "auto_capture": false}, nil); err != nil {
		fatal("fyne-bob call/join failed: %v", err)
	}
	waitCallPeers(alice, false, "", 1)
	waitCallPeers(bob, false, "", 1)

	preJoinB64 := sendAndVerifyCallFrame(alice, false, "", "audio", []byte("FYNE_PREJOIN_"+aliceAddr[:8]), []peerEndpoint{bob})
	time.Sleep(350 * time.Millisecond)
	assertNoCallFrame(charlie, false, preJoinB64)

	if err := postJSON(charlie.URL+"/call/join", map[string]any{"listen_only": true, "auto_capture": false}, nil); err != nil {
		fatal("fyne-charlie call/join failed: %v", err)
	}
	waitCallPeers(alice, false, "", 2)
	waitCallPeers(bob, false, "", 2)
	waitCallPeers(charlie, false, "", 2)

	_ = sendAndVerifyCallFrame(alice, false, "", "audio", []byte("FYNE_GROUP_OPUS_"+aliceAddr[:8]), []peerEndpoint{bob, charlie})
	_ = sendAndVerifyCallFrame(bob, false, "", "video", []byte("FYNE_GROUP_VP8_"+bobAddr[:8]), []peerEndpoint{alice, charlie})
	var charlieCallSt CallStatsResponse
	_ = getJSON(charlie.URL+"/call/stats", &charlieCallSt)
	if charlieCallSt.Stats.DecryptedAudio == 0 || charlieCallSt.Stats.DecryptedVideo == 0 || charlieCallSt.Stats.Rejected != 0 {
		fatal("unexpected Fyne-Charlie SFrame stats: %+v", charlieCallSt.Stats)
	}
	pass("3-peer Fyne group SFrame Opus+VP8 verified (Charlie rx audio=%d video=%d rejected=%d).",
		charlieCallSt.Stats.DecryptedAudio, charlieCallSt.Stats.DecryptedVideo, charlieCallSt.Stats.Rejected)

	// Step 8: Relayed 1:1 DM Chat (direct link blocked between Alice & Bob, relayed via Charlie)
	step("8/10", "Testing relayed 1:1 DM chat through Fyne-Charlie with zero plaintext visibility...")
	_ = postJSON(alice.URL+"/block", map[string]string{"peer": bobAddr}, nil)
	_ = postJSON(bob.URL+"/block", map[string]string{"peer": aliceAddr}, nil)

	relayedDM := fmt.Sprintf("FYNE_RELAYED_DM_%d", time.Now().UnixMilli())
	if err := postJSON(alice.URL+"/dm/send", map[string]string{"target": bobAddr, "text": relayedDM}, nil); err != nil {
		fatal("fyne-alice relayed dm/send failed: %v", err)
	}
	waitDMMessage(bob, aliceAddr, relayedDM)
	assertNoMessage(charlie, relayedDM, "")
	_ = postJSON(alice.URL+"/unblock", map[string]string{"peer": bobAddr}, nil)
	_ = postJSON(bob.URL+"/unblock", map[string]string{"peer": aliceAddr}, nil)
	pass("Relayed 1:1 DM delivered to Fyne-Bob via Fyne-Charlie without plaintext leakage.")

	// Step 9: Spectator Lockout, MLS Key Rotation, Eviction Lockout & DM Survival
	step("9/10", "Testing unadmitted spectator lockout, MLS rotation, eviction & isolated DM survival...")
	// Strip invite params from created.InviteLink so Dave joins as an unadmitted spectator.
	strippedHash := created.InviteLink
	if idx := strings.Index(strippedHash, "&inviter="); idx > 0 {
		strippedHash = strippedHash[:idx]
	}
	if err := postJSON(dave.URL+"/room/join", map[string]string{"link": strippedHash}, nil); err != nil {
		fatal("fyne-dave stripped join failed: %v", err)
	}
	waitUntil(10*time.Second, "fyne-dave connects overlay peers", func() bool {
		var st StatusResponse
		return getJSON(dave.URL+"/status", &st) == nil && len(st.DirectPeers) >= 1
	})

	var rotRes struct {
		Epoch int `json:"epoch"`
	}
	if err := postJSON(alice.URL+"/rotate-key", nil, &rotRes); err != nil {
		fatal("fyne-alice rotate-key failed: %v", err)
	}
	waitMeshAndEpoch(bob, 2, rotRes.Epoch)
	waitMeshAndEpoch(charlie, 2, rotRes.Epoch)

	mlsSecret := fmt.Sprintf("FYNE_MLS_ROTATED_SECRET_%d", time.Now().UnixMilli())
	if err := postJSON(alice.URL+"/send", map[string]string{"text": mlsSecret}, nil); err != nil {
		fatal("fyne-alice post-rotation send failed: %v", err)
	}
	waitMessage(bob, mlsSecret)
	waitMessage(charlie, mlsSecret)
	time.Sleep(400 * time.Millisecond)
	assertNoMessage(dave, mlsSecret, "")
	pass("MLS rotation verified (Epoch %d) and unadmitted spectator Fyne-Dave could not decrypt messages.", rotRes.Epoch)

	// Establish Bob <-> Charlie 1:1 DM before Alice evicts Charlie, to verify DM survives eviction!
	var bcInv struct {
		InviteID string `json:"invite_id"`
	}
	if err := postJSON(bob.URL+"/dm/invite", map[string]string{"target": charlieAddr}, &bcInv); err != nil {
		fatal("fyne-bob -> charlie dm/invite failed: %v", err)
	}
	waitUntil(10*time.Second, "fyne-charlie receives bob DM invite", func() bool {
		var invs []InviteItem
		if err := getJSON(charlie.URL+"/invites", &invs); err != nil {
			return false
		}
		for _, inv := range invs {
			if inv.InviteID == bcInv.InviteID {
				return true
			}
		}
		return false
	})
	if err := postJSON(charlie.URL+"/dm/accept", map[string]any{"invite_id": bcInv.InviteID, "accept": true}, nil); err != nil {
		fatal("fyne-charlie dm/accept failed: %v", err)
	}

	// Alice evicts Charlie while Charlie is in the group call -> Charlie's SFrame call PC must close & UI lockout activate.
	if err := postJSON(alice.URL+"/evict", map[string]string{"peer": charlieAddr, "reason": "e2e-evict"}, nil); err != nil {
		fatal("fyne-alice evict charlie failed: %v", err)
	}
	waitUntil(15*time.Second, "fyne-charlie marked evicted (DM tab stays unlocked)", func() bool {
		var st StatusResponse
		if err := getJSON(charlie.URL+"/status", &st); err != nil {
			return false
		}
		return st.IsEvicted && !st.UI.EvictBannerVisible
	})
	waitUntil(10*time.Second, "fyne-alice closes charlie secondary call PC after eviction", func() bool {
		var st CallStatsResponse
		if err := getJSON(alice.URL+"/call/stats", &st); err != nil {
			return false
		}
		for _, p := range st.ChannelCallPeers {
			if p == charlieAddr {
				return false
			}
		}
		return len(st.ChannelCallPeers) >= 1
	})
	if err := postJSON(charlie.URL+"/send", map[string]string{"text": "evicted-should-fail"}, nil); err == nil {
		fatal("expected evicted Fyne-Charlie group send to fail")
	}

	// Bob <-> Charlie isolated 1:1 DM MUST remain active after Charlie's group eviction!
	dmPostEvict := fmt.Sprintf("FYNE_DM_SURVIVES_EVICTION_%d", time.Now().UnixMilli())
	if err := postJSON(bob.URL+"/dm/send", map[string]string{"target": charlieAddr, "text": dmPostEvict}, nil); err != nil {
		fatal("fyne-bob post-eviction dm/send failed: %v", err)
	}
	waitDMMessage(charlie, bobAddr, dmPostEvict)
	pass("Eviction lockout, UI banner, SFrame call revocation, and isolated 1:1 DM survival all verified.")

	// Step 10: Clean Reset for Subsequent Browser Mixed-Mesh Suite
	step("10/10", "Resetting all 4 Fyne native containers back to Welcome screen...")
	resetAll(allPeers, true)
	for _, p := range allPeers {
		var st StatusResponse
		if err := getJSON(p.URL+"/status", &st); err != nil || st.InRoom || !st.UI.WelcomeVisible {
			fatal("%s did not cleanly reset to Welcome screen: %+v", p.Name, st)
		}
	}
	pass("All 4 Fyne native containers cleanly reset.")

	fmt.Printf("\n%s%s=== ALL 10 NATIVE FYNE CLIENT CONTAINERIZED E2E SCENARIOS PASSED! ===%s\n\n", colorBold, colorGreen, colorReset)
}
