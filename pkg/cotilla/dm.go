package cotilla

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// SendDirectInvite creates and sends a Noise_IK encrypted 1:1 DM or breakout invite.
func (n *Node) SendDirectInvite(targetSignPub, inviteType, title string) (*DirectInvite, *InvitePayload, error) {
	encKey := n.overlay.EncKey(targetSignPub)
	if encKey == "" {
		return nil, nil, errors.New("cotilla: unknown encryption key for target peer")
	}
	return n.SendDirectInviteWithKey(targetSignPub, encKey, inviteType, title)
}

// SendDirectInviteWithKey creates and sends a Noise_IK encrypted invite using an explicit X25519 key.
func (n *Node) SendDirectInviteWithKey(targetSignPub, targetEncPubHex, inviteType, title string) (*DirectInvite, *InvitePayload, error) {
	if targetSignPub == "" || targetSignPub == n.Address() {
		return nil, nil, errors.New("cotilla: invalid invite target")
	}
	targetEnc, err := ParseEncPub(targetEncPubHex)
	if err != nil {
		return nil, nil, err
	}
	roomKey, err := GenerateRoomKey()
	if err != nil {
		return nil, nil, err
	}
	payload := &InvitePayload{
		Type:      inviteType,
		RoomID:    "dm-" + RandomID()[:16],
		RoomKey:   roomKey.String(),
		Title:     title,
		CreatedAt: time.Now().UnixMilli(),
	}
	n.mu.RLock()
	if n.masterID != nil && n.deviceID != nil && n.deviceID.Cert != nil {
		payload.SenderMasterPub = n.masterID.Address()
		if sc, err := n.deviceID.SignRoomSessionCert(payload.RoomID, n.ID, DefaultSessionCertTTL); err == nil {
			payload.SenderCertChain = (&IdentityCertChain{
				DeviceCert:  n.deviceID.Cert,
				SessionCert: sc,
			}).Redacted()
		}
	}
	if n.localDisplayName != "" || n.localStatus != "" || n.localAvatarHash != "" {
		if prof, err := n.buildOwnProfileLocked(nil); err == nil {
			payload.SenderProfile = prof
		}
	}
	n.mu.RUnlock()
	inv, err := n.buildSignedDirectInvite(targetSignPub, targetEnc, payload)
	if err != nil {
		return nil, nil, err
	}
	if err := n.sendUnicastPacket(targetSignPub, targetEncPubHex, PortDirectInvite, inv); err != nil {
		return nil, nil, err
	}
	return inv, payload, nil
}

func (n *Node) buildSignedDirectInvite(targetSignPub string, targetEnc [32]byte, payload *InvitePayload) (*DirectInvite, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	aad := []byte("cotilla-invite-v2:" + n.Address() + ":" + targetSignPub)
	ePub, nonce, ct, err := EncryptDirectInvite(n.ID, targetEnc, raw, aad)
	if err != nil {
		return nil, err
	}
	inv := &DirectInvite{
		InviteID:     RandomID(),
		FromSignPub:  n.Address(),
		FromEncPub:   n.ID.EncAddress(),
		EphemeralPub: hex.EncodeToString(ePub[:]),
		ToSignPub:    targetSignPub,
		Nonce:        base64.StdEncoding.EncodeToString(nonce),
		Ciphertext:   base64.StdEncoding.EncodeToString(ct),
		Timestamp:    time.Now().UnixMilli(),
	}
	canonical := CanonicalDirectInvite(inv.InviteID, inv.FromSignPub, inv.FromEncPub, inv.EphemeralPub, inv.ToSignPub, inv.Nonce, inv.Ciphertext, inv.Timestamp)
	inv.Signature = hex.EncodeToString(n.ID.Sign(canonical))
	return inv, nil
}

// RespondDirectInvite sends a signed accept/decline response for invite.
func (n *Node) RespondDirectInvite(invite *DirectInvite, accepted bool) error {
	if invite == nil || invite.FromSignPub == "" {
		return errors.New("cotilla: invalid direct invite")
	}
	now := time.Now().UnixMilli()
	canonical := CanonicalInviteResponse(invite.InviteID, n.Address(), invite.FromSignPub, accepted, now)
	res := &InviteResponse{
		InviteID:    invite.InviteID,
		FromSignPub: n.Address(),
		ToSignPub:   invite.FromSignPub,
		Accepted:    accepted,
		Timestamp:   now,
		Signature:   hex.EncodeToString(n.ID.Sign(canonical)),
	}
	return n.sendUnicastPacket(invite.FromSignPub, invite.FromEncPub, PortDirectInviteRes, res)
}

// SendViaRelay sends a unicast encrypted payload to target (used for DMs and pairwise frames).
func (n *Node) SendViaRelay(target, frameType string, payload []byte) error {
	if target == "" || target == n.Address() {
		return errors.New("cotilla: invalid relay target")
	}
	if frameType == "" {
		frameType = "dm"
	}
	return n.sendUnicastPacket(target, n.overlay.EncKey(target), PortDM, &DMFrame{
		Kind:    frameType,
		Payload: payload,
	})
}

func (n *Node) handleDirectInvite(from string, invite *DirectInvite) {
	if invite == nil || invite.ToSignPub != n.Address() {
		return
	}
	if !withinWindow(invite.Timestamp, n.Cfg.ReplayWindow) {
		return
	}
	canonical := CanonicalDirectInvite(invite.InviteID, invite.FromSignPub, invite.FromEncPub, invite.EphemeralPub, invite.ToSignPub, invite.Nonce, invite.Ciphertext, invite.Timestamp)
	if !Verify(invite.FromSignPub, canonical, invite.Signature) {
		return
	}
	n.overlay.SetEncKey(invite.FromSignPub, invite.FromEncPub)

	payload, err := n.decryptDirectInvitePayload(invite)
	if err != nil {
		n.log("failed to decrypt direct invite from %s: %v", invite.FromSignPub, err)
		return
	}
	if payload.SenderCertChain != nil {
		masterPub, _, err := VerifyCertChain(payload.SenderCertChain, payload.RoomID, invite.FromSignPub, time.Now().UnixMilli(), nil)
		if err != nil {
			n.log("rejecting direct invite with invalid cert chain from %s: %v", invite.FromSignPub, err)
			return
		}
		if payload.SenderMasterPub != "" && payload.SenderMasterPub != masterPub {
			n.log("rejecting direct invite with mismatched master pub from %s", invite.FromSignPub)
			return
		}
		payload.SenderMasterPub = masterPub
	}
	if payload.SenderProfile != nil {
		valid := VerifyUserProfile(payload.SenderProfile) == nil &&
			payload.SenderProfile.SessionPub == invite.FromSignPub &&
			payload.SenderProfile.MasterPub == payload.SenderMasterPub
		if !valid {
			payload.SenderProfile = nil
		}
	}
	if payload.SenderProfile != nil && payload.RoomID != "" {
		n.mu.Lock()
		if cur := n.dmScopes[payload.RoomID]; cur != nil {
			if cur.PeerProfile == nil || payload.SenderProfile.UpdatedAt > cur.PeerProfile.UpdatedAt ||
				(payload.SenderProfile.UpdatedAt == cur.PeerProfile.UpdatedAt && payload.SenderProfile.Signature > cur.PeerProfile.Signature) {
				cur.PeerProfile = payload.SenderProfile.Clone()
			}
		} else {
			if n.pendingDMProfiles == nil {
				n.pendingDMProfiles = make(map[string]*UserProfile)
			}
			n.pendingDMProfiles[payload.RoomID] = payload.SenderProfile.Clone()
		}
		n.mu.Unlock()
	}
	if n.Hooks.OnDirectInvite != nil {
		n.Hooks.OnDirectInvite(invite, payload)
	}
	if payload.SenderProfile != nil && n.Hooks.OnUserProfile != nil {
		n.Hooks.OnUserProfile(payload.RoomID, payload.SenderProfile.Clone())
	}
}

func (n *Node) decryptDirectInvitePayload(invite *DirectInvite) (*InvitePayload, error) {
	fromEnc, err := ParseEncPub(invite.FromEncPub)
	if err != nil {
		return nil, err
	}
	ePub, err := ParseEncPub(invite.EphemeralPub)
	if err != nil {
		return nil, err
	}
	nonce, err := base64.StdEncoding.DecodeString(invite.Nonce)
	if err != nil {
		return nil, err
	}
	ct, err := base64.StdEncoding.DecodeString(invite.Ciphertext)
	if err != nil {
		return nil, err
	}
	aad := []byte("cotilla-invite-v2:" + invite.FromSignPub + ":" + n.Address())
	plain, err := DecryptDirectInvite(n.ID, fromEnc, ePub, nonce, ct, aad)
	if err != nil {
		return nil, err
	}
	var payload InvitePayload
	if err := json.Unmarshal(plain, &payload); err != nil {
		return nil, err
	}
	return &payload, nil
}

func (n *Node) handleInviteResponse(from string, res *InviteResponse) {
	if res == nil || res.ToSignPub != n.Address() {
		return
	}
	if !withinWindow(res.Timestamp, n.Cfg.ReplayWindow) {
		return
	}
	canonical := CanonicalInviteResponse(res.InviteID, res.FromSignPub, res.ToSignPub, res.Accepted, res.Timestamp)
	if !Verify(res.FromSignPub, canonical, res.Signature) {
		return
	}
	if n.Hooks.OnInviteResponse != nil {
		n.Hooks.OnInviteResponse(res)
	}
	if res.Accepted && n.Transport != nil {
		n.mu.RLock()
		var matchingRooms []string
		for rid, dm := range n.dmScopes {
			if n.isAuthorizedDMPeerLocked(dm, res.FromSignPub) {
				matchingRooms = append(matchingRooms, rid)
			}
		}
		n.mu.RUnlock()
		for _, rid := range matchingRooms {
			roomID := rid
			n.startBG(func() { n.broadcastOwnProfileToDMScope(roomID) })
		}
	}
}

type dmControlEnvelope struct {
	RoomID     string `json:"room_id"`
	AuthorPub  string `json:"author_pub"`
	Timestamp  int64  `json:"ts"`
	Nonce      string `json:"nonce"`
	Ciphertext string `json:"ct"`
}

func dmControlAAD(kind, roomID, authorPub string, ts int64) []byte {
	return []byte(fmt.Sprintf("cotilla-dm-%s-v1:%s:%s:%d", kind, roomID, authorPub, ts))
}

func (n *Node) sendDMControlPayload(roomID string, key RoomKey, targets []string, kind string, inner any) error {
	if n.Transport == nil || len(targets) == 0 || roomID == "" {
		return nil
	}
	raw, err := json.Marshal(inner)
	if err != nil {
		return err
	}
	ts := time.Now().UnixMilli()
	authorPub := n.Address()
	nonce, ct, err := EncryptRoomPayload(key, raw, dmControlAAD(kind, roomID, authorPub, ts))
	if err != nil {
		return err
	}
	envBytes, err := json.Marshal(&dmControlEnvelope{
		RoomID:     roomID,
		AuthorPub:  authorPub,
		Timestamp:  ts,
		Nonce:      hex.EncodeToString(nonce),
		Ciphertext: hex.EncodeToString(ct),
	})
	if err != nil {
		return err
	}
	var lastErr error
	for _, target := range targets {
		if target == "" || target == n.Address() {
			continue
		}
		if err := n.sendUnicastPacket(target, n.overlay.EncKey(target), PortDM, &DMFrame{
			Kind:    kind,
			Payload: envBytes,
		}); err != nil {
			lastErr = err
		}
	}
	return lastErr
}

func (n *Node) broadcastOwnProfileToDMScope(roomID string) {
	if n.Transport == nil || roomID == "" {
		return
	}
	n.mu.RLock()
	if n.localDisplayName == "" && n.localStatus == "" && n.localAvatarHash == "" {
		n.mu.RUnlock()
		return
	}
	dm := n.dmScopes[roomID]
	if dm == nil {
		n.mu.RUnlock()
		return
	}
	prof, err := n.buildOwnProfileLocked(nil)
	if err != nil {
		n.mu.RUnlock()
		return
	}
	key := dm.RoomKey
	targets := n.dmTargetTransportsLocked(dm, dm.PeerAddr)
	n.mu.RUnlock()
	_ = n.sendDMControlPayload(roomID, key, targets, "profile", prof)
}

func (n *Node) broadcastOwnProfileToAllDMs() {
	if n.Transport == nil {
		return
	}
	n.mu.RLock()
	if n.localDisplayName == "" && n.localStatus == "" && n.localAvatarHash == "" || len(n.dmScopes) == 0 {
		n.mu.RUnlock()
		return
	}
	roomIDs := make([]string, 0, len(n.dmScopes))
	for rid := range n.dmScopes {
		roomIDs = append(roomIDs, rid)
	}
	n.mu.RUnlock()
	for _, rid := range roomIDs {
		n.broadcastOwnProfileToDMScope(rid)
	}
}

func (n *Node) handleDMControl(from, kind string, payload []byte) {
	var env dmControlEnvelope
	if err := json.Unmarshal(payload, &env); err != nil || env.RoomID == "" || env.AuthorPub == "" {
		return
	}
	if !withinWindow(env.Timestamp, n.Cfg.ReplayWindow) {
		return
	}
	nonce, err := hex.DecodeString(env.Nonce)
	if err != nil {
		return
	}
	ct, err := hex.DecodeString(env.Ciphertext)
	if err != nil {
		return
	}
	n.mu.RLock()
	dm := n.dmScopes[env.RoomID]
	authorized := dm != nil && (n.isAuthorizedDMPeerLocked(dm, from) || n.isAuthorizedDMPeerLocked(dm, env.AuthorPub))
	var key RoomKey
	if authorized {
		key = dm.RoomKey
	}
	n.mu.RUnlock()
	if !authorized {
		return
	}
	pt, err := DecryptRoomPayload(key, nonce, ct, dmControlAAD(kind, env.RoomID, env.AuthorPub, env.Timestamp))
	if err != nil {
		return
	}
	switch kind {
	case "profile":
		var prof UserProfile
		if err := json.Unmarshal(pt, &prof); err != nil || VerifyUserProfile(&prof) != nil {
			return
		}
		updated := false
		n.mu.Lock()
		if cur := n.dmScopes[env.RoomID]; cur != nil {
			if cur.PeerProfile == nil || prof.UpdatedAt > cur.PeerProfile.UpdatedAt ||
				(prof.UpdatedAt == cur.PeerProfile.UpdatedAt && prof.Signature > cur.PeerProfile.Signature) {
				cur.PeerProfile = prof.Clone()
				updated = true
			}
		}
		n.mu.Unlock()
		if updated && n.Hooks.OnUserProfile != nil {
			n.Hooks.OnUserProfile(env.RoomID, prof.Clone())
		}
	case "avatar_req":
		var req AvatarRequest
		if err := json.Unmarshal(pt, &req); err != nil || req.AvatarHash == "" || n.avatars == nil {
			return
		}
		mime, data, ok := n.avatars.Get(req.AvatarHash)
		if !ok {
			return
		}
		_ = n.sendDMControlPayload(env.RoomID, key, []string{from}, "avatar_res", &AvatarResponse{
			RoomID:     env.RoomID,
			AvatarHash: req.AvatarHash,
			MIME:       mime,
			Data:       data,
		})
	case "avatar_res":
		var res AvatarResponse
		if err := json.Unmarshal(pt, &res); err != nil || res.AvatarHash == "" || len(res.Data) == 0 || len(res.Data) > MaxAvatarBytes {
			return
		}
		if !isAllowedAvatarMIME(res.MIME) {
			return
		}
		sum := sha256.Sum256(res.Data)
		if hex.EncodeToString(sum[:]) != res.AvatarHash {
			return
		}
		if n.avatars != nil {
			n.avatars.Put(res.AvatarHash, res.MIME, res.Data)
		}
		if n.Hooks.OnAvatarReady != nil {
			dataCopy := append([]byte(nil), res.Data...)
			n.Hooks.OnAvatarReady(res.AvatarHash, res.MIME, dataCopy)
		}
	}
}

func (n *Node) handleDM(from string, dm *DMFrame) {
	if dm == nil || len(dm.Payload) == 0 {
		return
	}
	kind := dm.Kind
	if kind == "" {
		kind = "dm"
	}
	if kind == "profile" || kind == "avatar_req" || kind == "avatar_res" {
		n.handleDMControl(from, kind, dm.Payload)
		return
	}
	if n.Hooks.OnRelayPayload != nil {
		n.Hooks.OnRelayPayload(from, kind, dm.Payload)
	}
}

func withinWindow(ts int64, window time.Duration) bool {
	if window <= 0 {
		return true
	}
	diff := time.Now().UnixMilli() - ts
	if diff < 0 {
		diff = -diff
	}
	return diff <= window.Milliseconds()
}
