package cotilla

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	MaxDisplayNameRunes = 64
	MaxStatusRunes      = 160
	MaxAvatarBytes      = 65536 // 64 KB hard protocol cap
	MaxCachedAvatars    = 256   // Bounded LRU memory cap (~16 MB max)
)

// UserProfile carries a participant's display name (ephemeral or claimed) and optional status/avatar (claimed only).
type UserProfile struct {
	MasterPub   string `json:"master_pub,omitempty"` // Empty => ephemeral user
	SessionPub  string `json:"session_pub"`
	DisplayName string `json:"display_name,omitempty"`
	Status      string `json:"status,omitempty"`      // Claimed accounts ONLY
	AvatarHash  string `json:"avatar_hash,omitempty"` // Claimed accounts ONLY; SHA-256 hex
	AvatarMIME  string `json:"avatar_mime,omitempty"` // "image/webp" | "image/png" | "image/jpeg"
	AvatarSize  int    `json:"avatar_size,omitempty"`
	UpdatedAt   int64  `json:"updated_at"`
	Signature   string `json:"signature"` // Tag: "cotilla-user-profile-v1"
}

// Clone returns a copy of UserProfile.
func (p *UserProfile) Clone() *UserProfile {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}

// AvatarRequest asks peers in roomID for the raw bytes of an avatar identified by SHA-256 hash.
type AvatarRequest struct {
	RoomID     string `json:"room_id"`
	AvatarHash string `json:"avatar_hash"`
}

// AvatarResponse carries raw verified avatar bytes (<= 64 KB).
type AvatarResponse struct {
	RoomID     string `json:"room_id"`
	AvatarHash string `json:"avatar_hash"`
	MIME       string `json:"mime"`
	Data       []byte `json:"data"`
}

// CanonicalUserProfile returns canonical bytes for signing UserProfile.
func CanonicalUserProfile(p *UserProfile) []byte {
	return EncodeCanonical(
		"cotilla-user-profile-v1",
		p.MasterPub, p.SessionPub, p.DisplayName, p.Status,
		p.AvatarHash, p.AvatarMIME, strconv.Itoa(p.AvatarSize),
		strconv.FormatInt(p.UpdatedAt, 10),
	)
}

func isAllowedAvatarMIME(mime string) bool {
	switch mime {
	case "image/webp", "image/png", "image/jpeg":
		return true
	default:
		return false
	}
}

// SignUserProfile signs p using MasterIdentity.ID (when claimed) or sessionID (when ephemeral).
func SignUserProfile(signer *Identity, p *UserProfile) error {
	if signer == nil || p == nil {
		return errors.New("cotilla: nil signer or user profile")
	}
	if err := validateUserProfileFields(p); err != nil {
		return err
	}
	p.Signature = hex.EncodeToString(signer.Sign(CanonicalUserProfile(p)))
	return nil
}

func validateUserProfileFields(p *UserProfile) error {
	if p == nil {
		return errors.New("cotilla: nil user profile")
	}
	if utf8.RuneCountInString(p.DisplayName) > MaxDisplayNameRunes {
		return fmt.Errorf("cotilla: display name exceeds %d runes", MaxDisplayNameRunes)
	}
	if utf8.RuneCountInString(p.Status) > MaxStatusRunes {
		return fmt.Errorf("cotilla: status exceeds %d runes", MaxStatusRunes)
	}
	if p.MasterPub == "" {
		if p.Status != "" || p.AvatarHash != "" || p.AvatarMIME != "" || p.AvatarSize != 0 {
			return errors.New("cotilla: ephemeral users may only set display name")
		}
		if p.SessionPub == "" {
			return errors.New("cotilla: ephemeral profile missing session_pub")
		}
		return nil
	}
	if p.AvatarHash != "" {
		if p.AvatarSize <= 0 || p.AvatarSize > MaxAvatarBytes {
			return fmt.Errorf("cotilla: avatar size must be between 1 and %d bytes", MaxAvatarBytes)
		}
		if !isAllowedAvatarMIME(p.AvatarMIME) {
			return fmt.Errorf("cotilla: unsupported avatar MIME %q", p.AvatarMIME)
		}
	}
	return nil
}

// VerifyUserProfile enforces ephemeral restrictions, field bounds, and Ed25519 signature.
func VerifyUserProfile(p *UserProfile) error {
	if err := validateUserProfileFields(p); err != nil {
		return err
	}
	if p.Signature == "" {
		return errors.New("cotilla: missing user profile signature")
	}
	signerPub := p.SessionPub
	if p.MasterPub != "" {
		signerPub = p.MasterPub
	}
	if !Verify(signerPub, CanonicalUserProfile(p), p.Signature) {
		return errors.New("cotilla: invalid user profile signature")
	}
	return nil
}

type cachedAvatar struct {
	mime string
	data []byte
}

type avatarCache struct {
	mu      sync.Mutex
	maxSize int
	entries map[string]cachedAvatar
	order   []string
}

func newAvatarCache(maxSize int) *avatarCache {
	if maxSize <= 0 {
		maxSize = MaxCachedAvatars
	}
	return &avatarCache{
		maxSize: maxSize,
		entries: make(map[string]cachedAvatar),
		order:   make([]string, 0, maxSize),
	}
}

func (c *avatarCache) Put(hash, mime string, data []byte) {
	if hash == "" || len(data) == 0 || len(data) > MaxAvatarBytes {
		return
	}
	cp := make([]byte, len(data))
	copy(cp, data)

	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.entries[hash]; exists {
		c.entries[hash] = cachedAvatar{mime: mime, data: cp}
		c.touchLocked(hash)
		return
	}
	if len(c.order) >= c.maxSize {
		oldest := c.order[0]
		c.order = c.order[1:]
		delete(c.entries, oldest)
	}
	c.entries[hash] = cachedAvatar{mime: mime, data: cp}
	c.order = append(c.order, hash)
}

func (c *avatarCache) Get(hash string) (string, []byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[hash]
	if !ok {
		return "", nil, false
	}
	c.touchLocked(hash)
	cp := make([]byte, len(entry.data))
	copy(cp, entry.data)
	return entry.mime, cp, true
}

func (c *avatarCache) touchLocked(hash string) {
	for i, h := range c.order {
		if h == hash {
			copy(c.order[i:], c.order[i+1:])
			c.order[len(c.order)-1] = hash
			return
		}
	}
}

// SetUserProfile updates the local user's display name and status (status requires claimed account),
// broadcasts the signed profile to all joined text channels, and triggers account sync if active.
func (n *Node) SetUserProfile(displayName, status string) (*UserProfile, error) {
	displayName = strings.TrimSpace(displayName)
	status = strings.TrimSpace(status)
	if utf8.RuneCountInString(displayName) > MaxDisplayNameRunes {
		return nil, fmt.Errorf("cotilla: display name exceeds %d runes", MaxDisplayNameRunes)
	}
	if utf8.RuneCountInString(status) > MaxStatusRunes {
		return nil, fmt.Errorf("cotilla: status exceeds %d runes", MaxStatusRunes)
	}

	n.mu.Lock()
	isClaimed := n.masterID != nil && n.masterID.ID != nil
	if !isClaimed && status != "" {
		n.mu.Unlock()
		return nil, errors.New("cotilla: ephemeral users cannot set status")
	}
	n.localDisplayName = displayName
	if isClaimed {
		n.localStatus = status
	} else {
		n.localStatus = ""
		n.localAvatarHash = ""
		n.localAvatarMIME = ""
		n.localAvatarSize = 0
	}
	prof, err := n.buildOwnProfileLocked(n.ChannelState)
	if err != nil {
		n.mu.Unlock()
		return nil, err
	}
	n.localProfile = prof
	channels := n.collectTextChannelsLocked()
	syncCtrl := n.accountSync
	n.mu.Unlock()

	for _, ch := range channels {
		n.broadcastOwnProfileToChannel(ch)
	}
	n.broadcastOwnProfileToAllDMs()
	if syncCtrl != nil {
		_ = syncCtrl.BroadcastProfileUpdate(prof.Clone(), nil)
	}
	return prof.Clone(), nil
}

// SetUserAvatar sets or clears the claimed user's avatar (hard 64 KB cap, SHA-256 addressed).
func (n *Node) SetUserAvatar(mime string, data []byte) (*UserProfile, error) {
	n.mu.Lock()
	if n.masterID == nil || n.masterID.ID == nil {
		n.mu.Unlock()
		return nil, errors.New("cotilla: ephemeral users cannot set an avatar")
	}
	if len(data) == 0 {
		n.localAvatarHash = ""
		n.localAvatarMIME = ""
		n.localAvatarSize = 0
	} else {
		if len(data) > MaxAvatarBytes {
			n.mu.Unlock()
			return nil, fmt.Errorf("cotilla: avatar exceeds %d byte cap", MaxAvatarBytes)
		}
		if !isAllowedAvatarMIME(mime) {
			n.mu.Unlock()
			return nil, fmt.Errorf("cotilla: unsupported avatar MIME %q", mime)
		}
		sum := sha256.Sum256(data)
		hashHex := hex.EncodeToString(sum[:])
		n.localAvatarHash = hashHex
		n.localAvatarMIME = mime
		n.localAvatarSize = len(data)
		n.avatars.Put(hashHex, mime, data)
	}
	prof, err := n.buildOwnProfileLocked(n.ChannelState)
	if err != nil {
		n.mu.Unlock()
		return nil, err
	}
	n.localProfile = prof
	channels := n.collectTextChannelsLocked()
	syncCtrl := n.accountSync
	n.mu.Unlock()

	for _, ch := range channels {
		n.broadcastOwnProfileToChannel(ch)
	}
	n.broadcastOwnProfileToAllDMs()
	if syncCtrl != nil {
		_ = syncCtrl.BroadcastProfileUpdate(prof.Clone(), data)
	}
	return prof.Clone(), nil
}

func (n *Node) buildOwnProfileLocked(ch *ChannelState) (*UserProfile, error) {
	sessPub := n.Address()
	signer := n.ID
	if ch != nil && ch.sessionID != nil {
		sessPub = ch.sessionID.Address()
		signer = ch.sessionID
	}
	ts := time.Now().UnixMilli()
	if n.localProfile != nil && ts <= n.localProfile.UpdatedAt {
		ts = n.localProfile.UpdatedAt + 1
	}
	p := &UserProfile{
		SessionPub:  sessPub,
		DisplayName: n.localDisplayName,
		UpdatedAt:   ts,
	}
	if n.masterID != nil && n.masterID.ID != nil {
		p.MasterPub = n.masterID.Address()
		p.Status = n.localStatus
		p.AvatarHash = n.localAvatarHash
		p.AvatarMIME = n.localAvatarMIME
		p.AvatarSize = n.localAvatarSize
		signer = n.masterID.ID
	}
	if err := SignUserProfile(signer, p); err != nil {
		return nil, err
	}
	return p, nil
}

func (n *Node) seedOwnProfileLocked(ch *ChannelState) {
	if ch == nil || ch.IsAppDist || ch.groupType == GroupTypeBinary {
		return
	}
	if n.localDisplayName == "" && n.localStatus == "" && n.localAvatarHash == "" {
		return
	}
	prof, err := n.buildOwnProfileLocked(ch)
	if err != nil {
		return
	}
	key := prof.SessionPub
	if prof.MasterPub != "" {
		key = prof.MasterPub
	}
	ch.profiles[key] = prof.Clone()
}

func (n *Node) collectTextChannelsLocked() []*ChannelState {
	out := make([]*ChannelState, 0, len(n.channels))
	for _, ch := range n.channels {
		if ch != nil && !ch.IsAppDist && ch.groupType != GroupTypeBinary {
			out = append(out, ch)
		}
	}
	return out
}

func (n *Node) broadcastOwnProfileToChannel(ch *ChannelState) {
	if ch == nil || n.Transport == nil {
		return
	}
	n.mu.Lock()
	if ch.IsAppDist || ch.groupType == GroupTypeBinary || n.isSelfEvictedLocked(ch) {
		n.mu.Unlock()
		return
	}
	if n.localDisplayName == "" && n.localStatus == "" && n.localAvatarHash == "" {
		n.mu.Unlock()
		return
	}
	prof, err := n.buildOwnProfileLocked(ch)
	if err != nil {
		n.mu.Unlock()
		return
	}
	key := prof.SessionPub
	if prof.MasterPub != "" {
		key = prof.MasterPub
	}
	ch.profiles[key] = prof.Clone()
	n.mu.Unlock()

	_ = n.sendGroupPacket(ch, BroadcastAddr, PortUserProfile, prof)
}

// RequestAvatar sends an on-demand PortAvatarReq inside roomID for avatarHash.
func (n *Node) RequestAvatar(roomID, avatarHash string) error {
	if avatarHash == "" {
		return errors.New("cotilla: empty avatar hash")
	}
	if _, _, ok := n.avatars.Get(avatarHash); ok {
		return nil
	}
	n.mu.RLock()
	ch := n.channelLocked(roomID)
	dm := n.dmScopes[roomID]
	var dmTargets []string
	var dmKey RoomKey
	if ch == nil && dm != nil {
		dmTargets = n.dmTargetTransportsLocked(dm, dm.PeerAddr)
		dmKey = dm.RoomKey
	}
	n.mu.RUnlock()
	if ch != nil {
		return n.sendGroupPacket(ch, BroadcastAddr, PortAvatarReq, &AvatarRequest{
			RoomID:     ch.RoomID,
			AvatarHash: avatarHash,
		})
	}
	if dm != nil {
		return n.sendDMControlPayload(roomID, dmKey, dmTargets, "avatar_req", &AvatarRequest{
			RoomID:     roomID,
			AvatarHash: avatarHash,
		})
	}
	return fmt.Errorf("cotilla: not joined to channel %s", roomID)
}

// GetAvatar returns cached verified avatar bytes from the bounded LRU cache.
func (n *Node) GetAvatar(avatarHash string) (mime string, data []byte, ok bool) {
	if n.avatars == nil {
		return "", nil, false
	}
	return n.avatars.Get(avatarHash)
}

// ChannelProfiles returns a snapshot of known verified UserProfiles in roomID.
func (n *Node) ChannelProfiles(roomID string) []*UserProfile {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(roomID)
	if ch == nil {
		if dm := n.dmScopes[roomID]; dm != nil && dm.PeerProfile != nil {
			return []*UserProfile{dm.PeerProfile.Clone()}
		}
		return nil
	}
	out := make([]*UserProfile, 0, len(ch.profiles))
	for _, p := range ch.profiles {
		out = append(out, p.Clone())
	}
	return out
}

func (n *Node) handleUserProfile(ch *ChannelState, p *UserProfile) {
	if ch == nil || p == nil {
		return
	}
	if err := VerifyUserProfile(p); err != nil {
		return
	}
	n.mu.Lock()
	if ch.groupType == GroupTypeBinary {
		n.mu.Unlock()
		return
	}
	if ch.evictedPeers[p.SessionPub] > 0 || (p.MasterPub != "" && ch.evictedMasters[p.MasterPub] > 0) {
		n.mu.Unlock()
		return
	}
	key := p.SessionPub
	if p.MasterPub != "" {
		key = p.MasterPub
	}
	if prev := ch.profiles[key]; prev != nil {
		if p.UpdatedAt < prev.UpdatedAt || (p.UpdatedAt == prev.UpdatedAt && p.Signature <= prev.Signature) {
			n.mu.Unlock()
			return
		}
	}
	ch.profiles[key] = p.Clone()
	n.mu.Unlock()

	if n.Hooks.OnUserProfile != nil {
		n.Hooks.OnUserProfile(ch.RoomID, p.Clone())
	}
}

func (n *Node) handleAvatarReq(ch *ChannelState, from string, req *AvatarRequest) {
	if ch == nil || req == nil || req.AvatarHash == "" || n.avatars == nil {
		return
	}
	mime, data, ok := n.avatars.Get(req.AvatarHash)
	if !ok {
		return
	}
	res := &AvatarResponse{
		RoomID:     ch.RoomID,
		AvatarHash: req.AvatarHash,
		MIME:       mime,
		Data:       data,
	}
	_ = n.sendGroupPacket(ch, from, PortAvatarRes, res)
}

func (n *Node) handleAvatarRes(ch *ChannelState, res *AvatarResponse) {
	if ch == nil || res == nil || res.AvatarHash == "" || len(res.Data) == 0 || len(res.Data) > MaxAvatarBytes {
		return
	}
	if !isAllowedAvatarMIME(res.MIME) {
		return
	}
	sum := sha256.Sum256(res.Data)
	if hex.EncodeToString(sum[:]) != res.AvatarHash {
		return
	}
	n.avatars.Put(res.AvatarHash, res.MIME, res.Data)
	if n.Hooks.OnAvatarReady != nil {
		cp := make([]byte, len(res.Data))
		copy(cp, res.Data)
		n.Hooks.OnAvatarReady(res.AvatarHash, res.MIME, cp)
	}
}
