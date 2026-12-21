package cotilla

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Transport defines the communication interface for sending packets over WebRTC DataChannels.
type Transport interface {
	Send(addr string, data []byte) error
	Broadcast(data []byte)
	Peers() []string
	ClosePeer(addr string)
}

// WebRTCTransport extends Transport with SDP offer/answer handshake methods.
type WebRTCTransport interface {
	Transport
	CreateOffer(peerAddr string) (string, error)
	AcceptOffer(peerAddr, offerSDP string) (string, error)
	AcceptAnswer(peerAddr, answerSDP string) error
}

// Hooks defines event callbacks for incoming room, overlay, call, and app distribution activities.
type Hooks struct {
	OnMessage               func(env *Envelope, plaintext []byte)
	OnMessageEdit           func(env *Envelope, targetMsgID, newText string)
	OnMessageDelete         func(env *Envelope, targetMsgID string)
	OnAttachmentOffer       func(meta *AttachmentMeta)
	OnAttachment            func(meta *AttachmentMeta, data []byte)
	OnAttachmentProgress    func(fileID string, receivedChunks, totalChunks int)
	OnCallPresence          func(scopeID string, isDM bool, from string, payload *CallPresencePayload)
	OnCallSignal            func(sig *CallSignalPayload)
	OnSFrameKeysUpdated     func(scopeID string, isDM bool, bundle *SFrameKeyBundle)
	OnCallPeerClosed        func(scopeID string, peerAddr string)
	OnDirectInvite          func(invite *DirectInvite, payload *InvitePayload)
	OnInviteResponse        func(res *InviteResponse)
	OnPeerJoined            func(addr string)
	OnPeerLeft              func(addr string)
	OnRelayPayload          func(from, relayType string, payload []byte)
	OnMemberEvicted         func(evictedPeer, evictor, reason string, epochID int64)
	OnEpochCommit           func(commit *EpochCommit)
	OnAnchorIntro           func(anchors []string, fallback bool)
	OnAnchorDeficit         func(currentAnchors int, activePeers int)
	OnAnchorSolicit         func(needed int)
	OnChannelDiscovered     func(channelID string, peer string)
	OnChannelMembersChanged func(roomID string)
	OnPeerCandidate         func(peers []string)
	OnAppManifest           func(manifest *AppManifest, from string)
	OnAppBundleReady        func(manifest *AppManifest, data []byte)
	OnBinaryMessage         func(roomID, fromSessionPub, fromMasterPub string, payload []byte)
	OnGroupProperties       func(roomID string, props *GroupProperties)
	OnUserProfile           func(roomID string, profile *UserProfile)
	OnAvatarReady           func(avatarHash, mime string, data []byte)
	OnPairingRequest        func(req *PairingRequest, sasCode string)
	OnPairingComplete       func(account *StoredAccount)
	OnDeviceRevoked         func(roomID string, rev *DeviceRevocation)
	OnAccountSyncUpdate     func(account *StoredAccount, cmd *AccountSyncCmd)
	Log                     func(msg string)
}

// ChatPayload is the plaintext content of an encrypted chat message or mutation envelope.
type ChatPayload struct {
	Type        string `json:"type"`                    // "chat" | "edit" | "delete"
	Text        string `json:"text,omitempty"`          // body for "chat" or replacement text for "edit"
	TargetMsgID string `json:"target_msg_id,omitempty"` // original Envelope.ID() for "edit" or "delete"
}

const (
	maxGossipCacheEntries   = 5000
	maxPendingCommitsPerCh  = 256
	maxSeenEnvelopesTracked = 10000
	maxGossipTTL            = 20
)

// Node is a participant in the Cotilla Meshtastic-inspired gossip mesh and MLS channels.
type Node struct {
	mu          sync.RWMutex
	admissionMu sync.Mutex
	ID          *Identity
	Cfg         Config
	Transport   Transport
	Hooks       Hooks

	// Embedded primary channel keeps convenient direct accessors on Node.
	*ChannelState
	channels       map[string]*ChannelState
	channelsByHash map[uint32]*ChannelState
	channelPeers   map[string]map[string]bool

	// Core mesh engines
	overlay     *OverlayView
	broadcaster *ExpandingBroadcaster
	packetCache *PacketCache

	// Public app seeding store
	seededApps map[string]*seededAppBundle

	// Anchor & gateway tracking
	anchorPeers         map[string]bool
	fallbackMode        bool
	gatewayPeersMu      sync.RWMutex
	gatewayPeers        map[string]bool
	supervisorStop      chan struct{}
	supervisorStopOnce  sync.Once
	bgMu                sync.Mutex
	bgStopped           bool
	bgWG                sync.WaitGroup
	lastShuffleAt       time.Time
	lastCallHeartbeatAt time.Time

	// Scoped Secondary WebRTC Calls & DM scopes
	dmScopes              map[string]*dmScope
	pendingDMProfiles     map[string]*UserProfile
	activeCalls           map[string]*callSession
	callRoster            map[string]map[string]*CallPeerState
	callRosterTTLOverride time.Duration
	callHeartbeatOverride time.Duration

	// 3-Tier Persistent Master/Device Identity, Account Sync & User Profiles
	masterID         *MasterIdentity
	deviceID         *DeviceIdentity
	accountSync      *AccountSyncController
	avatars          *avatarCache
	localDisplayName string
	localStatus      string
	localAvatarHash  string
	localAvatarMIME  string
	localAvatarSize  int
	localProfile     *UserProfile
}

// NewNode initializes a Cotilla mesh node with its primary private channel.
func NewNode(id *Identity, roomID string, roomKey RoomKey, cfg Config, tr Transport, hooks Hooks) *Node {
	cfg = cfg.withDefaults()
	primarySess, err := NewIdentity()
	if err != nil {
		primarySess = id
	}
	myKp, _ := NewKeyPackage(primarySess)
	primary := newChannelState(roomID, roomKey, ChannelPrivate, primarySess, myKp, GroupTypeText, cfg)

	n := &Node{
		ID:                id,
		Cfg:               cfg,
		Transport:         tr,
		Hooks:             hooks,
		ChannelState:      primary,
		channels:          make(map[string]*ChannelState),
		channelsByHash:    make(map[uint32]*ChannelState),
		channelPeers:      make(map[string]map[string]bool),
		overlay:           NewOverlayView(id.Address(), cfg),
		broadcaster:       NewExpandingBroadcaster(cfg),
		packetCache:       NewPacketCache(cfg.GossipCacheTTL, maxGossipCacheEntries),
		seededApps:        make(map[string]*seededAppBundle),
		anchorPeers:       make(map[string]bool),
		gatewayPeers:      make(map[string]bool),
		supervisorStop:    make(chan struct{}),
		dmScopes:          make(map[string]*dmScope),
		pendingDMProfiles: make(map[string]*UserProfile),
		activeCalls:       make(map[string]*callSession),
		callRoster:        make(map[string]map[string]*CallPeerState),
		avatars:           newAvatarCache(MaxCachedAvatars),
	}
	if roomID != "" {
		n.channels[roomID] = primary
		n.channelsByHash[primary.ChannelHash] = primary
	}
	return n
}

// Address returns this node's hex Ed25519 overlay transport public address.
func (n *Node) Address() string { return n.ID.Address() }

// MasterAddress returns the hex Ed25519 Master public key, or "" if ephemeral.
func (n *Node) MasterAddress() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.masterID == nil {
		return ""
	}
	return n.masterID.Address()
}

// DeviceAddress returns the hex Ed25519 Device public key, or "" if ephemeral.
func (n *Node) DeviceAddress() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.deviceID == nil || n.deviceID.ID == nil {
		return ""
	}
	return n.deviceID.ID.Address()
}

// ChannelSessionAddress returns the per-room ephemeral session public address for channelID.
func (n *Node) ChannelSessionAddress(channelID string) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		return n.Address()
	}
	return ch.sessionAddress(n.ID)
}

func (n *Node) newChannelStateLocked(roomID string, key RoomKey, kind ChannelKind, groupType GroupType) *ChannelState {
	sess, err := NewIdentity()
	if err != nil {
		sess = n.ID
	}
	kp, _ := NewKeyPackage(sess)
	ch := newChannelState(roomID, key, kind, sess, kp, groupType, n.Cfg)
	ch.transportBySession[sess.Address()] = n.Address()
	ch.sessionByTransport[n.Address()] = sess.Address()
	if n.masterID != nil {
		ch.sessionToMaster[sess.Address()] = n.masterID.Address()
	}
	if n.deviceID != nil && n.deviceID.ID != nil {
		ch.sessionToDevice[sess.Address()] = n.deviceID.ID.Address()
	}
	return ch
}

// RotateChannelSessionKey generates a fresh ephemeral SessionKey + KeyPackage for channelID and announces PeerInfo.
func (n *Node) RotateChannelSessionKey(channelID string) error {
	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.Unlock()
		return fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	newSess, err := NewIdentity()
	if err != nil {
		n.mu.Unlock()
		return err
	}
	newKP, err := NewKeyPackage(newSess)
	if err != nil {
		newSess.Zeroize()
		n.mu.Unlock()
		return err
	}
	if ch.sessionID != nil && ch.sessionID != n.ID {
		ch.sessionID.Zeroize()
	}
	ch.sessionID = newSess
	ch.myKeyPackage = newKP
	ch.transportBySession[newSess.Address()] = n.Address()
	ch.sessionByTransport[n.Address()] = newSess.Address()
	if n.masterID != nil {
		ch.sessionToMaster[newSess.Address()] = n.masterID.Address()
	}
	if n.deviceID != nil && n.deviceID.ID != nil {
		ch.sessionToDevice[newSess.Address()] = n.deviceID.ID.Address()
	}
	n.mu.Unlock()

	n.sendPeerInfoTo(ch, BroadcastAddr)
	return nil
}

func (n *Node) isSelfEvictedLocked(ch *ChannelState) bool {
	if ch == nil {
		return false
	}
	sessAddr := ch.sessionAddress(n.ID)
	if ch.evictedPeers[sessAddr] > 0 || ch.evictedPeers[n.Address()] > 0 {
		return true
	}
	if n.masterID != nil && ch.evictedMasters[n.masterID.Address()] > 0 {
		return true
	}
	if n.deviceID != nil && n.deviceID.ID != nil && ch.revokedDevices[n.deviceID.ID.Address()] != nil {
		return true
	}
	return false
}

func (n *Node) log(format string, args ...any) {
	if n.Hooks.Log != nil {
		n.Hooks.Log(fmt.Sprintf(format, args...))
	}
}

func (n *Node) channelLocked(channelID string) *ChannelState {
	if channelID == "" || (n.ChannelState != nil && channelID == n.ChannelState.RoomID) {
		if n.ChannelState == nil || n.ChannelState.RoomID == "" {
			return nil
		}
		return n.ChannelState
	}
	return n.channels[channelID]
}

func (n *Node) channelByHash(chHash uint32) *ChannelState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.channelsByHash[chHash]
}

func (n *Node) isEvictedEverywhere(addr string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.isEvictedEverywhereLocked(addr)
}

func (n *Node) isEvictedEverywhereLocked(addr string) bool {
	if addr == "" || len(n.channels) == 0 {
		return false
	}
	if addr == n.Address() {
		if len(n.dmScopes) > 0 {
			return false
		}
		for _, ch := range n.channels {
			if !n.isSelfEvictedLocked(ch) {
				return false
			}
		}
		return true
	}
	for _, dm := range n.dmScopes {
		if dm != nil && (dm.PeerAddr == addr || dm.PeerMasterPub == addr) {
			return false
		}
	}
	matchedAny := false
	for _, ch := range n.channels {
		sess := addr
		if mapped := ch.sessionByTransport[addr]; mapped != "" {
			sess = mapped
		}
		master := ch.sessionToMaster[sess]
		if ch.evictedPeers[addr] > 0 || ch.evictedPeers[sess] > 0 || (master != "" && ch.evictedMasters[master] > 0) || ch.evictedMasters[addr] > 0 {
			matchedAny = true
			continue
		}
		return false
	}
	return matchedAny
}

// Overlay returns the node's HyParView membership view.
func (n *Node) Overlay() *OverlayView { return n.overlay }

// AddGatewayPeer marks addr as a signaling gateway DataChannel peer.
func (n *Node) AddGatewayPeer(addr string) {
	if addr == "" {
		return
	}
	n.gatewayPeersMu.Lock()
	n.gatewayPeers[addr] = true
	n.gatewayPeersMu.Unlock()
	n.overlay.AddActive(addr, true)
}

// RemoveGatewayPeer unmarks addr as a gateway peer.
func (n *Node) RemoveGatewayPeer(addr string) {
	n.gatewayPeersMu.Lock()
	delete(n.gatewayPeers, addr)
	n.gatewayPeersMu.Unlock()
}

// IsGatewayPeer reports whether addr is a signaling gateway peer.
func (n *Node) IsGatewayPeer(addr string) bool {
	n.gatewayPeersMu.RLock()
	defer n.gatewayPeersMu.RUnlock()
	return n.gatewayPeers[addr]
}

// AddPeer records an open WebRTC peer in HyParView and triggers initial offer sync.
func (n *Node) AddPeer(addr string) {
	if addr == "" || addr == n.Address() {
		return
	}
	isNew := n.overlay.AddActive(addr, n.IsGatewayPeer(addr))
	if isNew && !n.IsGatewayPeer(addr) {
		if n.Hooks.OnPeerJoined != nil {
			n.Hooks.OnPeerJoined(addr)
		}
		go n.syncOffersToPeer(addr)
		go n.syncCallPresenceToPeer(addr)
		n.startBG(n.requestPendingAppManifests)
		n.startBG(n.rebroadcastPendingPairingReq)
	}
}

// RemovePeer removes a disconnected peer and triggers HyParView repair from the passive view,
// excluding addr itself so we never immediately re-dial a peer that just disconnected.
// Transient overlay disconnections (such as HyParView active-view rotations) do not revoke
// direct secondary call SFrame RX keys; key revocation is reserved for MLS eviction,
// explicit PortCallCtrl "leave", and signed PortLeave.
func (n *Node) RemovePeer(addr string) {
	wasActive := n.overlay.RemoveActive(addr, !n.isEvictedEverywhere(addr))
	affectedSet := make(map[string]bool)

	n.mu.Lock()
	for roomID, m := range n.channelPeers {
		if m[addr] {
			delete(m, addr)
			affectedSet[roomID] = true
		}
		if ch := n.channels[roomID]; ch != nil {
			if sessPub := ch.sessionByTransport[addr]; sessPub != "" {
				delete(m, sessPub)
				affectedSet[roomID] = true
			}
		}
	}
	for roomID, ch := range n.channels {
		if ch != nil && ch.sessionByTransport[addr] != "" {
			affectedSet[roomID] = true
		}
	}
	n.mu.Unlock()

	for rid := range affectedSet {
		n.notifyChannelMembersChanged(rid)
	}
	if wasActive && !n.IsGatewayPeer(addr) {
		if n.Hooks.OnPeerLeft != nil {
			n.Hooks.OnPeerLeft(addr)
		}
		if !n.isStopped() && n.Transport != nil && len(n.Transport.Peers()) > 0 {
			n.startBG(func() { n.repairMeshFromPassive(addr) })
		}
	}
}

func (n *Node) startBG(fn func()) bool {
	n.bgMu.Lock()
	if n.bgStopped {
		n.bgMu.Unlock()
		return false
	}
	n.bgWG.Add(1)
	n.bgMu.Unlock()
	go func() {
		defer n.bgWG.Done()
		fn()
	}()
	return true
}

func (n *Node) isStopped() bool {
	select {
	case <-n.supervisorStop:
		return true
	default:
		return false
	}
}

// Peers returns currently active non-gateway peer addresses.
func (n *Node) Peers() []string { return n.overlay.ActivePeers() }

// liveNonGatewayPeers returns currently connected non-gateway peers from Transport.Peers().
func (n *Node) liveNonGatewayPeers() []string {
	if n.Transport == nil {
		return nil
	}
	raw := n.Transport.Peers()
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		if p == "" || p == n.Address() || n.isGatewayOrSignaling(p) {
			continue
		}
		out = append(out, p)
	}
	return out
}

// SetPeerEncKey records a peer's X25519 encryption public key.
func (n *Node) SetPeerEncKey(signPub, encPub string) { n.overlay.SetEncKey(signPub, encPub) }

// PeerEncKeys returns a snapshot of known SignPub -> EncPub mappings.
func (n *Node) PeerEncKeys() map[string]string { return n.overlay.EncKeysSnapshot() }

// JoinPublicChannel joins a PSK-encrypted public group (2 target peers, longer TTL).
func (n *Node) JoinPublicChannel(name string, psk RoomKey) error {
	return n.joinTypedChannel(name, psk, ChannelPublic, nil)
}

// JoinPrivateChannel joins an MLS-encrypted private group (>=6 target peers, short TTL).
func (n *Node) JoinPrivateChannel(roomID string, key RoomKey, invite *ChannelInvite) error {
	return n.joinTypedChannel(roomID, key, ChannelPrivate, invite)
}

// JoinChannelWithKey registers and discovers a private channel.
func (n *Node) JoinChannelWithKey(channelID string, key RoomKey) error {
	return n.joinTypedChannel(channelID, key, ChannelPrivate, nil)
}

// JoinChannel triggers expanding-ring discovery for an already-registered channel.
func (n *Node) JoinChannel(channelID string) error {
	n.mu.RLock()
	ch := n.channelLocked(channelID)
	n.mu.RUnlock()
	if ch == nil {
		return fmt.Errorf("cotilla: channel %s not registered", channelID)
	}
	n.startGroupDiscovery(ch)
	return nil
}

func (n *Node) joinTypedChannel(roomID string, key RoomKey, kind ChannelKind, invite *ChannelInvite) error {
	return n.joinTypedChannelWithGroupType(roomID, key, kind, GroupTypeText, invite)
}

func (n *Node) joinBinaryChannelWithRejoin(roomID string, key RoomKey) error {
	return n.joinTypedChannelWithGroupType(roomID, key, ChannelPrivate, GroupTypeBinary, nil)
}

func (n *Node) joinTypedChannelWithGroupType(roomID string, key RoomKey, kind ChannelKind, groupType GroupType, invite *ChannelInvite) error {
	if roomID == "" {
		return errors.New("cotilla: channel ID cannot be empty")
	}
	if invite != nil && invite.GroupProps != nil && invite.GroupProps.Type != "" {
		groupType = invite.GroupProps.Type
	}
	if groupType == "" {
		groupType = GroupTypeText
	}
	n.mu.Lock()
	ch := n.channels[roomID]
	if ch == nil {
		ch = n.newChannelStateLocked(roomID, key, kind, groupType)
		n.channels[roomID] = ch
		n.channelsByHash[ch.ChannelHash] = ch
	} else {
		ch.Kind = kind
	}
	if invite != nil {
		ch.channelInvite = invite
		if invite.GroupProps != nil && ch.groupProps == nil && VerifyGroupProperties(invite.GroupProps) == nil {
			ch.groupProps = invite.GroupProps.Clone()
			ch.groupType = invite.GroupProps.Type
		}
	}
	n.seedOwnProfileLocked(ch)
	n.mu.Unlock()

	go n.BroadcastPeerInfo()
	n.startGroupDiscovery(ch)
	return nil
}

func (n *Node) startGroupDiscovery(ch *ChannelState) {
	if len(n.liveNonGatewayPeers()) == 0 {
		return
	}
	tag := fmt.Sprintf("group:%d", ch.ChannelHash)
	maxTTL := n.Cfg.GroupTTL(ch.Kind)
	want := n.Cfg.GroupTargetPeers(ch.Kind)
	n.broadcaster.EnsureStarted(tag, maxTTL, func(ttl, fanout int) {
		n.mu.RLock()
		key := ch.BootstrapKey
		roomID := ch.RoomID
		chHash := ch.ChannelHash
		n.mu.RUnlock()
		gd := GroupDiscoverPayload{RoomID: roomID, Want: want}
		pkt, err := NewGroupPacket(n.ID, BroadcastAddr, chHash, 0, key, PortGroupDiscover, ttl, gd)
		if err != nil {
			return
		}
		n.broadcastPacketWithFanout(pkt, fanout)
	})
}

func (n *Node) addChannelPeer(channelID, peer string) {
	if channelID == "" || peer == "" || peer == n.Address() {
		return
	}
	n.mu.Lock()
	if n.channelPeers[channelID] == nil {
		n.channelPeers[channelID] = make(map[string]bool)
	}
	n.channelPeers[channelID][peer] = true
	n.mu.Unlock()
}

// ChannelPeers returns directly connected peers in channelID.
func (n *Node) ChannelPeers(channelID string) []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	m := n.channelPeers[channelID]
	out := make([]string, 0, len(m))
	for p := range m {
		out = append(out, p)
	}
	return out
}

// ActiveChannels returns the list of joined channel IDs.
func (n *Node) ActiveChannels() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]string, 0, len(n.channels))
	for id := range n.channels {
		out = append(out, id)
	}
	return out
}

// AnchorPeers returns known anchor peer addresses.
func (n *Node) AnchorPeers() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	out := make([]string, 0, len(n.anchorPeers))
	for a := range n.anchorPeers {
		out = append(out, a)
	}
	return out
}

// AddAnchorPeer registers addr as an anchor peer.
func (n *Node) AddAnchorPeer(addr string) {
	if addr == "" || addr == n.Address() {
		return
	}
	n.mu.Lock()
	n.anchorPeers[addr] = true
	n.mu.Unlock()
	n.overlay.MarkAnchor(addr, true)
}

// IsAnchorPeer reports whether addr is currently marked as an anchor peer.
func (n *Node) IsAnchorPeer(addr string) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.anchorPeers[addr]
}

// IsFallbackMode reports whether the node is in signaling fallback mode.
func (n *Node) IsFallbackMode() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.fallbackMode
}

// SetFallbackMode updates signaling fallback mode.
func (n *Node) SetFallbackMode(fb bool) {
	n.mu.Lock()
	n.fallbackMode = fb
	n.mu.Unlock()
}

// SendMessage encrypts, signs, and broadcasts a chat message in the primary room.
func (n *Node) SendMessage(text string) (*Envelope, error) {
	return n.SendChannelMessage(n.RoomID, text)
}

// SendChannelMessage encrypts, signs, and broadcasts a chat message in channelID.
func (n *Node) SendChannelMessage(channelID, text string) (*Envelope, error) {
	n.mu.RLock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.RUnlock()
		return nil, fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	if ch.groupType == GroupTypeBinary {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: text chat messages are forbidden on type:\"binary\" channels")
	}
	if n.isSelfEvictedLocked(ch) {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: evicted peer cannot send messages")
	}
	key, epoch := ch.activeKeyAndEpoch()
	roomID := ch.RoomID
	sessID := ch.sessionIdentity(n.ID)
	n.mu.RUnlock()

	plain, err := json.Marshal(ChatPayload{Type: "chat", Text: text})
	if err != nil {
		return nil, err
	}
	env, err := NewEnvelopeWithEpoch(sessID, roomID, key, epoch, plain)
	if err != nil {
		return nil, err
	}

	n.mu.Lock()
	if cur := n.channelLocked(roomID); cur != nil {
		cur.ledger.recordOriginal(env)
		cur.RingBuffer.Push(env)
		recordSeenEnvelopeLocked(cur, env.ID())
	}
	n.mu.Unlock()

	_ = n.sendGroupPacket(ch, BroadcastAddr, PortChat, env)
	return env, nil
}

func (n *Node) handleEnvelope(from string, env *Envelope) {
	n.processEnvelope(env, n.Cfg.ReplayWindow, false)
}

func (n *Node) processEnvelope(env *Envelope, maxSkew time.Duration, isCatchUp bool) bool {
	if env == nil {
		return false
	}
	envID := env.ID()
	n.mu.RLock()
	ch := n.channelLocked(env.RoomID)
	alreadySeen := false
	if ch != nil {
		_, alreadySeen = ch.seenEnvelopes[envID]
	}
	n.mu.RUnlock()
	if ch == nil || alreadySeen {
		return false
	}
	if err := env.Verify(ch.RoomID, maxSkew); err != nil {
		return false
	}
	events, ok := n.decryptAndStoreEnvelope(ch, env, isCatchUp)
	if !ok {
		return false
	}
	n.dispatchChatEvents(events)
	return true
}

func (n *Node) decryptAndStoreEnvelope(ch *ChannelState, env *Envelope, isCatchUp bool) ([]appliedChatEvent, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if ch.IsAppDist || ch.groupType == GroupTypeBinary {
		return nil, false
	}

	if ch.evictedPeers[env.AuthorPubKey] > 0 && env.EpochID >= ch.evictedPeers[env.AuthorPubKey] {
		return nil, false
	}
	if master := ch.sessionToMaster[env.AuthorPubKey]; master != "" && ch.evictedMasters[master] > 0 && env.EpochID >= ch.evictedMasters[master] {
		return nil, false
	}
	if dev := ch.sessionToDevice[env.AuthorPubKey]; dev != "" && ch.revokedDevices[dev] != nil {
		return nil, false
	}
	if _, seen := ch.seenEnvelopes[env.ID()]; seen {
		return nil, false
	}
	key, ok := ch.epochKeys[env.EpochID]
	if !ok {
		key = ch.RoomKey
	}
	plain, err := env.Decrypt(key)
	if err != nil {
		if ch.BootstrapKey != key {
			plain, err = env.Decrypt(ch.BootstrapKey)
		}
		if err != nil {
			return nil, false
		}
	}
	chat := parseChatPayload(plain)
	events := ch.ledger.applyChatEnvelope(env, plain, chat)
	if len(events) == 0 {
		return nil, false
	}
	applyEventsToRingBufferLocked(ch, events)
	return events, true
}

// LeaveChannel cleanly leaves a single channel without stopping the Node,
// overlay transport, or loaded Master account / binary sync group.
func (n *Node) LeaveChannel(roomID string) {
	if roomID == "" {
		return
	}
	_ = n.LeaveCall(roomID)
	n.mu.Lock()
	ch := n.channels[roomID]
	if ch == nil {
		n.mu.Unlock()
		return
	}
	tag := fmt.Sprintf("group:%d", ch.ChannelHash)
	delete(n.channels, roomID)
	delete(n.channelsByHash, ch.ChannelHash)
	delete(n.channelPeers, roomID)
	delete(n.callRoster, roomID)
	zeroizeBytes(ch.RoomKey[:])
	zeroizeBytes(ch.BootstrapKey[:])
	for ep, k := range ch.epochKeys {
		zeroizeBytes(k[:])
		delete(ch.epochKeys, ep)
	}
	if ch.sessionID != nil && ch.sessionID != n.ID {
		ch.sessionID.Zeroize()
	}
	if n.ChannelState == ch {
		var replacement *ChannelState
		for _, other := range n.channels {
			if other.groupType != GroupTypeBinary {
				replacement = other
				break
			}
		}
		if replacement != nil {
			n.ChannelState = replacement
		} else {
			n.ChannelState = newChannelState("", RoomKey{}, ChannelPrivate, n.ID, nil, GroupTypeText, n.Cfg)
		}
	}
	n.mu.Unlock()
	if n.broadcaster != nil {
		n.broadcaster.MarkSatisfied(tag)
	}
	n.notifyChannelMembersChanged(roomID)
}

// AttachPrimaryChannel joins or switches the primary text room on an existing Node
// without tearing down the overlay, Master account, or binary sync group.
func (n *Node) AttachPrimaryChannel(roomID string, key RoomKey, isCreator bool, name, description string) (*ChannelState, error) {
	if roomID == "" {
		return nil, errors.New("cotilla: roomID required")
	}
	n.mu.RLock()
	prevPrimary := ""
	if n.ChannelState != nil && n.ChannelState.RoomID != "" && n.ChannelState.RoomID != roomID && n.ChannelState.groupType != GroupTypeBinary {
		prevPrimary = n.ChannelState.RoomID
	}
	n.mu.RUnlock()
	if prevPrimary != "" {
		n.LeaveChannel(prevPrimary)
	}

	if isCreator {
		if err := n.CreateChannelWithProps(roomID, key, ChannelPrivate, GroupTypeText, name, description); err != nil {
			return nil, err
		}
	} else {
		if err := n.JoinPrivateChannel(roomID, key, nil); err != nil {
			return nil, err
		}
	}
	n.mu.Lock()
	ch := n.channels[roomID]
	if ch != nil {
		n.ChannelState = ch
	}
	n.mu.Unlock()
	return ch, nil
}

// Leave broadcasts a signed voluntary departure packet and stops background loops.
func (n *Node) Leave() error {
	lv := n.newLeaveFrame()
	pkt, err := NewPlainPacket(n.ID, BroadcastAddr, PortLeave, 1, lv)
	if err != nil {
		return err
	}
	n.broadcastPacketWithFanout(pkt, n.Cfg.MaxPeers)
	n.StopMeshSupervisor()
	return nil
}

// StartMeshSupervisor runs the background HyParView + group quota maintenance loop.
func (n *Node) StartMeshSupervisor(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 3 * time.Second
	}
	n.startBG(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				n.broadcaster.CancelAll()
				return
			case <-n.supervisorStop:
				return
			case <-ticker.C:
				n.superviseMesh()
			}
		}
	})
}

// StopMeshSupervisor stops all background mesh maintenance and expanding broadcasts,
// waiting boundedly for tracked goroutines to exit.
func (n *Node) StopMeshSupervisor() {
	n.bgMu.Lock()
	n.bgStopped = true
	n.bgMu.Unlock()
	n.supervisorStopOnce.Do(func() {
		close(n.supervisorStop)
	})
	n.broadcaster.Stop()
	waitWGWithTimeout(&n.bgWG, stopWaitTimeout, n.log, "Node.StopMeshSupervisor")
}

func (n *Node) superviseMesh() {
	if n.isStopped() || n.Transport == nil || n.isEvictedEverywhere(n.Address()) {
		return
	}
	n.checkAnchorDeficit()
	if len(n.Transport.Peers()) > 0 && len(n.overlay.ActivePeers()) < n.Cfg.MinActivePeers {
		n.repairMeshFromPassive()
		n.DiscoverPeers()
	}
	n.maintainGroupQuotas()
	n.rebroadcastPendingPairingReq()
	n.supervisePendingAdmissions()
	if time.Since(n.lastShuffleAt) >= n.Cfg.ShuffleInterval {
		n.lastShuffleAt = time.Now()
		n.stepHyParViewShuffle()
		n.rotateExcessPeer()
	}
	if time.Since(n.lastCallHeartbeatAt) >= n.callHeartbeatInterval() {
		n.lastCallHeartbeatAt = time.Now()
		n.broadcastCallHeartbeats()
	}
}

func (n *Node) supervisePendingAdmissions() {
	if n.Transport == nil || len(n.Transport.Peers()) == 0 {
		return
	}
	n.mu.RLock()
	var admitRooms []string
	var pendingJoinChs []*ChannelState
	for _, ch := range n.channels {
		if ch == nil || ch.Kind != ChannelPrivate || ch.IsAppDist || n.isSelfEvictedLocked(ch) {
			continue
		}
		isLoneBinarySync := ch.groupType == GroupTypeBinary &&
			ch.currentEpoch == 1 &&
			ch.mlsGroup != nil && ch.mlsGroup.Tree != nil && ch.mlsGroup.Tree.NumLeaves <= 1 &&
			n.accountSync != nil && n.accountSync.HasPairedSiblings()
		if ch.joinedEpoch > 0 && len(ch.peerKeyPackages) > 0 {
			admitRooms = append(admitRooms, ch.RoomID)
		}
		if (ch.joinedEpoch == 0 && (ch.channelInvite != nil || n.masterID != nil)) || isLoneBinarySync {
			pendingJoinChs = append(pendingJoinChs, ch)
		}
	}
	n.mu.RUnlock()

	for _, roomID := range admitRooms {
		rid := roomID
		n.startBG(func() { n.checkPendingAdmissionsInChannel(rid) })
	}
	for _, ch := range pendingJoinChs {
		targetCh := ch
		n.startBG(func() { n.sendPeerInfoTo(targetCh, BroadcastAddr) })
	}
}

func (n *Node) checkAnchorDeficit() {
	n.mu.RLock()
	fallback := n.fallbackMode
	anchors := 0
	live := make(map[string]bool)
	for _, p := range n.overlay.ActivePeers() {
		live[p] = true
	}
	for a := range n.anchorPeers {
		if live[a] {
			anchors++
		}
	}
	n.mu.RUnlock()
	if n.Hooks.OnAnchorDeficit != nil && (len(live) == 0 || (!fallback && anchors < n.Cfg.MinAnchorConnections)) {
		n.Hooks.OnAnchorDeficit(anchors, len(live))
	}
}

func (n *Node) maintainGroupQuotas() {
	if len(n.liveNonGatewayPeers()) == 0 {
		return
	}
	n.mu.Lock()
	var need []*ChannelState
	var needAdmit bool
	var syncRooms []string
	now := time.Now()
	for _, ch := range n.channels {
		if n.overlay.ChannelPeerCount(ch.ChannelHash) < n.Cfg.GroupTargetPeers(ch.Kind) {
			need = append(need, ch)
		}
		if ch.Kind == ChannelPrivate && !ch.IsAppDist && !n.isSelfEvictedLocked(ch) {
			canAutoJoin := ch.channelInvite != nil || n.masterID != nil
			if canAutoJoin && ch.joinedEpoch == 0 && (ch.lastPeerInfoAt.IsZero() || now.Sub(ch.lastPeerInfoAt) >= 2*time.Second) {
				ch.lastPeerInfoAt = now
				needAdmit = true
			}
			if ch.joinedEpoch > 0 || canAutoJoin {
				ch.syncMutex.Lock()
				stale := !ch.syncActive && (ch.syncLastReqAt.IsZero() || now.Sub(ch.syncLastReqAt) >= 6*time.Second)
				ch.syncMutex.Unlock()
				if stale {
					syncRooms = append(syncRooms, ch.RoomID)
				}
			}
		}
	}
	n.mu.Unlock()
	for _, ch := range need {
		n.startGroupDiscovery(ch)
	}
	if needAdmit {
		n.startBG(n.BroadcastPeerInfo)
	}
	for _, roomID := range syncRooms {
		_ = n.RequestCatchUpForChannel(roomID)
	}
}

func (n *Node) repairMeshFromPassive(exclude ...string) {
	if n.isStopped() || n.Transport == nil || len(n.Transport.Peers()) == 0 {
		return
	}
	needed := make(map[uint32]bool)
	n.mu.RLock()
	for _, ch := range n.channels {
		if n.overlay.ChannelPeerCount(ch.ChannelHash) < n.Cfg.GroupTargetPeers(ch.Kind) {
			needed[ch.ChannelHash] = true
		}
	}
	n.mu.RUnlock()
	deficit := n.Cfg.MaxPeers - len(n.overlay.ActivePeers())
	if deficit <= 0 {
		return
	}
	if deficit > 4 {
		deficit = 4
	}
	cands := n.overlay.PickRepairCandidates(needed, deficit+len(exclude))
	if len(exclude) > 0 {
		skip := make(map[string]bool, len(exclude))
		for _, ex := range exclude {
			skip[ex] = true
		}
		filtered := make([]PeerDescriptor, 0, len(cands))
		for _, c := range cands {
			if !skip[c.SignPub] {
				filtered = append(filtered, c)
				if len(filtered) >= deficit {
					break
				}
			}
		}
		cands = filtered
	}
	n.dialCandidates(cands)
}

func (n *Node) rotateExcessPeer() {
	if len(n.overlay.ActivePeers()) <= n.Cfg.MaxPeers {
		return
	}
	mins := make(map[uint32]int)
	n.mu.RLock()
	for _, ch := range n.channels {
		mins[ch.ChannelHash] = n.Cfg.GroupTargetPeers(ch.Kind)
	}
	n.mu.RUnlock()
	if victim := n.overlay.PickRotationVictim(mins, 3*time.Second); victim != "" {
		n.overlay.RemoveActive(victim, true)
		n.Transport.ClosePeer(victim)
	}
}
