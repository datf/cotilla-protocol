//go:build js && wasm

package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"sync"
	"syscall/js"
	"time"

	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	rtc "github.com/datf/cotilla-protocol/pkg/cotillartc"
)

var (
	self        *cot.Identity
	node        *cot.Node
	pion        *rtc.PionTransport
	protocolCfg = cot.DefaultConfig()
	iceConfig   = rtc.STUNURLsToICEServers(rtc.DefaultSTUNURLs)

	jsOnMessage               js.Value
	jsOnMessageEdit           js.Value
	jsOnMessageDelete         js.Value
	jsOnAttachmentOffer       js.Value
	jsOnAttachmentProgress    js.Value
	jsOnAttachment            js.Value
	jsOnCallPresence          js.Value
	jsOnCallSignal            js.Value
	jsOnSFrameKeysUpdated     js.Value
	jsOnCallPeerClosed        js.Value
	jsOnDirectInvite          js.Value
	jsOnInviteResponse        js.Value
	jsOnPeerJoined            js.Value
	jsOnPeerLeft              js.Value
	jsOnPeerFailed            js.Value
	jsOnOpen                  js.Value
	jsOnDMMessage             js.Value
	jsOnDMMessageEdit         js.Value
	jsOnDMMessageDelete       js.Value
	jsOnMemberEvicted         js.Value
	jsOnEpochCommit           js.Value
	jsOnAnchorIntro           js.Value
	jsOnAnchorDeficit         js.Value
	jsOnAnchorSolicit         js.Value
	jsOnChannelDiscovered     js.Value
	jsOnChannelMembersChanged js.Value
	jsOnAppManifest           js.Value
	jsOnAppBundleReady        js.Value
	jsOnBinaryMessage         js.Value
	jsOnGroupProperties       js.Value
	jsOnUserProfile           js.Value
	jsOnAvatarReady           js.Value
	jsOnPairingRequest        js.Value
	jsOnPairingComplete       js.Value
	jsOnDeviceRevoked         js.Value
	jsOnAccountSyncUpdate     js.Value

	quitCh        = make(chan struct{})
	quitOnce      sync.Once
	quitTimerOnce sync.Once
	dmMu          sync.RWMutex
	dmSessions    = make(map[string]cot.RoomKey)
	dmInvitePeers = make(map[string]string)
)

// protocolJSON mirrors configurable protocol knobs accepted by cotilla.init(configJSON).
type protocolJSON struct {
	MaxPeers               int             `json:"maxPeers"`
	MinPrivateGroupPeers   int             `json:"minPrivateGroupPeers"`
	MinPublicGroupPeers    int             `json:"minPublicGroupPeers"`
	InitialBroadcastTTL    int             `json:"initialBroadcastTTL"`
	InitialBroadcastFanout int             `json:"initialBroadcastFanout"`
	PrivateGroupTTL        int             `json:"privateGroupTTL"`
	PublicGroupTTL         int             `json:"publicGroupTTL"`
	ShuffleIntervalMs      int64           `json:"shuffleIntervalMs"`
	BroadcastHopTimeoutMs  int64           `json:"broadcastHopTimeoutMs"`
	STUNServers            []string        `json:"stunServers"`
	ICEServers             []rtc.ICEServer `json:"iceServers"`
}

// initConfigJSON is the declarative JSON object accepted by cotilla.init(configJSON).
type initConfigJSON struct {
	Seed     string        `json:"seed"`
	Protocol *protocolJSON `json:"protocol"`
}

func applyProtocolConfig(p *protocolJSON) {
	cfg := cot.DefaultConfig()
	if p == nil {
		protocolCfg = cfg
		iceConfig = rtc.STUNURLsToICEServers(rtc.DefaultSTUNURLs)
		return
	}
	if p.MaxPeers > 0 {
		cfg.MaxPeers = p.MaxPeers
	}
	if p.MinPrivateGroupPeers > 0 {
		cfg.MinPrivateGroupPeers = p.MinPrivateGroupPeers
	}
	if p.MinPublicGroupPeers > 0 {
		cfg.MinPublicGroupPeers = p.MinPublicGroupPeers
	}
	if p.InitialBroadcastTTL > 0 {
		cfg.InitialBroadcastTTL = p.InitialBroadcastTTL
	}
	if p.InitialBroadcastFanout > 0 {
		cfg.InitialBroadcastFanout = p.InitialBroadcastFanout
	}
	if p.PrivateGroupTTL > 0 {
		cfg.PrivateGroupTTL = p.PrivateGroupTTL
	}
	if p.PublicGroupTTL > 0 {
		cfg.PublicGroupTTL = p.PublicGroupTTL
	}
	if p.ShuffleIntervalMs > 0 {
		cfg.ShuffleInterval = time.Duration(p.ShuffleIntervalMs) * time.Millisecond
	}
	if p.BroadcastHopTimeoutMs > 0 {
		cfg.BroadcastHopTimeout = time.Duration(p.BroadcastHopTimeoutMs) * time.Millisecond
	}
	protocolCfg = cfg
	switch {
	case p.ICEServers != nil:
		iceConfig = rtc.CloneICEServers(p.ICEServers)
	case p.STUNServers != nil:
		iceConfig = rtc.STUNURLsToICEServers(p.STUNServers)
	default:
		iceConfig = rtc.STUNURLsToICEServers(rtc.DefaultSTUNURLs)
	}
}

func newPromise(fn func() (any, error)) any {
	var handler js.Func
	handler = js.FuncOf(func(this js.Value, args []js.Value) any {
		resolve, reject := args[0], args[1]
		go func() {
			defer handler.Release()
			res, err := fn()
			if err != nil {
				reject.Invoke(err.Error())
			} else {
				resolve.Invoke(res)
			}
		}()
		return nil
	})
	return js.Global().Get("Promise").New(handler)
}

func result(v any) any {
	b, _ := json.Marshal(v)
	return string(b)
}

func errResult(e error) any {
	return result(map[string]string{"error": e.Error()})
}

func jsBytesToGo(v js.Value) ([]byte, error) {
	if v.IsUndefined() || v.IsNull() {
		return nil, errors.New("expected Uint8Array or ArrayBuffer")
	}
	if v.InstanceOf(js.Global().Get("ArrayBuffer")) {
		v = js.Global().Get("Uint8Array").New(v)
	} else if !v.InstanceOf(js.Global().Get("Uint8Array")) {
		return nil, errors.New("expected Uint8Array or ArrayBuffer (zero-copy binary boundary)")
	}
	byteLen := v.Get("byteLength").Int()
	if byteLen == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, byteLen)
	js.CopyBytesToGo(buf, v)
	return buf, nil
}

func bytesToJSUint8Array(data []byte) js.Value {
	u8 := js.Global().Get("Uint8Array").New(len(data))
	if len(data) > 0 {
		js.CopyBytesToJS(u8, data)
	}
	return u8
}

func uint64ToJSBytesBE(v uint64) js.Value {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	return bytesToJSUint8Array(buf[:])
}

func sframeKeyEntryToJS(e cot.SFrameKeyEntry) map[string]any {
	return map[string]any{
		"kidBE":     uint64ToJSBytesBE(e.KID),
		"epoch":     float64(e.Epoch),
		"leafIndex": e.LeafIndex,
		"address":   e.Address,
		"key":       bytesToJSUint8Array(e.Key[:]),
		"salt":      bytesToJSUint8Array(e.Salt[:]),
	}
}

func sframeBundleToJS(b *cot.SFrameKeyBundle) map[string]any {
	receivers := make([]any, 0, len(b.Receivers))
	for _, r := range b.Receivers {
		receivers = append(receivers, sframeKeyEntryToJS(r))
	}
	return map[string]any{
		"scopeID":   b.ScopeID,
		"epoch":     float64(b.Epoch),
		"leafIndex": b.LeafIndex,
		"sender":    sframeKeyEntryToJS(b.Sender),
		"receivers": receivers,
	}
}

func cleanupSession() {
	if node != nil {
		node.UnloadAccount()
		node.StopMeshSupervisor()
		_ = node.Leave()
		node = nil
	}
	if pion != nil {
		pion.Close()
		pion = nil
	}
	dmMu.Lock()
	for k, rk := range dmSessions {
		for i := range rk {
			rk[i] = 0
		}
		delete(dmSessions, k)
	}
	for k := range dmInvitePeers {
		delete(dmInvitePeers, k)
	}
	dmMu.Unlock()
}

func ensureTransport(stunURLs []string) {
	servers := iceConfig
	if len(stunURLs) > 0 {
		servers = rtc.STUNURLsToICEServers(stunURLs)
	}
	pion = rtc.New(self.Address(), nil, func(from string, data []byte) {
		if node != nil {
			node.HandleWire(from, data)
		}
	})
	pion.SetICEServers(servers)
	pion.OnOpen(func(addr string) {
		if node != nil {
			node.AddPeer(addr)
			if !node.IsGatewayPeer(addr) {
				_ = node.RequestCatchUp()
				go node.BroadcastPeerInfo()
			}
		}
		if jsOnOpen.Type() == js.TypeFunction {
			jsOnOpen.Invoke(addr)
		}
	})
	pion.OnClose(func(addr string) {
		if node != nil {
			node.RemovePeer(addr)
		}
		if jsOnPeerLeft.Type() == js.TypeFunction {
			jsOnPeerLeft.Invoke(addr)
		}
	})
	pion.OnStateChange(func(addr string, state string) {
		if state == "failed" && jsOnPeerFailed.Type() == js.TypeFunction {
			jsOnPeerFailed.Invoke(addr, state)
		}
	})
}

func handleDMRelayPayload(from string, payload []byte) {
	if node == nil {
		return
	}
	env, chat, ok := node.ProcessDMEnvelope(from, payload)
	if !ok || env == nil {
		return
	}
	switch chat.Type {
	case "", cot.ChatTypeMessage:
		if jsOnDMMessage.Type() == js.TypeFunction {
			jsOnDMMessage.Invoke(env.AuthorPubKey, env.RoomID, chat.Text, env.ID(), float64(env.Timestamp))
		}
	case cot.ChatTypeEdit:
		if jsOnDMMessageEdit.Type() == js.TypeFunction {
			jsOnDMMessageEdit.Invoke(env.AuthorPubKey, env.RoomID, chat.TargetMsgID, chat.Text, float64(env.Timestamp))
		}
	case cot.ChatTypeDelete:
		if jsOnDMMessageDelete.Type() == js.TypeFunction {
			jsOnDMMessageDelete.Invoke(env.AuthorPubKey, env.RoomID, chat.TargetMsgID, float64(env.Timestamp))
		}
	}
}

func buildNodeHooks() cot.Hooks {
	return cot.Hooks{
		OnMessage: func(env *cot.Envelope, plaintext []byte) {
			if jsOnMessage.Type() == js.TypeFunction {
				envJSON, _ := json.Marshal(env)
				jsOnMessage.Invoke(string(envJSON), string(plaintext))
			}
		},
		OnMessageEdit: func(env *cot.Envelope, targetMsgID, newText string) {
			if jsOnMessageEdit.Type() == js.TypeFunction {
				envJSON, _ := json.Marshal(env)
				jsOnMessageEdit.Invoke(string(envJSON), targetMsgID, newText)
			}
		},
		OnMessageDelete: func(env *cot.Envelope, targetMsgID string) {
			if jsOnMessageDelete.Type() == js.TypeFunction {
				envJSON, _ := json.Marshal(env)
				jsOnMessageDelete.Invoke(string(envJSON), targetMsgID)
			}
		},
		OnAttachmentOffer: func(meta *cot.AttachmentMeta) {
			if jsOnAttachmentOffer.Type() == js.TypeFunction {
				metaJSON, _ := json.Marshal(meta)
				jsOnAttachmentOffer.Invoke(string(metaJSON))
			}
		},
		OnAttachmentProgress: func(fileID string, receivedChunks, totalChunks int) {
			if jsOnAttachmentProgress.Type() == js.TypeFunction {
				jsOnAttachmentProgress.Invoke(fileID, receivedChunks, totalChunks)
			}
		},
		OnAttachment: func(meta *cot.AttachmentMeta, data []byte) {
			if jsOnAttachment.Type() == js.TypeFunction {
				metaJSON, _ := json.Marshal(meta)
				jsOnAttachment.Invoke(string(metaJSON))
			}
		},
		OnCallPresence: func(scopeID string, isDM bool, from string, payload *cot.CallPresencePayload) {
			if jsOnCallPresence.Type() == js.TypeFunction {
				payJSON, _ := json.Marshal(payload)
				jsOnCallPresence.Invoke(scopeID, isDM, from, string(payJSON))
			}
		},
		OnCallSignal: func(sig *cot.CallSignalPayload) {
			if jsOnCallSignal.Type() == js.TypeFunction {
				sigJSON, _ := json.Marshal(sig)
				jsOnCallSignal.Invoke(string(sigJSON))
			}
		},
		OnSFrameKeysUpdated: func(scopeID string, isDM bool, bundle *cot.SFrameKeyBundle) {
			if bundle == nil {
				return
			}
			if jsOnSFrameKeysUpdated.Type() == js.TypeFunction {
				jsOnSFrameKeysUpdated.Invoke(scopeID, isDM, js.ValueOf(sframeBundleToJS(bundle)))
			}
		},
		OnCallPeerClosed: func(scopeID, peerAddr string) {
			if jsOnCallPeerClosed.Type() == js.TypeFunction {
				jsOnCallPeerClosed.Invoke(scopeID, peerAddr)
			}
		},
		OnDirectInvite: func(invite *cot.DirectInvite, payload *cot.InvitePayload) {
			if payload != nil && invite != nil && payload.Type == "dm" && payload.RoomID != "" && invite.FromSignPub != "" {
				dmMu.Lock()
				dmInvitePeers[payload.RoomID] = invite.FromSignPub
				dmMu.Unlock()
			}
			if jsOnDirectInvite.Type() == js.TypeFunction {
				invJSON, _ := json.Marshal(invite)
				payJSON, _ := json.Marshal(payload)
				jsOnDirectInvite.Invoke(string(invJSON), string(payJSON))
			}
		},
		OnInviteResponse: func(res *cot.InviteResponse) {
			if jsOnInviteResponse.Type() == js.TypeFunction {
				resJSON, _ := json.Marshal(res)
				jsOnInviteResponse.Invoke(string(resJSON))
			}
		},
		OnPeerJoined: func(addr string) {
			if jsOnPeerJoined.Type() == js.TypeFunction {
				jsOnPeerJoined.Invoke(addr)
			}
		},
		OnPeerLeft: func(addr string) {
			if jsOnPeerLeft.Type() == js.TypeFunction {
				jsOnPeerLeft.Invoke(addr)
			}
		},
		OnMemberEvicted: func(evictedPeer, evictor, reason string, epochID int64) {
			if jsOnMemberEvicted.Type() == js.TypeFunction {
				jsOnMemberEvicted.Invoke(evictedPeer, evictor, reason, float64(epochID))
			}
		},
		OnEpochCommit: func(commit *cot.EpochCommit) {
			if jsOnEpochCommit.Type() == js.TypeFunction {
				commitJSON, _ := json.Marshal(commit)
				jsOnEpochCommit.Invoke(string(commitJSON))
			}
		},
		OnAnchorIntro: func(anchors []string, fallback bool) {
			if jsOnAnchorIntro.Type() == js.TypeFunction {
				anchorsJSON, _ := json.Marshal(anchors)
				jsOnAnchorIntro.Invoke(string(anchorsJSON), fallback)
			}
		},
		OnAnchorDeficit: func(currentAnchors, activePeers int) {
			if jsOnAnchorDeficit.Type() == js.TypeFunction {
				jsOnAnchorDeficit.Invoke(currentAnchors, activePeers)
			}
		},
		OnAnchorSolicit: func(needed int) {
			if jsOnAnchorSolicit.Type() == js.TypeFunction {
				jsOnAnchorSolicit.Invoke(needed)
			}
		},
		OnChannelDiscovered: func(channelID string, peer string) {
			if jsOnChannelDiscovered.Type() == js.TypeFunction {
				jsOnChannelDiscovered.Invoke(channelID, peer)
			}
		},
		OnChannelMembersChanged: func(roomID string) {
			if jsOnChannelMembersChanged.Type() == js.TypeFunction {
				jsOnChannelMembersChanged.Invoke(roomID)
			}
		},
		OnAppManifest: func(m *cot.AppManifest, from string) {
			if jsOnAppManifest.Type() == js.TypeFunction {
				b, _ := json.Marshal(m)
				jsOnAppManifest.Invoke(string(b), from)
			}
		},
		OnAppBundleReady: func(m *cot.AppManifest, data []byte) {
			if jsOnAppBundleReady.Type() == js.TypeFunction {
				mBytes, _ := json.Marshal(m)
				jsOnAppBundleReady.Invoke(string(mBytes), bytesToJSUint8Array(data))
			}
		},
		OnBinaryMessage: func(roomID, fromSessionPub, fromMasterPub string, payload []byte) {
			if jsOnBinaryMessage.Type() == js.TypeFunction {
				jsOnBinaryMessage.Invoke(roomID, fromSessionPub, fromMasterPub, bytesToJSUint8Array(payload))
			}
		},
		OnGroupProperties: func(roomID string, props *cot.GroupProperties) {
			if jsOnGroupProperties.Type() == js.TypeFunction {
				b, _ := json.Marshal(props)
				jsOnGroupProperties.Invoke(roomID, string(b))
			}
		},
		OnUserProfile: func(roomID string, profile *cot.UserProfile) {
			if jsOnUserProfile.Type() == js.TypeFunction {
				b, _ := json.Marshal(profile)
				jsOnUserProfile.Invoke(roomID, string(b))
			}
		},
		OnAvatarReady: func(avatarHash, mime string, data []byte) {
			if jsOnAvatarReady.Type() == js.TypeFunction {
				jsOnAvatarReady.Invoke(avatarHash, mime, bytesToJSUint8Array(data))
			}
		},
		OnPairingRequest: func(req *cot.PairingRequest, sasCode string) {
			if jsOnPairingRequest.Type() == js.TypeFunction {
				b, _ := json.Marshal(req)
				jsOnPairingRequest.Invoke(string(b), sasCode)
			}
		},
		OnPairingComplete: func(acct *cot.StoredAccount) {
			if jsOnPairingComplete.Type() == js.TypeFunction {
				b, _ := json.Marshal(acct)
				jsOnPairingComplete.Invoke(string(b))
			}
		},
		OnDeviceRevoked: func(roomID string, rev *cot.DeviceRevocation) {
			if jsOnDeviceRevoked.Type() == js.TypeFunction {
				b, _ := json.Marshal(rev)
				jsOnDeviceRevoked.Invoke(roomID, string(b))
			}
		},
		OnAccountSyncUpdate: func(acct *cot.StoredAccount, cmd *cot.AccountSyncCmd) {
			if jsOnAccountSyncUpdate.Type() == js.TypeFunction {
				ab, _ := json.Marshal(acct)
				cb, _ := json.Marshal(cmd)
				jsOnAccountSyncUpdate.Invoke(string(ab), string(cb))
			}
		},
		Log: func(msg string) {
			js.Global().Get("console").Call("debug", "[wasm-node]", msg)
		},
		OnRelayPayload: func(from, relayType string, payload []byte) {
			if relayType == "dm" {
				handleDMRelayPayload(from, payload)
			}
		},
	}
}

type rawICEServerJSON struct {
	URLs       json.RawMessage `json:"urls"`
	Username   string          `json:"username,omitempty"`
	Credential string          `json:"credential,omitempty"`
}

func parseICEServersJSON(raw string) ([]rtc.ICEServer, error) {
	var items []rawICEServerJSON
	if err := json.Unmarshal([]byte(raw), &items); err != nil {
		return nil, err
	}
	out := make([]rtc.ICEServer, 0, len(items))
	for _, it := range items {
		var urls []string
		if err := json.Unmarshal(it.URLs, &urls); err != nil {
			var single string
			if err2 := json.Unmarshal(it.URLs, &single); err2 != nil {
				return nil, err
			}
			urls = []string{single}
		}
		out = append(out, rtc.ICEServer{
			URLs:       urls,
			Username:   it.Username,
			Credential: it.Credential,
		})
	}
	return rtc.CloneICEServers(out), nil
}

func jsSetICEServers(this js.Value, args []js.Value) any {
	if len(args) < 1 {
		return errResult(errors.New("expected iceServers JSON"))
	}
	raw := ""
	switch args[0].Type() {
	case js.TypeString:
		raw = args[0].String()
	case js.TypeObject:
		raw = js.Global().Get("JSON").Call("stringify", args[0]).String()
	default:
		return errResult(errors.New("iceServers must be JSON string or array"))
	}
	servers, err := parseICEServersJSON(raw)
	if err != nil {
		return errResult(err)
	}
	iceConfig = servers
	if pion != nil {
		pion.SetICEServers(servers)
	}
	return result(map[string]any{"ok": true, "count": len(servers)})
}
