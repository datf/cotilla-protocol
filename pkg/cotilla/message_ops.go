package cotilla

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	ChatTypeMessage = "chat"
	ChatTypeEdit    = "edit"
	ChatTypeDelete  = "delete"

	maxMessageLedgerEntries = 10000
	maxPendingMutations     = 64
	pendingMutationTTL      = 30 * time.Second
)

type messageRecord struct {
	AuthorPubKey string
	EpochID      int64
	Timestamp    int64
	LastEditedAt int64
	LastEditID   string
	Deleted      bool
}

type pendingMutation struct {
	Env        *Envelope
	Plain      []byte
	Payload    ChatPayload
	ReceivedAt time.Time
}

type appliedChatEvent struct {
	Type          string
	Env           *Envelope
	Plain         []byte
	TargetMsgID   string
	Text          string
	RemoveRingIDs []string
}

type messageLedger struct {
	records map[string]*messageRecord
	order   []string
	pending map[string][]pendingMutation
}

func newMessageLedger() *messageLedger {
	return &messageLedger{
		records: make(map[string]*messageRecord),
		order:   make([]string, 0, 128),
		pending: make(map[string][]pendingMutation),
	}
}

func parseChatPayload(plain []byte) ChatPayload {
	var chat ChatPayload
	if err := json.Unmarshal(plain, &chat); err != nil {
		return ChatPayload{Type: ChatTypeMessage, Text: string(plain)}
	}
	if chat.Type == "" {
		chat.Type = ChatTypeMessage
	}
	return chat
}

func (l *messageLedger) recordOriginal(env *Envelope) {
	id := env.ID()
	if _, exists := l.records[id]; exists {
		return
	}
	l.records[id] = &messageRecord{
		AuthorPubKey: env.AuthorPubKey,
		EpochID:      env.EpochID,
		Timestamp:    env.Timestamp,
	}
	l.order = append(l.order, id)
	for len(l.order) > maxMessageLedgerEntries {
		oldest := l.order[0]
		l.order = l.order[1:]
		delete(l.records, oldest)
	}
}

func (l *messageLedger) prunePending(now time.Time) int {
	total := 0
	for target, list := range l.pending {
		n := 0
		for _, pm := range list {
			if now.Sub(pm.ReceivedAt) <= pendingMutationTTL {
				list[n] = pm
				n++
			}
		}
		if n == 0 {
			delete(l.pending, target)
		} else {
			l.pending[target] = list[:n]
			total += n
		}
	}
	return total
}

func (l *messageLedger) bufferPending(env *Envelope, plain []byte, chat ChatPayload) {
	now := time.Now()
	if l.prunePending(now) >= maxPendingMutations {
		return
	}
	l.pending[chat.TargetMsgID] = append(l.pending[chat.TargetMsgID], pendingMutation{
		Env:        env,
		Plain:      plain,
		Payload:    chat,
		ReceivedAt: now,
	})
}

func (l *messageLedger) applyMutation(env *Envelope, plain []byte, chat ChatPayload, allowBuffer bool) *appliedChatEvent {
	if chat.TargetMsgID == "" {
		return nil
	}
	if chat.Type == ChatTypeEdit && strings.TrimSpace(chat.Text) == "" {
		return nil
	}
	rec, ok := l.records[chat.TargetMsgID]
	if !ok {
		if allowBuffer {
			l.bufferPending(env, plain, chat)
		}
		return nil
	}
	// Cryptographic author-match invariant: only the original Ed25519 author may edit or delete.
	if rec.AuthorPubKey != env.AuthorPubKey {
		return nil
	}
	if rec.Deleted {
		return nil
	}
	if chat.Type == ChatTypeEdit {
		envID := env.ID()
		if env.Timestamp < rec.LastEditedAt || (env.Timestamp == rec.LastEditedAt && envID <= rec.LastEditID) {
			return nil
		}
		var remove []string
		if rec.LastEditID != "" {
			remove = append(remove, rec.LastEditID)
		}
		rec.LastEditedAt = env.Timestamp
		rec.LastEditID = envID
		return &appliedChatEvent{
			Type:          ChatTypeEdit,
			Env:           env,
			Plain:         plain,
			TargetMsgID:   chat.TargetMsgID,
			Text:          chat.Text,
			RemoveRingIDs: remove,
		}
	}
	if chat.Type == ChatTypeDelete {
		remove := []string{chat.TargetMsgID}
		if rec.LastEditID != "" {
			remove = append(remove, rec.LastEditID)
		}
		rec.Deleted = true
		rec.LastEditID = ""
		return &appliedChatEvent{
			Type:          ChatTypeDelete,
			Env:           env,
			Plain:         plain,
			TargetMsgID:   chat.TargetMsgID,
			RemoveRingIDs: remove,
		}
	}
	return nil
}

func (l *messageLedger) applyChatEnvelope(env *Envelope, plain []byte, chat ChatPayload) []appliedChatEvent {
	switch chat.Type {
	case "", ChatTypeMessage:
		l.recordOriginal(env)
		events := []appliedChatEvent{{
			Type:  ChatTypeMessage,
			Env:   env,
			Plain: plain,
			Text:  chat.Text,
		}}
		if pending, ok := l.pending[env.ID()]; ok {
			delete(l.pending, env.ID())
			now := time.Now()
			for _, pm := range pending {
				if now.Sub(pm.ReceivedAt) > pendingMutationTTL {
					continue
				}
				if ev := l.applyMutation(pm.Env, pm.Plain, pm.Payload, false); ev != nil {
					events = append(events, *ev)
				}
			}
		}
		return events
	case ChatTypeEdit, ChatTypeDelete:
		if ev := l.applyMutation(env, plain, chat, true); ev != nil {
			return []appliedChatEvent{*ev}
		}
		return nil
	default:
		return nil
	}
}

func applyEventsToRingBufferLocked(ch *ChannelState, events []appliedChatEvent) {
	for _, ev := range events {
		for _, rid := range ev.RemoveRingIDs {
			ch.RingBuffer.Remove(rid)
		}
		ch.RingBuffer.Push(ev.Env)
		recordSeenEnvelopeLocked(ch, ev.Env.ID())
	}
}

func (n *Node) dispatchChatEvents(events []appliedChatEvent) {
	for _, ev := range events {
		switch ev.Type {
		case ChatTypeMessage:
			if n.Hooks.OnMessage != nil {
				n.Hooks.OnMessage(ev.Env, ev.Plain)
			}
		case ChatTypeEdit:
			if n.Hooks.OnMessageEdit != nil {
				n.Hooks.OnMessageEdit(ev.Env, ev.TargetMsgID, ev.Text)
			}
		case ChatTypeDelete:
			if n.Hooks.OnMessageDelete != nil {
				n.Hooks.OnMessageDelete(ev.Env, ev.TargetMsgID)
			}
		}
	}
}

// EditMessage edits a previously sent message in the primary room.
func (n *Node) EditMessage(targetMsgID, newText string) (*Envelope, error) {
	return n.EditChannelMessage(n.RoomID, targetMsgID, newText)
}

// EditChannelMessage verifies local authorship, signs/encrypts an edit envelope,
// updates the local ledger and RingBuffer, and broadcasts it to channelID.
func (n *Node) EditChannelMessage(channelID, targetMsgID, newText string) (*Envelope, error) {
	if targetMsgID == "" {
		return nil, errors.New("cotilla: target message ID is required")
	}
	if strings.TrimSpace(newText) == "" {
		return nil, errors.New("cotilla: edited message text cannot be empty")
	}
	n.mu.RLock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.RUnlock()
		return nil, fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	if n.isSelfEvictedLocked(ch) {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: evicted peer cannot edit messages")
	}
	sess := ch.sessionIdentity(n.ID)
	rec, ok := ch.ledger.records[targetMsgID]
	if !ok {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: target message not found")
	}
	if rec.AuthorPubKey != sess.Address() {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: cannot edit another peer's message")
	}
	if rec.Deleted {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: cannot edit a deleted message")
	}
	key, epoch := ch.activeKeyAndEpoch()
	roomID := ch.RoomID
	n.mu.RUnlock()

	chat := ChatPayload{Type: ChatTypeEdit, TargetMsgID: targetMsgID, Text: newText}
	plain, err := json.Marshal(chat)
	if err != nil {
		return nil, err
	}
	env, err := NewEnvelopeWithEpoch(sess, roomID, key, epoch, plain)
	if err != nil {
		return nil, err
	}

	n.mu.Lock()
	if cur := n.channelLocked(roomID); cur != nil {
		events := cur.ledger.applyChatEnvelope(env, plain, chat)
		applyEventsToRingBufferLocked(cur, events)
	}
	n.mu.Unlock()

	_ = n.sendGroupPacket(ch, BroadcastAddr, PortChat, env)
	return env, nil
}

// DeleteMessage tombstones a previously sent message in the primary room.
func (n *Node) DeleteMessage(targetMsgID string) (*Envelope, error) {
	return n.DeleteChannelMessage(n.RoomID, targetMsgID)
}

// DeleteChannelMessage verifies local authorship, signs/encrypts a delete tombstone,
// purges the original ciphertext from RingBuffer, and broadcasts the tombstone to channelID.
func (n *Node) DeleteChannelMessage(channelID, targetMsgID string) (*Envelope, error) {
	if targetMsgID == "" {
		return nil, errors.New("cotilla: target message ID is required")
	}
	n.mu.RLock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.RUnlock()
		return nil, fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	if n.isSelfEvictedLocked(ch) {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: evicted peer cannot delete messages")
	}
	sess := ch.sessionIdentity(n.ID)
	rec, ok := ch.ledger.records[targetMsgID]
	if !ok {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: target message not found")
	}
	if rec.AuthorPubKey != sess.Address() {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: cannot delete another peer's message")
	}
	if rec.Deleted {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: message already deleted")
	}
	key, epoch := ch.activeKeyAndEpoch()
	roomID := ch.RoomID
	n.mu.RUnlock()

	chat := ChatPayload{Type: ChatTypeDelete, TargetMsgID: targetMsgID}
	plain, err := json.Marshal(chat)
	if err != nil {
		return nil, err
	}
	env, err := NewEnvelopeWithEpoch(sess, roomID, key, epoch, plain)
	if err != nil {
		return nil, err
	}

	n.mu.Lock()
	if cur := n.channelLocked(roomID); cur != nil {
		events := cur.ledger.applyChatEnvelope(env, plain, chat)
		applyEventsToRingBufferLocked(cur, events)
	}
	n.mu.Unlock()

	_ = n.sendGroupPacket(ch, BroadcastAddr, PortChat, env)
	return env, nil
}

// SendDMMessage encrypts, signs, records in the DM ledger, and relays a 1:1 DM message.
func (n *Node) SendDMMessage(peerAddr, roomID, text string) (*Envelope, error) {
	n.mu.RLock()
	dm := n.dmScopes[roomID]
	if dm == nil || !n.isAuthorizedDMPeerLocked(dm, peerAddr) {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: DM scope not registered")
	}
	key := dm.RoomKey
	targets := n.dmTargetTransportsLocked(dm, peerAddr)
	n.mu.RUnlock()

	chat := ChatPayload{Type: ChatTypeMessage, Text: text}
	plain, err := json.Marshal(chat)
	if err != nil {
		return nil, err
	}
	env, err := NewEnvelope(n.ID, roomID, key, plain)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	var lastErr error
	sent := false
	for _, tgt := range targets {
		if err := n.SendViaRelay(tgt, "dm", raw); err == nil {
			sent = true
		} else {
			lastErr = err
		}
	}
	if !sent && lastErr != nil {
		return nil, lastErr
	}

	n.mu.Lock()
	if cur := n.dmScopes[roomID]; cur != nil && cur.ledger != nil {
		cur.ledger.recordOriginal(env)
	}
	n.mu.Unlock()
	return env, nil
}

// EditDMMessage validates authorship in dmScope, signs/encrypts an edit envelope, and relays it.
func (n *Node) EditDMMessage(peerAddr, roomID, targetMsgID, newText string) (*Envelope, error) {
	if targetMsgID == "" || strings.TrimSpace(newText) == "" {
		return nil, errors.New("cotilla: target message ID and non-empty text required")
	}
	n.mu.RLock()
	dm := n.dmScopes[roomID]
	if dm == nil || !n.isAuthorizedDMPeerLocked(dm, peerAddr) || dm.ledger == nil {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: DM scope not registered")
	}
	rec, ok := dm.ledger.records[targetMsgID]
	if !ok {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: DM target message not found")
	}
	if rec.AuthorPubKey != n.Address() {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: cannot edit peer's DM message")
	}
	if rec.Deleted {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: cannot edit deleted DM message")
	}
	key := dm.RoomKey
	n.mu.RUnlock()

	chat := ChatPayload{Type: ChatTypeEdit, TargetMsgID: targetMsgID, Text: newText}
	plain, err := json.Marshal(chat)
	if err != nil {
		return nil, err
	}
	env, err := NewEnvelope(n.ID, roomID, key, plain)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	if err := n.SendViaRelay(peerAddr, "dm", raw); err != nil {
		return nil, err
	}

	n.mu.Lock()
	if cur := n.dmScopes[roomID]; cur != nil && cur.ledger != nil {
		cur.ledger.applyChatEnvelope(env, plain, chat)
	}
	n.mu.Unlock()
	return env, nil
}

// DeleteDMMessage validates authorship in dmScope, tombstones the message, and relays the delete envelope.
func (n *Node) DeleteDMMessage(peerAddr, roomID, targetMsgID string) (*Envelope, error) {
	if targetMsgID == "" {
		return nil, errors.New("cotilla: target message ID required")
	}
	n.mu.RLock()
	dm := n.dmScopes[roomID]
	if dm == nil || !n.isAuthorizedDMPeerLocked(dm, peerAddr) || dm.ledger == nil {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: DM scope not registered")
	}
	rec, ok := dm.ledger.records[targetMsgID]
	if !ok {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: DM target message not found")
	}
	if rec.AuthorPubKey != n.Address() {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: cannot delete peer's DM message")
	}
	if rec.Deleted {
		n.mu.RUnlock()
		return nil, errors.New("cotilla: DM message already deleted")
	}
	key := dm.RoomKey
	n.mu.RUnlock()

	chat := ChatPayload{Type: ChatTypeDelete, TargetMsgID: targetMsgID}
	plain, err := json.Marshal(chat)
	if err != nil {
		return nil, err
	}
	env, err := NewEnvelope(n.ID, roomID, key, plain)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	if err := n.SendViaRelay(peerAddr, "dm", raw); err != nil {
		return nil, err
	}

	n.mu.Lock()
	if cur := n.dmScopes[roomID]; cur != nil && cur.ledger != nil {
		cur.ledger.applyChatEnvelope(env, plain, chat)
	}
	n.mu.Unlock()
	return env, nil
}

// ProcessDMEnvelope verifies, decrypts, and author-checks an inbound 1:1 DM envelope
// against the registered dmScope ledger.
func (n *Node) ProcessDMEnvelope(from string, payload []byte) (*Envelope, ChatPayload, bool) {
	var env Envelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return nil, ChatPayload{}, false
	}
	n.mu.RLock()
	dm := n.dmScopes[env.RoomID]
	if dm == nil || !n.isAuthorizedDMPeerLocked(dm, from) {
		n.mu.RUnlock()
		return nil, ChatPayload{}, false
	}
	roomID := dm.RoomID
	key := dm.RoomKey
	n.mu.RUnlock()

	if err := env.Verify(roomID, n.Cfg.ReplayWindow); err != nil {
		return nil, ChatPayload{}, false
	}
	plain, err := env.Decrypt(key)
	if err != nil {
		return nil, ChatPayload{}, false
	}
	chat := parseChatPayload(plain)

	n.mu.Lock()
	cur := n.dmScopes[roomID]
	if cur == nil || !n.isAuthorizedDMPeerLocked(cur, from) {
		n.mu.Unlock()
		return nil, ChatPayload{}, false
	}
	if cur.ledger == nil {
		cur.ledger = newMessageLedger()
	}
	events := cur.ledger.applyChatEnvelope(&env, plain, chat)
	n.mu.Unlock()

	if len(events) == 0 {
		return nil, ChatPayload{}, false
	}
	return &env, chat, true
}
