package cotilla

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"
)

const maxBinaryRingEntries = 200

// BinaryMessageFrame carries a signed raw binary payload inside an MLS-encrypted type:"binary" group.
type BinaryMessageFrame struct {
	RoomID    string `json:"room_id"`
	AuthorPub string `json:"author_pub"` // ch.sessionID.Address()
	EpochID   int64  `json:"epoch_id"`
	Timestamp int64  `json:"timestamp"`
	MsgID     string `json:"msg_id"`
	Data      []byte `json:"data"`
	Signature string `json:"signature"` // Tag: "cotilla-binary-msg-v1"
}

// CanonicalBinaryMessage returns canonical bytes for signing a BinaryMessageFrame.
func CanonicalBinaryMessage(f *BinaryMessageFrame) []byte {
	sum := sha256.Sum256(f.Data)
	return EncodeCanonical(
		"cotilla-binary-msg-v1",
		f.RoomID, f.AuthorPub,
		strconv.FormatInt(f.EpochID, 10),
		strconv.FormatInt(f.Timestamp, 10),
		f.MsgID,
		hex.EncodeToString(sum[:]),
	)
}

// Verify checks the signature and room binding of a BinaryMessageFrame.
func (f *BinaryMessageFrame) Verify(expectedRoomID string, maxSkew time.Duration) error {
	if f == nil || f.RoomID == "" || f.AuthorPub == "" || f.MsgID == "" || f.Signature == "" {
		return errors.New("cotilla: malformed binary message frame")
	}
	if expectedRoomID != "" && f.RoomID != expectedRoomID {
		return errors.New("cotilla: binary message room_id mismatch")
	}
	if !withinWindow(f.Timestamp, maxSkew) {
		return errors.New("cotilla: binary message outside replay window")
	}
	if !Verify(f.AuthorPub, CanonicalBinaryMessage(f), f.Signature) {
		return errors.New("cotilla: invalid binary message signature")
	}
	return nil
}

// SendBinaryMessage signs and broadcasts a raw binary payload on a type:"binary" channel.
func (n *Node) SendBinaryMessage(roomID string, data []byte) (*BinaryMessageFrame, error) {
	n.mu.Lock()
	ch := n.channelLocked(roomID)
	if ch == nil {
		n.mu.Unlock()
		return nil, fmt.Errorf("cotilla: not joined to channel %s", roomID)
	}
	if ch.groupType != GroupTypeBinary {
		n.mu.Unlock()
		return nil, errors.New("cotilla: SendBinaryMessage is only allowed on type:\"binary\" channels")
	}
	if n.isSelfEvictedLocked(ch) {
		n.mu.Unlock()
		return nil, errors.New("cotilla: evicted peer cannot send binary messages")
	}
	sess := ch.sessionIdentity(n.ID)
	_, epoch := ch.activeKeyAndEpoch()
	cp := make([]byte, len(data))
	copy(cp, data)
	frame := &BinaryMessageFrame{
		RoomID:    ch.RoomID,
		AuthorPub: sess.Address(),
		EpochID:   epoch,
		Timestamp: time.Now().UnixMilli(),
		MsgID:     RandomID(),
		Data:      cp,
	}
	frame.Signature = hex.EncodeToString(sess.Sign(CanonicalBinaryMessage(frame)))
	recordBinaryFrameLocked(ch, frame)
	n.mu.Unlock()

	_ = n.sendGroupPacket(ch, BroadcastAddr, PortBinaryMsg, frame)
	return frame, nil
}

func recordBinaryFrameLocked(ch *ChannelState, frame *BinaryMessageFrame) bool {
	if ch.seenBinary == nil {
		ch.seenBinary = make(map[string]struct{})
	}
	if _, exists := ch.seenBinary[frame.MsgID]; exists {
		return false
	}
	ch.seenBinary[frame.MsgID] = struct{}{}
	ch.binaryFrames = append(ch.binaryFrames, frame)
	if len(ch.binaryFrames) > maxBinaryRingEntries {
		evicted := ch.binaryFrames[0]
		copy(ch.binaryFrames, ch.binaryFrames[1:])
		ch.binaryFrames[len(ch.binaryFrames)-1] = nil
		ch.binaryFrames = ch.binaryFrames[:maxBinaryRingEntries]
		if evicted != nil {
			delete(ch.seenBinary, evicted.MsgID)
		}
	}
	return true
}

func (n *Node) handleBinaryMsg(ch *ChannelState, frame *BinaryMessageFrame, maxSkew time.Duration) {
	if ch == nil || frame == nil {
		return
	}
	n.mu.RLock()
	isBinary := ch.groupType == GroupTypeBinary
	n.mu.RUnlock()
	if !isBinary {
		return
	}
	if err := frame.Verify(ch.RoomID, maxSkew); err != nil {
		return
	}

	n.mu.Lock()
	if ch.evictedPeers[frame.AuthorPub] > 0 && frame.EpochID >= ch.evictedPeers[frame.AuthorPub] {
		n.mu.Unlock()
		return
	}
	fromMaster := ch.sessionToMaster[frame.AuthorPub]
	if fromMaster != "" && ch.evictedMasters[fromMaster] > 0 && frame.EpochID >= ch.evictedMasters[fromMaster] {
		n.mu.Unlock()
		return
	}
	if !recordBinaryFrameLocked(ch, frame) {
		n.mu.Unlock()
		return
	}
	syncCtrl := n.accountSync
	n.mu.Unlock()

	if syncCtrl != nil && syncCtrl.SyncRoomID() == ch.RoomID {
		syncCtrl.HandleBinaryMessage(ch.RoomID, frame.AuthorPub, fromMaster, frame.Data)
	}
	if n.Hooks.OnBinaryMessage != nil {
		payload := make([]byte, len(frame.Data))
		copy(payload, frame.Data)
		n.Hooks.OnBinaryMessage(ch.RoomID, frame.AuthorPub, fromMaster, payload)
	}
}
