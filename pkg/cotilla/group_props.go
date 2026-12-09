package cotilla

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// GroupType distinguishes human-facing text chat groups from machine-to-machine binary groups.
type GroupType string

const (
	GroupTypeText   GroupType = "text"
	GroupTypeBinary GroupType = "binary"

	MaxGroupNameRunes = 80
	MaxGroupDescRunes = 512
)

// GroupProperties holds immutable group type and creator-editable metadata.
type GroupProperties struct {
	RoomID            string    `json:"room_id"`
	Type              GroupType `json:"type"`                  // Immutable after genesis ("text" | "binary")
	Name              string    `json:"name,omitempty"`        // Max 80 UTF-8 runes
	Description       string    `json:"description,omitempty"` // Max 512 UTF-8 runes
	CreatorMasterPub  string    `json:"creator_master_pub,omitempty"`
	CreatorSessionPub string    `json:"creator_session_pub,omitempty"`
	Revision          uint64    `json:"revision"`
	UpdatedAt         int64     `json:"updated_at"`
	SignerPub         string    `json:"signer_pub"`
	Signature         string    `json:"signature"` // Canonical tag: "cotilla-group-props-v1"
}

// Clone returns a shallow copy of GroupProperties.
func (gp *GroupProperties) Clone() *GroupProperties {
	if gp == nil {
		return nil
	}
	cp := *gp
	return &cp
}

// CanonicalGroupProperties returns canonical bytes for signing GroupProperties.
func CanonicalGroupProperties(gp *GroupProperties) []byte {
	return EncodeCanonical(
		"cotilla-group-props-v1",
		gp.RoomID, string(gp.Type), gp.Name, gp.Description,
		gp.CreatorMasterPub, gp.CreatorSessionPub,
		strconv.FormatUint(gp.Revision, 10),
		strconv.FormatInt(gp.UpdatedAt, 10),
		gp.SignerPub,
	)
}

// SignGroupProperties populates SignerPub and Signature using signer.
func SignGroupProperties(signer *Identity, gp *GroupProperties) error {
	if signer == nil || gp == nil {
		return errors.New("cotilla: nil signer or group properties")
	}
	if gp.Type != GroupTypeText && gp.Type != GroupTypeBinary {
		return fmt.Errorf("cotilla: invalid group type %q", gp.Type)
	}
	if utf8.RuneCountInString(gp.Name) > MaxGroupNameRunes {
		return fmt.Errorf("cotilla: group name exceeds %d runes", MaxGroupNameRunes)
	}
	if utf8.RuneCountInString(gp.Description) > MaxGroupDescRunes {
		return fmt.Errorf("cotilla: group description exceeds %d runes", MaxGroupDescRunes)
	}
	gp.SignerPub = signer.Address()
	gp.Signature = hex.EncodeToString(signer.Sign(CanonicalGroupProperties(gp)))
	return nil
}

// VerifyGroupProperties checks structural bounds and Ed25519 signature of GroupProperties.
func VerifyGroupProperties(gp *GroupProperties) error {
	if gp == nil || gp.RoomID == "" || gp.SignerPub == "" || gp.Signature == "" {
		return errors.New("cotilla: malformed group properties")
	}
	if gp.Type != GroupTypeText && gp.Type != GroupTypeBinary {
		return fmt.Errorf("cotilla: invalid group type %q", gp.Type)
	}
	if utf8.RuneCountInString(gp.Name) > MaxGroupNameRunes {
		return fmt.Errorf("cotilla: group name exceeds %d runes", MaxGroupNameRunes)
	}
	if utf8.RuneCountInString(gp.Description) > MaxGroupDescRunes {
		return fmt.Errorf("cotilla: group description exceeds %d runes", MaxGroupDescRunes)
	}
	if !Verify(gp.SignerPub, CanonicalGroupProperties(gp), gp.Signature) {
		return errors.New("cotilla: invalid group properties signature")
	}
	if gp.CreatorMasterPub != "" && gp.SignerPub != gp.CreatorMasterPub {
		return errors.New("cotilla: group properties must be signed by creator master key")
	}
	if gp.CreatorMasterPub == "" && gp.CreatorSessionPub != "" && gp.SignerPub != gp.CreatorSessionPub {
		return errors.New("cotilla: group properties must be signed by ephemeral creator")
	}
	return nil
}

// ValidateGroupPropertiesUpdate enforces immutable GroupType, strict revision monotonicity, and creator-only authority.
func ValidateGroupPropertiesUpdate(current, next *GroupProperties) error {
	if err := VerifyGroupProperties(next); err != nil {
		return err
	}
	if current == nil {
		return nil
	}
	if next.RoomID != current.RoomID {
		return errors.New("cotilla: group properties room_id mismatch")
	}
	if next.Type != current.Type {
		return errors.New("cotilla: group type is immutable after genesis")
	}
	if next.Revision <= current.Revision {
		return errors.New("cotilla: group properties revision must be strictly monotonic")
	}
	if current.CreatorMasterPub != "" {
		if next.CreatorMasterPub != current.CreatorMasterPub || next.SignerPub != current.CreatorMasterPub {
			return errors.New("cotilla: only the original creator master key may edit group properties")
		}
		return nil
	}
	// Ephemeral creator: must be signed by CreatorSessionPub (or promoted CreatorMasterPub already set on current).
	if current.CreatorSessionPub != "" && next.SignerPub != current.CreatorSessionPub {
		return errors.New("cotilla: only the original ephemeral creator may edit group properties")
	}
	return nil
}

// CreateChannelWithProps creates and initializes a channel with immutable GroupType and genesis GroupProperties.
func (n *Node) CreateChannelWithProps(roomID string, roomKey RoomKey, kind ChannelKind, groupType GroupType, name, description string) error {
	if roomID == "" {
		return errors.New("cotilla: channel ID cannot be empty")
	}
	if groupType == "" {
		groupType = GroupTypeText
	}
	if groupType != GroupTypeText && groupType != GroupTypeBinary {
		return fmt.Errorf("cotilla: invalid group type %q", groupType)
	}
	name = strings.TrimSpace(name)
	description = strings.TrimSpace(description)
	if utf8.RuneCountInString(name) > MaxGroupNameRunes {
		return fmt.Errorf("cotilla: group name exceeds %d runes", MaxGroupNameRunes)
	}
	if utf8.RuneCountInString(description) > MaxGroupDescRunes {
		return fmt.Errorf("cotilla: group description exceeds %d runes", MaxGroupDescRunes)
	}

	n.mu.Lock()
	ch := n.channels[roomID]
	if ch == nil {
		ch = n.newChannelStateLocked(roomID, roomKey, kind, groupType)
		n.channels[roomID] = ch
		n.channelsByHash[ch.ChannelHash] = ch
	} else {
		ch.Kind = kind
		if ch.groupProps == nil {
			ch.groupType = groupType
		}
	}

	gp := &GroupProperties{
		RoomID:            roomID,
		Type:              ch.groupType,
		Name:              name,
		Description:       description,
		CreatorSessionPub: ch.sessionID.Address(),
		Revision:          1,
		UpdatedAt:         time.Now().UnixMilli(),
	}
	signer := ch.sessionID
	if n.masterID != nil && n.masterID.ID != nil {
		gp.CreatorMasterPub = n.masterID.Address()
		signer = n.masterID.ID
	}
	if err := SignGroupProperties(signer, gp); err != nil {
		n.mu.Unlock()
		return err
	}
	ch.groupProps = gp
	ch.creatorPub = ch.sessionID.Address()
	ch.peerInviters[ch.sessionID.Address()] = ch.sessionID.Address()
	if n.masterID != nil {
		ch.admittedMasters[n.masterID.Address()] = 1
	}
	n.seedOwnProfileLocked(ch)
	n.mu.Unlock()

	if kind == ChannelPrivate {
		if err := n.InitChannelMLS(roomID); err != nil {
			return err
		}
	}
	if n.Hooks.OnGroupProperties != nil {
		n.Hooks.OnGroupProperties(roomID, gp.Clone())
	}
	n.startGroupDiscovery(ch)
	return nil
}

// UpdateGroupProperties publishes a creator-signed Name/Description update for channelID.
func (n *Node) UpdateGroupProperties(channelID, name, description string) (*GroupProperties, error) {
	name = strings.TrimSpace(name)
	description = strings.TrimSpace(description)
	if utf8.RuneCountInString(name) > MaxGroupNameRunes {
		return nil, fmt.Errorf("cotilla: group name exceeds %d runes", MaxGroupNameRunes)
	}
	if utf8.RuneCountInString(description) > MaxGroupDescRunes {
		return nil, fmt.Errorf("cotilla: group description exceeds %d runes", MaxGroupDescRunes)
	}

	n.mu.Lock()
	ch := n.channelLocked(channelID)
	if ch == nil {
		n.mu.Unlock()
		return nil, fmt.Errorf("cotilla: not joined to channel %s", channelID)
	}
	if n.isSelfEvictedLocked(ch) {
		n.mu.Unlock()
		return nil, errors.New("cotilla: evicted peer cannot update group properties")
	}

	cur := ch.groupProps
	nextRev := uint64(1)
	gType := ch.groupType
	if gType == "" {
		gType = GroupTypeText
	}
	var creatorMaster, creatorSession string
	if cur != nil {
		nextRev = cur.Revision + 1
		gType = cur.Type
		creatorMaster = cur.CreatorMasterPub
		creatorSession = cur.CreatorSessionPub
	} else {
		creatorSession = ch.creatorPub
		if creatorSession == "" {
			creatorSession = ch.sessionID.Address()
		}
		if n.masterID != nil {
			creatorMaster = n.masterID.Address()
		}
	}

	var signer *Identity
	if creatorMaster != "" {
		if n.masterID == nil || n.masterID.Address() != creatorMaster {
			n.mu.Unlock()
			return nil, errors.New("cotilla: only the original creator may edit group properties")
		}
		signer = n.masterID.ID
	} else {
		if creatorSession != ch.sessionID.Address() {
			n.mu.Unlock()
			return nil, errors.New("cotilla: only the original ephemeral creator may edit group properties")
		}
		signer = ch.sessionID
	}

	next := &GroupProperties{
		RoomID:            ch.RoomID,
		Type:              gType,
		Name:              name,
		Description:       description,
		CreatorMasterPub:  creatorMaster,
		CreatorSessionPub: creatorSession,
		Revision:          nextRev,
		UpdatedAt:         time.Now().UnixMilli(),
	}
	if err := SignGroupProperties(signer, next); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	if err := ValidateGroupPropertiesUpdate(cur, next); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	ch.groupProps = next
	n.mu.Unlock()

	_ = n.sendGroupPacket(ch, BroadcastAddr, PortGroupProps, next)
	if n.Hooks.OnGroupProperties != nil {
		n.Hooks.OnGroupProperties(ch.RoomID, next.Clone())
	}
	return next.Clone(), nil
}

// ChannelGroupProperties returns a copy of the channel's current GroupProperties (or nil).
func (n *Node) ChannelGroupProperties(channelID string) *GroupProperties {
	n.mu.RLock()
	defer n.mu.RUnlock()
	ch := n.channelLocked(channelID)
	if ch == nil || ch.groupProps == nil {
		return nil
	}
	return ch.groupProps.Clone()
}

func (n *Node) handleGroupProps(ch *ChannelState, gp *GroupProperties) {
	if ch == nil || gp == nil {
		return
	}
	n.mu.Lock()
	if gp.RoomID != ch.RoomID {
		n.mu.Unlock()
		return
	}
	if ch.evictedPeers[gp.SignerPub] > 0 || ch.evictedMasters[gp.SignerPub] > 0 {
		n.mu.Unlock()
		return
	}
	if err := ValidateGroupPropertiesUpdate(ch.groupProps, gp); err != nil {
		n.mu.Unlock()
		return
	}
	ch.groupProps = gp.Clone()
	ch.groupType = gp.Type
	n.mu.Unlock()

	if n.Hooks.OnGroupProperties != nil {
		n.Hooks.OnGroupProperties(ch.RoomID, gp.Clone())
	}
}
