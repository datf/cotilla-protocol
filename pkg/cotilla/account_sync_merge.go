package cotilla

import (
	"crypto/sha256"
	"encoding/hex"
	"time"
)

func (c *AccountSyncController) mergeProfileLocked(p *UserProfile, avatarBytes []byte) bool {
	if p == nil || c.account == nil {
		return false
	}
	if p.MasterPub != c.account.MasterPub || VerifyUserProfile(p) != nil {
		return false
	}
	if cur := c.account.Profile; cur != nil {
		if p.UpdatedAt < cur.UpdatedAt || (p.UpdatedAt == cur.UpdatedAt && p.Signature <= cur.Signature) {
			return false
		}
	}
	c.account.Profile = p.Clone()
	if len(avatarBytes) > 0 && len(avatarBytes) <= MaxAvatarBytes && p.AvatarHash != "" {
		sum := sha256.Sum256(avatarBytes)
		if hex.EncodeToString(sum[:]) == p.AvatarHash {
			c.account.AvatarBytes = append([]byte(nil), avatarBytes...)
			c.node.avatars.Put(p.AvatarHash, p.AvatarMIME, avatarBytes)
		}
	} else if p.AvatarHash == "" {
		c.account.AvatarBytes = nil
	}
	return true
}

func (c *AccountSyncController) mergeRoomLocked(rec SavedRoomRecord) {
	if rec.RoomID == "" || c.account == nil {
		return
	}
	cur, exists := c.account.SavedRooms[rec.RoomID]
	if !exists {
		c.account.SavedRooms[rec.RoomID] = rec
		return
	}
	if rec.JoinedAt > cur.JoinedAt {
		cur.JoinedAt = rec.JoinedAt
		if rec.BootstrapKey != "" {
			cur.BootstrapKey = rec.BootstrapKey
		}
	}
	if rec.RemovedAt > cur.RemovedAt {
		cur.RemovedAt = rec.RemovedAt
	}
	if rec.GroupProps != nil && (cur.GroupProps == nil || rec.GroupProps.Revision > cur.GroupProps.Revision) {
		cur.GroupProps = rec.GroupProps.Clone()
	}
	c.account.SavedRooms[rec.RoomID] = cur
}

func (c *AccountSyncController) mergeDMLocked(rec SavedDMRecord) {
	if rec.ScopeID == "" || c.account == nil {
		return
	}
	cur, exists := c.account.SavedDMs[rec.ScopeID]
	if !exists {
		c.account.SavedDMs[rec.ScopeID] = rec
		return
	}
	if rec.JoinedAt > cur.JoinedAt {
		cur.JoinedAt = rec.JoinedAt
		if rec.RoomKey != "" {
			cur.RoomKey = rec.RoomKey
		}
		if rec.PeerMasterPub != "" {
			cur.PeerMasterPub = rec.PeerMasterPub
		}
		if rec.Title != "" {
			cur.Title = rec.Title
		}
	}
	if rec.RemovedAt > cur.RemovedAt {
		cur.RemovedAt = rec.RemovedAt
	}
	c.account.SavedDMs[rec.ScopeID] = cur
}

func (c *AccountSyncController) mergeDeviceLocked(dev KnownDeviceRecord) {
	if dev.DeviceSignPub == "" || c.account == nil {
		return
	}
	if c.account.RevokedDevices[dev.DeviceSignPub] != nil {
		return
	}
	if dev.Cert != nil && (VerifyDeviceCert(dev.Cert) != nil || dev.Cert.MasterSignPub != c.account.MasterPub) {
		return
	}
	c.account.KnownDevices[dev.DeviceSignPub] = dev
}

func (c *AccountSyncController) mergeRevocationsLocked(revs []*DeviceRevocation) {
	if c.account == nil {
		return
	}
	for _, r := range revs {
		if r == nil || r.MasterSignPub != c.account.MasterPub || VerifyDeviceRevocation(r) != nil {
			continue
		}
		c.account.RevokedDevices[r.DeviceSignPub] = r
		delete(c.account.KnownDevices, r.DeviceSignPub)
	}
}

func (c *AccountSyncController) pruneOldTombstonesLocked() {
	if c.account == nil {
		return
	}
	cutoff := time.Now().Add(-tombstoneRetention).UnixMilli()
	for id, r := range c.account.SavedRooms {
		if r.RemovedAt >= r.JoinedAt && r.RemovedAt > 0 && r.RemovedAt < cutoff {
			delete(c.account.SavedRooms, id)
		}
	}
	for id, d := range c.account.SavedDMs {
		if d.RemovedAt >= d.JoinedAt && d.RemovedAt > 0 && d.RemovedAt < cutoff {
			delete(c.account.SavedDMs, id)
		}
	}
}
