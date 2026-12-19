//go:build js && wasm

package main

import (
	"context"
	"encoding/json"
	"errors"
	"syscall/js"
	"time"

	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
)

func ensureActiveNode() error {
	if node != nil {
		return nil
	}
	if self == nil {
		id, err := cot.NewIdentity()
		if err != nil {
			return err
		}
		self = id
	}
	ensureTransport(nil)
	node = cot.NewNode(self, "", cot.RoomKey{}, protocolCfg, pion, buildNodeHooks())
	node.StartMeshSupervisor(context.Background(), 2*time.Second)
	return nil
}

func jsGenerateMasterAccount(this js.Value, args []js.Value) any {
	label := "Web Browser"
	if len(args) >= 1 && args[0].Type() == js.TypeString && args[0].String() != "" {
		label = args[0].String()
	}
	mnemonic, acct, err := cot.GenerateStoredAccount(label)
	if err != nil {
		return errResult(err)
	}
	acctRaw, _ := json.Marshal(acct)
	return result(map[string]any{
		"mnemonic":    mnemonic,
		"masterPub":   acct.MasterPub,
		"fingerprint": cot.MasterFingerprint(acct.MasterPub),
		"accountJson": string(acctRaw),
	})
}

func jsRestoreMasterAccount(this js.Value, args []js.Value) any {
	if len(args) < 1 {
		return errResult(errors.New("restoreMasterAccount requires mnemonic"))
	}
	mnemonic := args[0].String()
	label := "Web Browser"
	if len(args) >= 2 && args[1].Type() == js.TypeString && args[1].String() != "" {
		label = args[1].String()
	}
	acct, err := cot.RestoreStoredAccountFromMnemonic(mnemonic, label)
	if err != nil {
		return errResult(err)
	}
	acctRaw, _ := json.Marshal(acct)
	return result(map[string]any{
		"masterPub":   acct.MasterPub,
		"fingerprint": cot.MasterFingerprint(acct.MasterPub),
		"accountJson": string(acctRaw),
	})
}

func jsExportAccountBackup(this js.Value, args []js.Value) any {
	if len(args) < 2 {
		return errResult(errors.New("exportAccountBackup requires accountJson and passphrase"))
	}
	blob, err := cot.EncryptAccountBackup([]byte(args[0].String()), args[1].String())
	if err != nil {
		return errResult(err)
	}
	return bytesToJSUint8Array(blob)
}

func jsImportAccountBackup(this js.Value, args []js.Value) any {
	if len(args) < 2 {
		return errResult(errors.New("importAccountBackup requires blobUint8Array and passphrase"))
	}
	blob, err := jsBytesToGo(args[0])
	if err != nil {
		return errResult(err)
	}
	plain, err := cot.DecryptAccountBackup(blob, args[1].String())
	if err != nil {
		return errResult(err)
	}
	return result(map[string]string{"accountJson": string(plain)})
}

func jsLoadAccount(this js.Value, args []js.Value) any {
	if len(args) < 1 {
		return errResult(errors.New("loadAccount requires accountJson"))
	}
	if err := ensureActiveNode(); err != nil {
		return errResult(err)
	}
	var acct cot.StoredAccount
	if err := json.Unmarshal([]byte(args[0].String()), &acct); err != nil {
		return errResult(err)
	}
	if err := node.LoadAccount(&acct); err != nil {
		return errResult(err)
	}
	return result(map[string]any{
		"status":      "ok",
		"masterPub":   acct.MasterPub,
		"fingerprint": cot.MasterFingerprint(acct.MasterPub),
		"syncRoomID":  acct.SyncRoomID,
	})
}

func jsUnloadAccount(this js.Value, args []js.Value) any {
	if node != nil {
		node.UnloadAccount()
	}
	return result(map[string]string{"status": "ok"})
}

func jsClaimCurrentSession(this js.Value, args []js.Value) any {
	if err := ensureActiveNode(); err != nil {
		return errResult(err)
	}
	label := "Web Browser"
	if len(args) >= 1 && args[0].Type() == js.TypeString && args[0].String() != "" {
		label = args[0].String()
	}
	displayName := ""
	if len(args) >= 2 && args[1].Type() == js.TypeString {
		displayName = args[1].String()
	}
	mnemonic, acct, err := node.ClaimCurrentSession(label, displayName)
	if err != nil {
		return errResult(err)
	}
	acctRaw, _ := json.Marshal(acct)
	return result(map[string]any{
		"mnemonic":    mnemonic,
		"masterPub":   acct.MasterPub,
		"fingerprint": cot.MasterFingerprint(acct.MasterPub),
		"accountJson": string(acctRaw),
	})
}

func jsCreatePairingInvite(this js.Value, args []js.Value) any {
	if node == nil {
		return errResult(errors.New("node not initialized"))
	}
	inv, uri, err := node.CreatePairingInvite()
	if err != nil {
		return errResult(err)
	}
	return result(map[string]any{
		"uri":       uri,
		"qrPayload": uri,
		"expiresAt": inv.ExpiresAt,
		"token":     inv.Token,
	})
}

func jsJoinWithPairingInvite(this js.Value, args []js.Value) any {
	if len(args) < 1 {
		return errResult(errors.New("joinWithPairingInvite requires uriOrPayload"))
	}
	if err := ensureActiveNode(); err != nil {
		return errResult(err)
	}
	label := "Web Browser"
	if len(args) >= 2 && args[1].Type() == js.TypeString && args[1].String() != "" {
		label = args[1].String()
	}
	sas, masterPub, expiresAt, err := node.JoinWithPairingInvite(args[0].String(), label)
	if err != nil {
		return errResult(err)
	}
	return result(map[string]any{
		"sasCode":   sas,
		"masterPub": masterPub,
		"expiresAt": expiresAt,
	})
}

func jsApprovePairingRequest(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return errResult(errors.New("approvePairingRequest requires token"))
	}
	if err := node.ApprovePairingRequest(args[0].String()); err != nil {
		return errResult(err)
	}
	return result(map[string]string{"status": "approved"})
}

func jsRejectPairingRequest(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return errResult(errors.New("rejectPairingRequest requires token"))
	}
	if err := node.RejectPairingRequest(args[0].String()); err != nil {
		return errResult(err)
	}
	return result(map[string]string{"status": "rejected"})
}

func jsRevokeDevice(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return errResult(errors.New("revokeDevice requires deviceSignPub"))
	}
	reason := ""
	if len(args) >= 2 && args[1].Type() == js.TypeString {
		reason = args[1].String()
	}
	rev, err := node.RevokeDevice(args[0].String(), reason)
	if err != nil {
		return errResult(err)
	}
	return result(rev)
}

func jsSetUserProfile(this js.Value, args []js.Value) any {
	if err := ensureActiveNode(); err != nil {
		return errResult(err)
	}
	name := ""
	status := ""
	if len(args) >= 1 && args[0].Type() == js.TypeString {
		name = args[0].String()
	}
	if len(args) >= 2 && args[1].Type() == js.TypeString {
		status = args[1].String()
	}
	prof, err := node.SetUserProfile(name, status)
	if err != nil {
		return errResult(err)
	}
	return result(prof)
}

func jsSetUserAvatar(this js.Value, args []js.Value) any {
	if err := ensureActiveNode(); err != nil {
		return errResult(err)
	}
	if len(args) < 2 {
		return errResult(errors.New("setUserAvatar requires mime and Uint8Array"))
	}
	mime := args[0].String()
	var data []byte
	if !args[1].IsNull() && !args[1].IsUndefined() {
		var err error
		data, err = jsBytesToGo(args[1])
		if err != nil {
			return errResult(err)
		}
	}
	prof, err := node.SetUserAvatar(mime, data)
	if err != nil {
		return errResult(err)
	}
	return result(prof)
}

func jsRequestAvatar(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 2 {
		return errResult(errors.New("requestAvatar requires roomID and avatarHash"))
	}
	if err := node.RequestAvatar(args[0].String(), args[1].String()); err != nil {
		return errResult(err)
	}
	return result(map[string]string{"status": "requested"})
}

func jsGetAvatar(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return js.Null()
	}
	mime, data, ok := node.GetAvatar(args[0].String())
	if !ok {
		return js.Null()
	}
	obj := js.Global().Get("Object").New()
	obj.Set("mime", mime)
	obj.Set("data", bytesToJSUint8Array(data))
	return obj
}

func jsCreateRoomWithProps(this js.Value, args []js.Value) any {
	if err := ensureActiveNode(); err != nil {
		return errResult(err)
	}
	if len(args) < 5 {
		return errResult(errors.New("createRoomWithProps requires roomID, roomKey, groupType, name, desc"))
	}
	roomID := args[0].String()
	key, err := cot.ParseRoomKey(args[1].String())
	if err != nil {
		return errResult(err)
	}
	gType := cot.GroupType(args[2].String())
	name := args[3].String()
	desc := args[4].String()
	if gType == "" || gType == cot.GroupTypeText {
		if _, err := node.AttachPrimaryChannel(roomID, key, true, name, desc); err != nil {
			return errResult(err)
		}
	} else {
		if err := node.CreateChannelWithProps(roomID, key, cot.ChannelPrivate, gType, name, desc); err != nil {
			return errResult(err)
		}
	}
	return result(node.ChannelGroupProperties(roomID))
}

func jsUpdateGroupProperties(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 3 {
		return errResult(errors.New("updateGroupProperties requires roomID, name, desc"))
	}
	gp, err := node.UpdateGroupProperties(args[0].String(), args[1].String(), args[2].String())
	if err != nil {
		return errResult(err)
	}
	return result(gp)
}

func jsSendBinaryMessage(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 2 {
		return errResult(errors.New("sendBinaryMessage requires roomID and Uint8Array"))
	}
	data, err := jsBytesToGo(args[1])
	if err != nil {
		return errResult(err)
	}
	frame, err := node.SendBinaryMessage(args[0].String(), data)
	if err != nil {
		return errResult(err)
	}
	return result(map[string]any{"msgID": frame.MsgID, "epoch": frame.EpochID})
}

func jsRotateChannelSessionKey(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return errResult(errors.New("rotateChannelSessionKey requires roomID"))
	}
	if err := node.RotateChannelSessionKey(args[0].String()); err != nil {
		return errResult(err)
	}
	return result(map[string]string{
		"status":     "ok",
		"sessionPub": node.ChannelSessionAddress(args[0].String()),
	})
}

func jsDeriveVaultKeyArgon2id(this js.Value, args []js.Value) any {
	if len(args) < 2 {
		return errResult(errors.New("deriveVaultKeyArgon2id requires passphrase and saltUint8Array"))
	}
	salt, err := jsBytesToGo(args[1])
	if err != nil {
		return errResult(err)
	}
	key := cot.DeriveVaultKeyArgon2id(args[0].String(), salt)
	defer clear(key[:])
	return bytesToJSUint8Array(key[:])
}

func jsEncryptVault(this js.Value, args []js.Value) any {
	if len(args) < 3 {
		return errResult(errors.New("encryptVault requires keyUint8Array, metaJson, payloadJson"))
	}
	keyBytes, err := jsBytesToGo(args[0])
	if len(keyBytes) > 0 {
		defer clear(keyBytes)
	}
	if err != nil || len(keyBytes) != 32 {
		return errResult(errors.New("encryptVault requires 32-byte key Uint8Array"))
	}
	var key [32]byte
	copy(key[:], keyBytes)
	defer clear(key[:])
	var meta cot.VaultEnvelope
	if err := json.Unmarshal([]byte(args[1].String()), &meta); err != nil {
		return errResult(err)
	}
	var payload cot.VaultPayload
	if err := json.Unmarshal([]byte(args[2].String()), &payload); err != nil {
		return errResult(err)
	}
	env, err := cot.EncryptVaultPayload(key, meta, &payload)
	if err != nil {
		return errResult(err)
	}
	return result(env)
}

func jsDecryptVault(this js.Value, args []js.Value) any {
	if len(args) < 2 {
		return errResult(errors.New("decryptVault requires keyUint8Array and envJson"))
	}
	keyBytes, err := jsBytesToGo(args[0])
	if len(keyBytes) > 0 {
		defer clear(keyBytes)
	}
	if err != nil || len(keyBytes) != 32 {
		return errResult(errors.New("decryptVault requires 32-byte key Uint8Array"))
	}
	var key [32]byte
	copy(key[:], keyBytes)
	defer clear(key[:])
	var env cot.VaultEnvelope
	if err := json.Unmarshal([]byte(args[1].String()), &env); err != nil {
		return errResult(err)
	}
	payload, err := cot.DecryptVaultPayload(key, &env)
	if err != nil {
		return errResult(err)
	}
	return result(payload)
}

func jsChannelMembers(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return result([]any{})
	}
	return result(node.ChannelMembers(args[0].String()))
}

func jsChannelGroupProperties(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return result(nil)
	}
	return result(node.ChannelGroupProperties(args[0].String()))
}

func jsChannelProfiles(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return result([]any{})
	}
	return result(node.ChannelProfiles(args[0].String()))
}

func jsChannelSessionAddress(this js.Value, args []js.Value) any {
	if node == nil || len(args) < 1 {
		return ""
	}
	return node.ChannelSessionAddress(args[0].String())
}

func jsMasterFingerprint(this js.Value, args []js.Value) any {
	if len(args) < 1 {
		return ""
	}
	return cot.MasterFingerprint(args[0].String())
}

func jsSaveSyncedRoom(this js.Value, args []js.Value) any {
	if node == nil || node.AccountSync() == nil || len(args) < 1 {
		return errResult(errors.New("no active claimed account"))
	}
	var rec cot.SavedRoomRecord
	if err := json.Unmarshal([]byte(args[0].String()), &rec); err != nil {
		return errResult(err)
	}
	if err := node.AccountSync().BroadcastRoomUpsert(rec); err != nil {
		return errResult(err)
	}
	return result(map[string]string{"status": "ok"})
}

func jsRemoveSyncedRoom(this js.Value, args []js.Value) any {
	if node == nil || node.AccountSync() == nil || len(args) < 1 {
		return errResult(errors.New("no active claimed account"))
	}
	if err := node.AccountSync().BroadcastRoomRemove(args[0].String()); err != nil {
		return errResult(err)
	}
	return result(map[string]string{"status": "ok"})
}

func jsSaveSyncedDM(this js.Value, args []js.Value) any {
	if node == nil || node.AccountSync() == nil || len(args) < 1 {
		return errResult(errors.New("no active claimed account"))
	}
	var rec cot.SavedDMRecord
	if err := json.Unmarshal([]byte(args[0].String()), &rec); err != nil {
		return errResult(err)
	}
	if err := node.AccountSync().BroadcastDMUpsert(rec); err != nil {
		return errResult(err)
	}
	return result(map[string]string{"status": "ok"})
}

func jsRemoveSyncedDM(this js.Value, args []js.Value) any {
	if node == nil || node.AccountSync() == nil || len(args) < 1 {
		return errResult(errors.New("no active claimed account"))
	}
	if err := node.AccountSync().BroadcastDMRemove(args[0].String()); err != nil {
		return errResult(err)
	}
	return result(map[string]string{"status": "ok"})
}
