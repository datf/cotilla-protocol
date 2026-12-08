package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	colorReset = "\033[0m"
	colorRed   = "\033[31m"
	colorGreen = "\033[32m"
	colorCyan  = "\033[36m"
	colorBold  = "\033[1m"
)

type UISnapshot struct {
	WelcomeVisible     bool   `json:"welcome_visible"`
	WorkspaceVisible   bool   `json:"workspace_visible"`
	EvictBannerVisible bool   `json:"evict_banner_visible"`
	EpochBadge         string `json:"epoch_badge"`
	PeerBadge          string `json:"peer_badge"`
	ActiveSessionTitle string `json:"active_session_title"`
}

type StatusResponse struct {
	Name              string            `json:"name"`
	Mode              string            `json:"mode"`
	Address           string            `json:"address"`
	EncAddress        string            `json:"enc_address"`
	InRoom            bool              `json:"in_room"`
	Connected         bool              `json:"connected"`
	RoomID            string            `json:"room_id"`
	RoomHash          string            `json:"room_hash"`
	ActiveEpoch       int               `json:"active_epoch"`
	IsEvicted         bool              `json:"is_evicted"`
	Peers             []string          `json:"peers"`
	DirectPeers       []string          `json:"direct_peers"`
	PeerCount         int               `json:"peer_count"`
	MessagesCount     int               `json:"messages_count"`
	AttachCount       int               `json:"attach_count"`
	InvitesCount      int               `json:"invites_count"`
	DMRoomID          string            `json:"dm_room_id"`
	DMPeer            string            `json:"dm_peer"`
	DMSessions        map[string]string `json:"dm_sessions"`
	CallJoined        bool              `json:"call_joined"`
	ChannelCallPeers  []string          `json:"channel_call_peers"`
	ChannelCallFrames int               `json:"channel_call_frames"`
	DMCallPeers       []string          `json:"dm_call_peers"`
	DMCallFrames      int               `json:"dm_call_frames"`
	UI                UISnapshot        `json:"ui"`
}

type CallStatsResponse struct {
	ChannelCallPeers []string `json:"channel_call_peers"`
	DMCallPeers      []string `json:"dm_call_peers"`
	Stats            struct {
		EncryptedAudio uint64 `json:"encrypted_audio"`
		EncryptedVideo uint64 `json:"encrypted_video"`
		DecryptedAudio uint64 `json:"decrypted_audio"`
		DecryptedVideo uint64 `json:"decrypted_video"`
		Rejected       uint64 `json:"rejected"`
	} `json:"stats"`
}

type MessageItem struct {
	ID        string `json:"id"`
	Author    string `json:"author"`
	Text      string `json:"text"`
	Timestamp int64  `json:"timestamp"`
	IsSelf    bool   `json:"is_self"`
	Edited    bool   `json:"edited,omitempty"`
	Deleted   bool   `json:"deleted,omitempty"`
}

type sendResp struct {
	Status string `json:"status"`
	MsgID  string `json:"msg_id"`
}

type AttachmentItem struct {
	FileID        string `json:"file_id"`
	Name          string `json:"name"`
	Hash          string `json:"hash"`
	Size          int64  `json:"size"`
	IsOffer       bool   `json:"is_offer"`
	IsDownloading bool   `json:"is_downloading"`
	Verified      bool   `json:"verified"`
}

type InviteItem struct {
	InviteID  string `json:"invite_id"`
	From      string `json:"from"`
	RoomID    string `json:"room_id"`
	RoomKey   string `json:"room_key"`
	Title     string `json:"title"`
	Timestamp int64  `json:"timestamp"`
}

type CallFrameItem struct {
	ScopeID    string `json:"scope_id"`
	From       string `json:"from"`
	MediaKind  string `json:"media_kind"`
	KID        uint64 `json:"kid"`
	PayloadB64 string `json:"payload_b64"`
	Size       int    `json:"size"`
	Timestamp  int64  `json:"timestamp"`
}

type peerEndpoint struct {
	Name string
	URL  string
}

func fatal(format string, args ...any) {
	fmt.Printf("%s[FAIL] %s%s\n", colorRed, fmt.Sprintf(format, args...), colorReset)
	os.Exit(1)
}

func pass(format string, args ...any) {
	fmt.Printf("   %s✓%s %s\n", colorGreen, colorReset, fmt.Sprintf(format, args...))
}

func step(num, title string) {
	fmt.Printf("\n%s[%s] %s%s\n", colorBold, num, title, colorReset)
}

func getJSON(url string, target any) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("GET %s failed (%d): %s", url, resp.StatusCode, string(b))
	}
	return json.NewDecoder(resp.Body).Decode(target)
}

func postJSON(url string, reqPayload any, resTarget any) error {
	var body io.Reader
	if reqPayload != nil {
		data, err := json.Marshal(reqPayload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	resp, err := http.Post(url, "application/json", body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("POST %s failed (%d): %s", url, resp.StatusCode, string(b))
	}
	if resTarget != nil {
		return json.NewDecoder(resp.Body).Decode(resTarget)
	}
	return nil
}

func waitUntil(timeout time.Duration, desc string, cond func() bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	fatal("timed out waiting for: %s", desc)
}

func waitReady(p peerEndpoint) *StatusResponse {
	var out StatusResponse
	waitUntil(30*time.Second, fmt.Sprintf("%s ready at %s", p.Name, p.URL), func() bool {
		return getJSON(p.URL+"/status", &out) == nil && out.Address != ""
	})
	return &out
}

func resetAll(peers []peerEndpoint, newIdentity bool) map[string]string {
	addrs := make(map[string]string, len(peers))
	for _, p := range peers {
		var res struct {
			Address string `json:"address"`
		}
		if err := postJSON(p.URL+"/reset", map[string]bool{"new_identity": newIdentity}, &res); err != nil {
			fatal("failed to reset %s: %v", p.Name, err)
		}
		addrs[p.Name] = res.Address
	}
	return addrs
}

func waitMeshAndEpoch(p peerEndpoint, minDirect, minEpoch int) StatusResponse {
	var st StatusResponse
	var lastErr error
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		if err := getJSON(p.URL+"/status", &st); err == nil {
			lastErr = nil
			if st.InRoom && len(st.DirectPeers) >= minDirect && st.ActiveEpoch >= minEpoch && st.UI.WorkspaceVisible {
				return st
			}
		} else {
			lastErr = err
		}
		time.Sleep(200 * time.Millisecond)
	}
	fatal("timed out waiting for %s direct>=%d epoch>=%d (got in_room=%v direct=%d epoch=%d ui_ws=%v err=%v)",
		p.Name, minDirect, minEpoch, st.InRoom, len(st.DirectPeers), st.ActiveEpoch, st.UI.WorkspaceVisible, lastErr)
	return st
}

func waitMessage(p peerEndpoint, expected string) {
	waitUntil(15*time.Second, fmt.Sprintf("%s receives group message %q", p.Name, expected), func() bool {
		var msgs []MessageItem
		if err := getJSON(p.URL+"/messages", &msgs); err != nil {
			return false
		}
		for _, m := range msgs {
			if m.Text == expected {
				return true
			}
		}
		return false
	})
}

func waitMessageEdited(p peerEndpoint, msgID, expected string) {
	waitUntil(15*time.Second, fmt.Sprintf("%s observes edited group message %s -> %q", p.Name, msgID, expected), func() bool {
		var msgs []MessageItem
		if err := getJSON(p.URL+"/messages", &msgs); err != nil {
			return false
		}
		for _, m := range msgs {
			if m.ID == msgID && m.Edited && !m.Deleted && m.Text == expected {
				return true
			}
		}
		return false
	})
}

func waitMessageDeleted(p peerEndpoint, msgID string) {
	waitUntil(15*time.Second, fmt.Sprintf("%s observes deleted group message %s", p.Name, msgID), func() bool {
		var msgs []MessageItem
		if err := getJSON(p.URL+"/messages", &msgs); err != nil {
			return false
		}
		for _, m := range msgs {
			if m.ID == msgID && m.Deleted && m.Text == "" {
				return true
			}
		}
		return false
	})
}

func waitDMMessageEdited(p peerEndpoint, peerAddr, msgID, expected string) {
	waitUntil(15*time.Second, fmt.Sprintf("%s observes edited DM %s -> %q", p.Name, msgID, expected), func() bool {
		var msgs []MessageItem
		if err := getJSON(p.URL+"/dm/messages?peer="+peerAddr, &msgs); err != nil {
			return false
		}
		for _, m := range msgs {
			if m.ID == msgID && m.Edited && !m.Deleted && m.Text == expected {
				return true
			}
		}
		return false
	})
}

func waitDMMessageDeleted(p peerEndpoint, peerAddr, msgID string) {
	waitUntil(15*time.Second, fmt.Sprintf("%s observes deleted DM %s", p.Name, msgID), func() bool {
		var msgs []MessageItem
		if err := getJSON(p.URL+"/dm/messages?peer="+peerAddr, &msgs); err != nil {
			return false
		}
		for _, m := range msgs {
			if m.ID == msgID && m.Deleted && m.Text == "" {
				return true
			}
		}
		return false
	})
}

func waitDMMessage(p peerEndpoint, peerAddr, expected string) {
	waitUntil(15*time.Second, fmt.Sprintf("%s receives DM message %q", p.Name, expected), func() bool {
		var msgs []MessageItem
		if err := getJSON(p.URL+"/dm/messages?peer="+peerAddr, &msgs); err != nil {
			return false
		}
		for _, m := range msgs {
			if m.Text == expected {
				return true
			}
		}
		return false
	})
}

func assertNoMessage(p peerEndpoint, forbidden string, dmPeer string) {
	endpoint := "/messages"
	if dmPeer != "" {
		endpoint = "/dm/messages?peer=" + dmPeer
	}
	var msgs []MessageItem
	if err := getJSON(p.URL+endpoint, &msgs); err == nil {
		for _, m := range msgs {
			if strings.Contains(m.Text, forbidden) {
				fatal("isolation violation: %s observed forbidden text %q at %s", p.Name, forbidden, endpoint)
			}
		}
	}
}

func waitCallPeers(p peerEndpoint, isDM bool, dmPeer string, minCount int) {
	q := ""
	if isDM && dmPeer != "" {
		q = "?peer=" + dmPeer
	}
	waitUntil(15*time.Second, fmt.Sprintf("%s call peers >= %d (isDM=%v)", p.Name, minCount, isDM), func() bool {
		var st CallStatsResponse
		if err := getJSON(p.URL+"/call/stats"+q, &st); err != nil {
			return false
		}
		peers := st.ChannelCallPeers
		if isDM {
			peers = st.DMCallPeers
		}
		return len(peers) >= minCount
	})
}

func waitCallPeersZero(p peerEndpoint, isDM bool, dmPeer string) {
	q := ""
	if isDM && dmPeer != "" {
		q = "?peer=" + dmPeer
	}
	waitUntil(10*time.Second, fmt.Sprintf("%s call peers == 0 (isDM=%v)", p.Name, isDM), func() bool {
		var st CallStatsResponse
		if err := getJSON(p.URL+"/call/stats"+q, &st); err != nil {
			return false
		}
		peers := st.ChannelCallPeers
		if isDM {
			peers = st.DMCallPeers
		}
		return len(peers) == 0
	})
}

func sendAndVerifyCallFrame(sender peerEndpoint, isDM bool, dmPeer, kind string, payload []byte, targets []peerEndpoint) string {
	sendPath := "/call/send-media"
	recvPath := "/call/frames"
	req := map[string]any{
		"kind":    kind,
		"payload": base64.StdEncoding.EncodeToString(payload),
		"count":   1,
	}
	if isDM {
		sendPath = "/dm/call/send-media"
		recvPath = "/dm/call/frames"
		if dmPeer != "" {
			req["peer"] = dmPeer
		}
	}
	wantB64 := req["payload"].(string)
	received := make(map[string]bool)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if err := postJSON(sender.URL+sendPath, req, nil); err != nil {
			time.Sleep(150 * time.Millisecond)
			continue
		}
		allOK := true
		for _, tgt := range targets {
			if received[tgt.Name] {
				continue
			}
			var frames []CallFrameItem
			if err := getJSON(tgt.URL+recvPath, &frames); err == nil {
				for _, f := range frames {
					if f.MediaKind == kind && f.PayloadB64 == wantB64 {
						received[tgt.Name] = true
						break
					}
				}
			}
			if !received[tgt.Name] {
				allOK = false
			}
		}
		if allOK {
			return wantB64
		}
		time.Sleep(200 * time.Millisecond)
	}
	fatal("targets did not receive SFrame %s frame (isDM=%v, received=%v)", kind, isDM, received)
	return ""
}

func assertNoCallFrame(p peerEndpoint, isDM bool, forbiddenB64 string) {
	path := "/call/frames"
	if isDM {
		path = "/dm/call/frames"
	}
	var frames []CallFrameItem
	if err := getJSON(p.URL+path, &frames); err == nil {
		for _, f := range frames {
			if f.PayloadB64 == forbiddenB64 {
				fatal("isolation violation: %s decrypted forbidden SFrame frame at %s", p.Name, path)
			}
		}
	}
}
