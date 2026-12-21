//go:build !js && !wasip1

package cotillartc

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
	"github.com/pion/rtcp"
	"github.com/pion/rtp/codecs"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"
)

type callScopeState struct {
	keyring     *cot.SFrameKeyring
	audioTrack  *webrtc.TrackLocalStaticSample
	videoTrack  *webrtc.TrackLocalStaticSample
	screenTrack *webrtc.TrackLocalStaticSample
}

const defaultCallPendingOfferTTL = 15 * time.Second

type callPeerConn struct {
	pc           *webrtc.PeerConnection
	state        webrtc.PeerConnectionState
	createdAt    time.Time
	closed       bool
	stopOnce     sync.Once
	stopCh       chan struct{}
	audioSender  *webrtc.RTPSender
	videoSender  *webrtc.RTPSender
	screenSender *webrtc.RTPSender
	pendingCands []webrtc.ICECandidateInit
}

type earlyICECand struct {
	cand webrtc.ICECandidateInit
	at   time.Time
}

type callMediaPlatform struct {
	api        *webrtc.API
	scopes     map[string]*callScopeState
	peers      map[callPeerKey]*callPeerConn
	peerOps    map[callPeerKey]*sync.Mutex
	earlyCands map[callPeerKey][]earlyICECand
}

func (t *CallMediaTransport) initCallPlatform() {
	m := &webrtc.MediaEngine{}
	_ = m.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:    webrtc.MimeTypeOpus,
			ClockRate:   48000,
			Channels:    2,
			SDPFmtpLine: "minptime=10;useinbandfec=1",
		},
		PayloadType: 111,
	}, webrtc.RTPCodecTypeAudio)
	_ = m.RegisterCodec(webrtc.RTPCodecParameters{
		RTPCodecCapability: webrtc.RTPCodecCapability{
			MimeType:  webrtc.MimeTypeVP8,
			ClockRate: 90000,
			RTCPFeedback: []webrtc.RTCPFeedback{
				{Type: "nack"},
				{Type: "nack", Parameter: "pli"},
			},
		},
		PayloadType: 96,
	}, webrtc.RTPCodecTypeVideo)

	se := newIsolatedSettingEngine()
	t.api = webrtc.NewAPI(webrtc.WithMediaEngine(m), webrtc.WithSettingEngine(se))
	t.scopes = make(map[string]*callScopeState)
	t.earlyCands = make(map[callPeerKey][]earlyICECand)
	t.peers = make(map[callPeerKey]*callPeerConn)
	t.peerOps = make(map[callPeerKey]*sync.Mutex)
}

func (t *CallMediaTransport) getOrCreateScopeLocked(scopeID string) (*callScopeState, error) {
	if s, ok := t.scopes[scopeID]; ok {
		return s, nil
	}
	audioTrack, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeOpus, ClockRate: 48000, Channels: 2},
		"audio-"+shortScope(scopeID),
		"cotilla-call-"+shortScope(scopeID),
	)
	if err != nil {
		return nil, err
	}
	videoTrack, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
		"video-"+shortScope(scopeID),
		"cotilla-call-"+shortScope(scopeID),
	)
	if err != nil {
		return nil, err
	}
	screenTrack, err := webrtc.NewTrackLocalStaticSample(
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: 90000},
		"screen-"+shortScope(scopeID),
		"cotilla-call-"+shortScope(scopeID),
	)
	if err != nil {
		return nil, err
	}
	s := &callScopeState{
		keyring:     cot.NewSFrameKeyring(),
		audioTrack:  audioTrack,
		videoTrack:  videoTrack,
		screenTrack: screenTrack,
	}
	t.scopes[scopeID] = s
	return s, nil
}

func shortScope(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

// UpdateSFrameBundle installs rotated SFrame epoch keys for scopeID.
func (t *CallMediaTransport) UpdateSFrameBundle(bundle *cot.SFrameKeyBundle, grace time.Duration) error {
	if bundle == nil || bundle.ScopeID == "" {
		return errors.New("cotillartc: invalid SFrame bundle")
	}
	t.mu.Lock()
	if bundle.Sender.Address != "" {
		if t.scopeSelf == nil {
			t.scopeSelf = make(map[string]string)
		}
		t.scopeSelf[bundle.ScopeID] = bundle.Sender.Address
	}
	sc, err := t.getOrCreateScopeLocked(bundle.ScopeID)
	t.mu.Unlock()
	if err != nil {
		return err
	}
	return sc.keyring.InstallBundle(bundle, grace)
}

// RevokeAndClosePeer immediately zeroes peerAddr's SFrame keys in scopeID and closes its secondary PC.
func (t *CallMediaTransport) RevokeAndClosePeer(scopeID, peerAddr string) {
	t.mu.Lock()
	sc := t.scopes[scopeID]
	t.mu.Unlock()
	if sc != nil {
		sc.keyring.RevokePeer(peerAddr)
	}
	t.ClosePeer(scopeID, peerAddr)
}

func isCallPeerActiveOrPending(c *callPeerConn) bool {
	if c == nil || c.closed {
		return false
	}
	if c.state == webrtc.PeerConnectionStateFailed || c.state == webrtc.PeerConnectionStateClosed {
		return false
	}
	if c.state != webrtc.PeerConnectionStateConnected && !c.createdAt.IsZero() && time.Since(c.createdAt) > defaultCallPendingOfferTTL {
		return false
	}
	return true
}

// HasPeer reports whether an active or connecting secondary PeerConnection exists for (scopeID, peerAddr).
func (t *CallMediaTransport) HasPeer(scopeID, peerAddr string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return isCallPeerActiveOrPending(t.peers[callPeerKey{ScopeID: scopeID, PeerAddr: peerAddr}])
}

func (t *CallMediaTransport) peerOpMutex(scopeID, peerAddr string) *sync.Mutex {
	key := callPeerKey{ScopeID: scopeID, PeerAddr: peerAddr}
	t.mu.Lock()
	if t.peerOps == nil {
		t.peerOps = make(map[callPeerKey]*sync.Mutex)
	}
	mu := t.peerOps[key]
	if mu == nil {
		mu = &sync.Mutex{}
		t.peerOps[key] = mu
	}
	t.mu.Unlock()
	return mu
}

func (t *CallMediaTransport) closePeerIfMatches(scopeID, peerAddr string, target *callPeerConn) {
	if target == nil {
		return
	}
	key := callPeerKey{ScopeID: scopeID, PeerAddr: peerAddr}
	t.mu.Lock()
	if t.peers[key] == target {
		delete(t.peers, key)
	}
	target.closed = true
	target.stopOnce.Do(func() { close(target.stopCh) })
	pc := target.pc
	t.mu.Unlock()
	if pc != nil {
		_ = pc.Close()
	}
}

func (t *CallMediaTransport) isPeerClosed(scopeID, peerAddr string, target *callPeerConn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if target == nil || target.closed {
		return true
	}
	return t.peers[callPeerKey{ScopeID: scopeID, PeerAddr: peerAddr}] != target
}

// ConnectedPeers returns peer addresses currently connected for secondary media in scopeID.
func (t *CallMediaTransport) ConnectedPeers(scopeID string) []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []string
	for k, c := range t.peers {
		if k.ScopeID == scopeID && !c.closed && c.state == webrtc.PeerConnectionStateConnected {
			out = append(out, k.PeerAddr)
		}
	}
	return out
}

func (t *CallMediaTransport) newCallPC(scopeID, peerAddr string) (*callPeerConn, error) {
	t.ClosePeer(scopeID, peerAddr)

	t.mu.Lock()
	sc, err := t.getOrCreateScopeLocked(scopeID)
	api := t.api
	t.mu.Unlock()
	if err != nil {
		return nil, err
	}

	pc, err := api.NewPeerConnection(t.config)
	if err != nil {
		return nil, err
	}

	audioSender, err := pc.AddTrack(sc.audioTrack)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	videoSender, err := pc.AddTrack(sc.videoTrack)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}
	screenSender, err := pc.AddTrack(sc.screenTrack)
	if err != nil {
		_ = pc.Close()
		return nil, err
	}

	c := &callPeerConn{
		pc:           pc,
		createdAt:    time.Now(),
		stopCh:       make(chan struct{}),
		audioSender:  audioSender,
		videoSender:  videoSender,
		screenSender: screenSender,
	}

	// Drain sender RTCP so feedback packets don't block internal buffers; forward video/screen PLI/FIR.
	go drainSenderRTCP(audioSender, c.stopCh, nil)
	go drainSenderRTCP(videoSender, c.stopCh, func() { t.requestKeyFrame(scopeID, MediaKindVideo) })
	go drainSenderRTCP(screenSender, c.stopCh, func() { t.requestKeyFrame(scopeID, MediaKindScreen) })

	key := callPeerKey{ScopeID: scopeID, PeerAddr: peerAddr}
	t.mu.Lock()
	if early := t.earlyCands[key]; len(early) > 0 {
		cutoff := time.Now().Add(-15 * time.Second)
		for _, item := range early {
			if !item.at.Before(cutoff) {
				c.pendingCands = append(c.pendingCands, item.cand)
			}
		}
		delete(t.earlyCands, key)
	}
	t.peers[key] = c
	t.mu.Unlock()

	pc.OnConnectionStateChange(func(state webrtc.PeerConnectionState) {
		t.mu.Lock()
		if t.peers[key] != c {
			t.mu.Unlock()
			return
		}
		c.state = state
		cb := t.onPeerState
		if state == webrtc.PeerConnectionStateFailed || state == webrtc.PeerConnectionStateClosed {
			c.closed = true
			c.stopOnce.Do(func() { close(c.stopCh) })
			delete(t.peers, key)
		}
		t.mu.Unlock()

		if state == webrtc.PeerConnectionStateConnected {
			t.requestKeyFrame(scopeID, MediaKindVideo)
			t.requestKeyFrame(scopeID, MediaKindScreen)
		}
		if state == webrtc.PeerConnectionStateFailed {
			if selfAddr := t.selfForScope(scopeID); selfAddr != "" && selfAddr < peerAddr {
				time.AfterFunc(1500*time.Millisecond, func() {
					t.mu.Lock()
					active := t.scopes[scopeID] != nil && t.peers[key] == nil
					t.mu.Unlock()
					if active {
						t.HandlePresence(scopeID, peerAddr, &cot.CallPresencePayload{Action: "update"})
					}
				})
			}
		}
		if cb != nil {
			cb(scopeID, peerAddr, state)
		}
	})

	pc.OnTrack(func(track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) {
		mediaKind := resolveInboundMediaKind(pc, track, receiver)
		go t.readRemoteTrack(pc, scopeID, peerAddr, sc, track, mediaKind, c.stopCh)
	})

	return c, nil
}

func drainSenderRTCP(sender *webrtc.RTPSender, stopCh <-chan struct{}, onPLI func()) {
	if sender == nil {
		return
	}
	rtcpBuf := make([]byte, 1500)
	for {
		select {
		case <-stopCh:
			return
		default:
		}
		n, _, err := sender.Read(rtcpBuf)
		if err != nil {
			return
		}
		if onPLI == nil || n == 0 {
			continue
		}
		if pkts, err := rtcp.Unmarshal(rtcpBuf[:n]); err == nil {
			for _, pkt := range pkts {
				switch pkt.(type) {
				case *rtcp.PictureLossIndication, *rtcp.FullIntraRequest:
					onPLI()
				}
			}
		}
	}
}

func resolveInboundMediaKind(pc *webrtc.PeerConnection, track *webrtc.TrackRemote, receiver *webrtc.RTPReceiver) string {
	switch track.Kind() {
	case webrtc.RTPCodecTypeAudio:
		return MediaKindAudio
	case webrtc.RTPCodecTypeVideo:
		if strings.HasPrefix(track.ID(), "screen-") {
			return MediaKindScreen
		}
		if pc != nil && receiver != nil {
			videoIdx := 0
			for _, tr := range pc.GetTransceivers() {
				if tr == nil || tr.Kind() != webrtc.RTPCodecTypeVideo {
					continue
				}
				if tr.Receiver() == receiver {
					if videoIdx >= 1 || tr.Mid() == "2" {
						return MediaKindScreen
					}
					return MediaKindVideo
				}
				videoIdx++
			}
		}
		return MediaKindVideo
	default:
		return ""
	}
}

func (t *CallMediaTransport) readRemoteTrack(pc *webrtc.PeerConnection, scopeID, peerAddr string, sc *callScopeState, track *webrtc.TrackRemote, kind string, stopCh <-chan struct{}) {
	if kind == "" {
		return
	}

	isVideo := kind == MediaKindVideo || kind == MediaKindScreen
	var vp8Buf []byte
	var expectedSeq uint16
	var frameTS uint32
	assembling := false
	gotKeyFrame := false
	var lastPLI time.Time
	sendPLI := func() {
		if !isVideo || pc == nil || time.Since(lastPLI) < time.Second {
			return
		}
		lastPLI = time.Now()
		_ = pc.WriteRTCP([]rtcp.Packet{&rtcp.PictureLossIndication{MediaSSRC: uint32(track.SSRC())}})
	}
	if isVideo {
		sendPLI()
	}

	for {
		select {
		case <-stopCh:
			return
		default:
		}

		pkt, _, err := track.ReadRTP()
		if err != nil {
			if err != io.EOF {
				return
			}
			return
		}
		if len(pkt.Payload) == 0 {
			continue
		}

		var encryptedFrame []byte
		if kind == MediaKindAudio {
			encryptedFrame = pkt.Payload
		} else {
			var vp8Pkt codecs.VP8Packet
			if _, err := vp8Pkt.Unmarshal(pkt.Payload); err != nil || len(vp8Pkt.Payload) == 0 {
				assembling = false
				continue
			}
			if vp8Pkt.S == 1 && vp8Pkt.PID == 0 {
				vp8Buf = append(vp8Buf[:0], vp8Pkt.Payload...)
				expectedSeq = pkt.SequenceNumber + 1
				frameTS = pkt.Timestamp
				assembling = true
			} else if assembling && pkt.SequenceNumber == expectedSeq && pkt.Timestamp == frameTS {
				if len(vp8Buf)+len(vp8Pkt.Payload) > 2*1024*1024 {
					assembling = false
					continue
				}
				vp8Buf = append(vp8Buf, vp8Pkt.Payload...)
				expectedSeq++
			} else {
				assembling = false
				continue
			}
			if !pkt.Header.Marker {
				continue
			}
			assembling = false
			encryptedFrame = vp8Buf
		}

		prefixLen := 0
		if kind == MediaKindVideo || kind == MediaKindScreen {
			prefixLen = cot.VP8UnencryptedHeaderLen(encryptedFrame)
		}
		plaintext, kid, decErr := sc.keyring.DecryptWithPrefix(encryptedFrame, prefixLen, peerAddr)
		if decErr != nil {
			t.rejected.Add(1)
			if isVideo && !gotKeyFrame {
				sendPLI()
			}
			continue
		}
		if kind == MediaKindAudio {
			t.decAudio.Add(1)
		} else {
			t.decVideo.Add(1)
			if len(plaintext) > 0 {
				if plaintext[0]&0x01 == 0 {
					gotKeyFrame = true
				} else if !gotKeyFrame {
					sendPLI()
				}
			}
		}

		t.mu.Lock()
		cb := t.onMediaFrame
		t.mu.Unlock()
		if cb != nil {
			cb(scopeID, peerAddr, kind, kid, plaintext)
		}
	}
}

// CreateOffer allocates a secondary media PeerConnection for (scopeID, peerAddr) and returns the local Offer SDP.
func (t *CallMediaTransport) CreateOffer(scopeID, peerAddr string) (string, error) {
	opMu := t.peerOpMutex(scopeID, peerAddr)
	opMu.Lock()
	defer opMu.Unlock()

	if t.HasPeer(scopeID, peerAddr) {
		return "", fmt.Errorf("cotillartc: peer %s already has active or pending call connection in %s", peerAddr, scopeID)
	}

	c, err := t.newCallPC(scopeID, peerAddr)
	if err != nil {
		return "", err
	}
	offer, err := c.pc.CreateOffer(nil)
	if err != nil {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", err
	}
	t.mu.Lock()
	hasTURN := hasWebRTCTURNServer(t.config.ICEServers)
	t.mu.Unlock()
	if err := gatherLocalDescription(c.pc, offer, c.stopCh, hasTURN, 2*time.Second); err != nil {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", err
	}
	if t.isPeerClosed(scopeID, peerAddr, c) {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", fmt.Errorf("cotillartc: secondary offer aborted for %s", peerAddr)
	}
	ld := c.pc.LocalDescription()
	if ld == nil {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", fmt.Errorf("cotillartc: missing secondary offer SDP for %s", peerAddr)
	}
	return ld.SDP, nil
}

// AcceptOffer accepts a remote secondary call Offer SDP and returns an Answer SDP.
func (t *CallMediaTransport) AcceptOffer(scopeID, peerAddr, offerSDP string) (string, error) {
	opMu := t.peerOpMutex(scopeID, peerAddr)
	opMu.Lock()
	defer opMu.Unlock()

	c, err := t.newCallPC(scopeID, peerAddr)
	if err != nil {
		return "", err
	}
	if err := c.pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeOffer,
		SDP:  offerSDP,
	}); err != nil {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", err
	}
	t.flushCandidates(c)

	answer, err := c.pc.CreateAnswer(nil)
	if err != nil {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", err
	}
	t.mu.Lock()
	hasTURN := hasWebRTCTURNServer(t.config.ICEServers)
	t.mu.Unlock()
	if err := gatherLocalDescription(c.pc, answer, c.stopCh, hasTURN, 2*time.Second); err != nil {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", err
	}
	if t.isPeerClosed(scopeID, peerAddr, c) {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", fmt.Errorf("cotillartc: secondary answer aborted for %s", peerAddr)
	}
	ld := c.pc.LocalDescription()
	if ld == nil {
		t.closePeerIfMatches(scopeID, peerAddr, c)
		return "", fmt.Errorf("cotillartc: missing secondary answer SDP for %s", peerAddr)
	}
	return ld.SDP, nil
}

// AcceptAnswer applies a remote secondary Answer SDP.
func (t *CallMediaTransport) AcceptAnswer(scopeID, peerAddr, answerSDP string) error {
	t.mu.Lock()
	c := t.peers[callPeerKey{ScopeID: scopeID, PeerAddr: peerAddr}]
	t.mu.Unlock()
	if c == nil || c.pc == nil || c.closed {
		return fmt.Errorf("cotillartc: no secondary offer pending for (%s, %s)", scopeID, peerAddr)
	}
	if err := c.pc.SetRemoteDescription(webrtc.SessionDescription{
		Type: webrtc.SDPTypeAnswer,
		SDP:  answerSDP,
	}); err != nil {
		return err
	}
	t.flushCandidates(c)
	return nil
}

// AddCandidate applies a serialized trickle ICE candidate JSON to an open/pending secondary PeerConnection.
func (t *CallMediaTransport) AddCandidate(scopeID, peerAddr, candidateJSON string) error {
	var cand webrtc.ICECandidateInit
	if err := json.Unmarshal([]byte(candidateJSON), &cand); err != nil {
		return err
	}
	t.mu.Lock()
	key := callPeerKey{ScopeID: scopeID, PeerAddr: peerAddr}
	c := t.peers[key]
	if c == nil || c.pc == nil || c.closed {
		now := time.Now()
		cutoff := now.Add(-15 * time.Second)
		if t.earlyCands == nil {
			t.earlyCands = make(map[callPeerKey][]earlyICECand)
		}
		existing := t.earlyCands[key]
		kept := existing[:0]
		for _, item := range existing {
			if !item.at.Before(cutoff) {
				kept = append(kept, item)
			}
		}
		if len(kept) < 32 {
			kept = append(kept, earlyICECand{cand: cand, at: now})
		}
		t.earlyCands[key] = kept
		t.mu.Unlock()
		return nil
	}
	hasRemote := c.pc.RemoteDescription() != nil
	if !hasRemote {
		c.pendingCands = append(c.pendingCands, cand)
		t.mu.Unlock()
		return nil
	}
	pc := c.pc
	t.mu.Unlock()
	return pc.AddICECandidate(cand)
}

func (t *CallMediaTransport) flushCandidates(c *callPeerConn) {
	t.mu.Lock()
	cands := c.pendingCands
	c.pendingCands = nil
	t.mu.Unlock()
	for _, cand := range cands {
		_ = c.pc.AddICECandidate(cand)
	}
}

// WriteAudioFrame SFrame-encrypts an encoded Opus packet and writes it exclusively onto scopeID's
// secondary PeerConnections (fail-closed if no SFrame sender key is installed).
func (t *CallMediaTransport) WriteAudioFrame(scopeID string, opusFrame []byte, duration time.Duration) error {
	if duration <= 0 {
		duration = 20 * time.Millisecond
	}
	t.mu.Lock()
	sc := t.scopes[scopeID]
	t.mu.Unlock()
	if sc == nil {
		return cot.ErrSFrameMissingKey
	}
	ct, err := sc.keyring.Encrypt(opusFrame)
	if err != nil {
		return err
	}
	t.encAudio.Add(1)
	return sc.audioTrack.WriteSample(media.Sample{Data: ct, Duration: duration})
}

// WriteVideoFrame SFrame-encrypts an encoded VP8 webcam frame and writes it exclusively onto scopeID's
// secondary PeerConnections (fail-closed if no SFrame sender key is installed).
func (t *CallMediaTransport) WriteVideoFrame(scopeID string, vp8Frame []byte, duration time.Duration) error {
	return t.writeVideoTrackFrame(scopeID, MediaKindVideo, vp8Frame, duration)
}

// WriteScreenFrame SFrame-encrypts an encoded VP8 screen-share frame and writes it onto scopeID's
// dedicated screen transceiver (fail-closed if no SFrame sender key is installed).
func (t *CallMediaTransport) WriteScreenFrame(scopeID string, vp8Frame []byte, duration time.Duration) error {
	return t.writeVideoTrackFrame(scopeID, MediaKindScreen, vp8Frame, duration)
}

func (t *CallMediaTransport) writeVideoTrackFrame(scopeID, mediaKind string, vp8Frame []byte, duration time.Duration) error {
	if duration <= 0 {
		duration = 33 * time.Millisecond
	}
	t.mu.Lock()
	sc := t.scopes[scopeID]
	t.mu.Unlock()
	if sc == nil {
		return cot.ErrSFrameMissingKey
	}
	prefixLen := cot.VP8UnencryptedHeaderLen(vp8Frame)
	ct, err := sc.keyring.EncryptWithPrefix(vp8Frame, prefixLen)
	if err != nil {
		return err
	}
	t.encVideo.Add(1)
	track := sc.videoTrack
	if mediaKind == MediaKindScreen {
		track = sc.screenTrack
	}
	return track.WriteSample(media.Sample{Data: ct, Duration: duration})
}

// ClosePeer tears down ONLY the secondary media connection for (scopeID, peerAddr).
func (t *CallMediaTransport) ClosePeer(scopeID, peerAddr string) {
	key := callPeerKey{ScopeID: scopeID, PeerAddr: peerAddr}
	t.mu.Lock()
	c := t.peers[key]
	if c != nil {
		c.closed = true
		c.stopOnce.Do(func() { close(c.stopCh) })
		delete(t.peers, key)
	}
	t.mu.Unlock()
	if c != nil && c.pc != nil {
		_ = c.pc.Close()
	}
}

// CloseScope closes all secondary PeerConnections and clears SFrame keys for scopeID.
func (t *CallMediaTransport) CloseScope(scopeID string) {
	t.mu.Lock()
	var toClose []*callPeerConn
	for k, c := range t.peers {
		if k.ScopeID == scopeID {
			c.closed = true
			c.stopOnce.Do(func() { close(c.stopCh) })
			toClose = append(toClose, c)
			delete(t.peers, k)
		}
	}
	sc := t.scopes[scopeID]
	if sc != nil {
		sc.keyring.Clear()
		delete(t.scopes, scopeID)
	}
	t.mu.Unlock()

	for _, c := range toClose {
		if c.pc != nil {
			_ = c.pc.Close()
		}
	}
}

// Close closes every secondary PeerConnection and zeroes all SFrame keyrings.
func (t *CallMediaTransport) Close() {
	t.mu.Lock()
	var toClose []*callPeerConn
	for k, c := range t.peers {
		c.closed = true
		c.stopOnce.Do(func() { close(c.stopCh) })
		toClose = append(toClose, c)
		delete(t.peers, k)
	}
	for id, sc := range t.scopes {
		sc.keyring.Clear()
		delete(t.scopes, id)
	}
	t.mu.Unlock()
	for _, c := range toClose {
		if c.pc != nil {
			_ = c.pc.Close()
		}
	}
}
