//go:build !js && !wasip1

package cotillartc

import (
	"fmt"
	"io"
	"net"

	"github.com/pion/webrtc/v4"
)

type overlayPlatform struct {
	api     *webrtc.API
	udpMux  io.Closer
	udpConn *net.UDPConn
}

func hasUsableNonLoopbackInterface() bool {
	ifaces, err := net.Interfaces()
	if err != nil {
		return false
	}
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if ipNet, ok := a.(*net.IPNet); ok && !ipNet.IP.IsLoopback() {
				return true
			}
		}
	}
	return false
}

func newIsolatedSettingEngine() webrtc.SettingEngine {
	se := webrtc.SettingEngine{}
	se.SetFireOnTrackBeforeFirstRTP(true)
	if !hasUsableNonLoopbackInterface() {
		// Allow loopback ICE host candidates in isolated loopback-only test environments.
		se.SetIncludeLoopbackCandidate(true)
	}
	return se
}

func (t *PionTransport) initPlatform() {
	se := newIsolatedSettingEngine()
	t.api = webrtc.NewAPI(webrtc.WithSettingEngine(se))
}

func (t *PionTransport) initPlatformWithOptions(opts TransportOptions) error {
	se := newIsolatedSettingEngine()
	if len(opts.NAT1To1IPs) > 0 {
		se.SetNAT1To1IPs(opts.NAT1To1IPs, webrtc.ICECandidateTypeHost)
	}
	if opts.UDPPort > 0 {
		conn, err := net.ListenUDP("udp", &net.UDPAddr{Port: opts.UDPPort})
		if err != nil {
			return fmt.Errorf("cotillartc: listen ICE UDP port %d: %w", opts.UDPPort, err)
		}
		mux := webrtc.NewICEUDPMux(nil, conn)
		se.SetICEUDPMux(mux)
		t.udpConn = conn
		t.udpMux = mux
	}
	t.api = webrtc.NewAPI(webrtc.WithSettingEngine(se))
	return nil
}

func (t *PionTransport) closePlatform() {
	if t.udpMux != nil {
		_ = t.udpMux.Close()
		t.udpMux = nil
	}
	if t.udpConn != nil {
		_ = t.udpConn.Close()
		t.udpConn = nil
	}
}

func (t *PionTransport) createPeerConnection(config webrtc.Configuration) (*webrtc.PeerConnection, error) {
	if t.api != nil {
		return t.api.NewPeerConnection(config)
	}
	return webrtc.NewPeerConnection(config)
}
