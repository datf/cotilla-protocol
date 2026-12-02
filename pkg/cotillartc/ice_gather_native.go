//go:build !js && !wasip1

package cotillartc

import (
	"strings"
	"time"

	"github.com/pion/webrtc/v4"
)

func hasWebRTCTURNServer(servers []webrtc.ICEServer) bool {
	for _, s := range servers {
		for _, u := range s.URLs {
			lower := strings.ToLower(strings.TrimSpace(u))
			if strings.HasPrefix(lower, "turn:") || strings.HasPrefix(lower, "turns:") {
				return true
			}
		}
	}
	return false
}

// gatherLocalDescription applies desc as the local SDP and waits until ICE gathering
// completes, settles briefly after a usable srflx/relay candidate is gathered,
// aborts immediately if stopCh closes, or hits hardTimeout.
func gatherLocalDescription(
	pc *webrtc.PeerConnection,
	desc webrtc.SessionDescription,
	stopCh <-chan struct{},
	hasTURN bool,
	hardTimeout time.Duration,
) error {
	srflxCh := make(chan struct{}, 1)
	relayCh := make(chan struct{}, 1)

	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c == nil {
			return
		}
		switch c.Typ {
		case webrtc.ICECandidateTypeRelay:
			select {
			case relayCh <- struct{}{}:
			default:
			}
		case webrtc.ICECandidateTypeSrflx:
			select {
			case srflxCh <- struct{}{}:
			default:
			}
		}
	})
	defer pc.OnICECandidate(nil)

	completeCh := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(desc); err != nil {
		return err
	}
	if pc.ICEGatheringState() == webrtc.ICEGatheringStateComplete {
		return nil
	}

	waitICEGather(completeCh, srflxCh, relayCh, stopCh, hasTURN, hardTimeout, defaultICEGatherSettle, defaultICEGatherTURNSettle)
	return nil
}
