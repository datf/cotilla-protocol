package cotillartc

import (
	"strings"
	"time"
)

const (
	// defaultPendingOfferTTL bounds how long an un-opened PeerConnection blocks
	// re-dialing. Must comfortably exceed 2*defaultICEGatherTimeout + ICE/DTLS setup.
	defaultPendingOfferTTL = 15 * time.Second

	// defaultICEGatherTimeout is the hard upper bound when no srflx/relay candidate
	// arrives at all (e.g., offline LAN with unreachable STUN servers).
	defaultICEGatherTimeout = 5 * time.Second

	// defaultICEGatherSettle is the brief window after the first srflx/relay candidate
	// to collect fast sibling candidates (e.g., working IPv6 alongside IPv4) without
	// stalling on a dead address family or unreachable secondary STUN server.
	defaultICEGatherSettle = 300 * time.Millisecond

	// defaultICEGatherTURNSettle extends the settle window when TURN servers are
	// configured so relay allocation can complete after STUN srflx arrives.
	defaultICEGatherTURNSettle = 1 * time.Second
)

// hasTURNServer reports whether any configured ICE server includes a turn:/turns: URL.
func hasTURNServer(servers []ICEServer) bool {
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

// waitICEGather waits until ICE gathering completes, settles briefly after a usable
// srflx/relay candidate arrives, aborts immediately if stopCh closes, or hits hardTimeout.
func waitICEGather(
	completeCh, srflxCh, relayCh, stopCh <-chan struct{},
	hasTURN bool,
	hardTimeout, settle, turnSettle time.Duration,
) {
	if hardTimeout <= 0 {
		hardTimeout = defaultICEGatherTimeout
	}
	if settle <= 0 {
		settle = defaultICEGatherSettle
	}
	if turnSettle <= 0 {
		turnSettle = defaultICEGatherTURNSettle
	}

	hardTimer := time.NewTimer(hardTimeout)
	defer hardTimer.Stop()

	var settleTimer *time.Timer
	var settleC <-chan time.Time
	armSettle := func(d time.Duration) {
		if settleTimer == nil {
			settleTimer = time.NewTimer(d)
			settleC = settleTimer.C
			return
		}
		if !settleTimer.Stop() {
			select {
			case <-settleTimer.C:
			default:
			}
		}
		settleTimer.Reset(d)
	}
	defer func() {
		if settleTimer != nil {
			settleTimer.Stop()
		}
	}()

	for {
		select {
		case <-completeCh:
			return
		case <-stopCh:
			return
		case <-hardTimer.C:
			return
		case <-settleC:
			return
		case <-relayCh:
			armSettle(settle)
			relayCh = nil
		case <-srflxCh:
			if settleTimer == nil {
				if hasTURN {
					armSettle(turnSettle)
				} else {
					armSettle(settle)
				}
			}
			srflxCh = nil
		}
	}
}

// DefaultSTUNURLs are public STUN servers used for NAT traversal when no custom
// ICE servers are configured and STUN has not been explicitly disabled.
var DefaultSTUNURLs = []string{
	"stun:stun.l.google.com:19302",
	"stun:stun.cloudflare.com:3478",
}

// DefaultSTUNCSV is the comma-separated default STUN server list for CLI/config defaults.
const DefaultSTUNCSV = "stun:stun.l.google.com:19302,stun:stun.cloudflare.com:3478"

// ICEServer describes a STUN or TURN server configuration compatible with both
// pion/webrtc and the browser RTCIceServer dictionary.
type ICEServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username,omitempty"`
	Credential string   `json:"credential,omitempty"`
}

// CloneICEServers returns a deep copy of servers, omitting empty entries.
func CloneICEServers(servers []ICEServer) []ICEServer {
	if len(servers) == 0 {
		return nil
	}
	out := make([]ICEServer, 0, len(servers))
	for _, s := range servers {
		var urls []string
		for _, u := range s.URLs {
			if trimmed := strings.TrimSpace(u); trimmed != "" {
				urls = append(urls, trimmed)
			}
		}
		if len(urls) == 0 {
			continue
		}
		out = append(out, ICEServer{
			URLs:       urls,
			Username:   strings.TrimSpace(s.Username),
			Credential: strings.TrimSpace(s.Credential),
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// STUNURLsToICEServers wraps plain STUN/TURN URLs into an ICEServer slice.
func STUNURLsToICEServers(urls []string) []ICEServer {
	var clean []string
	for _, u := range urls {
		if trimmed := strings.TrimSpace(u); trimmed != "" {
			clean = append(clean, trimmed)
		}
	}
	if len(clean) == 0 {
		return nil
	}
	return []ICEServer{{URLs: clean}}
}

// ParseCSV splits a comma-separated list into trimmed non-empty entries.
func ParseCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if s := strings.TrimSpace(part); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// ParseICEServers builds an ICEServer list from comma-separated STUN URLs and optional TURN URLs/credentials.
func ParseICEServers(stunCSV, turnCSV, turnUser, turnCred string) []ICEServer {
	var out []ICEServer
	if stunURLs := ParseCSV(stunCSV); len(stunURLs) > 0 {
		out = append(out, ICEServer{URLs: stunURLs})
	}
	if turnURLs := ParseCSV(turnCSV); len(turnURLs) > 0 {
		out = append(out, ICEServer{
			URLs:       turnURLs,
			Username:   strings.TrimSpace(turnUser),
			Credential: strings.TrimSpace(turnCred),
		})
	}
	return out
}
