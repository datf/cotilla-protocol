package cotillartc

import "strings"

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
