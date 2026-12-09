//go:build !js && !wasip1

package cotillartc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	cot "github.com/datf/cotilla-protocol/pkg/cotilla"
)

func TestParseICEServers(t *testing.T) {
	servers := ParseICEServers(
		"stun:stun.l.google.com:19302, stun:stun.cloudflare.com:3478",
		"turn:turn.example.com:3478, turns:turn.example.com:5349",
		"alice",
		"secret",
	)
	if len(servers) != 2 {
		t.Fatalf("expected 2 ICE server groups, got %d", len(servers))
	}
	if len(servers[0].URLs) != 2 || servers[0].Username != "" {
		t.Fatalf("unexpected STUN entry: %+v", servers[0])
	}
	if len(servers[1].URLs) != 2 || servers[1].Username != "alice" || servers[1].Credential != "secret" {
		t.Fatalf("unexpected TURN entry: %+v", servers[1])
	}

	if empty := ParseICEServers("", "", "", ""); len(empty) != 0 {
		t.Fatalf("expected empty ICE servers, got %+v", empty)
	}
}

func TestNewWithOptions_SinglePortUDPMux(t *testing.T) {
	// Verify UDP mux binds, creates PeerConnections, and closes cleanly with zero leaks.
	trA, err := NewWithOptions("peer-a", TransportOptions{
		UDPPort:    0,
		NAT1To1IPs: []string{"127.0.0.1"},
	}, nil)
	if err != nil {
		t.Fatalf("NewWithOptions (ephemeral): %v", err)
	}
	trA.Close()

	// Pick an available local UDP port and verify ICEUDPMux opens and releases it on Close.
	probe, err := net.ListenUDP("udp", &net.UDPAddr{Port: 0})
	if err != nil {
		t.Fatalf("probe free UDP port: %v", err)
	}
	testPort := probe.LocalAddr().(*net.UDPAddr).Port
	_ = probe.Close()

	trMux, err := NewWithOptions("peer-mux", TransportOptions{
		UDPPort: testPort,
	}, nil)
	if err != nil {
		t.Fatalf("NewWithOptions (UDPPort=%d): %v", testPort, err)
	}
	if trMux.udpMux == nil || trMux.udpConn == nil {
		trMux.Close()
		t.Fatal("expected udpMux and udpConn to be initialized when UDPPort > 0")
	}
	trMux.Close()

	// Re-binding the same UDP port immediately after Close must succeed.
	trMux2, err := NewWithOptions("peer-mux-2", TransportOptions{
		UDPPort: testPort,
	}, nil)
	if err != nil {
		t.Fatalf("re-bind UDPPort=%d after Close failed: %v", testPort, err)
	}
	trMux2.Close()
}

func TestDialSignalingWS_InheritsServerICEServers(t *testing.T) {
	srvID, _ := cot.NewIdentity()
	srvTr := New(srvID.Address(), nil, nil)
	defer srvTr.Close()

	advertised := []ICEServer{
		{URLs: []string{"stun:stun.example.test:3478"}},
		{URLs: []string{"turn:turn.example.test:3478"}, Username: "u1", Credential: "p1"},
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		ctx := r.Context()

		_, raw, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var reg wsSignalingHandshakeMsg
		if err := json.Unmarshal(raw, &reg); err != nil {
			return
		}
		offerSDP, err := srvTr.CreateOffer(reg.Peer)
		if err != nil {
			return
		}
		now := time.Now().UnixMilli()
		sig := hex.EncodeToString(srvID.Sign(cot.CanonicalSignalingMsg("offer", srvID.Address(), reg.Peer, offerSDP, now)))
		out, _ := json.Marshal(wsSignalingHandshakeMsg{
			Type:       "offer",
			Peer:       srvID.Address(),
			Target:     reg.Peer,
			SDP:        offerSDP,
			Timestamp:  now,
			Signature:  sig,
			ICEServers: &advertised,
		})
		_ = conn.Write(ctx, websocket.MessageText, out)

		_, ansRaw, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var ans wsSignalingHandshakeMsg
		if err := json.Unmarshal(ansRaw, &ans); err == nil {
			_ = srvTr.AcceptAnswer(reg.Peer, ans.SDP)
		}
		okBytes, _ := json.Marshal(wsSignalingHandshakeMsg{Type: "ok", Peer: srvID.Address()})
		_ = conn.Write(ctx, websocket.MessageText, okBytes)
	}))
	defer srv.Close()

	clientID, _ := cot.NewIdentity()
	clientTr := New(clientID.Address(), nil, nil)
	defer clientTr.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := DialSignalingWS(ctx, wsURL, clientID, clientTr, nil); err != nil {
		t.Fatalf("DialSignalingWS: %v", err)
	}

	clientTr.mu.Lock()
	gotICE := clientTr.config.ICEServers
	clientTr.mu.Unlock()
	if len(gotICE) != 2 || gotICE[1].Username != "u1" {
		t.Fatalf("expected client transport to inherit 2 ICE servers from offer, got %+v", gotICE)
	}
}

func TestDialSignalingWS_InheritsEmptyServerICEServers(t *testing.T) {
	srvID, _ := cot.NewIdentity()
	srvTr := New(srvID.Address(), nil, nil)
	defer srvTr.Close()

	emptyICE := []ICEServer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		ctx := r.Context()

		_, raw, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var reg wsSignalingHandshakeMsg
		if err := json.Unmarshal(raw, &reg); err != nil {
			return
		}
		offerSDP, err := srvTr.CreateOffer(reg.Peer)
		if err != nil {
			return
		}
		now := time.Now().UnixMilli()
		sig := hex.EncodeToString(srvID.Sign(cot.CanonicalSignalingMsg("offer", srvID.Address(), reg.Peer, offerSDP, now)))
		out, _ := json.Marshal(wsSignalingHandshakeMsg{
			Type:       "offer",
			Peer:       srvID.Address(),
			Target:     reg.Peer,
			SDP:        offerSDP,
			Timestamp:  now,
			Signature:  sig,
			ICEServers: &emptyICE,
		})
		_ = conn.Write(ctx, websocket.MessageText, out)

		_, ansRaw, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var ans wsSignalingHandshakeMsg
		if err := json.Unmarshal(ansRaw, &ans); err == nil {
			_ = srvTr.AcceptAnswer(reg.Peer, ans.SDP)
		}
		okBytes, _ := json.Marshal(wsSignalingHandshakeMsg{Type: "ok", Peer: srvID.Address()})
		_ = conn.Write(ctx, websocket.MessageText, okBytes)
	}))
	defer srv.Close()

	clientID, _ := cot.NewIdentity()
	clientTr := New(clientID.Address(), DefaultSTUNURLs, nil)
	defer clientTr.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := DialSignalingWS(ctx, wsURL, clientID, clientTr, nil); err != nil {
		t.Fatalf("DialSignalingWS: %v", err)
	}

	clientTr.mu.Lock()
	gotICE := clientTr.config.ICEServers
	clientTr.mu.Unlock()
	if len(gotICE) != 0 {
		t.Fatalf("expected explicit empty ice_servers from offer to clear default STUN servers, got %+v", gotICE)
	}
}
