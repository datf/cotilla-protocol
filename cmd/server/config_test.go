package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseConfigFileAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "cotilla.conf")
	content := `
# Comment line
; Semicolon comment
addr = 127.0.0.1:49265, [::1]:49265
web = "/var/cotilla/index.html" # trailing comment
stun = stun:example.com:3478
turn = turn:turn.example.com:3478, turns:turn.example.com:5349
turn-username = cotilla-user
turn-credential = cotilla-pass
ice-udp-port = 49265
nat-1to1-ip = 203.0.113.10
min-anchors = 75
intro_anchors = 8
pprof = 127.0.0.1:6060
`
	if err := os.WriteFile(cfgPath, []byte(content), 0600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	defaults := serverConfig{
		Addr:         defaultListenAddr,
		Web:          defaultWebPath,
		STUN:         defaultSTUNServer,
		MinAnchors:   defaultMinAnchors,
		IntroAnchors: defaultIntroFanout,
		Pprof:        "",
	}

	// 1. Config file overrides defaults when no CLI flags are explicitly passed.
	cfg, err := resolveServerConfig(cfgPath, map[string]bool{}, defaults)
	if err != nil {
		t.Fatalf("resolveServerConfig failed: %v", err)
	}
	if cfg.Addr != "127.0.0.1:49265, [::1]:49265" {
		t.Fatalf("unexpected addr: %q", cfg.Addr)
	}
	if cfg.Web != "/var/cotilla/index.html" {
		t.Fatalf("unexpected web: %q", cfg.Web)
	}
	if cfg.STUN != "stun:example.com:3478" {
		t.Fatalf("unexpected stun: %q", cfg.STUN)
	}
	if cfg.TURN != "turn:turn.example.com:3478, turns:turn.example.com:5349" || cfg.TURNUsername != "cotilla-user" || cfg.TURNCredential != "cotilla-pass" {
		t.Fatalf("unexpected turn config: url=%q user=%q cred=%q", cfg.TURN, cfg.TURNUsername, cfg.TURNCredential)
	}
	if cfg.ICEUDPPort != 49265 || cfg.NAT1To1IP != "203.0.113.10" {
		t.Fatalf("unexpected ICE mux/NAT config: port=%d nat=%q", cfg.ICEUDPPort, cfg.NAT1To1IP)
	}
	trOpts := cfg.transportOptions()
	if len(trOpts.ICEServers) != 2 || trOpts.UDPPort != 49265 || len(trOpts.NAT1To1IPs) != 1 {
		t.Fatalf("unexpected transportOptions: %+v", trOpts)
	}
	if cfg.MinAnchors != 75 || cfg.IntroAnchors != 8 {
		t.Fatalf("unexpected anchor counts: min=%d intro=%d", cfg.MinAnchors, cfg.IntroAnchors)
	}
	if cfg.Pprof != "127.0.0.1:6060" {
		t.Fatalf("unexpected pprof: %q", cfg.Pprof)
	}

	// 2. Explicit CLI flags always override config file values (including clearing stun/pprof).
	cli := defaults
	cli.Addr = "127.0.0.1:9999"
	cli.STUN = ""
	cli.MinAnchors = 12
	cli.Pprof = ""
	explicit := map[string]bool{
		"addr":        true,
		"stun":        true,
		"min-anchors": true,
		"pprof":       true,
	}
	cfg, err = resolveServerConfig(cfgPath, explicit, cli)
	if err != nil {
		t.Fatalf("resolveServerConfig with CLI overrides failed: %v", err)
	}
	if cfg.Addr != "127.0.0.1:9999" {
		t.Fatalf("CLI -addr should override config, got %q", cfg.Addr)
	}
	if cfg.STUN != "" {
		t.Fatalf("CLI -stun '' should override config, got %q", cfg.STUN)
	}
	if cfg.MinAnchors != 12 {
		t.Fatalf("CLI -min-anchors should override config, got %d", cfg.MinAnchors)
	}
	if cfg.Pprof != "" {
		t.Fatalf("CLI -pprof '' should override config, got %q", cfg.Pprof)
	}
	// Non-overridden keys still come from config file.
	if cfg.Web != "/var/cotilla/index.html" || cfg.IntroAnchors != 8 {
		t.Fatalf("non-overridden values lost: web=%q intro=%d", cfg.Web, cfg.IntroAnchors)
	}
}

func TestParseConfigErrors(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"missing equals", "addr 127.0.0.1:49265\n"},
		{"unknown key", "bogus = 123\n"},
		{"invalid int", "min-anchors = nope\n"},
		{"zero int", "intro-anchors = 0\n"},
		{"unterminated quote", "web = \"/var/cotilla/index.html\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseConfigReader("test.conf", strings.NewReader(tc.body)); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestNewWebHandler_SingleFileAndDirectory(t *testing.T) {
	dir := t.TempDir()
	indexPath := filepath.Join(dir, "index.html")
	secretPath := filepath.Join(dir, "secret.txt")
	if err := os.WriteFile(indexPath, []byte("<!doctype html><title>cotilla</title>"), 0644); err != nil {
		t.Fatalf("write index: %v", err)
	}
	if err := os.WriteFile(secretPath, []byte("do not serve"), 0644); err != nil {
		t.Fatalf("write secret: %v", err)
	}

	// Single-file mode serves / and /index.html only, never sibling files.
	ts := httptest.NewServer(newWebHandler(indexPath))
	defer ts.Close()

	for _, path := range []string{"/", "/index.html"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "<title>cotilla</title>") {
			t.Fatalf("GET %s: status=%d body=%q", path, resp.StatusCode, string(body))
		}
	}

	resp, err := http.Get(ts.URL + "/secret.txt")
	if err != nil {
		t.Fatalf("GET /secret.txt: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 for sibling file in single-file mode, got %d", resp.StatusCode)
	}
}

func TestOpenListeners_LocalhostLoopback(t *testing.T) {
	listeners, err := openListeners("localhost:0")
	if err != nil {
		t.Fatalf("openListeners(localhost:0) failed: %v", err)
	}
	defer func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}()
	if len(listeners) == 0 {
		t.Fatal("expected at least one loopback listener")
	}
	for _, ln := range listeners {
		addr := ln.Addr().String()
		if !strings.HasPrefix(addr, "127.0.0.1:") && !strings.HasPrefix(addr, "[::1]:") {
			t.Fatalf("expected loopback address, got %s", addr)
		}
	}

	// Verify runServerWithListenersAndSTUN starts and shuts down cleanly on multiple listeners.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runServerWithListenersAndSTUN(ctx, listeners, t.TempDir(), 3, 2, nil)
	}()

	resp, err := http.Get("http://" + listeners[0].Addr().String() + "/health")
	if err != nil {
		cancel()
		t.Fatalf("GET /health failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		cancel()
		t.Fatalf("expected 200 /health, got %d", resp.StatusCode)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
}
