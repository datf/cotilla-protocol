package daemon

import (
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConfig_StrictFlagToConfigKeyParity(t *testing.T) {
	fs := flag.NewFlagSet("cotilla", flag.ContinueOnError)
	cfg := DefaultConfig()
	RegisterFlags(fs, &cfg)

	sampleValues := map[string]string{
		"conf-d":          "/etc/cotilla/conf.d",
		"addr":            "localhost:49265",
		"apps-dir":        "/var/cotilla",
		"default-app":     "webchat",
		"web":             "dist/web",
		"min-anchors":     "12",
		"intro-anchors":   "4",
		"signaling":       "ws://127.0.0.1:49265/ws",
		"seed":            "deadbeef",
		"health":          "127.0.0.1:8081",
		"seed-apps":       "true",
		"seed-dir":        "/var/cotilla",
		"bundle":          "/tmp/app.html",
		"manifest":        "/tmp/manifest.json",
		"publisher-key":   "/var/lib/cotilla/publisher.json",
		"auto-sign":       "true",
		"app-id":          "cotilla-webchat",
		"channel":         "stable",
		"manifest-ttl":    "12h",
		"dist-room":       "cotilla-app-dist-v1",
		"dist-key":        "abc",
		"stun":            "stun:stun.example.com:3478",
		"turn":            "turn:turn.example.com:3478",
		"turn-username":   "user",
		"turn-credential": "pass",
		"ice-udp-port":    "49265",
		"nat-1to1-ip":     "203.0.113.10",
		"pprof":           "127.0.0.1:6060",
	}

	var count int
	fs.VisitAll(func(f *flag.Flag) {
		if f.Name == "config" || f.Name == "version" {
			return
		}
		count++
		val, ok := sampleValues[f.Name]
		if !ok {
			t.Errorf("flag -%s missing from sampleValues parity map", f.Name)
			return
		}
		var fc fileConfig
		if err := assignConfigKey(&fc, f.Name, val); err != nil {
			t.Errorf("assignConfigKey(%q, %q) failed: %v", f.Name, val, err)
		}
		underscoreKey := strings.ReplaceAll(f.Name, "-", "_")
		if err := assignConfigKey(&fc, underscoreKey, val); err != nil {
			t.Errorf("assignConfigKey(%q, %q) failed: %v", underscoreKey, val, err)
		}
	})
	if count != len(sampleValues) {
		t.Fatalf("visited %d runtime flags, sampleValues has %d", count, len(sampleValues))
	}
}

func TestConfig_PrecedenceDefaultsConfDMainCLI(t *testing.T) {
	dir := t.TempDir()
	confD := filepath.Join(dir, "conf.d")
	if err := os.MkdirAll(confD, 0755); err != nil {
		t.Fatal(err)
	}

	// 10-base.conf sets default-app=alpha, min-anchors=20, intro-anchors=3
	_ = os.WriteFile(filepath.Join(confD, "10-base.conf"), []byte(`
default-app = alpha
min-anchors = 20
intro-anchors = 3
channel = beta
`), 0644)

	// 50-webchat.conf overrides default-app=webchat
	_ = os.WriteFile(filepath.Join(confD, "50-webchat.conf"), []byte(`
default-app = webchat
`), 0644)

	// Non-.conf and hidden files must be ignored
	_ = os.WriteFile(filepath.Join(confD, "99-ignored.txt"), []byte(`default-app = broken`), 0644)
	_ = os.WriteFile(filepath.Join(confD, ".99-hidden.conf"), []byte(`default-app = hidden`), 0644)

	// Main cotilla.conf has default-app commented out, overrides min-anchors=40, sets addr & publisher-key
	mainConf := filepath.Join(dir, "cotilla.conf")
	_ = os.WriteFile(mainConf, []byte(`
addr = localhost:49265
apps-dir = /var/cotilla
# default-app = bootstrap
publisher-key = /var/lib/cotilla/publisher.json
min-anchors = 40
ice-udp-port = 49265
manifest-ttl = 12h
`), 0644)

	// 1. Without CLI override: 50-webchat.conf wins for default-app, main conf wins for min-anchors,
	//    10-base.conf applies for intro-anchors and channel, auto-sign defaults to true (publisher-key set).
	cfg, err := ResolveConfig(mainConf, map[string]bool{}, DefaultConfig())
	if err != nil {
		t.Fatalf("ResolveConfig: %v", err)
	}
	if cfg.DefaultApp != "webchat" {
		t.Fatalf("DefaultApp = %q, want webchat", cfg.DefaultApp)
	}
	if cfg.MinAnchors != 40 {
		t.Fatalf("MinAnchors = %d, want 40", cfg.MinAnchors)
	}
	if cfg.IntroAnchors != 3 {
		t.Fatalf("IntroAnchors = %d, want 3", cfg.IntroAnchors)
	}
	if cfg.Channel != "beta" {
		t.Fatalf("Channel = %q, want beta", cfg.Channel)
	}
	if cfg.ManifestTTL != 12*time.Hour {
		t.Fatalf("ManifestTTL = %v, want 12h", cfg.ManifestTTL)
	}
	if !cfg.AutoSign {
		t.Fatal("expected AutoSign=true when publisher-key is set and auto-sign is unspecified")
	}
	if cfg.SeederTransportOptions().UDPPort != 0 {
		t.Fatalf("expected co-located SeederTransportOptions.UDPPort=0, got %d", cfg.SeederTransportOptions().UDPPort)
	}

	// 2. Uncomment default-app in main cotilla.conf -> main conf MUST win over 50-webchat.conf!
	_ = os.WriteFile(mainConf, []byte(`
addr = localhost:49265
apps-dir = /var/cotilla
default-app = custom-admin
min-anchors = 40
`), 0644)
	cfg2, err := ResolveConfig(mainConf, map[string]bool{}, DefaultConfig())
	if err != nil {
		t.Fatalf("ResolveConfig (admin override): %v", err)
	}
	if cfg2.DefaultApp != "custom-admin" {
		t.Fatalf("DefaultApp = %q, want custom-admin (main conf must override conf.d)", cfg2.DefaultApp)
	}
	if cfg2.AutoSign {
		t.Fatal("expected AutoSign=false when publisher-key is empty")
	}

	// 3. Explicit CLI flag MUST win over main cotilla.conf and conf.d!
	cli := DefaultConfig()
	cli.DefaultApp = "cli-app"
	cli.MinAnchors = 99
	cfg3, err := ResolveConfig(mainConf, map[string]bool{
		"default-app": true,
		"min-anchors": true,
	}, cli)
	if err != nil {
		t.Fatalf("ResolveConfig (CLI override): %v", err)
	}
	if cfg3.DefaultApp != "cli-app" || cfg3.MinAnchors != 99 {
		t.Fatalf("CLI override failed: DefaultApp=%q MinAnchors=%d", cfg3.DefaultApp, cfg3.MinAnchors)
	}
}

func TestConfig_ValidationErrors(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error when neither addr nor signaling is configured")
	}

	cfg.Addr = "127.0.0.1:0"
	cfg.SeedApps = true
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error when seed-apps=true without apps-dir or seed-dir")
	}

	cfg.AppsDir = "/var/cotilla"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
}

func TestParseConfigErrors(t *testing.T) {
	cases := []string{
		"not-a-key-value-line\n",
		"unknown_key = 123\n",
		"min_anchors = 0\n",
		"intro_anchors = abc\n",
		"ice_udp_port = 70000\n",
		"seed_apps = maybe\n",
		"manifest_ttl = -5s\n",
		"addr = \"unterminated\n",
	}
	for _, tc := range cases {
		if _, err := parseConfigReader("test.conf", strings.NewReader(tc)); err == nil {
			t.Fatalf("expected parse error for %q", tc)
		}
	}
}

func TestNewWebHandler_SingleFileAndDirectory(t *testing.T) {
	dir := t.TempDir()
	single := filepath.Join(dir, "index.html")
	if err := os.WriteFile(single, []byte("<html>single</html>"), 0644); err != nil {
		t.Fatal(err)
	}
	h := NewWebHandler(single)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "single") {
		t.Fatalf("GET / single file: status=%d body=%q", rec.Code, rec.Body.String())
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/other.txt", nil))
	if rec2.Code != http.StatusNotFound {
		t.Fatalf("GET /other.txt single file: status=%d, want 404", rec2.Code)
	}
}

func TestOpenListeners_LocalhostLoopback(t *testing.T) {
	listeners, err := OpenListeners("localhost:0")
	if err != nil {
		t.Fatalf("OpenListeners(localhost:0): %v", err)
	}
	defer closeListeners(listeners)
	if len(listeners) == 0 {
		t.Fatal("expected at least one loopback listener")
	}
}
