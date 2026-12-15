// Package daemon implements the composable Cotilla runtime daemon (signaling gateway,
// multi-app HTTP server, P2P app seeder, and headless overlay node).
package daemon

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/datf/cotilla-protocol/internal/signaling"
	"github.com/datf/cotilla-protocol/pkg/cotilla"
	"github.com/datf/cotilla-protocol/pkg/cotillartc"
)

const (
	DefaultAppName        = "bootstrap"
	DefaultMinAnchors     = signaling.DefaultMinAnchors
	DefaultIntroAnchors   = signaling.DefaultIntroFanout
	DefaultChannel        = cotilla.DefaultAppChannel
	DefaultManifestTTL    = 24 * time.Hour
	DefaultDistRoom       = cotilla.DefaultAppDistRoomID
	DefaultSTUNServer     = cotillartc.DefaultSTUNCSV
	DefaultAnchorInterval = signaling.DefaultAnchorQueryPeriod
)

// Config holds all composable runtime parameters for the unified cotilla binary.
// Every runtime field has 1:1 parity between CLI flags and .conf keys.
type Config struct {
	// CLI-only
	ConfigPath  string
	ShowVersion bool

	// Drop-in directory
	ConfD string

	// Server / Signaling capability (activated when Addr != "")
	Addr         string
	AppsDir      string
	DefaultApp   string
	Web          string
	MinAnchors   int
	IntroAnchors int

	// Node / Outbound Overlay capability (activated when Signaling != "")
	Signaling string
	Seed      string
	Health    string

	// App Seeding & Auto-Signing capability (activated when Bundle, SeedDir, or SeedApps is set)
	SeedApps     bool
	SeedDir      string
	Bundle       string
	Manifest     string
	PublisherKey string
	AutoSign     bool
	AppID        string
	Channel      string
	ManifestTTL  time.Duration
	DistRoom     string
	DistKey      string

	// Shared WebRTC & Diagnostics
	STUN           string
	TURN           string
	TURNUsername   string
	TURNCredential string
	ICEUDPPort     int
	NAT1To1IP      string
	Pprof          string
}

type fileConfig struct {
	ConfD          *string
	Addr           *string
	AppsDir        *string
	DefaultApp     *string
	Web            *string
	MinAnchors     *int
	IntroAnchors   *int
	Signaling      *string
	Seed           *string
	Health         *string
	SeedApps       *bool
	SeedDir        *string
	Bundle         *string
	Manifest       *string
	PublisherKey   *string
	AutoSign       *bool
	AppID          *string
	Channel        *string
	ManifestTTL    *time.Duration
	DistRoom       *string
	DistKey        *string
	STUN           *string
	TURN           *string
	TURNUsername   *string
	TURNCredential *string
	ICEUDPPort     *int
	NAT1To1IP      *string
	Pprof          *string
}

// DefaultConfig returns built-in defaults overlaid with supported environment variables.
func DefaultConfig() Config {
	stun := DefaultSTUNServer
	if envSTUN, ok := os.LookupEnv("COTILLA_STUN"); ok {
		stun = envSTUN
	}
	return Config{
		DefaultApp:     DefaultAppName,
		MinAnchors:     envIntOrDefault("COTILLA_MIN_ANCHORS", DefaultMinAnchors),
		IntroAnchors:   envIntOrDefault("COTILLA_INTRO_ANCHORS", DefaultIntroAnchors),
		Channel:        DefaultChannel,
		ManifestTTL:    DefaultManifestTTL,
		DistRoom:       DefaultDistRoom,
		STUN:           stun,
		TURN:           os.Getenv("COTILLA_TURN"),
		TURNUsername:   os.Getenv("COTILLA_TURN_USERNAME"),
		TURNCredential: os.Getenv("COTILLA_TURN_CREDENTIAL"),
		NAT1To1IP:      os.Getenv("COTILLA_NAT_1TO1_IP"),
	}
}

// RegisterFlags binds all CLI flags onto fs with 1:1 parity to configuration keys.
func RegisterFlags(fs *flag.FlagSet, cfg *Config) {
	fs.BoolVar(&cfg.ShowVersion, "version", cfg.ShowVersion, "print build version and exit")
	fs.StringVar(&cfg.ConfigPath, "config", cfg.ConfigPath, "path to configuration file (also loads sibling conf.d/*.conf)")
	fs.StringVar(&cfg.ConfD, "conf-d", cfg.ConfD, "optional override path for drop-in .conf directory")

	// Server / Signaling
	fs.StringVar(&cfg.Addr, "addr", cfg.Addr, "comma-separated HTTP/WS listen address(es); enables /ws signaling, /health, and app serving")
	fs.StringVar(&cfg.AppsDir, "apps-dir", cfg.AppsDir, "root directory containing per-app subfolders (/<app>/)")
	fs.StringVar(&cfg.DefaultApp, "default-app", cfg.DefaultApp, "subfolder name inside apps-dir served at /")
	fs.StringVar(&cfg.Web, "web", cfg.Web, "direct static file or directory override for HTTP serving")
	fs.IntVar(&cfg.MinAnchors, "min-anchors", cfg.MinAnchors, "target anchor pool size retained by signaling hub")
	fs.IntVar(&cfg.IntroAnchors, "intro-anchors", cfg.IntroAnchors, "maximum anchors introduced per newcomer")

	// Node / Outbound Overlay
	fs.StringVar(&cfg.Signaling, "signaling", cfg.Signaling, "upstream WebSocket signaling URL to dial as a P2P mesh peer")
	fs.StringVar(&cfg.Seed, "seed", cfg.Seed, "optional deterministic hex seed for node/seeder Ed25519 identity")
	fs.StringVar(&cfg.Health, "health", cfg.Health, "optional standalone HTTP /health listen address for node/seeder-only processes")

	// App Seeding & Auto-Signing
	fs.BoolVar(&cfg.SeedApps, "seed-apps", cfg.SeedApps, "automatically discover, verify/auto-sign, and P2P-seed apps in apps-dir")
	fs.StringVar(&cfg.SeedDir, "seed-dir", cfg.SeedDir, "directory of app subfolders to discover, auto-sign, and P2P-seed")
	fs.StringVar(&cfg.Bundle, "bundle", cfg.Bundle, "single explicit app bundle HTML file to P2P-seed")
	fs.StringVar(&cfg.Manifest, "manifest", cfg.Manifest, "optional pre-signed AppManifest JSON for -bundle")
	fs.StringVar(&cfg.PublisherKey, "publisher-key", cfg.PublisherKey, "path to Ed25519 publisher keypair JSON (auto-generated if missing)")
	fs.BoolVar(&cfg.AutoSign, "auto-sign", cfg.AutoSign, "allow automatic signing of unsigned/expired app bundles (defaults to true when publisher-key is set)")
	fs.StringVar(&cfg.AppID, "app-id", cfg.AppID, "app ID override when seeding a single -bundle without a pre-signed -manifest")
	fs.StringVar(&cfg.Channel, "channel", cfg.Channel, "app distribution channel (e.g. stable)")
	fs.DurationVar(&cfg.ManifestTTL, "manifest-ttl", cfg.ManifestTTL, "validity TTL for auto-signed manifests")
	fs.StringVar(&cfg.DistRoom, "dist-room", cfg.DistRoom, "public P2P app-distribution overlay room ID")
	fs.StringVar(&cfg.DistKey, "dist-key", cfg.DistKey, "optional 256-bit base64 room key override for dist-room")

	// Shared WebRTC & Diagnostics
	fs.StringVar(&cfg.STUN, "stun", cfg.STUN, "comma-separated STUN server URLs (empty disables STUN)")
	fs.StringVar(&cfg.TURN, "turn", cfg.TURN, "optional comma-separated TURN server URLs")
	fs.StringVar(&cfg.TURNUsername, "turn-username", cfg.TURNUsername, "optional TURN username")
	fs.StringVar(&cfg.TURNCredential, "turn-credential", cfg.TURNCredential, "optional TURN credential")
	fs.IntVar(&cfg.ICEUDPPort, "ice-udp-port", cfg.ICEUDPPort, "single UDP port for WebRTC ICE multiplexing (0 = ephemeral)")
	fs.StringVar(&cfg.NAT1To1IP, "nat-1to1-ip", cfg.NAT1To1IP, "optional comma-separated public IP(s) advertised in ICE candidates")
	fs.StringVar(&cfg.Pprof, "pprof", cfg.Pprof, "optional pprof HTTP listen address (e.g. 127.0.0.1:6060)")
}

// ResolveConfig merges defaults/env < conf.d/*.conf < main config < explicit CLI flags.
func ResolveConfig(configPath string, explicitlySet map[string]bool, cli Config) (Config, error) {
	cfg := DefaultConfig()
	cfg.ConfigPath = configPath
	cfg.ShowVersion = cli.ShowVersion

	var mainFC fileConfig
	var err error
	if configPath != "" {
		mainFC, err = parseConfigFile(configPath)
		if err != nil {
			return Config{}, err
		}
	}

	confDDir := ""
	confDExplicit := false
	switch {
	case explicitlySet["conf-d"]:
		confDDir = cli.ConfD
		confDExplicit = cli.ConfD != ""
	case mainFC.ConfD != nil:
		confDDir = *mainFC.ConfD
		confDExplicit = confDDir != ""
	case configPath != "":
		candidate := filepath.Join(filepath.Dir(configPath), "conf.d")
		if info, statErr := os.Stat(candidate); statErr == nil && info.IsDir() {
			confDDir = candidate
		}
	}

	autoSignSet := false
	if confDDir != "" {
		dropIns, err := loadConfD(confDDir, confDExplicit)
		if err != nil {
			return Config{}, err
		}
		for _, fc := range dropIns {
			if fc.AutoSign != nil {
				autoSignSet = true
			}
			applyFileConfig(&cfg, fc)
		}
	}

	if configPath != "" {
		if mainFC.AutoSign != nil {
			autoSignSet = true
		}
		applyFileConfig(&cfg, mainFC)
	}

	applyExplicitCLI(&cfg, cli, explicitlySet)
	if explicitlySet["auto-sign"] {
		autoSignSet = true
	}
	if !autoSignSet {
		cfg.AutoSign = cfg.PublisherKey != ""
	}
	cfg.ConfD = confDDir
	return cfg, nil
}

// HasServer reports whether the HTTP/WS signaling server capability is active.
func (c Config) HasServer() bool { return strings.TrimSpace(c.Addr) != "" }

// HasSeeder reports whether P2P app bundle seeding is active.
func (c Config) HasSeeder() bool {
	return c.SeedApps || strings.TrimSpace(c.SeedDir) != "" || strings.TrimSpace(c.Bundle) != ""
}

// HasNode reports whether standalone headless overlay node mode is active.
func (c Config) HasNode() bool {
	return strings.TrimSpace(c.Signaling) != "" && !c.HasServer() && !c.HasSeeder()
}

// Validate checks that at least one runtime capability is configured and parameters are valid.
func (c Config) Validate() error {
	if !c.HasServer() && strings.TrimSpace(c.Signaling) == "" {
		return errors.New("no runtime mode configured: set -addr (server/signaling) and/or -signaling (node/seeder), or pass -config <file>\n" +
			"Examples:\n" +
			"  Server:  cotilla -addr localhost:49265 -apps-dir /var/cotilla\n" +
			"  Node:    cotilla -signaling ws://127.0.0.1:49265/ws -health 127.0.0.1:8081\n" +
			"  Seeder:  cotilla -signaling ws://127.0.0.1:49265/ws -bundle app.html -publisher-key publisher.json")
	}
	if c.MinAnchors <= 0 {
		return fmt.Errorf("min-anchors must be positive, got %d", c.MinAnchors)
	}
	if c.IntroAnchors <= 0 {
		return fmt.Errorf("intro-anchors must be positive, got %d", c.IntroAnchors)
	}
	if c.ICEUDPPort < 0 || c.ICEUDPPort > 65535 {
		return fmt.Errorf("ice-udp-port must be between 0 and 65535, got %d", c.ICEUDPPort)
	}
	if c.ManifestTTL <= 0 {
		return fmt.Errorf("manifest-ttl must be positive, got %v", c.ManifestTTL)
	}
	if c.SeedApps && strings.TrimSpace(c.AppsDir) == "" && strings.TrimSpace(c.SeedDir) == "" {
		return errors.New("seed-apps requires apps-dir or seed-dir to be configured")
	}
	return nil
}

// TransportOptions builds Pion WebRTC transport options from Config.
func (c Config) TransportOptions() cotillartc.TransportOptions {
	return cotillartc.TransportOptions{
		ICEServers: cotillartc.ParseICEServers(c.STUN, c.TURN, c.TURNUsername, c.TURNCredential),
		UDPPort:    c.ICEUDPPort,
		NAT1To1IPs: cotillartc.ParseCSV(c.NAT1To1IP),
	}
}

// SeederTransportOptions builds Pion WebRTC transport options for an embedded seeder.
// When co-located with a server in the same process, UDPPort is forced to 0 (ephemeral)
// so it never collides with the server's ice-udp-port.
func (c Config) SeederTransportOptions() cotillartc.TransportOptions {
	opts := c.TransportOptions()
	if c.HasServer() {
		opts.UDPPort = 0
	}
	return opts
}

func loadConfD(dir string, required bool) ([]fileConfig, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !required && errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read conf.d directory %q: %w", dir, err)
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".conf") {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]fileConfig, 0, len(names))
	for _, name := range names {
		fc, err := parseConfigFile(filepath.Join(dir, name))
		if err != nil {
			return nil, err
		}
		out = append(out, fc)
	}
	return out, nil
}

func parseConfigFile(path string) (fileConfig, error) {
	f, err := os.Open(path)
	if err != nil {
		return fileConfig{}, fmt.Errorf("open config %q: %w", path, err)
	}
	defer f.Close()
	return parseConfigReader(path, f)
}

func parseConfigReader(name string, r io.Reader) (fileConfig, error) {
	var cfg fileConfig
	scanner := bufio.NewScanner(r)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		key, rawVal, ok := strings.Cut(line, "=")
		if !ok {
			return fileConfig{}, fmt.Errorf("%s:%d: expected key = value", name, lineNo)
		}
		key = strings.ToLower(strings.TrimSpace(key))
		val, err := parseConfigValue(rawVal)
		if err != nil {
			return fileConfig{}, fmt.Errorf("%s:%d: %w", name, lineNo, err)
		}
		if err := assignConfigKey(&cfg, key, val); err != nil {
			return fileConfig{}, fmt.Errorf("%s:%d: %w", name, lineNo, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return fileConfig{}, fmt.Errorf("read config %q: %w", name, err)
	}
	return cfg, nil
}

func parseConfigValue(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	if s[0] == '"' || s[0] == '\'' {
		quote := s[0]
		end := strings.IndexByte(s[1:], quote)
		if end < 0 {
			return "", errors.New("unterminated quoted value")
		}
		rest := strings.TrimSpace(s[end+2:])
		if rest != "" && !strings.HasPrefix(rest, "#") && !strings.HasPrefix(rest, ";") {
			return "", fmt.Errorf("unexpected trailing characters %q", rest)
		}
		return s[1 : end+1], nil
	}
	if idx := strings.IndexAny(s, "#;"); idx >= 0 {
		s = s[:idx]
	}
	return strings.TrimSpace(s), nil
}

func assignConfigKey(cfg *fileConfig, key, val string) error {
	norm := strings.ReplaceAll(key, "_", "-")
	switch norm {
	case "conf-d":
		cfg.ConfD = ptr(val)
	case "addr":
		cfg.Addr = ptr(val)
	case "apps-dir":
		cfg.AppsDir = ptr(val)
	case "default-app":
		cfg.DefaultApp = ptr(val)
	case "web":
		cfg.Web = ptr(val)
	case "min-anchors":
		n, err := parsePositiveInt(key, val)
		if err != nil {
			return err
		}
		cfg.MinAnchors = &n
	case "intro-anchors":
		n, err := parsePositiveInt(key, val)
		if err != nil {
			return err
		}
		cfg.IntroAnchors = &n
	case "signaling":
		cfg.Signaling = ptr(val)
	case "seed":
		cfg.Seed = ptr(val)
	case "health":
		cfg.Health = ptr(val)
	case "seed-apps":
		b, err := strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("%s must be a boolean, got %q", key, val)
		}
		cfg.SeedApps = &b
	case "seed-dir":
		cfg.SeedDir = ptr(val)
	case "bundle":
		cfg.Bundle = ptr(val)
	case "manifest":
		cfg.Manifest = ptr(val)
	case "publisher-key":
		cfg.PublisherKey = ptr(val)
	case "auto-sign":
		b, err := strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("%s must be a boolean, got %q", key, val)
		}
		cfg.AutoSign = &b
	case "app-id":
		cfg.AppID = ptr(val)
	case "channel":
		cfg.Channel = ptr(val)
	case "manifest-ttl":
		d, err := time.ParseDuration(val)
		if err != nil || d <= 0 {
			return fmt.Errorf("%s must be a positive duration, got %q", key, val)
		}
		cfg.ManifestTTL = &d
	case "dist-room":
		cfg.DistRoom = ptr(val)
	case "dist-key":
		cfg.DistKey = ptr(val)
	case "stun":
		cfg.STUN = ptr(val)
	case "turn":
		cfg.TURN = ptr(val)
	case "turn-username":
		cfg.TURNUsername = ptr(val)
	case "turn-credential":
		cfg.TURNCredential = ptr(val)
	case "ice-udp-port":
		n, err := parsePortNumber(key, val)
		if err != nil {
			return err
		}
		cfg.ICEUDPPort = &n
	case "nat-1to1-ip":
		cfg.NAT1To1IP = ptr(val)
	case "pprof":
		cfg.Pprof = ptr(val)
	default:
		return fmt.Errorf("unknown configuration key %q", key)
	}
	return nil
}

func applyFileConfig(cfg *Config, fc fileConfig) {
	if fc.ConfD != nil {
		cfg.ConfD = *fc.ConfD
	}
	if fc.Addr != nil {
		cfg.Addr = *fc.Addr
	}
	if fc.AppsDir != nil {
		cfg.AppsDir = *fc.AppsDir
	}
	if fc.DefaultApp != nil {
		cfg.DefaultApp = *fc.DefaultApp
	}
	if fc.Web != nil {
		cfg.Web = *fc.Web
	}
	if fc.MinAnchors != nil {
		cfg.MinAnchors = *fc.MinAnchors
	}
	if fc.IntroAnchors != nil {
		cfg.IntroAnchors = *fc.IntroAnchors
	}
	if fc.Signaling != nil {
		cfg.Signaling = *fc.Signaling
	}
	if fc.Seed != nil {
		cfg.Seed = *fc.Seed
	}
	if fc.Health != nil {
		cfg.Health = *fc.Health
	}
	if fc.SeedApps != nil {
		cfg.SeedApps = *fc.SeedApps
	}
	if fc.SeedDir != nil {
		cfg.SeedDir = *fc.SeedDir
	}
	if fc.Bundle != nil {
		cfg.Bundle = *fc.Bundle
	}
	if fc.Manifest != nil {
		cfg.Manifest = *fc.Manifest
	}
	if fc.PublisherKey != nil {
		cfg.PublisherKey = *fc.PublisherKey
	}
	if fc.AutoSign != nil {
		cfg.AutoSign = *fc.AutoSign
	}
	if fc.AppID != nil {
		cfg.AppID = *fc.AppID
	}
	if fc.Channel != nil {
		cfg.Channel = *fc.Channel
	}
	if fc.ManifestTTL != nil {
		cfg.ManifestTTL = *fc.ManifestTTL
	}
	if fc.DistRoom != nil {
		cfg.DistRoom = *fc.DistRoom
	}
	if fc.DistKey != nil {
		cfg.DistKey = *fc.DistKey
	}
	if fc.STUN != nil {
		cfg.STUN = *fc.STUN
	}
	if fc.TURN != nil {
		cfg.TURN = *fc.TURN
	}
	if fc.TURNUsername != nil {
		cfg.TURNUsername = *fc.TURNUsername
	}
	if fc.TURNCredential != nil {
		cfg.TURNCredential = *fc.TURNCredential
	}
	if fc.ICEUDPPort != nil {
		cfg.ICEUDPPort = *fc.ICEUDPPort
	}
	if fc.NAT1To1IP != nil {
		cfg.NAT1To1IP = *fc.NAT1To1IP
	}
	if fc.Pprof != nil {
		cfg.Pprof = *fc.Pprof
	}
}

func applyExplicitCLI(cfg *Config, cli Config, set map[string]bool) {
	if set["conf-d"] {
		cfg.ConfD = cli.ConfD
	}
	if set["addr"] {
		cfg.Addr = cli.Addr
	}
	if set["apps-dir"] {
		cfg.AppsDir = cli.AppsDir
	}
	if set["default-app"] {
		cfg.DefaultApp = cli.DefaultApp
	}
	if set["web"] {
		cfg.Web = cli.Web
	}
	if set["min-anchors"] {
		cfg.MinAnchors = cli.MinAnchors
	}
	if set["intro-anchors"] {
		cfg.IntroAnchors = cli.IntroAnchors
	}
	if set["signaling"] {
		cfg.Signaling = cli.Signaling
	}
	if set["seed"] {
		cfg.Seed = cli.Seed
	}
	if set["health"] {
		cfg.Health = cli.Health
	}
	if set["seed-apps"] {
		cfg.SeedApps = cli.SeedApps
	}
	if set["seed-dir"] {
		cfg.SeedDir = cli.SeedDir
	}
	if set["bundle"] {
		cfg.Bundle = cli.Bundle
	}
	if set["manifest"] {
		cfg.Manifest = cli.Manifest
	}
	if set["publisher-key"] {
		cfg.PublisherKey = cli.PublisherKey
	}
	if set["auto-sign"] {
		cfg.AutoSign = cli.AutoSign
	}
	if set["app-id"] {
		cfg.AppID = cli.AppID
	}
	if set["channel"] {
		cfg.Channel = cli.Channel
	}
	if set["manifest-ttl"] {
		cfg.ManifestTTL = cli.ManifestTTL
	}
	if set["dist-room"] {
		cfg.DistRoom = cli.DistRoom
	}
	if set["dist-key"] {
		cfg.DistKey = cli.DistKey
	}
	if set["stun"] {
		cfg.STUN = cli.STUN
	}
	if set["turn"] {
		cfg.TURN = cli.TURN
	}
	if set["turn-username"] {
		cfg.TURNUsername = cli.TURNUsername
	}
	if set["turn-credential"] {
		cfg.TURNCredential = cli.TURNCredential
	}
	if set["ice-udp-port"] {
		cfg.ICEUDPPort = cli.ICEUDPPort
	}
	if set["nat-1to1-ip"] {
		cfg.NAT1To1IP = cli.NAT1To1IP
	}
	if set["pprof"] {
		cfg.Pprof = cli.Pprof
	}
}

func ptr[T any](v T) *T { return &v }

func envIntOrDefault(key string, def int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func parsePositiveInt(key, val string) (int, error) {
	n, err := strconv.Atoi(val)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, val)
	}
	return n, nil
}

func parsePortNumber(key, val string) (int, error) {
	n, err := strconv.Atoi(val)
	if err != nil || n < 0 || n > 65535 {
		return 0, fmt.Errorf("%s must be an integer between 0 and 65535, got %q", key, val)
	}
	return n, nil
}

// OpenListeners opens one or more TCP listeners for a comma-separated addr specification.
// Entries with host "localhost" bind both 127.0.0.1 and ::1 when available.
func OpenListeners(addrSpec string) ([]net.Listener, error) {
	rawEntries := strings.Split(addrSpec, ",")
	var listeners []net.Listener
	closeAll := func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}

	for _, raw := range rawEntries {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		opened, err := listenEntry(entry)
		if err != nil {
			closeAll()
			return nil, err
		}
		listeners = append(listeners, opened...)
	}
	if len(listeners) == 0 {
		return nil, errors.New("no listen addresses configured")
	}
	return listeners, nil
}

func listenEntry(entry string) ([]net.Listener, error) {
	host, port, err := net.SplitHostPort(entry)
	if err == nil && strings.EqualFold(host, "localhost") {
		return listenLocalhost(port)
	}
	ln, err := net.Listen("tcp", entry)
	if err != nil {
		return nil, err
	}
	return []net.Listener{ln}, nil
}

func listenLocalhost(port string) ([]net.Listener, error) {
	var listeners []net.Listener
	var firstErr error
	targets := []struct {
		network string
		addr    string
	}{
		{"tcp4", net.JoinHostPort("127.0.0.1", port)},
		{"tcp6", net.JoinHostPort("::1", port)},
	}

	for _, t := range targets {
		ln, err := net.Listen(t.network, t.addr)
		if err == nil {
			listeners = append(listeners, ln)
			continue
		}
		if isUnsupportedLoopbackErr(err) {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for _, open := range listeners {
			_ = open.Close()
		}
		return nil, err
	}

	if len(listeners) == 0 {
		return nil, firstErr
	}
	return listeners, nil
}

func isUnsupportedLoopbackErr(err error) bool {
	return errors.Is(err, syscall.EAFNOSUPPORT) || errors.Is(err, syscall.EADDRNOTAVAIL)
}
