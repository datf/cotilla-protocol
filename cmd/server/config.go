package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"

	"github.com/datf/cotilla-protocol/pkg/cotillartc"
)

const (
	defaultListenAddr = "localhost:49265"
	defaultWebPath    = "dist/web"
	defaultSTUNServer = cotillartc.DefaultSTUNCSV
)

type serverConfig struct {
	Addr           string
	Web            string
	STUN           string
	TURN           string
	TURNUsername   string
	TURNCredential string
	ICEUDPPort     int
	NAT1To1IP      string
	MinAnchors     int
	IntroAnchors   int
	Pprof          string
}

type fileConfig struct {
	Addr           *string
	Web            *string
	STUN           *string
	TURN           *string
	TURNUsername   *string
	TURNCredential *string
	ICEUDPPort     *int
	NAT1To1IP      *string
	MinAnchors     *int
	IntroAnchors   *int
	Pprof          *string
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
	switch key {
	case "addr":
		v := val
		cfg.Addr = &v
	case "web":
		v := val
		cfg.Web = &v
	case "stun":
		v := val
		cfg.STUN = &v
	case "turn":
		v := val
		cfg.TURN = &v
	case "turn-username", "turn_username":
		v := val
		cfg.TURNUsername = &v
	case "turn-credential", "turn_credential":
		v := val
		cfg.TURNCredential = &v
	case "ice-udp-port", "ice_udp_port":
		n, err := parsePortNumber(key, val)
		if err != nil {
			return err
		}
		cfg.ICEUDPPort = &n
	case "nat-1to1-ip", "nat_1to1_ip":
		v := val
		cfg.NAT1To1IP = &v
	case "min-anchors", "min_anchors":
		n, err := parsePositiveInt(key, val)
		if err != nil {
			return err
		}
		cfg.MinAnchors = &n
	case "intro-anchors", "intro_anchors":
		n, err := parsePositiveInt(key, val)
		if err != nil {
			return err
		}
		cfg.IntroAnchors = &n
	case "pprof":
		v := val
		cfg.Pprof = &v
	default:
		return fmt.Errorf("unknown configuration key %q", key)
	}
	return nil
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

func resolveServerConfig(configPath string, explicitlySet map[string]bool, cli serverConfig) (serverConfig, error) {
	cfg := cli
	if configPath == "" {
		return cfg, nil
	}
	fc, err := parseConfigFile(configPath)
	if err != nil {
		return serverConfig{}, err
	}
	if fc.Addr != nil && !explicitlySet["addr"] {
		cfg.Addr = *fc.Addr
	}
	if fc.Web != nil && !explicitlySet["web"] {
		cfg.Web = *fc.Web
	}
	if fc.STUN != nil && !explicitlySet["stun"] {
		cfg.STUN = *fc.STUN
	}
	if fc.TURN != nil && !explicitlySet["turn"] {
		cfg.TURN = *fc.TURN
	}
	if fc.TURNUsername != nil && !explicitlySet["turn-username"] {
		cfg.TURNUsername = *fc.TURNUsername
	}
	if fc.TURNCredential != nil && !explicitlySet["turn-credential"] {
		cfg.TURNCredential = *fc.TURNCredential
	}
	if fc.ICEUDPPort != nil && !explicitlySet["ice-udp-port"] {
		cfg.ICEUDPPort = *fc.ICEUDPPort
	}
	if fc.NAT1To1IP != nil && !explicitlySet["nat-1to1-ip"] {
		cfg.NAT1To1IP = *fc.NAT1To1IP
	}
	if fc.MinAnchors != nil && !explicitlySet["min-anchors"] {
		cfg.MinAnchors = *fc.MinAnchors
	}
	if fc.IntroAnchors != nil && !explicitlySet["intro-anchors"] {
		cfg.IntroAnchors = *fc.IntroAnchors
	}
	if fc.Pprof != nil && !explicitlySet["pprof"] {
		cfg.Pprof = *fc.Pprof
	}
	return cfg, nil
}

func (c serverConfig) transportOptions() cotillartc.TransportOptions {
	return cotillartc.TransportOptions{
		ICEServers: cotillartc.ParseICEServers(c.STUN, c.TURN, c.TURNUsername, c.TURNCredential),
		UDPPort:    c.ICEUDPPort,
		NAT1To1IPs: cotillartc.ParseCSV(c.NAT1To1IP),
	}
}

func parseSTUNList(raw string) []string {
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

func openListeners(addrSpec string) ([]net.Listener, error) {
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
