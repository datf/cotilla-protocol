// Command server is the Cotilla zero-knowledge WebRTC signaling rendezvous gateway and static asset server.
//
// In accordance with the pure WebRTC signaling isolation architecture:
//   - /ws strictly handles the 1:1 authenticated WebRTC negotiation (register -> offer -> answer)
//     to establish a direct WebRTC DataChannel connection between the newcomer and the server.
//   - Once the WebRTC DataChannel is opened, /ws is immediately closed.
//   - All peer discovery (PortPeerRequest -> PortPeerResponse / PortRootIntro) and WebRTC overlay peering
//     (PortWebRTCSignal) happen exclusively through the Cotilla protocol over WebRTC DataChannels.
//   - The server maintains up to targetPool connections as active anchors and never touches Cotilla
//     room gossip, room keys, chat envelopes, or MLS commits.
package main

import (
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/datf/cotilla-protocol/internal/buildinfo"
	"github.com/datf/cotilla-protocol/internal/signaling"
	"github.com/datf/cotilla-protocol/pkg/cotillartc"
)

const (
	defaultMinAnchors        = signaling.DefaultMinAnchors
	defaultIntroFanout       = signaling.DefaultIntroFanout
	defaultAnchorQueryPeriod = signaling.DefaultAnchorQueryPeriod
)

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

type gzipResponseWriter struct {
	http.ResponseWriter
	gzWriter *gzip.Writer
}

func (w *gzipResponseWriter) WriteHeader(statusCode int) {
	w.Header().Del("Content-Length")
	w.ResponseWriter.WriteHeader(statusCode)
}

func (w *gzipResponseWriter) Write(b []byte) (int, error) {
	w.Header().Del("Content-Length")
	return w.gzWriter.Write(b)
}

func withWasmMime(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ".wasm") {
			w.Header().Set("Content-Type", "application/wasm")
			if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Add("Vary", "Accept-Encoding")
				gz := gzip.NewWriter(w)
				defer gz.Close()
				gzw := &gzipResponseWriter{ResponseWriter: w, gzWriter: gz}
				next.ServeHTTP(gzw, r)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func newWebHandler(webPath string) http.Handler {
	if info, err := os.Stat(webPath); err == nil && !info.IsDir() {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/" && r.URL.Path != "/index.html" {
				http.NotFound(w, r)
				return
			}
			http.ServeFile(w, r, webPath)
		})
	}
	return withWasmMime(http.FileServer(http.Dir(webPath)))
}

func runServer(ctx context.Context, addr string, webDir string, minAnchors, introAnchors int, stunURLs []string) error {
	return runServerWithOptions(ctx, addr, webDir, minAnchors, introAnchors, cotillartc.TransportOptions{
		ICEServers: cotillartc.STUNURLsToICEServers(stunURLs),
	})
}

func runServerWithOptions(ctx context.Context, addr string, webDir string, minAnchors, introAnchors int, trOpts cotillartc.TransportOptions) error {
	listeners, err := openListeners(addr)
	if err != nil {
		return err
	}
	return runServerWithListenersAndOptions(ctx, listeners, webDir, minAnchors, introAnchors, trOpts)
}

func runServerWithListener(ctx context.Context, ln net.Listener, webDir string, minAnchors, introAnchors int) error {
	return runServerWithListenerAndSTUN(ctx, ln, webDir, minAnchors, introAnchors, nil)
}

func runServerWithListenerAndSTUN(ctx context.Context, ln net.Listener, webDir string, minAnchors, introAnchors int, stunURLs []string) error {
	return runServerWithListenersAndSTUN(ctx, []net.Listener{ln}, webDir, minAnchors, introAnchors, stunURLs)
}

func runServerWithListenersAndSTUN(ctx context.Context, listeners []net.Listener, webPath string, minAnchors, introAnchors int, stunURLs []string) error {
	return runServerWithListenersAndOptions(ctx, listeners, webPath, minAnchors, introAnchors, cotillartc.TransportOptions{
		ICEServers: cotillartc.STUNURLsToICEServers(stunURLs),
	})
}

func runServerWithListenersAndOptions(ctx context.Context, listeners []net.Listener, webPath string, minAnchors, introAnchors int, trOpts cotillartc.TransportOptions) error {
	hub, err := signaling.NewHubWithOptions(minAnchors, introAnchors, trOpts)
	if err != nil {
		for _, ln := range listeners {
			_ = ln.Close()
		}
		return err
	}
	hub.StartSupervisor(ctx, defaultAnchorQueryPeriod)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleWS)
	mux.HandleFunc("/health", hub.HandleHealth)
	mux.Handle("/", newWebHandler(webPath))

	srv := &http.Server{
		Handler: mux,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
	}

	shutdownDone := make(chan struct{})
	go func() {
		<-ctx.Done()
		log.Println("Shutting down signaling server...")
		hub.Close()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer shutdownCancel()
		_ = srv.Shutdown(shutdownCtx)
		close(shutdownDone)
	}()

	bound := make([]string, 0, len(listeners))
	for _, ln := range listeners {
		bound = append(bound, ln.Addr().String())
	}
	log.Printf("Cotilla zero-knowledge WebRTC signaling gateway running on %s (min-anchors=%d, intro-anchors=%d)", strings.Join(bound, ", "), hub.TargetPool(), hub.IntroFanout())
	if _, err := os.Stat(webPath); err != nil {
		log.Printf("warning: web path %q not found", webPath)
	}

	errCh := make(chan error, len(listeners))
	var serveWG sync.WaitGroup
	for _, ln := range listeners {
		serveWG.Add(1)
		go func(l net.Listener) {
			defer serveWG.Done()
			if err := srv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}(ln)
	}

	serveWG.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	<-shutdownDone
	return nil
}

func main() {
	showVersion := flag.Bool("version", false, "print build version and exit")
	configPath := flag.String("config", "", "optional path to server configuration file")
	addr := flag.String("addr", defaultListenAddr, "listen address(es), comma-separated")
	webPath := flag.String("web", defaultWebPath, "directory of static client assets or path to single HTML file")
	defaultSTUN := defaultSTUNServer
	if envSTUN, ok := os.LookupEnv("COTILLA_STUN"); ok {
		defaultSTUN = envSTUN
	}
	stunServer := flag.String("stun", defaultSTUN, "optional comma-separated STUN server URLs")
	turnServer := flag.String("turn", os.Getenv("COTILLA_TURN"), "optional comma-separated TURN server URLs")
	turnUser := flag.String("turn-username", os.Getenv("COTILLA_TURN_USERNAME"), "optional TURN username")
	turnCred := flag.String("turn-credential", os.Getenv("COTILLA_TURN_CREDENTIAL"), "optional TURN credential/password")
	iceUDPPort := flag.Int("ice-udp-port", 0, "optional single UDP port for WebRTC ICE multiplexing (0 = ephemeral)")
	nat1to1IP := flag.String("nat-1to1-ip", os.Getenv("COTILLA_NAT_1TO1_IP"), "optional comma-separated public IP(s) advertised in ICE candidates")
	minAnchors := flag.Int("min-anchors", envIntOrDefault("COTILLA_MIN_ANCHORS", defaultMinAnchors), "minimum number of root/anchor nodes retained by server")
	introAnchors := flag.Int("intro-anchors", envIntOrDefault("COTILLA_INTRO_ANCHORS", defaultIntroFanout), "maximum number of anchors introduced per newcomer")
	pprofAddr := flag.String("pprof", "", "optional pprof HTTP listen address (e.g. 127.0.0.1:6060)")
	flag.Parse()

	if *showVersion {
		fmt.Printf("cotilla-server %s\n", buildinfo.String())
		return
	}

	explicitlySet := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) {
		explicitlySet[f.Name] = true
	})

	cfg, err := resolveServerConfig(*configPath, explicitlySet, serverConfig{
		Addr:           *addr,
		Web:            *webPath,
		STUN:           *stunServer,
		TURN:           *turnServer,
		TURNUsername:   *turnUser,
		TURNCredential: *turnCred,
		ICEUDPPort:     *iceUDPPort,
		NAT1To1IP:      *nat1to1IP,
		MinAnchors:     *minAnchors,
		IntroAnchors:   *introAnchors,
		Pprof:          *pprofAddr,
	})
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	if cfg.Pprof != "" {
		go startPprofServer(cfg.Pprof)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := runServerWithOptions(ctx, cfg.Addr, cfg.Web, cfg.MinAnchors, cfg.IntroAnchors, cfg.transportOptions()); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

func startPprofServer(addr string) {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	log.Printf("[pprof] listening on %s (/debug/pprof/goroutineleak, /debug/pprof/heap)", addr)
	if err := http.ListenAndServe(addr, mux); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Printf("[pprof] error: %v", err)
	}
}
