package daemon

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/datf/cotilla-protocol/internal/appsign"
	"github.com/datf/cotilla-protocol/internal/signaling"
	"github.com/datf/cotilla-protocol/pkg/cotillartc"
)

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

// WithWasmMime wraps next to set application/wasm and gzip-compress .wasm responses
// when the client advertises Accept-Encoding: gzip.
func WithWasmMime(next http.Handler) http.Handler {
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

// NewWebHandler serves either a single HTML file (at / and /index.html) or a static directory.
func NewWebHandler(webPath string) http.Handler {
	if webPath == "" {
		return http.NotFoundHandler()
	}
	if info, err := os.Stat(webPath); err == nil && !info.IsDir() {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/" && r.URL.Path != "/index.html" {
				http.NotFound(w, r)
				return
			}
			http.ServeFile(w, r, webPath)
		})
	}
	return WithWasmMime(http.FileServer(http.Dir(webPath)))
}

// AppsHandler routes /, /<app>/, and /<app>/manifest.json across discovered subfolders in AppRegistry.
type AppsHandler struct {
	registry   *appsign.AppRegistry
	mu         sync.RWMutex
	defaultApp string
	warnedOnce sync.Map
}

// NewAppsHandler creates a multi-app HTTP handler backed by registry and defaultApp.
func NewAppsHandler(registry *appsign.AppRegistry, defaultApp string) *AppsHandler {
	if defaultApp == "" {
		defaultApp = DefaultAppName
	}
	return &AppsHandler{
		registry:   registry,
		defaultApp: defaultApp,
	}
}

// SetDefaultApp updates the active default app name (used on SIGHUP reload).
func (h *AppsHandler) SetDefaultApp(name string) {
	if name == "" {
		name = DefaultAppName
	}
	h.mu.Lock()
	h.defaultApp = name
	h.mu.Unlock()
}

// DefaultApp returns the configured default app name.
func (h *AppsHandler) DefaultApp() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.defaultApp
}

func (h *AppsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	cleaned := path.Clean("/" + r.URL.Path)
	trimmed := strings.TrimPrefix(cleaned, "/")
	if trimmed != "" && !fs.ValidPath(trimmed) {
		http.NotFound(w, r)
		return
	}

	// Check if first path segment matches a known app subfolder.
	if trimmed != "" {
		seg, rest, hasSlash := strings.Cut(trimmed, "/")
		if entry, ok := h.registry.Get(seg); ok {
			if rest == "manifest.json" && entry.Manifest != nil {
				serveManifestJSON(w, entry)
				return
			}
			if entry.StaticDir != "" {
				if !hasSlash && !strings.HasSuffix(r.URL.Path, "/") {
					http.Redirect(w, r, "/"+seg+"/", http.StatusMovedPermanently)
					return
				}
				h.serveAppStatic(w, r, entry.StaticDir, "/"+rest)
				return
			}
		}
	}

	// Otherwise delegate to the default app.
	defEntry := h.resolveDefaultApp()
	if defEntry == nil || defEntry.StaticDir == "" {
		http.NotFound(w, r)
		return
	}
	if trimmed == "manifest.json" && defEntry.Manifest != nil {
		serveManifestJSON(w, defEntry)
		return
	}
	h.serveAppStatic(w, r, defEntry.StaticDir, r.URL.Path)
}

func (h *AppsHandler) serveAppStatic(w http.ResponseWriter, r *http.Request, staticDir, reqPath string) {
	r2 := r.Clone(r.Context())
	r2.URL.Path = reqPath
	WithWasmMime(http.FileServer(http.Dir(staticDir))).ServeHTTP(w, r2)
}

func (h *AppsHandler) resolveDefaultApp() *appsign.AppEntry {
	want := h.DefaultApp()
	if e, ok := h.registry.Get(want); ok && e.StaticDir != "" {
		return e
	}
	if _, loaded := h.warnedOnce.LoadOrStore(want, true); !loaded {
		log.Printf("[server] warning: default-app %q not found in apps-dir; falling back to %q", want, DefaultAppName)
	}
	if e, ok := h.registry.Get(DefaultAppName); ok && e.StaticDir != "" {
		return e
	}
	for _, e := range h.registry.List() {
		if e.StaticDir != "" {
			return e
		}
	}
	return nil
}

func serveManifestJSON(w http.ResponseWriter, entry *appsign.AppEntry) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(entry.Manifest)
}

// ServerOptions configures the HTTP/WS signaling and multi-app server.
type ServerOptions struct {
	Listeners    []net.Listener
	WebPath      string
	Registry     *appsign.AppRegistry
	DefaultApp   string
	MinAnchors   int
	IntroAnchors int
	Transport    cotillartc.TransportOptions
	SeederHealth func() map[string]any
}

// Server wraps a signaling.Hub and multi-app HTTP server.
type Server struct {
	hub         *signaling.Hub
	appsHandler *AppsHandler
	registry    *appsign.AppRegistry
	httpSrv     *http.Server
	listeners   []net.Listener
	seederFn    func() map[string]any
}

// NewServer constructs a Server from opts.
func NewServer(opts ServerOptions) (*Server, error) {
	hub, err := signaling.NewHubWithOptions(opts.MinAnchors, opts.IntroAnchors, opts.Transport)
	if err != nil {
		return nil, err
	}
	s := &Server{
		hub:       hub,
		registry:  opts.Registry,
		listeners: opts.Listeners,
		seederFn:  opts.SeederHealth,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", hub.HandleWS)
	mux.HandleFunc("/health", s.handleHealth)

	switch {
	case opts.WebPath != "":
		mux.Handle("/", NewWebHandler(opts.WebPath))
	case opts.Registry != nil:
		s.appsHandler = NewAppsHandler(opts.Registry, opts.DefaultApp)
		mux.Handle("/", s.appsHandler)
	default:
		mux.Handle("/", http.NotFoundHandler())
	}

	s.httpSrv = &http.Server{Handler: mux}
	return s, nil
}

// Hub returns the underlying signaling Hub.
func (s *Server) Hub() *signaling.Hub { return s.hub }

// AppsHandler returns the multi-app handler (nil when serving a direct -web path).
func (s *Server) AppsHandler() *AppsHandler { return s.appsHandler }

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	anchors := s.hub.Anchors()
	resp := map[string]any{
		"status":         "ok",
		"self":           s.hub.SelfAddr(),
		"anchors":        anchors,
		"anchors_count":  len(anchors),
		"target_anchors": s.hub.TargetPool(),
		"fallback":       len(anchors) == 0,
	}
	if s.registry != nil {
		if s.appsHandler != nil {
			resp["default_app"] = s.appsHandler.DefaultApp()
		}
		appsList := make([]map[string]any, 0)
		for _, e := range s.registry.List() {
			item := map[string]any{
				"name":        e.Name,
				"static":      e.StaticDir != "",
				"auto_signed": e.AutoSigned,
			}
			if e.Manifest != nil {
				item["app_id"] = e.Manifest.AppID
				item["version"] = e.Manifest.Version
				item["seq"] = e.Manifest.Seq
				item["sha256"] = e.Manifest.SHA256
				item["pub_key"] = e.Manifest.PubKey
			}
			appsList = append(appsList, item)
		}
		resp["apps"] = appsList
	}
	if s.seederFn != nil {
		if st := s.seederFn(); st != nil {
			resp["seeder"] = st
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// Serve runs the HTTP/WS server and signaling supervisor until ctx is cancelled or a listener fails.
func (s *Server) Serve(ctx context.Context) error {
	s.hub.StartSupervisor(ctx, DefaultAnchorInterval)
	s.httpSrv.BaseContext = func(net.Listener) context.Context { return ctx }

	shutdownDone := make(chan struct{})
	go func() {
		<-ctx.Done()
		log.Println("Shutting down signaling server...")
		s.hub.Close()
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer shutdownCancel()
		_ = s.httpSrv.Shutdown(shutdownCtx)
		close(shutdownDone)
	}()

	bound := make([]string, 0, len(s.listeners))
	for _, ln := range s.listeners {
		bound = append(bound, ln.Addr().String())
	}
	log.Printf("Cotilla zero-knowledge WebRTC signaling gateway running on %s (min-anchors=%d, intro-anchors=%d)",
		strings.Join(bound, ", "), s.hub.TargetPool(), s.hub.IntroFanout())

	errCh := make(chan error, len(s.listeners))
	var serveWG sync.WaitGroup
	for _, ln := range s.listeners {
		serveWG.Add(1)
		go func(l net.Listener) {
			defer serveWG.Done()
			if err := s.httpSrv.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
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

// RunServerWithListener is a convenience helper for running a server on a single listener.
func RunServerWithListener(ctx context.Context, ln net.Listener, webPath string, minAnchors, introAnchors int, trOpts cotillartc.TransportOptions) error {
	srv, err := NewServer(ServerOptions{
		Listeners:    []net.Listener{ln},
		WebPath:      webPath,
		MinAnchors:   minAnchors,
		IntroAnchors: introAnchors,
		Transport:    trOpts,
	})
	if err != nil {
		_ = ln.Close()
		return err
	}
	return srv.Serve(ctx)
}
