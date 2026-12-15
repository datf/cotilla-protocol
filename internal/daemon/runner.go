package daemon

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/datf/cotilla-protocol/internal/appsign"
	"github.com/datf/cotilla-protocol/pkg/cotilla"
)

// Run executes the unified cotilla daemon according to cfg until ctx is cancelled.
// It handles SIGHUP hot-reloading of configuration/apps/manifests and graceful shutdown.
func Run(ctx context.Context, cfg Config, explicitlySet map[string]bool) error {
	if err := cfg.Validate(); err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var pprofSrv *http.Server
	if cfg.Pprof != "" {
		pprofSrv = startPprofServer(cfg.Pprof)
		defer func() {
			sCtx, sCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer sCancel()
			_ = pprofSrv.Shutdown(sCtx)
		}()
	}

	var (
		registry *appsign.AppRegistry
		srv      *Server
		seeder   *SeederDaemon
		node     *NodeDaemon
	)

	// Determine app registry directory (if apps-dir or seed-dir is configured).
	regDir := cfg.AppsDir
	if regDir == "" && cfg.SeedDir != "" {
		regDir = cfg.SeedDir
	}
	if regDir != "" && (cfg.Web == "" || cfg.SeedApps || cfg.SeedDir != "") {
		var err error
		registry, err = appsign.NewAppRegistry(appsign.RegistryOptions{
			AppsDir:          regDir,
			PublisherKeyPath: cfg.PublisherKey,
			AutoSign:         cfg.AutoSign,
			Channel:          cfg.Channel,
			ManifestTTL:      cfg.ManifestTTL,
			DefaultDistRoom:  cfg.DistRoom,
		})
		if err != nil {
			return fmt.Errorf("init app registry: %w", err)
		}
		defer registry.StopRenewalLoop()
	}

	// Build seeder room key if seeder is enabled.
	var distRoomKey cotilla.RoomKey
	if cfg.HasSeeder() {
		distRoomKey = cotilla.AppDistRoomKeyFor(cfg.DistRoom)
		if cfg.DistKey != "" {
			parsed, err := cotilla.ParseRoomKey(cfg.DistKey)
			if err != nil {
				return fmt.Errorf("invalid dist-key: %w", err)
			}
			distRoomKey = parsed
		}
	}

	// 1. Server mode (optionally paired with isolated co-located seeder).
	if cfg.HasServer() {
		listeners, err := OpenListeners(cfg.Addr)
		if err != nil {
			return err
		}

		var seederHealthFn func() map[string]any
		if cfg.HasSeeder() {
			sigURL := cfg.Signaling
			if sigURL == "" {
				sigURL = localWSURL(listeners)
			}
			seederReg := registry
			if cfg.SeedDir != "" && cfg.SeedDir != regDir {
				seederReg, err = appsign.NewAppRegistry(appsign.RegistryOptions{
					AppsDir:          cfg.SeedDir,
					PublisherKeyPath: cfg.PublisherKey,
					AutoSign:         cfg.AutoSign,
					Channel:          cfg.Channel,
					ManifestTTL:      cfg.ManifestTTL,
					DefaultDistRoom:  cfg.DistRoom,
				})
				if err != nil {
					closeListeners(listeners)
					return fmt.Errorf("init seed-dir registry: %w", err)
				}
				defer seederReg.StopRenewalLoop()
			}
			seeder, err = NewSeederDaemon(SeederOptions{
				SignalingURL:     sigURL,
				Seed:             cfg.Seed,
				BundlePath:       cfg.Bundle,
				ManifestPath:     cfg.Manifest,
				PublisherKeyPath: cfg.PublisherKey,
				AutoSign:         cfg.AutoSign,
				AppID:            cfg.AppID,
				Channel:          cfg.Channel,
				ManifestTTL:      cfg.ManifestTTL,
				DistRoomID:       cfg.DistRoom,
				DistRoomKey:      distRoomKey,
				Registry:         seederReg,
				TransportOpts:    cfg.SeederTransportOptions(),
			})
			if err != nil {
				closeListeners(listeners)
				return fmt.Errorf("init embedded seeder: %w", err)
			}
			defer seeder.Close()
			seederHealthFn = seeder.HealthStatus
		}

		srv, err = NewServer(ServerOptions{
			Listeners:    listeners,
			WebPath:      cfg.Web,
			Registry:     registry,
			DefaultApp:   cfg.DefaultApp,
			MinAnchors:   cfg.MinAnchors,
			IntroAnchors: cfg.IntroAnchors,
			Transport:    cfg.TransportOptions(),
			SeederHealth: seederHealthFn,
		})
		if err != nil {
			closeListeners(listeners)
			return err
		}

		if registry != nil {
			registry.StartRenewalLoop(runCtx, func(entry *appsign.AppEntry) {
				if seeder != nil {
					_ = seeder.RegisterAppEntry(entry)
				}
			})
		}

		stopSIGHUP := startReloadHandler(runCtx, cfg, explicitlySet, registry, srv, seeder)
		defer stopSIGHUP()

		if seeder != nil {
			seeder.Start(runCtx)
		}
		return srv.Serve(runCtx)
	}

	// 2. Standalone Seeder mode.
	if cfg.HasSeeder() {
		var err error
		seeder, err = NewSeederDaemon(SeederOptions{
			SignalingURL:     cfg.Signaling,
			Seed:             cfg.Seed,
			BundlePath:       cfg.Bundle,
			ManifestPath:     cfg.Manifest,
			PublisherKeyPath: cfg.PublisherKey,
			AutoSign:         cfg.AutoSign,
			AppID:            cfg.AppID,
			Channel:          cfg.Channel,
			ManifestTTL:      cfg.ManifestTTL,
			DistRoomID:       cfg.DistRoom,
			DistRoomKey:      distRoomKey,
			Registry:         registry,
			TransportOpts:    cfg.TransportOptions(),
		})
		if err != nil {
			return fmt.Errorf("init seeder: %w", err)
		}
		defer seeder.Close()

		if registry != nil {
			registry.StartRenewalLoop(runCtx, func(entry *appsign.AppEntry) {
				_ = seeder.RegisterAppEntry(entry)
			})
		}
		stopSIGHUP := startReloadHandler(runCtx, cfg, explicitlySet, registry, nil, seeder)
		defer stopSIGHUP()

		seeder.Start(runCtx)
		return serveOptionalHealthUntilCancel(runCtx, cfg.Health, seeder.HealthStatus)
	}

	// 3. Standalone Headless Overlay Node mode.
	id, err := nodeIdentityFromSeed(cfg.Seed)
	if err != nil {
		return err
	}
	dummyKey, _ := cotilla.GenerateRoomKey()
	node, err = NewNodeDaemon(id, cfg.Signaling, cfg.TransportOptions(), "network-mesh", dummyKey, cotilla.Hooks{})
	if err != nil {
		return fmt.Errorf("init node daemon: %w", err)
	}
	defer node.Close()

	node.Start(runCtx, 3*time.Second)
	return serveOptionalHealthUntilCancel(runCtx, cfg.Health, node.HealthStatus)
}

func nodeIdentityFromSeed(seed string) (*cotilla.Identity, error) {
	if seed == "" {
		return cotilla.NewIdentity()
	}
	seedBytes, err := hex.DecodeString(seed)
	if err != nil {
		seedBytes = []byte(seed)
	}
	return cotilla.NewIdentityFromSeed(seedBytes)
}

func localWSURL(listeners []net.Listener) string {
	for _, ln := range listeners {
		if tcpAddr, ok := ln.Addr().(*net.TCPAddr); ok {
			if tcpAddr.IP.To4() != nil || tcpAddr.IP.IsUnspecified() {
				return fmt.Sprintf("ws://127.0.0.1:%d/ws", tcpAddr.Port)
			}
		}
	}
	if len(listeners) > 0 {
		if tcpAddr, ok := listeners[0].Addr().(*net.TCPAddr); ok {
			return fmt.Sprintf("ws://[::1]:%d/ws", tcpAddr.Port)
		}
	}
	return "ws://127.0.0.1:49265/ws"
}

func closeListeners(listeners []net.Listener) {
	for _, ln := range listeners {
		_ = ln.Close()
	}
}

func startReloadHandler(ctx context.Context, baseCfg Config, explicitlySet map[string]bool, reg *appsign.AppRegistry, srv *Server, seeder *SeederDaemon) func() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGHUP)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-sigCh:
				log.Println("[cotilla] SIGHUP received: reloading configuration and apps...")
				if baseCfg.ConfigPath != "" && srv != nil && srv.AppsHandler() != nil {
					if reloaded, err := ResolveConfig(baseCfg.ConfigPath, explicitlySet, baseCfg); err == nil {
						srv.AppsHandler().SetDefaultApp(reloaded.DefaultApp)
					} else {
						log.Printf("[cotilla] config reload failed: %v", err)
					}
				}
				if reg != nil {
					if err := reg.Reload(); err != nil {
						log.Printf("[cotilla] app registry reload failed: %v", err)
					}
				}
				if seeder != nil {
					if err := seeder.Reload(); err != nil {
						log.Printf("[cotilla] seeder reload failed: %v", err)
					}
				}
			}
		}
	}()
	return func() {
		signal.Stop(sigCh)
	}
}

func serveOptionalHealthUntilCancel(ctx context.Context, healthAddr string, statusFn func() map[string]any) error {
	if healthAddr == "" {
		<-ctx.Done()
		return nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(statusFn())
	})
	srv := &http.Server{
		Addr:    healthAddr,
		Handler: mux,
	}
	errCh := make(chan error, 1)
	go func() {
		log.Printf("[cotilla] health server listening on %s", healthAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		sCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(sCtx)
		return nil
	case err := <-errCh:
		return err
	}
}

func startPprofServer(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		log.Printf("[pprof] listening on %s (/debug/pprof/goroutineleak, /debug/pprof/heap)", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[pprof] error: %v", err)
		}
	}()
	return srv
}
