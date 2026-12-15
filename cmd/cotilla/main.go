// Command cotilla is the unified composable Cotilla runtime binary.
//
// Roles activate strictly from composable parameters (CLI flags or .conf files with 1:1 parity):
//   - -addr:      zero-knowledge 1:1 WebRTC signaling gateway + multi-app HTTP server
//   - -signaling: headless P2P overlay mesh node
//   - -bundle / -seed-dir / -seed-apps: P2P app bundle seeder (standalone or isolated alongside -addr)
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/datf/cotilla-protocol/internal/buildinfo"
	"github.com/datf/cotilla-protocol/internal/daemon"
)

func main() {
	cliCfg := daemon.DefaultConfig()
	daemon.RegisterFlags(flag.CommandLine, &cliCfg)
	flag.Parse()

	if cliCfg.ShowVersion {
		fmt.Printf("cotilla %s\n", buildinfo.String())
		return
	}

	explicitlySet := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) {
		explicitlySet[f.Name] = true
	})

	cfg, err := daemon.ResolveConfig(cliCfg.ConfigPath, explicitlySet, cliCfg)
	if err != nil {
		log.Fatalf("config error: %v", err)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if err := daemon.Run(ctx, cfg, explicitlySet); err != nil {
		log.Fatalf("cotilla error: %v", err)
	}
}
