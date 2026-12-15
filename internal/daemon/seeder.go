package daemon

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/datf/cotilla-protocol/internal/appsign"
	"github.com/datf/cotilla-protocol/internal/buildinfo"
	"github.com/datf/cotilla-protocol/pkg/cotilla"
	"github.com/datf/cotilla-protocol/pkg/cotillartc"
)

// SeederOptions configures a P2P app bundle seeder daemon.
type SeederOptions struct {
	SignalingURL     string
	Seed             string
	BundlePath       string
	ManifestPath     string
	PublisherKeyPath string
	AutoSign         bool
	AppID            string
	Channel          string
	ManifestTTL      time.Duration
	DistRoomID       string
	DistRoomKey      cotilla.RoomKey
	Registry         *appsign.AppRegistry
	TransportOpts    cotillartc.TransportOptions
}

type seededBundle struct {
	RoomID      string
	RoomKey     cotilla.RoomKey
	Manifest    *cotilla.AppManifest
	BundleBytes []byte
	PinnedPub   string
}

// SeederDaemon runs an isolated Cotilla P2P node that seeds one or more signed app bundles.
type SeederDaemon struct {
	opts        SeederOptions
	id          *cotilla.Identity
	node        *cotilla.Node
	transport   *cotillartc.PionTransport
	distRoomID  string
	distRoomKey cotilla.RoomKey
	mu          sync.RWMutex
	bundles     map[string]*seededBundle // keyed by AppID
	primaryID   string
	solicitCh   chan struct{}
	lifeMu      sync.Mutex
	loopCancel  context.CancelFunc
	loopWG      sync.WaitGroup
	closed      bool
}

// NewSeederDaemon creates a SeederDaemon, loads and verifies/auto-signs configured bundle(s),
// and registers them on an isolated Cotilla node.
func NewSeederDaemon(opts SeederOptions) (*SeederDaemon, error) {
	seederID, err := identityFromSeed(opts.Seed)
	if err != nil {
		return nil, err
	}
	if opts.DistRoomID == "" {
		opts.DistRoomID = cotilla.DefaultAppDistRoomID
	}
	if opts.DistRoomKey == (cotilla.RoomKey{}) {
		opts.DistRoomKey = cotilla.AppDistRoomKeyFor(opts.DistRoomID)
	}
	if opts.Channel == "" {
		opts.Channel = cotilla.DefaultAppChannel
	}
	if opts.ManifestTTL <= 0 {
		opts.ManifestTTL = DefaultManifestTTL
	}

	d := &SeederDaemon{
		opts:        opts,
		id:          seederID,
		distRoomID:  opts.DistRoomID,
		distRoomKey: opts.DistRoomKey,
		bundles:     make(map[string]*seededBundle),
		solicitCh:   make(chan struct{}, 1),
	}

	if err := d.loadBundles(); err != nil {
		return nil, fmt.Errorf("initial bundle load: %w", err)
	}

	tr, err := cotillartc.NewWithOptions(seederID.Address(), opts.TransportOpts, func(from string, data []byte) {
		if d.node != nil {
			d.node.HandleWire(from, data)
		}
	})
	if err != nil {
		return nil, fmt.Errorf("init WebRTC transport: %w", err)
	}
	d.transport = tr

	cfg := cotilla.DefaultConfig()
	d.node = cotilla.NewNode(seederID, d.distRoomID, d.distRoomKey, cfg, d.transport, cotilla.Hooks{
		OnPeerJoined: func(addr string) {
			log.Printf("[Seeder %s] Peer connected: %s", seederID.Address()[:8], addr[:8])
		},
		OnPeerLeft: func(addr string) {
			log.Printf("[Seeder %s] Peer left: %s", seederID.Address()[:8], addr[:8])
		},
		OnAnchorSolicit: func(needed int) {
			select {
			case d.solicitCh <- struct{}{}:
			default:
			}
		},
		OnAnchorDeficit: func(currentAnchors, activePeers int) {
			select {
			case d.solicitCh <- struct{}{}:
			default:
			}
		},
		Log: func(msg string) {
			log.Printf("[Seeder Core] %s", msg)
		},
	})

	d.transport.OnOpen(func(peerAddr string) {
		d.node.AddPeer(peerAddr)
		_ = d.node.RequestCatchUp()
		go d.node.BroadcastPeerInfo()
	})
	d.transport.OnClose(func(peerAddr string) {
		d.node.RemovePeer(peerAddr)
	})

	if err := d.registerAllBundles(); err != nil {
		d.transport.Close()
		return nil, err
	}
	return d, nil
}

func identityFromSeed(seed string) (*cotilla.Identity, error) {
	if seed == "" {
		id, err := cotilla.NewIdentity()
		if err != nil {
			return nil, fmt.Errorf("NewIdentity: %w", err)
		}
		return id, nil
	}
	seedBytes, err := hex.DecodeString(seed)
	if err != nil {
		return nil, fmt.Errorf("invalid hex seed: %w", err)
	}
	id, err := cotilla.NewIdentityFromSeed(seedBytes)
	if err != nil {
		return nil, fmt.Errorf("NewIdentityFromSeed: %w", err)
	}
	return id, nil
}

// Identity returns the seeder's isolated Ed25519 identity.
func (d *SeederDaemon) Identity() *cotilla.Identity { return d.id }

// Node returns the underlying cotilla.Node.
func (d *SeederDaemon) Node() *cotilla.Node { return d.node }

// Transport returns the underlying PionTransport.
func (d *SeederDaemon) Transport() *cotillartc.PionTransport { return d.transport }

// Start begins dialing the signaling server and supervising the P2P mesh.
func (d *SeederDaemon) Start(ctx context.Context) {
	d.lifeMu.Lock()
	if d.closed {
		d.lifeMu.Unlock()
		return
	}
	loopCtx, cancel := context.WithCancel(ctx)
	d.loopCancel = cancel
	d.loopWG.Add(1)
	d.lifeMu.Unlock()

	go func() {
		defer d.loopWG.Done()
		d.bootstrapLoop(loopCtx)
	}()
	d.node.StartMeshSupervisor(loopCtx, 3*time.Second)
}

// Close stops the seeder cleanly and waits boundedly for background loops.
func (d *SeederDaemon) Close() {
	d.lifeMu.Lock()
	if d.closed {
		d.lifeMu.Unlock()
		return
	}
	d.closed = true
	cancel := d.loopCancel
	d.lifeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if d.node != nil {
		d.node.StopMeshSupervisor()
	}
	if d.transport != nil {
		d.transport.Close()
	}
	done := make(chan struct{})
	go func() {
		d.loopWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		buf := make([]byte, 64*1024)
		n := runtime.Stack(buf, true)
		log.Printf("[Seeder] ERROR: Close() timed out waiting for bootstrapLoop after 3s:\n%s", string(buf[:n]))
	}
}

// Reload reloads configured bundles/manifests and re-registers them with the P2P node.
func (d *SeederDaemon) Reload() error {
	if err := d.loadBundles(); err != nil {
		return err
	}
	return d.registerAllBundles()
}

// RegisterAppEntry updates and re-registers a single renewed AppEntry on the P2P node.
func (d *SeederDaemon) RegisterAppEntry(entry *appsign.AppEntry) error {
	if entry == nil || entry.Manifest == nil || len(entry.BundleBytes) == 0 {
		return nil
	}
	roomID := entry.DistRoom
	if roomID == "" {
		roomID = d.distRoomID
	}
	roomKey := d.roomKeyFor(roomID)
	sb := &seededBundle{
		RoomID:      roomID,
		RoomKey:     roomKey,
		Manifest:    entry.Manifest,
		BundleBytes: entry.BundleBytes,
		PinnedPub:   entry.Manifest.PubKey,
	}
	d.mu.Lock()
	d.bundles[entry.Manifest.AppID] = sb
	if d.primaryID == "" {
		d.primaryID = entry.Manifest.AppID
	}
	d.mu.Unlock()
	return d.node.RegisterAppBundle(sb.RoomID, sb.RoomKey, sb.Manifest, sb.BundleBytes, sb.PinnedPub)
}

// HealthStatus returns a JSON-serializable status map for /health.
func (d *SeederDaemon) HealthStatus() map[string]any {
	d.mu.RLock()
	defer d.mu.RUnlock()

	resp := map[string]any{
		"status":          "seeding",
		"address":         d.id.Address(),
		"connected_peers": d.transport.Peers(),
	}

	keys := make([]string, 0, len(d.bundles))
	for k := range d.bundles {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	apps := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		b := d.bundles[k]
		apps = append(apps, map[string]any{
			"app_id":  b.Manifest.AppID,
			"version": b.Manifest.Version,
			"seq":     b.Manifest.Seq,
			"file_id": b.Manifest.FileID,
			"sha256":  b.Manifest.SHA256,
			"pub_key": b.Manifest.PubKey,
			"room_id": b.RoomID,
		})
	}
	resp["apps"] = apps

	if primary, ok := d.bundles[d.primaryID]; ok && primary.Manifest != nil {
		resp["app_id"] = primary.Manifest.AppID
		resp["version"] = primary.Manifest.Version
		resp["seq"] = primary.Manifest.Seq
		resp["file_id"] = primary.Manifest.FileID
		resp["sha256"] = primary.Manifest.SHA256
	}
	return resp
}

func (d *SeederDaemon) roomKeyFor(roomID string) cotilla.RoomKey {
	if roomID == d.distRoomID {
		return d.distRoomKey
	}
	return cotilla.AppDistRoomKeyFor(roomID)
}

func (d *SeederDaemon) loadBundles() error {
	loaded := make(map[string]*seededBundle)
	primary := ""

	if d.opts.Registry != nil {
		for _, entry := range d.opts.Registry.SeedableApps() {
			roomID := entry.DistRoom
			if roomID == "" {
				roomID = d.distRoomID
			}
			loaded[entry.Manifest.AppID] = &seededBundle{
				RoomID:      roomID,
				RoomKey:     d.roomKeyFor(roomID),
				Manifest:    entry.Manifest,
				BundleBytes: entry.BundleBytes,
				PinnedPub:   entry.Manifest.PubKey,
			}
			if primary == "" {
				primary = entry.Manifest.AppID
			}
		}
	}

	if d.opts.BundlePath != "" {
		sb, err := d.loadSingleBundle()
		if err != nil {
			return err
		}
		loaded[sb.Manifest.AppID] = sb
		primary = sb.Manifest.AppID
	}

	if len(loaded) == 0 && d.opts.BundlePath != "" {
		return errors.New("no valid app bundles loaded")
	}

	d.mu.Lock()
	d.bundles = loaded
	d.primaryID = primary
	d.mu.Unlock()
	return nil
}

func (d *SeederDaemon) loadSingleBundle() (*seededBundle, error) {
	bundleData, err := os.ReadFile(d.opts.BundlePath)
	if err != nil {
		return nil, fmt.Errorf("read bundle %q: %w", d.opts.BundlePath, err)
	}
	if len(bundleData) == 0 {
		return nil, fmt.Errorf("bundle %q is empty", d.opts.BundlePath)
	}

	var manifest *cotilla.AppManifest
	switch {
	case d.opts.ManifestPath != "":
		manifest, err = appsign.VerifyBundleFile(d.opts.BundlePath, d.opts.ManifestPath, "")
		if err != nil {
			return nil, fmt.Errorf("verify bundle %q with manifest %q: %w", d.opts.BundlePath, d.opts.ManifestPath, err)
		}
	case d.opts.PublisherKeyPath != "":
		var kf appsign.PublisherKeyFile
		if d.opts.AutoSign {
			var generated bool
			kf, generated, err = appsign.LoadOrGenerateKey(d.opts.PublisherKeyPath)
			if generated {
				log.Printf("[Seeder] generated publisher keypair at %s (pub: %s)", d.opts.PublisherKeyPath, kf.PubKeyHex)
			}
		} else {
			kf, err = appsign.LoadKey(d.opts.PublisherKeyPath)
		}
		if err != nil {
			return nil, err
		}
		appID := d.opts.AppID
		if appID == "" {
			appID = cotilla.DefaultAppID
		}
		manifest, _, err = appsign.SignBundleFile(kf.PrivKeyHex, d.opts.BundlePath, appsign.SignOptions{
			AppID:   appID,
			Channel: d.opts.Channel,
			Version: "1.0.0",
			Seq:     uint64(time.Now().Unix()),
			TTL:     d.opts.ManifestTTL,
		})
		if err != nil {
			return nil, err
		}
	default:
		return nil, errors.New("either -manifest or -publisher-key is required to seed -bundle")
	}

	log.Printf("[Seeder] loaded bundle %s (app=%s, seq=%d, sha256=%s)",
		filepath.Base(d.opts.BundlePath), manifest.AppID, manifest.Seq, manifest.SHA256[:16])

	return &seededBundle{
		RoomID:      d.distRoomID,
		RoomKey:     d.distRoomKey,
		Manifest:    manifest,
		BundleBytes: bundleData,
		PinnedPub:   manifest.PubKey,
	}, nil
}

func (d *SeederDaemon) registerAllBundles() error {
	d.mu.RLock()
	list := make([]*seededBundle, 0, len(d.bundles))
	for _, b := range d.bundles {
		list = append(list, b)
	}
	d.mu.RUnlock()

	for _, b := range list {
		if err := d.node.RegisterAppBundle(b.RoomID, b.RoomKey, b.Manifest, b.BundleBytes, b.PinnedPub); err != nil {
			return fmt.Errorf("RegisterAppBundle(%s): %w", b.Manifest.AppID, err)
		}
	}
	return nil
}

func (d *SeederDaemon) hasGatewayConn() bool {
	if d.node == nil || d.transport == nil {
		return false
	}
	for _, p := range d.transport.Peers() {
		if d.node.IsGatewayPeer(p) {
			return true
		}
	}
	return false
}

func (d *SeederDaemon) bootstrapLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		if d.hasGatewayConn() {
			select {
			case <-ctx.Done():
				return
			case <-d.solicitCh:
				d.node.QueryPeers()
				continue
			case <-time.After(3 * time.Second):
				continue
			}
		}

		if len(d.transport.Peers()) > 0 {
			select {
			case <-ctx.Done():
				return
			case <-d.solicitCh:
			case <-time.After(3 * time.Second):
				continue
			}
		}

		serverAddr, err := cotillartc.DialSignalingWS(
			ctx,
			d.opts.SignalingURL,
			d.id,
			d.transport,
			d.node,
			cotillartc.WithUserAgent(buildinfo.UserAgent("cotilla")),
		)
		if err != nil {
			log.Printf("[Seeder] signaling connection error: %v (retrying...)", err)
		} else {
			log.Printf("[Seeder] connected to signaling gateway %s via WebRTC DataChannel", serverAddr[:8])
			d.node.AddPeer(serverAddr)
			d.node.QueryPeers()
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}
