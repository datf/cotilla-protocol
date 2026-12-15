package appsign

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/datf/cotilla-protocol/pkg/cotilla"
)

// AppMeta is the optional app.json metadata file placed inside an app subfolder.
type AppMeta struct {
	AppID       string `json:"app_id,omitempty"`
	Version     string `json:"version,omitempty"`
	Channel     string `json:"channel,omitempty"`
	EntryBundle string `json:"entry_bundle,omitempty"`
	DistRoom    string `json:"dist_room,omitempty"`
	Seedable    *bool  `json:"seedable,omitempty"`
}

// AppEntry describes a discovered application subfolder in AppsDir.
type AppEntry struct {
	Name        string               // subfolder name, e.g. "bootstrap", "webchat"
	Dir         string               // absolute path, e.g. "/var/cotilla/webchat"
	StaticDir   string               // served via HTTP when index.html exists
	BundlePath  string               // optional seedable single-file HTML
	DistRoom    string               // distribution room ID (defaults to DefaultDistRoom)
	Manifest    *cotilla.AppManifest // pre-signed or auto-signed manifest (nil if static-only)
	BundleBytes []byte               // loaded bytes for seeding/hashing
	AutoSigned  bool                 // true if signed dynamically by server's publisher key
}

// RegistryOptions configures AppRegistry discovery and automatic signing.
type RegistryOptions struct {
	AppsDir          string
	PublisherKeyPath string
	StateDir         string
	AutoSign         bool
	Channel          string
	ManifestTTL      time.Duration
	DefaultDistRoom  string
}

// AppRegistry manages multi-subfolder app discovery, manifest verification, and auto-signing.
type AppRegistry struct {
	opts     RegistryOptions
	mu       sync.RWMutex
	entries  map[string]*AppEntry
	pubKey   PublisherKeyFile
	hasKey   bool
	lifeMu   sync.Mutex
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	stopped  bool
	stateDir string
}

// NewAppRegistry constructs an AppRegistry and performs an initial scan of opts.AppsDir.
func NewAppRegistry(opts RegistryOptions) (*AppRegistry, error) {
	if opts.AppsDir == "" {
		return nil, errors.New("apps directory is required")
	}
	absApps, err := filepath.Abs(opts.AppsDir)
	if err != nil {
		return nil, fmt.Errorf("resolve apps dir %q: %w", opts.AppsDir, err)
	}
	opts.AppsDir = absApps
	if opts.Channel == "" {
		opts.Channel = cotilla.DefaultAppChannel
	}
	if opts.ManifestTTL <= 0 {
		opts.ManifestTTL = 24 * time.Hour
	}
	if opts.DefaultDistRoom == "" {
		opts.DefaultDistRoom = cotilla.DefaultAppDistRoomID
	}

	stateDir := opts.StateDir
	if stateDir == "" && opts.PublisherKeyPath != "" {
		stateDir = filepath.Dir(opts.PublisherKeyPath)
	}

	r := &AppRegistry{
		opts:     opts,
		entries:  make(map[string]*AppEntry),
		stateDir: stateDir,
	}
	if err := r.Reload(); err != nil {
		return nil, err
	}
	return r, nil
}

// Reload rescans AppsDir, reloads or generates the publisher key as needed, and refreshes entries.
func (r *AppRegistry) Reload() error {
	if r.opts.PublisherKeyPath != "" && r.opts.AutoSign {
		kf, generated, err := LoadOrGenerateKey(r.opts.PublisherKeyPath)
		if err != nil {
			return fmt.Errorf("load/generate publisher key: %w", err)
		}
		if generated {
			log.Printf("[appsign] generated new publisher keypair at %s (pub: %s)", r.opts.PublisherKeyPath, kf.PubKeyHex)
		}
		r.mu.Lock()
		r.pubKey = kf
		r.hasKey = true
		r.mu.Unlock()
	} else if r.opts.PublisherKeyPath != "" {
		if kf, err := LoadKey(r.opts.PublisherKeyPath); err == nil {
			r.mu.Lock()
			r.pubKey = kf
			r.hasKey = true
			r.mu.Unlock()
		}
	}

	rootReal, err := filepath.EvalSymlinks(r.opts.AppsDir)
	if err != nil {
		return fmt.Errorf("inspect apps dir %q: %w", r.opts.AppsDir, err)
	}
	dirEntries, err := os.ReadDir(rootReal)
	if err != nil {
		return fmt.Errorf("read apps dir %q: %w", rootReal, err)
	}

	discovered := make(map[string]*AppEntry)
	for _, de := range dirEntries {
		name := de.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		subPath := filepath.Join(rootReal, name)
		realSub, err := filepath.EvalSymlinks(subPath)
		if err != nil {
			continue
		}
		if !isSubPath(rootReal, realSub) {
			log.Printf("[appsign] skipping %q: symlink escapes apps dir", name)
			continue
		}
		info, err := os.Stat(realSub)
		if err != nil || !info.IsDir() {
			continue
		}
		entry, err := r.loadAppSubdir(name, realSub)
		if err != nil {
			log.Printf("[appsign] warning: skipping app %q: %v", name, err)
			continue
		}
		if entry != nil {
			discovered[name] = entry
		}
	}

	r.mu.Lock()
	r.entries = discovered
	r.mu.Unlock()
	return nil
}

func isSubPath(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func (r *AppRegistry) loadAppSubdir(name, dir string) (*AppEntry, error) {
	meta := readAppMeta(filepath.Join(dir, "app.json"))
	entry := &AppEntry{
		Name:     name,
		Dir:      dir,
		DistRoom: meta.DistRoom,
	}
	if entry.DistRoom == "" {
		entry.DistRoom = r.opts.DefaultDistRoom
	}
	if fileExists(filepath.Join(dir, "index.html")) {
		entry.StaticDir = dir
	}

	seedable := true
	if meta.Seedable != nil {
		seedable = *meta.Seedable
	}
	if seedable {
		bundlePath := detectBundlePath(name, dir, meta.EntryBundle)
		if bundlePath != "" {
			if err := r.populateBundle(entry, bundlePath, meta); err != nil {
				return nil, err
			}
		}
	}

	if entry.StaticDir == "" && entry.Manifest == nil {
		return nil, nil
	}
	return entry, nil
}

func readAppMeta(path string) AppMeta {
	data, err := os.ReadFile(path)
	if err != nil {
		return AppMeta{}
	}
	var m AppMeta
	if err := json.Unmarshal(data, &m); err != nil {
		log.Printf("[appsign] warning: invalid %s: %v", path, err)
		return AppMeta{}
	}
	return m
}

func detectBundlePath(name, dir, explicit string) string {
	candidates := []string{}
	if explicit != "" {
		candidates = append(candidates, explicit)
	}
	candidates = append(candidates, "bundle.html", name+".html")
	for _, rel := range candidates {
		clean := filepath.Clean(rel)
		if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") {
			continue
		}
		full := filepath.Join(dir, clean)
		if fileExists(full) {
			return full
		}
	}
	return ""
}

func (r *AppRegistry) populateBundle(entry *AppEntry, bundlePath string, meta AppMeta) error {
	bundleData, err := os.ReadFile(bundlePath)
	if err != nil {
		return fmt.Errorf("read bundle %q: %w", bundlePath, err)
	}
	if len(bundleData) == 0 {
		return fmt.Errorf("bundle %q is empty", bundlePath)
	}
	entry.BundlePath = bundlePath
	entry.BundleBytes = bundleData

	// 1. Check pre-signed manifest.json next to the bundle.
	manifestPath := filepath.Join(entry.Dir, "manifest.json")
	if m, err := VerifyBundleFile(bundlePath, manifestPath, ""); err == nil {
		entry.Manifest = m
		entry.AutoSigned = false
		return nil
	}

	// 2. Otherwise auto-sign if enabled and key is available.
	r.mu.RLock()
	hasKey := r.hasKey
	kf := r.pubKey
	r.mu.RUnlock()
	if !r.opts.AutoSign || !hasKey {
		return nil
	}

	manifest, err := r.autoSignEntry(entry.Name, bundleData, meta, kf)
	if err != nil {
		return fmt.Errorf("auto-sign %q: %w", entry.Name, err)
	}
	entry.Manifest = manifest
	entry.AutoSigned = true
	return nil
}

func (r *AppRegistry) autoSignEntry(name string, bundleData []byte, meta AppMeta, kf PublisherKeyFile) (*cotilla.AppManifest, error) {
	appID := meta.AppID
	if appID == "" {
		appID = name
	}
	version := meta.Version
	if version == "" {
		version = "1.0.0"
	}
	channel := meta.Channel
	if channel == "" {
		channel = r.opts.Channel
	}

	seq := r.nextMonotonicSeq(name)
	manifest, err := cotilla.SignAppBundle(
		kf.PrivKeyHex,
		appID,
		channel,
		version,
		seq,
		bundleData,
		"text/html; charset=utf-8",
		cotilla.FormatSingleHTMLV1,
		r.opts.ManifestTTL,
	)
	if err != nil {
		return nil, err
	}
	r.persistManifestState(name, seq, manifest)
	return manifest, nil
}

func (r *AppRegistry) nextMonotonicSeq(name string) uint64 {
	nowSeq := uint64(time.Now().Unix())
	if nowSeq == 0 {
		nowSeq = 1
	}
	if r.stateDir == "" {
		return nowSeq
	}
	seqPath := filepath.Join(r.stateDir, "manifests", name+".seq")
	raw, err := os.ReadFile(seqPath)
	if err != nil {
		return nowSeq
	}
	prev, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return nowSeq
	}
	if prev >= nowSeq {
		return prev + 1
	}
	return nowSeq
}

func (r *AppRegistry) persistManifestState(name string, seq uint64, manifest *cotilla.AppManifest) {
	if r.stateDir == "" {
		return
	}
	dir := filepath.Join(r.stateDir, "manifests")
	if err := os.MkdirAll(dir, 0750); err != nil {
		log.Printf("[appsign] warning: create manifest state dir %q: %v", dir, err)
		return
	}
	seqPath := filepath.Join(dir, name+".seq")
	_ = os.WriteFile(seqPath, []byte(strconv.FormatUint(seq, 10)+"\n"), 0640)

	if data, err := json.MarshalIndent(manifest, "", "  "); err == nil {
		manPath := filepath.Join(dir, name+".manifest.json")
		_ = os.WriteFile(manPath, append(data, '\n'), 0644)
	}
}

// Get returns a discovered AppEntry by subfolder name.
func (r *AppRegistry) Get(name string) (*AppEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.entries[name]
	return e, ok
}

// List returns all discovered apps sorted by subfolder name.
func (r *AppRegistry) List() []*AppEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*AppEntry, 0, len(r.entries))
	for _, e := range r.entries {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// SeedableApps returns all apps that have a verified or auto-signed manifest and bundle bytes.
func (r *AppRegistry) SeedableApps() []*AppEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*AppEntry
	for _, e := range r.entries {
		if e.Manifest != nil && len(e.BundleBytes) > 0 {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// PublisherPubKey returns the active publisher public key hex, if loaded.
func (r *AppRegistry) PublisherPubKey() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.pubKey.PubKeyHex
}

// StartRenewalLoop periodically re-signs AutoSigned manifests once they pass 50% of their TTL.
func (r *AppRegistry) StartRenewalLoop(ctx context.Context, onRenew func(entry *AppEntry)) {
	r.lifeMu.Lock()
	if r.stopped {
		r.lifeMu.Unlock()
		return
	}
	interval := r.opts.ManifestTTL / 4
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	loopCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	r.wg.Add(1)
	r.lifeMu.Unlock()

	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				r.renewExpiring(onRenew)
			}
		}
	}()
}

// StopRenewalLoop cancels and waits for the background renewal ticker to exit.
func (r *AppRegistry) StopRenewalLoop() {
	r.lifeMu.Lock()
	r.stopped = true
	cancel := r.cancel
	r.lifeMu.Unlock()
	if cancel != nil {
		cancel()
	}
	r.wg.Wait()
}

func (r *AppRegistry) renewExpiring(onRenew func(entry *AppEntry)) {
	r.mu.Lock()
	if !r.hasKey || !r.opts.AutoSign {
		r.mu.Unlock()
		return
	}
	kf := r.pubKey
	nowMs := time.Now().UnixMilli()
	var renewed []*AppEntry

	for _, e := range r.entries {
		if !e.AutoSigned || e.Manifest == nil || len(e.BundleBytes) == 0 {
			continue
		}
		lifetime := e.Manifest.ExpiresAt - e.Manifest.PublishedAt
		if lifetime <= 0 {
			lifetime = r.opts.ManifestTTL.Milliseconds()
		}
		if nowMs < e.Manifest.PublishedAt+lifetime/2 {
			continue
		}
		meta := readAppMeta(filepath.Join(e.Dir, "app.json"))
		m, err := r.autoSignEntry(e.Name, e.BundleBytes, meta, kf)
		if err != nil {
			log.Printf("[appsign] renew %q failed: %v", e.Name, err)
			continue
		}
		cloned := *e
		cloned.Manifest = m
		r.entries[e.Name] = &cloned
		renewed = append(renewed, &cloned)
	}
	r.mu.Unlock()

	if onRenew != nil {
		for _, e := range renewed {
			onRenew(e)
		}
	}
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}
