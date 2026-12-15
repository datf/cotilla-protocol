package appsign

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datf/cotilla-protocol/internal/perfcheck"
	"github.com/datf/cotilla-protocol/pkg/cotilla"
)

func TestKeyManagement_LoadOrGenerateAndPermissions(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "state", "publisher.json")

	kf1, generated, err := LoadOrGenerateKey(keyPath)
	if err != nil {
		t.Fatalf("LoadOrGenerateKey (first): %v", err)
	}
	if !generated {
		t.Fatal("expected generated=true on first call")
	}
	if kf1.PubKeyHex == "" || kf1.PrivKeyHex == "" {
		t.Fatal("expected non-empty keypair")
	}

	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("stat keyPath: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0600 {
		t.Fatalf("key permissions = %o, want 0600", perm)
	}

	kf2, generated, err := LoadOrGenerateKey(keyPath)
	if err != nil {
		t.Fatalf("LoadOrGenerateKey (second): %v", err)
	}
	if generated {
		t.Fatal("expected generated=false on second call")
	}
	if kf2 != kf1 {
		t.Fatal("expected identical keypair on reload")
	}
}

func TestSignAndVerifyBundleFile(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "publisher.json")
	kf, _, err := LoadOrGenerateKey(keyPath)
	if err != nil {
		t.Fatalf("LoadOrGenerateKey: %v", err)
	}

	bundlePath := filepath.Join(dir, "app.html")
	if err := os.WriteFile(bundlePath, []byte("<!doctype html><html><body>hello</body></html>"), 0644); err != nil {
		t.Fatalf("write bundle: %v", err)
	}

	manifest, raw, err := SignBundleFile(kf.PrivKeyHex, bundlePath, SignOptions{
		AppID:   "cotilla-webchat",
		Version: "0.2.0",
		Seq:     7,
		TTL:     time.Hour,
	})
	if err != nil {
		t.Fatalf("SignBundleFile: %v", err)
	}
	if len(raw) == 0 || manifest.AppID != "cotilla-webchat" || manifest.Seq != 7 {
		t.Fatalf("unexpected manifest: %+v", manifest)
	}

	manifestPath := filepath.Join(dir, "manifest.json")
	mBytes, _ := json.MarshalIndent(manifest, "", "  ")
	if err := os.WriteFile(manifestPath, mBytes, 0644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	verified, err := VerifyBundleFile(bundlePath, manifestPath, kf.PubKeyHex)
	if err != nil {
		t.Fatalf("VerifyBundleFile: %v", err)
	}
	if verified.SHA256 != manifest.SHA256 {
		t.Fatalf("sha256 mismatch: %s vs %s", verified.SHA256, manifest.SHA256)
	}

	// Wrong pinned pubkey must fail.
	otherPub, _, _ := cotilla.GeneratePublisherKeypair()
	if _, err := VerifyBundleFile(bundlePath, manifestPath, otherPub); err == nil {
		t.Fatal("expected verification failure with wrong pinned pubkey")
	}
}

func TestAppRegistry_MultiSubfolderReadOnlyAppsDirAndAutoSign(t *testing.T) {
	root := t.TempDir()
	appsDir := filepath.Join(root, "apps")
	stateDir := filepath.Join(root, "state")
	outsideDir := filepath.Join(root, "outside")

	// 1. bootstrap/ (static-only, seedable=false)
	bootDir := filepath.Join(appsDir, "bootstrap")
	if err := os.MkdirAll(bootDir, 0755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(bootDir, "index.html"), []byte("<html>bootstrap</html>"), 0644)
	_ = os.WriteFile(filepath.Join(bootDir, "app.json"), []byte(`{"app_id":"bootstrap","seedable":false}`), 0644)

	// 2. webchat/ (static + seedable bundle.html, unsigned -> should auto-sign)
	webchatDir := filepath.Join(appsDir, "webchat")
	if err := os.MkdirAll(webchatDir, 0755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(webchatDir, "index.html"), []byte("<html>webchat-spa</html>"), 0644)
	_ = os.WriteFile(filepath.Join(webchatDir, "bundle.html"), []byte("<html>webchat-bundle</html>"), 0644)
	_ = os.WriteFile(filepath.Join(webchatDir, "app.json"), []byte(`{"app_id":"cotilla-webchat","version":"1.2.3","entry_bundle":"bundle.html","seedable":true}`), 0644)

	// 3. custom/ (pre-signed valid manifest.json -> should preserve AutoSigned=false)
	customDir := filepath.Join(appsDir, "custom")
	if err := os.MkdirAll(customDir, 0755); err != nil {
		t.Fatal(err)
	}
	customBundle := filepath.Join(customDir, "bundle.html")
	_ = os.WriteFile(customBundle, []byte("<html>custom-bundle</html>"), 0644)
	extPub, extPriv, _ := cotilla.GeneratePublisherKeypair()
	extManifest, _, err := SignBundleFile(extPriv, customBundle, SignOptions{AppID: "custom-app", Version: "2.0.0", Seq: 42, TTL: time.Hour})
	if err != nil {
		t.Fatalf("SignBundleFile custom: %v", err)
	}
	extMBytes, _ := json.MarshalIndent(extManifest, "", "  ")
	_ = os.WriteFile(filepath.Join(customDir, "manifest.json"), extMBytes, 0644)

	// 4. Hidden directory and escaping symlink -> both must be ignored
	hiddenDir := filepath.Join(appsDir, ".hidden")
	_ = os.MkdirAll(hiddenDir, 0755)
	_ = os.WriteFile(filepath.Join(hiddenDir, "index.html"), []byte("secret"), 0644)

	_ = os.MkdirAll(outsideDir, 0755)
	_ = os.WriteFile(filepath.Join(outsideDir, "index.html"), []byte("escaped"), 0644)
	_ = os.Symlink(outsideDir, filepath.Join(appsDir, "escape"))

	// Make appsDir read-only (0555) to verify registry never writes inside appsDir.
	if err := os.Chmod(appsDir, 0555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(appsDir, 0755) })

	keyPath := filepath.Join(stateDir, "publisher.json")
	reg, err := NewAppRegistry(RegistryOptions{
		AppsDir:          appsDir,
		PublisherKeyPath: keyPath,
		AutoSign:         true,
		ManifestTTL:      time.Hour,
	})
	if err != nil {
		t.Fatalf("NewAppRegistry: %v", err)
	}

	if _, ok := reg.Get(".hidden"); ok {
		t.Fatal("hidden directory should not be discovered")
	}
	if _, ok := reg.Get("escape"); ok {
		t.Fatal("escaping symlink should not be discovered")
	}

	boot, ok := reg.Get("bootstrap")
	if !ok || boot.StaticDir == "" || boot.Manifest != nil {
		t.Fatalf("unexpected bootstrap entry: %+v (ok=%v)", boot, ok)
	}

	wc, ok := reg.Get("webchat")
	if !ok || wc.StaticDir == "" || wc.Manifest == nil || !wc.AutoSigned {
		t.Fatalf("unexpected webchat entry: %+v (ok=%v)", wc, ok)
	}
	if wc.Manifest.AppID != "cotilla-webchat" || wc.Manifest.Version != "1.2.3" {
		t.Fatalf("unexpected webchat manifest metadata: %+v", wc.Manifest)
	}
	if wc.Manifest.PubKey != reg.PublisherPubKey() {
		t.Fatal("webchat manifest should be signed by registry publisher key")
	}

	cust, ok := reg.Get("custom")
	if !ok || cust.Manifest == nil || cust.AutoSigned {
		t.Fatalf("expected pre-signed custom entry with AutoSigned=false: %+v", cust)
	}
	if cust.Manifest.PubKey != extPub || cust.Manifest.Seq != 42 {
		t.Fatalf("custom manifest should retain external signature: %+v", cust.Manifest)
	}

	if len(reg.SeedableApps()) != 2 {
		t.Fatalf("SeedableApps count = %d, want 2", len(reg.SeedableApps()))
	}

	// Verify publisher.json was created with 0600 in stateDir.
	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("expected publisher.json in stateDir: %v", err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("publisher.json perm = %o, want 0600", info.Mode().Perm())
	}

	// Verify monotonic seq increases on reload.
	firstSeq := wc.Manifest.Seq
	if err := reg.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	wc2, _ := reg.Get("webchat")
	if wc2.Manifest.Seq <= firstSeq {
		t.Fatalf("expected monotonic seq > %d after reload, got %d", firstSeq, wc2.Manifest.Seq)
	}
}

func TestAppRegistry_RenewalLoopAndZeroLeaks(t *testing.T) {
	root := t.TempDir()
	appsDir := filepath.Join(root, "apps")
	webchatDir := filepath.Join(appsDir, "webchat")
	_ = os.MkdirAll(webchatDir, 0755)
	_ = os.WriteFile(filepath.Join(webchatDir, "bundle.html"), []byte("<html>renew</html>"), 0644)

	reg, err := NewAppRegistry(RegistryOptions{
		AppsDir:          appsDir,
		PublisherKeyPath: filepath.Join(root, "state", "publisher.json"),
		AutoSign:         true,
		ManifestTTL:      250 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewAppRegistry: %v", err)
	}

	var renewed atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	reg.StartRenewalLoop(ctx, func(entry *AppEntry) {
		if entry.Name == "webchat" {
			renewed.Add(1)
		}
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && renewed.Load() == 0 {
		time.Sleep(25 * time.Millisecond)
	}
	cancel()
	reg.StopRenewalLoop()

	if renewed.Load() == 0 {
		t.Fatal("expected at least one automatic manifest renewal")
	}
	perfcheck.AssertNoGoroutineLeaks(t)
}
