// Command cotilla-sign generates Ed25519 publisher keypairs and signs or verifies Cotilla app bundles.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/datf/cotilla-protocol/internal/appsign"
	"github.com/datf/cotilla-protocol/internal/buildinfo"
	"github.com/datf/cotilla-protocol/pkg/cotilla"
)

func main() {
	var (
		showVersion  = flag.Bool("version", false, "Print version and exit")
		keygenMode   = flag.Bool("keygen", false, "Generate an Ed25519 publisher keypair and exit")
		keyOut       = flag.String("key-out", "publisher.json", "Output path for -keygen (use '-' for stdout)")
		signMode     = flag.Bool("sign", false, "Sign an application bundle and output AppManifest JSON")
		verifyMode   = flag.Bool("verify", false, "Verify an application bundle against its AppManifest JSON")
		bundlePath   = flag.String("bundle", "", "Path to the application bundle HTML file")
		keyFile      = flag.String("key-file", "publisher.json", "Path to publisher keypair JSON file")
		privHex      = flag.String("priv", "", "Raw hex Ed25519 private key override for -sign")
		manifestPath = flag.String("manifest", "", "Path to AppManifest JSON for -verify")
		pinnedPub    = flag.String("pub", "", "Optional pinned Ed25519 public key hex for -verify")
		outPath      = flag.String("out", "", "Output path for signed manifest JSON (default: stdout)")
		appID        = flag.String("app-id", cotilla.DefaultAppID, "Application ID")
		channel      = flag.String("channel", cotilla.DefaultAppChannel, "Distribution channel (e.g. stable)")
		appVersion   = flag.String("app-version", "1.0.0", "Application version (alias: -bundle-version)")
		seq          = flag.Uint64("seq", 1, "Monotonic sequence number for rolling updates")
		ttl          = flag.Duration("ttl", 24*time.Hour, "Manifest validity duration")
	)
	flag.Parse()

	if *showVersion {
		fmt.Printf("cotilla-sign %s\n", buildinfo.String())
		return
	}

	switch {
	case *keygenMode:
		runKeygen(*keyOut)
	case *signMode:
		runSign(*bundlePath, *keyFile, *privHex, *outPath, appsign.SignOptions{
			AppID:   *appID,
			Channel: *channel,
			Version: *appVersion,
			Seq:     *seq,
			TTL:     *ttl,
		})
	case *verifyMode:
		runVerify(*bundlePath, *manifestPath, *pinnedPub)
	default:
		fmt.Fprintf(os.Stderr, "Usage: cotilla-sign (-keygen | -sign | -verify | -version) [flags]\n")
		flag.PrintDefaults()
		os.Exit(2)
	}
}

func runKeygen(keyOut string) {
	pub, priv, err := cotilla.GeneratePublisherKeypair()
	if err != nil {
		log.Fatalf("keygen failed: %v", err)
	}
	kf := appsign.PublisherKeyFile{PubKeyHex: pub, PrivKeyHex: priv}
	if keyOut == "" || keyOut == "-" {
		data, _ := json.MarshalIndent(kf, "", "  ")
		fmt.Println(string(data))
		return
	}
	if err := appsign.SaveKey(keyOut, kf); err != nil {
		log.Fatalf("write key file %s: %v", keyOut, err)
	}
	log.Printf("Generated publisher keypair saved to %s (pub: %s)", keyOut, pub)
}

func runSign(bundlePath, keyFile, privHex, outPath string, opts appsign.SignOptions) {
	if bundlePath == "" {
		log.Fatal("-bundle is required for -sign mode")
	}
	actualPriv := privHex
	if actualPriv == "" {
		kf, err := appsign.LoadKey(keyFile)
		if err != nil {
			log.Fatalf("load key file: %v", err)
		}
		actualPriv = kf.PrivKeyHex
	}
	manifest, _, err := appsign.SignBundleFile(actualPriv, bundlePath, opts)
	if err != nil {
		log.Fatalf("sign bundle: %v", err)
	}
	outJSON, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		log.Fatalf("marshal manifest: %v", err)
	}
	if outPath == "" || outPath == "-" {
		fmt.Println(string(outJSON))
		return
	}
	if err := os.WriteFile(outPath, append(outJSON, '\n'), 0644); err != nil {
		log.Fatalf("write manifest %s: %v", outPath, err)
	}
	log.Printf("Signed manifest saved to %s (app: %s, seq: %d, sha256: %s)", outPath, manifest.AppID, manifest.Seq, manifest.SHA256[:16])
}

func runVerify(bundlePath, manifestPath, pinnedPub string) {
	if bundlePath == "" || manifestPath == "" {
		log.Fatal("-bundle and -manifest are required for -verify mode")
	}
	manifest, err := appsign.VerifyBundleFile(bundlePath, manifestPath, pinnedPub)
	if err != nil {
		log.Fatalf("verification failed: %v", err)
	}
	fmt.Printf("OK app=%s version=%s channel=%s seq=%d pub=%s sha256=%s\n",
		manifest.AppID, manifest.Version, manifest.Channel, manifest.Seq, manifest.PubKey[:16], manifest.SHA256[:16])
}
