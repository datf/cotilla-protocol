package appsign

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/datf/cotilla-protocol/pkg/cotilla"
)

// SignOptions configures how an application bundle is signed into an AppManifest.
type SignOptions struct {
	AppID   string
	Channel string
	Version string
	Seq     uint64
	TTL     time.Duration
	MIME    string
	Format  string
}

func (o SignOptions) withDefaults() SignOptions {
	if o.AppID == "" {
		o.AppID = cotilla.DefaultAppID
	}
	if o.Channel == "" {
		o.Channel = cotilla.DefaultAppChannel
	}
	if o.Version == "" {
		o.Version = "1.0.0"
	}
	if o.Seq == 0 {
		o.Seq = 1
	}
	if o.TTL <= 0 {
		o.TTL = 24 * time.Hour
	}
	if o.MIME == "" {
		o.MIME = "text/html; charset=utf-8"
	}
	if o.Format == "" {
		o.Format = cotilla.FormatSingleHTMLV1
	}
	return o
}

// SignBundleFile reads bundlePath, signs its bytes with privHex, and returns the manifest and raw bundle bytes.
func SignBundleFile(privHex, bundlePath string, opts SignOptions) (*cotilla.AppManifest, []byte, error) {
	if privHex == "" {
		return nil, nil, errors.New("private key hex is required")
	}
	if bundlePath == "" {
		return nil, nil, errors.New("bundle path is required")
	}
	bundleData, err := os.ReadFile(bundlePath)
	if err != nil {
		return nil, nil, fmt.Errorf("read bundle %q: %w", bundlePath, err)
	}
	if len(bundleData) == 0 {
		return nil, nil, fmt.Errorf("bundle %q is empty", bundlePath)
	}
	opts = opts.withDefaults()
	manifest, err := cotilla.SignAppBundle(
		privHex,
		opts.AppID,
		opts.Channel,
		opts.Version,
		opts.Seq,
		bundleData,
		opts.MIME,
		opts.Format,
		opts.TTL,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("sign app bundle: %w", err)
	}
	return manifest, bundleData, nil
}

// VerifyBundleFile reads bundlePath and manifestPath and verifies signature, hash, and expiry.
// When pinnedPub is non-empty, the manifest must be signed by pinnedPub.
func VerifyBundleFile(bundlePath, manifestPath, pinnedPub string) (*cotilla.AppManifest, error) {
	if bundlePath == "" || manifestPath == "" {
		return nil, errors.New("bundle path and manifest path are required")
	}
	bundleData, err := os.ReadFile(bundlePath)
	if err != nil {
		return nil, fmt.Errorf("read bundle %q: %w", bundlePath, err)
	}
	manifestData, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("read manifest %q: %w", manifestPath, err)
	}
	var manifest cotilla.AppManifest
	if err := json.Unmarshal(manifestData, &manifest); err != nil {
		return nil, fmt.Errorf("parse manifest %q: %w", manifestPath, err)
	}
	pub := pinnedPub
	if pub == "" {
		pub = manifest.PubKey
	}
	if err := cotilla.VerifyAppBundle(&manifest, bundleData, pub, manifest.AppID, manifest.Channel, manifest.Seq, time.Now().UnixMilli()); err != nil {
		return nil, fmt.Errorf("verify bundle: %w", err)
	}
	return &manifest, nil
}
