// Package appsign provides Ed25519 publisher key management, bundle signing/verification,
// and multi-subfolder application discovery with automatic manifest signing.
package appsign

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/datf/cotilla-protocol/pkg/cotilla"
)

// PublisherKeyFile is the on-disk JSON representation of an Ed25519 publisher keypair.
type PublisherKeyFile struct {
	PubKeyHex  string `json:"pub_hex"`
	PrivKeyHex string `json:"priv_hex"`
}

// LoadKey reads and validates a publisher keypair JSON file from path.
func LoadKey(path string) (PublisherKeyFile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return PublisherKeyFile{}, fmt.Errorf("read key file %q: %w", path, err)
	}
	var kf PublisherKeyFile
	if err := json.Unmarshal(data, &kf); err != nil {
		return PublisherKeyFile{}, fmt.Errorf("parse key file %q: %w", path, err)
	}
	if kf.PrivKeyHex == "" || kf.PubKeyHex == "" {
		return PublisherKeyFile{}, fmt.Errorf("key file %q is missing pub_hex or priv_hex", path)
	}
	return kf, nil
}

// SaveKey writes kf atomically to path with 0600 permissions, creating parent directories (0750) if needed.
func SaveKey(path string, kf PublisherKeyFile) error {
	if kf.PrivKeyHex == "" || kf.PubKeyHex == "" {
		return errors.New("cannot save empty publisher keypair")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return fmt.Errorf("create key directory %q: %w", dir, err)
	}
	data, err := json.MarshalIndent(kf, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal keypair: %w", err)
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(dir, ".publisher-key-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp key file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return fmt.Errorf("chmod temp key file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("write temp key file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("sync temp key file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close temp key file: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename key file to %q: %w", path, err)
	}
	return nil
}

// LoadOrGenerateKey loads the publisher keypair at path, or generates and persists a new one if missing.
// It returns generated=true when a new keypair was created.
func LoadOrGenerateKey(path string) (PublisherKeyFile, bool, error) {
	if path == "" {
		return PublisherKeyFile{}, false, errors.New("publisher key path is empty")
	}
	kf, err := LoadKey(path)
	if err == nil {
		return kf, false, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return PublisherKeyFile{}, false, err
	}
	pub, priv, err := cotilla.GeneratePublisherKeypair()
	if err != nil {
		return PublisherKeyFile{}, false, fmt.Errorf("generate publisher keypair: %w", err)
	}
	kf = PublisherKeyFile{PubKeyHex: pub, PrivKeyHex: priv}
	if err := SaveKey(path, kf); err != nil {
		return PublisherKeyFile{}, false, err
	}
	return kf, true, nil
}
