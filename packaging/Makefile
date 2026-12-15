# Linux distribution packaging via GoReleaser nFPM (deb, rpm, archlinux, apk).
#
# Invoked from repository root via:
#   make package [PACKAGER=deb|rpm|archlinux|apk] [GOARCH=amd64|arm64] [VERSION=v0.1.0]
#   make package-webchat [PACKAGER=deb|rpm|archlinux|apk] [VERSION=v0.1.0]
# or directly from packaging/:
#   make [package|package-webchat] [PACKAGER=deb] [GOARCH=amd64] [VERSION=v0.1.0]

ROOT_DIR := $(abspath $(CURDIR)/..)
DIST_DIR := $(ROOT_DIR)/dist
STAGE_DIR := $(DIST_DIR)/pkg-stage
OUT_DIR := $(DIST_DIR)/packages

GO ?= go
NFPM ?= nfpm
GOARCH ?= $(shell $(GO) env GOARCH)
PACKAGERS ?= deb rpm archlinux apk
PACKAGER ?=
BOOTSTRAP_HTML ?=

VERSION ?= $(shell git -C "$(ROOT_DIR)" describe --tags --always --dirty 2>/dev/null || echo 0.0.0-dev)
COMMIT ?= $(shell git -C "$(ROOT_DIR)" rev-parse --short HEAD 2>/dev/null || echo none)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)

BUILDINFO_PKG := github.com/datf/cotilla-protocol/internal/buildinfo
LDFLAGS := -s -w -X $(BUILDINFO_PKG).Version=$(VERSION) -X $(BUILDINFO_PKG).Commit=$(COMMIT) -X $(BUILDINFO_PKG).Date=$(BUILD_DATE)

STAGE_BIN := $(STAGE_DIR)/cotilla
STAGE_SIGN_BIN := $(STAGE_DIR)/cotilla-sign
STAGE_BOOTSTRAP := $(STAGE_DIR)/index.html
STAGE_WEBCHAT := $(STAGE_DIR)/webchat

.PHONY: all package package-webchat stage-bin stage-bootstrap stage-webchat clean

all: package

## stage-bin: stage linux/$(GOARCH) cotilla and cotilla-sign binaries from release tarball or local build
stage-bin:
	@set -eu; \
	mkdir -p "$(dir $(STAGE_BIN))"; \
	tarball=""; \
	for candidate in "$(DIST_DIR)"/bin/cotilla-*-linux-$(GOARCH).tar.gz "$(DIST_DIR)"/release/cotilla-*-linux-$(GOARCH).tar.gz; do \
		if [ -f "$$candidate" ]; then \
			tarball="$$candidate"; \
			break; \
		fi; \
	done; \
	if [ -n "$$tarball" ]; then \
		echo "Extracting cotilla and cotilla-sign from $$tarball..."; \
		tmp="$(STAGE_DIR)/extract-linux-$(GOARCH)"; \
		rm -rf "$$tmp"; \
		mkdir -p "$$tmp"; \
		tar -xzf "$$tarball" -C "$$tmp"; \
		bin_found="$$(find "$$tmp" -type f -name cotilla | head -n 1)"; \
		sign_found="$$(find "$$tmp" -type f -name cotilla-sign | head -n 1)"; \
		if [ -z "$$bin_found" ] || [ -z "$$sign_found" ]; then \
			echo "ERROR: cotilla or cotilla-sign not found in $$tarball" >&2; \
			exit 1; \
		fi; \
		install -m 0755 "$$bin_found" "$(STAGE_BIN)"; \
		install -m 0755 "$$sign_found" "$(STAGE_SIGN_BIN)"; \
		rm -rf "$$tmp"; \
	else \
		echo "Building cotilla and cotilla-sign for linux/$(GOARCH)..."; \
		CGO_ENABLED=0 GOOS=linux GOARCH="$(GOARCH)" $(GO) -C "$(ROOT_DIR)" build -trimpath -ldflags="$(LDFLAGS)" -o "$(STAGE_BIN)" ./cmd/cotilla; \
		CGO_ENABLED=0 GOOS=linux GOARCH="$(GOARCH)" $(GO) -C "$(ROOT_DIR)" build -trimpath -ldflags="$(LDFLAGS)" -o "$(STAGE_SIGN_BIN)" ./cmd/cotilla-sign; \
	fi

## stage-bootstrap: stage single-file cotilla-bootstrap index.html (without ephemeral dev key)
stage-bootstrap:
	@set -eu; \
	mkdir -p "$(STAGE_DIR)"; \
	if [ -n "$(BOOTSTRAP_HTML)" ] && [ -f "$(BOOTSTRAP_HTML)" ]; then \
		install -m 0644 "$(BOOTSTRAP_HTML)" "$(STAGE_BOOTSTRAP)"; \
		exit 0; \
	fi; \
	wasm_dir="$(DIST_DIR)/wasm"; \
	wasm_tar=""; \
	for candidate in "$(DIST_DIR)"/wasm-artifacts/cotilla-wasm-*.tar.gz "$(DIST_DIR)"/release/cotilla-wasm-*.tar.gz; do \
		if [ -f "$$candidate" ]; then \
			wasm_tar="$$candidate"; \
			break; \
		fi; \
	done; \
	if [ -n "$$wasm_tar" ]; then \
		echo "Extracting WASM core from $$wasm_tar..."; \
		tmp_wasm="$(STAGE_DIR)/wasm-extract"; \
		rm -rf "$$tmp_wasm" "$(STAGE_DIR)/wasm"; \
		mkdir -p "$$tmp_wasm" "$(STAGE_DIR)/wasm"; \
		tar -xzf "$$wasm_tar" -C "$$tmp_wasm"; \
		wasm_bin="$$(find "$$tmp_wasm" -type f -name cotilla.wasm | head -n 1)"; \
		wasm_js="$$(find "$$tmp_wasm" -type f -name wasm_exec.js | head -n 1)"; \
		install -m 0644 "$$wasm_bin" "$(STAGE_DIR)/wasm/cotilla.wasm"; \
		install -m 0644 "$$wasm_js" "$(STAGE_DIR)/wasm/wasm_exec.js"; \
		rm -rf "$$tmp_wasm"; \
		wasm_dir="$(STAGE_DIR)/wasm"; \
	elif [ ! -f "$$wasm_dir/cotilla.wasm" ] || [ ! -f "$$wasm_dir/wasm_exec.js" ]; then \
		$(MAKE) -C "$(ROOT_DIR)" wasm VERSION="$(VERSION)" COMMIT="$(COMMIT)" BUILD_DATE="$(BUILD_DATE)"; \
	fi; \
	if [ ! -f "$(ROOT_DIR)/cotilla-bootstrap/node_modules/.package-lock.json" ]; then \
		npm --prefix "$(ROOT_DIR)/cotilla-bootstrap" ci; \
		touch "$(ROOT_DIR)/cotilla-bootstrap/node_modules/.package-lock.json"; \
	fi; \
	manifest_arg="$${COTILLA_MANIFEST:-}"; \
	if [ -z "$$manifest_arg" ] && [ -z "$${COTILLA_PINNED_PUB_KEY:-}" ]; then \
		printf '{}\n' > "$(STAGE_DIR)/empty-manifest.json"; \
		manifest_arg="$(STAGE_DIR)/empty-manifest.json"; \
	fi; \
	COTILLA_MANIFEST="$$manifest_arg" COTILLA_WASM_DIR="$$wasm_dir" npm --prefix "$(ROOT_DIR)/cotilla-bootstrap" run build; \
	install -m 0644 "$(ROOT_DIR)/cotilla-bootstrap/dist/index.html" "$(STAGE_BOOTSTRAP)"

## stage-webchat: stage standalone Svelte SPA, single-file bundle.html, and app.json into dist/pkg-stage/webchat/
stage-webchat:
	@set -eu; \
	mkdir -p "$(STAGE_DIR)"; \
	wasm_dir="$(DIST_DIR)/wasm"; \
	wasm_tar=""; \
	for candidate in "$(DIST_DIR)"/wasm-artifacts/cotilla-wasm-*.tar.gz "$(DIST_DIR)"/release/cotilla-wasm-*.tar.gz; do \
		if [ -f "$$candidate" ]; then \
			wasm_tar="$$candidate"; \
			break; \
		fi; \
	done; \
	if [ -n "$$wasm_tar" ]; then \
		echo "Extracting WASM core from $$wasm_tar..."; \
		tmp_wasm="$(STAGE_DIR)/wasm-extract"; \
		rm -rf "$$tmp_wasm" "$(STAGE_DIR)/wasm"; \
		mkdir -p "$$tmp_wasm" "$(STAGE_DIR)/wasm"; \
		tar -xzf "$$wasm_tar" -C "$$tmp_wasm"; \
		wasm_bin="$$(find "$$tmp_wasm" -type f -name cotilla.wasm | head -n 1)"; \
		wasm_js="$$(find "$$tmp_wasm" -type f -name wasm_exec.js | head -n 1)"; \
		install -m 0644 "$$wasm_bin" "$(STAGE_DIR)/wasm/cotilla.wasm"; \
		install -m 0644 "$$wasm_js" "$(STAGE_DIR)/wasm/wasm_exec.js"; \
		rm -rf "$$tmp_wasm"; \
		wasm_dir="$(STAGE_DIR)/wasm"; \
	elif [ ! -f "$$wasm_dir/cotilla.wasm" ] || [ ! -f "$$wasm_dir/wasm_exec.js" ]; then \
		$(MAKE) -C "$(ROOT_DIR)" wasm VERSION="$(VERSION)" COMMIT="$(COMMIT)" BUILD_DATE="$(BUILD_DATE)"; \
	fi; \
	if [ ! -f "$(ROOT_DIR)/svelte/node_modules/.modules.yaml" ]; then \
		pnpm --prefix "$(ROOT_DIR)/svelte" install --frozen-lockfile; \
		touch "$(ROOT_DIR)/svelte/node_modules/.modules.yaml"; \
	fi; \
	COTILLA_WASM_DIR="$$wasm_dir" pnpm --prefix "$(ROOT_DIR)/svelte" run build; \
	COTILLA_WASM_DIR="$$wasm_dir" pnpm --prefix "$(ROOT_DIR)/svelte" run build:singlefile; \
	rm -rf "$(STAGE_WEBCHAT)"; \
	mkdir -p "$(STAGE_WEBCHAT)"; \
	cp -R "$(ROOT_DIR)/svelte/build/." "$(STAGE_WEBCHAT)/"; \
	install -m 0644 "$(ROOT_DIR)/svelte/dist-singlefile/singlefile.html" "$(STAGE_WEBCHAT)/bundle.html"; \
	raw_ver="$(VERSION)"; \
	app_ver="$${raw_ver#v}"; \
	printf '{"app_id":"cotilla-webchat","version":"%s","channel":"stable","entry_bundle":"bundle.html","seedable":true}\n' "$$app_ver" > "$(STAGE_WEBCHAT)/app.json"

## package: build Linux cotilla packages via nfpm into dist/packages/
package: stage-bin stage-bootstrap
	@set -eu; \
	if ! command -v $(NFPM) >/dev/null 2>&1; then \
		echo "ERROR: $(NFPM) not found in PATH (install with: go install github.com/goreleaser/nfpm/v2/cmd/nfpm@latest)" >&2; \
		exit 1; \
	fi; \
	raw_ver="$(VERSION)"; \
	pkg_ver="$${raw_ver#v}"; \
	case "$$pkg_ver" in \
		[0-9]*.[0-9]*.[0-9]*) ;; \
		*) \
			safe="$$(printf '%s' "$$pkg_ver" | tr -cs '0-9A-Za-z.-' '-' | sed 's/^-//;s/-$$//')"; \
			pkg_ver="0.0.0-dev.$${safe:-local}"; \
			;; \
	esac; \
	mkdir -p "$(OUT_DIR)"; \
	formats="$(if $(PACKAGER),$(PACKAGER),$(PACKAGERS))"; \
	for fmt in $$formats; do \
		echo "Packaging cotilla ($$fmt/$(GOARCH), version=$$pkg_ver)..."; \
		VERSION="$$pkg_ver" \
		GOARCH="$(GOARCH)" \
		$(NFPM) package --config nfpm.yaml --packager "$$fmt" --target "$(OUT_DIR)/"; \
	done; \
	ls -lh "$(OUT_DIR)"

## package-webchat: build arch-independent cotilla-webchat packages via nfpm into dist/packages/
package-webchat: stage-webchat
	@set -eu; \
	if ! command -v $(NFPM) >/dev/null 2>&1; then \
		echo "ERROR: $(NFPM) not found in PATH (install with: go install github.com/goreleaser/nfpm/v2/cmd/nfpm@latest)" >&2; \
		exit 1; \
	fi; \
	raw_ver="$(VERSION)"; \
	pkg_ver="$${raw_ver#v}"; \
	case "$$pkg_ver" in \
		[0-9]*.[0-9]*.[0-9]*) ;; \
		*) \
			safe="$$(printf '%s' "$$pkg_ver" | tr -cs '0-9A-Za-z.-' '-' | sed 's/^-//;s/-$$//')"; \
			pkg_ver="0.0.0-dev.$${safe:-local}"; \
			;; \
	esac; \
	mkdir -p "$(OUT_DIR)"; \
	formats="$(if $(PACKAGER),$(PACKAGER),$(PACKAGERS))"; \
	for fmt in $$formats; do \
		echo "Packaging cotilla-webchat ($$fmt/all, version=$$pkg_ver)..."; \
		VERSION="$$pkg_ver" \
		$(NFPM) package --config nfpm-webchat.yaml --packager "$$fmt" --target "$(OUT_DIR)/"; \
	done; \
	ls -lh "$(OUT_DIR)"

clean:
	rm -rf "$(STAGE_DIR)" "$(OUT_DIR)"
