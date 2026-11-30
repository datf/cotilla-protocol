# Linux distribution packaging via GoReleaser nFPM (deb, rpm, archlinux, apk).
#
# Invoked from repository root via:
#   make package [PACKAGER=deb|rpm|archlinux|apk] [GOARCH=amd64|arm64] [VERSION=v0.1.0]
# or directly from packaging/:
#   make [PACKAGER=deb] [GOARCH=amd64] [VERSION=v0.1.0]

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

STAGE_BIN := $(STAGE_DIR)/cotilla-server
STAGE_BOOTSTRAP := $(STAGE_DIR)/index.html

.PHONY: all package stage-bin stage-bootstrap clean

all: package

## stage-bin: stage linux/$(GOARCH) cotilla-server binary from release tarball or local build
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
		echo "Extracting cotilla-server from $$tarball..."; \
		tmp="$(STAGE_DIR)/extract-linux-$(GOARCH)"; \
		rm -rf "$$tmp"; \
		mkdir -p "$$tmp"; \
		tar -xzf "$$tarball" -C "$$tmp"; \
		bin_found="$$(find "$$tmp" -type f -name cotilla-server | head -n 1)"; \
		if [ -z "$$bin_found" ]; then \
			echo "ERROR: cotilla-server not found in $$tarball" >&2; \
			exit 1; \
		fi; \
		install -m 0755 "$$bin_found" "$(STAGE_BIN)"; \
		rm -rf "$$tmp"; \
	else \
		echo "Building cotilla-server for linux/$(GOARCH)..."; \
		CGO_ENABLED=0 GOOS=linux GOARCH="$(GOARCH)" $(GO) -C "$(ROOT_DIR)" build -trimpath -ldflags="$(LDFLAGS)" -o "$(STAGE_BIN)" ./cmd/server; \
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

## package: build Linux packages via nfpm into dist/packages/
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

clean:
	rm -rf "$(STAGE_DIR)" "$(OUT_DIR)"
