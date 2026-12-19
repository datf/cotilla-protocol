PODMAN ?= podman
COMPOSE ?= podman compose

.PHONY: all bin build up down test test-svelte test-audio-layout test-browser test-fyne-runner test-fyne-browser test-fyne-av-identity test-fyne-chat-mesh test-fyne clean logs

all: build
	$(COMPOSE) down -v
	$(COMPOSE) up -d
	@status=0; \
		./bin/runner && $(MAKE) test-browser && $(MAKE) test-fyne || status=$$?; \
		$(COMPOSE) down -v; \
		exit $$status

bin:
	mkdir -p bin
	$(MAKE) -C .. web bootstrap-svelte
	rm -rf web && cp -r ../dist/web ./web
	mkdir -p web/svelte && cp ../dist/apps/cotilla-svelte-bootstrap.html ./web/svelte/index.html
	rm -rf dist && mkdir -p dist && cp ../dist/apps/cotilla-svelte.html ../dist/apps/cotilla-svelte.manifest.json ../dist/dev/publisher.json ./dist/
	CGO_ENABLED=0 go build -o bin/cotilla ../cmd/cotilla
	CGO_ENABLED=0 go build -o bin/cotilla-test-client ./client
	go build -o bin/runner ./runner
	go build -o bin/runner-fyne ./runner-fyne

build: bin
	$(PODMAN) build -t cotilla-server:testbench -f Containerfile.server .
	$(PODMAN) build -t cotilla-client:testbench -f Containerfile.client .
	$(PODMAN) build -t cotilla-seeder:testbench -f Containerfile.seeder .
	$(PODMAN) build -t cotilla-fyne:testbench -f Containerfile.fyne ..
	$(PODMAN) build -t cotilla-browser:testbench -f Containerfile.browser .

up: build
	$(COMPOSE) up -d

down:
	$(COMPOSE) down -v

test: bin
	./bin/runner

test-svelte:
	$(PODMAN) run --rm --network testbench_cotilla-bench -e SERVER_URL=http://cotilla-signaling:8080 -e SVELTE_URL=http://cotilla-signaling:8080/svelte/ -e SEEDER_URL=http://cotilla-seeder:8081 -e NATIVE_ALICE_URL=http://cotilla-alice:8080 -e NATIVE_BOB_URL=http://cotilla-bob:8080 -e NATIVE_CHARLIE_URL=http://cotilla-charlie:8080 cotilla-browser:testbench test_svelte.js

test-audio-layout:
	$(PODMAN) run --rm --network testbench_cotilla-bench -e SERVER_URL=http://cotilla-signaling:8080 -e SVELTE_URL=http://cotilla-signaling:8080/svelte/ -e SEEDER_URL=http://cotilla-seeder:8081 cotilla-browser:testbench test_audio_and_layout.js

test-browser: test-svelte test-audio-layout
	$(PODMAN) run --rm --network testbench_cotilla-bench -e SERVER_URL=http://cotilla-signaling:8080 -e NATIVE_ALICE_URL=http://cotilla-alice:8080 -e NATIVE_BOB_URL=http://cotilla-bob:8080 -e NATIVE_CHARLIE_URL=http://cotilla-charlie:8080 cotilla-browser:testbench test.js

test-fyne-runner:
	./bin/runner-fyne

test-fyne-browser:
	$(PODMAN) run --rm --network testbench_cotilla-bench -e SERVER_URL=http://cotilla-signaling:8080 -e SVELTE_URL=http://cotilla-signaling:8080/svelte/ -e SEEDER_URL=http://cotilla-seeder:8081 -e FYNE_ALICE_URL=http://cotilla-fyne-alice:8080 -e FYNE_BOB_URL=http://cotilla-fyne-bob:8080 -e FYNE_CHARLIE_URL=http://cotilla-fyne-charlie:8080 -e FYNE_DAVE_URL=http://cotilla-fyne-dave:8080 cotilla-browser:testbench test_fyne.js

test-fyne-av-identity:
	$(PODMAN) run --rm --network testbench_cotilla-bench -e SERVER_URL=http://cotilla-signaling:8080 -e SVELTE_URL=http://cotilla-signaling:8080/svelte/ -e SEEDER_URL=http://cotilla-seeder:8081 -e FYNE_ALICE_URL=http://cotilla-fyne-alice:8080 -e FYNE_BOB_URL=http://cotilla-fyne-bob:8080 -e FYNE_CHARLIE_URL=http://cotilla-fyne-charlie:8080 -e FYNE_DAVE_URL=http://cotilla-fyne-dave:8080 -e FYNE_EVE_URL=http://cotilla-fyne-eve:8080 cotilla-browser:testbench test_av_identity.js

test-fyne-chat-mesh:
	$(PODMAN) run --rm --network testbench_cotilla-bench -e SERVER_URL=http://cotilla-signaling:8080 -e SVELTE_URL=http://cotilla-signaling:8080/svelte/ -e SEEDER_URL=http://cotilla-seeder:8081 -e FYNE_A_URL=http://cotilla-fyne-alice:8080 -e FYNE_B_URL=http://cotilla-fyne-bob:8080 -e FYNE_C_URL=http://cotilla-fyne-charlie:8080 -e FYNE_D_URL=http://cotilla-fyne-dave:8080 -e FYNE_E_URL=http://cotilla-fyne-eve:8080 -e FYNE_F_URL=http://cotilla-fyne-frank:8080 cotilla-browser:testbench test_chat_mesh.js

test-fyne: test-fyne-runner test-fyne-browser test-fyne-chat-mesh test-fyne-av-identity

logs:
	$(COMPOSE) logs

clean: down
	rm -rf bin web dist
