MODULE := github.com/peerpolis/peerpolis
PROTO_DIR := proto
PROTO_FILES := $(PROTO_DIR)/peerpolis/v1/core.proto $(PROTO_DIR)/peerpolis/v1/api.proto

COMMANDS := peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui
PLATFORMS := linux/amd64 linux/arm64 windows/amd64 darwin/arm64
TEST_COUNT ?=

# Shared build caches across sibling worktrees. Override explicitly only when a
# truly isolated cache is required; per-milestone caches defeat reuse.
BUILD_CACHE_ROOT ?= $(abspath ..)
GOCACHE ?= $(BUILD_CACHE_ROOT)/.gocache
export GOCACHE

.PHONY: proto proto-check version version-check verify-tooling version-check-test version-surfaces cache-status build bin test test-cold test-race test-race-cold fmt vet check clean cross-check chaos-test chaos-docker release-build verify verify-full hooks-install milestone-start milestone-status milestone-finish milestone-abort workflow-test

proto:
	@mkdir -p pkg/protocol/v1
	protoc -I $(PROTO_DIR) \
		--go_out=. --go_opt=module=$(MODULE) \
		--go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
		$(PROTO_FILES)

proto-check:
	./scripts/proto-gate.sh --check

version:
	CGO_ENABLED=0 go run ./internal/version/versiongen

version-check:
	./scripts/version-check.sh

cache-status:
	./scripts/cache-status.sh

verify-tooling:
	./scripts/verify-tooling.sh

version-check-test:
	./scripts/version-check-test.sh
	./scripts/version-policy-test.sh

version-surfaces:
	./scripts/verify-version-surfaces.sh

build:
	CGO_ENABLED=0 go build ./...

bin:
	./scripts/build-binaries.sh

hooks-install:
	./scripts/install-git-hooks.sh

milestone-start:
	@if [ -z "$(ID)" ]; then echo "usage: make milestone-start ID=<id> [SLUG=<slug>]" >&2; exit 2; fi
	./scripts/milestone.sh start "$(ID)" $(if $(SLUG),"$(SLUG)",)

milestone-status:
	./scripts/milestone.sh status

milestone-finish:
	@if [ -z "$(ID)" ]; then echo "usage: make milestone-finish ID=<id>" >&2; exit 2; fi
	./scripts/milestone.sh finish "$(ID)"

milestone-abort:
	@if [ -z "$(ID)" ]; then echo "usage: make milestone-abort ID=<id> [FORCE=1]" >&2; exit 2; fi
	./scripts/milestone.sh abort "$(ID)" $(if $(filter 1,$(FORCE)),--force,)

workflow-test:
	./scripts/milestone-workflow-test.sh
	./scripts/verify-smart-test.sh

test:
	CGO_ENABLED=0 go test $(TEST_COUNT) ./...

test-cold:
	CGO_ENABLED=0 go test -count=1 ./...

test-race:
	go test -race $(TEST_COUNT) ./pkg/... ./internal/... ./cmd/... ./testbed/...

test-race-cold:
	go test -race -count=1 ./pkg/... ./internal/... ./cmd/... ./testbed/...

fmt:
	gofmt -s -w .

vet:
	go vet ./...

check: proto version-check build test test-race vet

verify:
	./scripts/verify-smart.sh
	./scripts/verify-state.sh write bin

verify-full:
	VERIFY_FULL=1 TEST_COUNT=-count=1 $(MAKE) check bin
	./scripts/verify-state.sh write bin

cross-check:
	@set -eu; \
	for platform in $(PLATFORMS); do \
		goos=$${platform%/*}; goarch=$${platform#*/}; \
		for cmd in $(COMMANDS); do \
			echo "cross-build $$cmd for $$goos/$$goarch"; \
			GOOS=$$goos GOARCH=$$goarch CGO_ENABLED=0 go build -trimpath -buildvcs=false -o /dev/null ./cmd/$$cmd; \
		done; \
	done

chaos-test:
	CGO_ENABLED=0 go test -count=1 -v ./testbed/chaos/
	go test -race -count=1 ./testbed/chaos/

chaos-docker:
	./testbed/run-chaos.sh --scenario all

release-build:
	./scripts/release.sh

clean:
	rm -rf bin/ dist/ peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui
