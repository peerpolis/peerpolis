MODULE := github.com/peerpolis/peerpolis
PROTO_DIR := proto
PROTO_FILES := $(PROTO_DIR)/peerpolis/v1/core.proto $(PROTO_DIR)/peerpolis/v1/api.proto

COMMANDS := peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui
PLATFORMS := linux/amd64 linux/arm64 windows/amd64 darwin/arm64

.PHONY: proto proto-check version version-check version-check-test version-surfaces build bin test test-race fmt vet check clean cross-check chaos-test chaos-docker release-build hooks-install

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

version-check-test:
	./scripts/version-check-test.sh

version-surfaces:
	./scripts/verify-version-surfaces.sh

build:
	CGO_ENABLED=0 go build ./...

bin:
	./scripts/build-binaries.sh

hooks-install:
	./scripts/install-git-hooks.sh

test:
	CGO_ENABLED=0 go test -count=1 ./...

test-race:
	go test -race -count=1 ./pkg/... ./internal/... ./cmd/... ./testbed/...

fmt:
	gofmt -s -w .

vet:
	go vet ./...

check: proto version-check build test test-race vet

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
