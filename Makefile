MODULE := github.com/peerpolis/peerpolis
PROTO_DIR := proto
PROTO_FILES := $(PROTO_DIR)/peerpolis/v1/core.proto $(PROTO_DIR)/peerpolis/v1/api.proto

.PHONY: proto build test test-race fmt vet check clean

proto:
	@mkdir -p pkg/protocol/v1
	protoc -I $(PROTO_DIR) \
		--go_out=. --go_opt=module=$(MODULE) \
		--go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
		$(PROTO_FILES)

build:
	CGO_ENABLED=0 go build ./...

test:
	CGO_ENABLED=0 go test -count=1 ./...

test-race:
	go test -race -count=1 ./pkg/... ./internal/... ./cmd/...

fmt:
	gofmt -s -w .

vet:
	go vet ./...

check: proto build test test-race vet

clean:
	rm -rf bin/ peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui
