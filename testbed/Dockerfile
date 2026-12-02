# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# Stage 1: pure-Go (CGO_ENABLED=0) build of all PeerPolis testbed binaries.
# ---------------------------------------------------------------------------
FROM golang:1.26-alpine AS builder

RUN apk add --no-cache ca-certificates git

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .

ARG VERSION=0.10.0-dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown

RUN set -eux; \
    mkdir -p /out; \
    LDFLAGS="-s -w -buildid= -X github.com/peerpolis/peerpolis/internal/version.Version=${VERSION} -X github.com/peerpolis/peerpolis/internal/version.Commit=${COMMIT} -X github.com/peerpolis/peerpolis/internal/version.BuildDate=${BUILD_DATE}"; \
    for cmd in peerpolisd peerpolis-cli peerpolis-relay peerpolis-tui; do \
        CGO_ENABLED=0 go build -trimpath -buildvcs=false -ldflags "${LDFLAGS}" -o "/out/${cmd}" "./cmd/${cmd}"; \
    done; \
    CGO_ENABLED=0 go build -trimpath -buildvcs=false -ldflags "${LDFLAGS}" -o /out/chaos-runner ./testbed/cmd/chaos-runner

# ---------------------------------------------------------------------------
# Stage 2: minimal chaos runtime with tc netem, iptables, jq, curl, and bash.
# ---------------------------------------------------------------------------
FROM alpine:3.21

RUN apk add --no-cache bash ca-certificates curl iproute2 iptables jq

COPY --from=builder /out/ /usr/local/bin/
COPY testbed/scripts/impair.sh /opt/chaos/impair.sh
RUN chmod 0755 /opt/chaos/impair.sh

ENV PATH="/usr/local/bin:${PATH}"

CMD ["/usr/local/bin/peerpolis-relay", "--help"]
