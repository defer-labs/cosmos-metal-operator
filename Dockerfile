# syntax=docker/dockerfile:1.7

# Multi-stage pure-Go (CGO_ENABLED=0) build producing two minimal distroless images:
#   docker build --target manager    -t ghcr.io/defer-labs/cosmos-metal-operator-manager:latest .
#   docker build --target node-agent -t ghcr.io/defer-labs/cosmos-metal-operator-node-agent:latest .

FROM --platform=$BUILDPLATFORM golang:1.27.5 AS builder

ARG TARGETOS
ARG TARGETARCH

WORKDIR /workspace

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    GOFLAGS="-mod=readonly" go mod download

COPY api/ api/
COPY cmd/manager/ cmd/manager/
COPY cmd/node-agent/ cmd/node-agent/
COPY internal/bootstrap/ internal/bootstrap/
COPY internal/comet/ internal/comet/
COPY internal/config/ internal/config/
COPY internal/controller/ internal/controller/
COPY internal/sidecar/ internal/sidecar/

RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} GOFLAGS="-mod=readonly" \
    go build -trimpath -ldflags="-s -w" -o /out/manager ./cmd/manager && \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} GOFLAGS="-mod=readonly" \
    go build -trimpath -ldflags="-s -w" -o /out/node-agent ./cmd/node-agent

FROM gcr.io/distroless/static-debian12:nonroot AS manager
COPY --from=builder /out/manager /usr/local/bin/manager
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/manager"]

FROM gcr.io/distroless/static-debian12:nonroot AS node-agent
COPY --from=builder /out/node-agent /usr/local/bin/node-agent
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/node-agent"]
