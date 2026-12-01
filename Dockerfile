# syntax=docker/dockerfile:1.7
# Multi-stage static build. Targets: `scheduler` and `worker` (default: worker).
#   docker build --target scheduler -t pulse-scheduler .
#   docker build --target worker    -t pulse-worker .
ARG GO_VERSION=1.26

FROM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG VERSION=dev
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/scheduler ./cmd/scheduler && \
    CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/worker ./cmd/worker

# Minimal runtime: static binaries on alpine, non-root. iproute2 is included only so the chaos harness can apply
# `tc netem` inside containers (requires CAP_NET_ADMIN, granted in chaos/docker-compose.chaos.yml).
FROM alpine:3.21 AS runtime
RUN apk add --no-cache ca-certificates iproute2 && adduser -D -H -u 10001 pulse
USER 10001:10001

FROM runtime AS scheduler
COPY --from=build /out/scheduler /usr/local/bin/scheduler
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/scheduler"]

FROM runtime AS worker
COPY --from=build /out/worker /usr/local/bin/worker
EXPOSE 9090
ENTRYPOINT ["/usr/local/bin/worker"]
