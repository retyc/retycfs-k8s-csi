# Version of the retyc-cli core library (github.com/retyc/retyc-cli/core) linked into the driver,
# reported as an image label. go.mod is the single source of truth (Dependabot proposes it); `make
# image` computes it with `go list -m` and passes it, as a label cannot be read from a file. The
# chart's mount.image must be the same release (make helm-lint checks it).
ARG RETYC_CORE_VERSION=unknown
# Extra build tags for the driver: `make image-dev` passes `-tags dev` (RETYC_INSECURE honoured).
ARG GOFLAGS_TAGS=
# Build provenance, set by `make image` (git describe / rev-parse / date -u); also reported by the
# driver's GetPluginInfo through ldflags.
ARG VERSION=dev
ARG REVISION=unknown
ARG CREATED=1970-01-01T00:00:00Z

# Runs on the build host's architecture and cross-compiles (CGO is off, so Go needs nothing else):
# a multi-platform build never runs the compiler under QEMU, and `go mod download` is shared.
FROM --platform=$BUILDPLATFORM golang:1.26.11-trixie AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
# Declared as late as possible: an ARG is part of the cache key of every RUN that follows it.
ARG TARGETOS
ARG TARGETARCH
ARG VERSION
ARG GOFLAGS_TAGS
ARG RETYC_CORE_VERSION
# The core's version also goes into the driver: it opens the User-Agent the API checks (426).
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath ${GOFLAGS_TAGS} \
    -ldflags "-s -w -X github.com/retyc/retycfs-k8s-csi/internal/driver.DriverVersion=${VERSION} \
    -X github.com/retyc/retycfs-k8s-csi/internal/retycclient.CoreVersion=${RETYC_CORE_VERSION}" \
    -o /retycfs-k8s-csi .

FROM debian:trixie-slim

# ca-certificates for the controller's and enroller's HTTPS calls (the Retyc API, through the
# retyc-cli core library linked into the driver: no retyc binary in this image); the `mount`
# binary (util-linux, in the base image) is what k8s.io/mount-utils calls for the bind mounts.
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /retycfs-k8s-csi /usr/local/bin/retycfs-k8s-csi

# Last on purpose: REVISION and CREATED change on every build, and an ARG is part of the cache key
# of every RUN that follows it — declared at the top of the stage, they re-ran the apt-get above
# (under QEMU for the foreign platform) on each build.
ARG RETYC_CORE_VERSION
ARG VERSION
ARG REVISION
ARG CREATED

LABEL org.opencontainers.image.title="RetycFS CSI Driver" \
      org.opencontainers.image.description="Kubernetes CSI driver for Retyc storage spaces: ReadWriteMany volumes with end-to-end post-quantum encryption" \
      org.opencontainers.image.vendor="Retyc / TripleStack SAS" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.url="https://retycfs.com" \
      org.opencontainers.image.source="https://github.com/retyc/retycfs-k8s-csi" \
      org.opencontainers.image.documentation="https://github.com/retyc/retycfs-k8s-csi/blob/master/README.md" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.created="${CREATED}" \
      org.opencontainers.image.base.name="docker.io/library/debian:trixie-slim" \
      com.retyc.core.version="${RETYC_CORE_VERSION}"

ENTRYPOINT ["/usr/local/bin/retycfs-k8s-csi"]
