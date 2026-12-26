# Build stage runs on the native runner architecture so Go cross-compiles
# natively instead of running under QEMU emulation, which is 10-30x slower.
# Base image pinned to the multi-arch manifest-list digest. The tag follows
# go.mod; internal/docscheck fails when they differ.
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d AS builder

RUN apk add --no-cache ca-certificates

WORKDIR /build

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=none
ARG DATE=unknown
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build \
    -ldflags="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${DATE}" \
    -o /strait ./cmd/strait

# Runtime stage. Distroless static-debian12 ships only ca-certificates, tzdata,
# /etc/passwd with a `nonroot` user, and a CA bundle: no shell, no package
# manager, no libssl/libcrypto, no userspace utilities. The strait binary is
# statically linked Go and needs nothing else at runtime.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

COPY --from=builder /strait /usr/local/bin/strait

# `nonroot` (UID 65532) is provided by the distroless image.
USER nonroot:nonroot

# The API, the ops listener of the engine and gateway modes, and customer workers.
EXPOSE 8080 8081 50051

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["strait", "health", "--quiet"]

ENTRYPOINT ["strait"]
