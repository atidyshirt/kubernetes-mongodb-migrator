# Build the manager binary
FROM golang:1.26 AS builder

WORKDIR /workspace

COPY go.mod go.sum ./
RUN go mod download

COPY api/ api/
COPY cmd/ cmd/
COPY internal/ internal/

# Deliberately a native build, not a cross-compile: we only ever want "build
# for whatever machine is running this build" (a local Apple Silicon Mac, an
# amd64 CI runner, etc.), never to produce an image for a different
# architecture than the builder's own. An earlier version hardcoded
# GOARCH=arm64 as a convenience default for local dev and that silently
# shipped an arm64 binary from an amd64 CI runner (exec format error on a
# real kind node) - letting Go's toolchain auto-detect GOOS/GOARCH from the
# container it's actually running in avoids that whole class of bug.
RUN CGO_ENABLED=0 go build -a -o manager ./cmd

# Use distroless as the runtime image, consistent with kubebuilder's default
# scaffolding: no shell, no package manager, minimal attack surface.
FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /workspace/manager .
USER 65532:65532

ENTRYPOINT ["/manager"]
