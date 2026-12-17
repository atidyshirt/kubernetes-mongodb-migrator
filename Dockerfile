# Build the manager binary
FROM golang:1.26 AS builder
ARG TARGETOS=linux
ARG TARGETARCH=arm64

WORKDIR /workspace

COPY go.mod go.sum ./
RUN go mod download

COPY api/ api/
COPY cmd/ cmd/
COPY internal/ internal/

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -a -o manager ./cmd

# Use distroless as the runtime image, consistent with kubebuilder's default
# scaffolding: no shell, no package manager, minimal attack surface.
FROM gcr.io/distroless/static:nonroot
WORKDIR /
COPY --from=builder /workspace/manager .
USER 65532:65532

ENTRYPOINT ["/manager"]
