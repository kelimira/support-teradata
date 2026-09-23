# quell-agent: the customer-side process, as a container.
#
# One static binary in a distroless image. Nothing in here is specific to an
# architecture, so `docker buildx build --platform linux/amd64,linux/arm64`
# produces both from this one file; the Go toolchain cross-compiles from
# TARGETOS/TARGETARCH, which buildx sets per platform.
#
# The agent writes its ledger under /var/lib/quell (QUELL_LEDGER_PATH defaults
# to /var/lib/quell/ledger, and the generated hash secret is kept beside it),
# so that directory must be writable by the unprivileged user the image runs
# as. It is created here with the right owner; a runtime that mounts its own
# storage there (ECS ephemeral storage, a Kubernetes emptyDir) replaces it and
# must be writable by uid 65532 as well.

ARG VERSION=dev

FROM --platform=$BUILDPLATFORM golang:1.26 AS build
ARG VERSION
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
    -o /out/quell-agent ./cmd/quell-agent
# An empty directory to copy into the final stage with the right owner; the
# distroless image has no shell, so it cannot be created there.
RUN mkdir -p /out/var/lib/quell

# distroless nonroot is uid:gid 65532:65532. The Fargate Terraform module, in
# elastio/elastio-stack under database-monitoring/terraform, pins the same
# numbers in its task definition.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/quell-agent /usr/local/bin/quell-agent
COPY --from=build --chown=65532:65532 /out/var/lib/quell /var/lib/quell
USER nonroot:nonroot
VOLUME /var/lib/quell
ENTRYPOINT ["/usr/local/bin/quell-agent"]
