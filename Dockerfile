# elastio-dbmon-agent: the customer-side process, as a container.
#
# One static binary in a distroless image. Nothing in here is specific to an
# architecture, so `docker buildx build --platform linux/amd64,linux/arm64`
# produces both from this one file; the Go toolchain cross-compiles from
# TARGETOS/TARGETARCH, which buildx sets per platform.
#
# The agent writes its ledger under /var/lib/elastio-dbmon
# (ELASTIO_DBMON_LEDGER_PATH defaults to /var/lib/elastio-dbmon/ledger, and the
# generated hash secret is kept beside it), so that directory must be writable
# by the unprivileged user the image runs as. It is created here with the
# right owner; a runtime that mounts its own storage there (ECS ephemeral
# storage, EFS, a Kubernetes emptyDir) replaces it and must be writable by uid
# 65532 as well. Agents before 0.1.5 used /var/lib/quell; storage still
# mounted there is found and used, see defaultLedgerPath in the command.

ARG VERSION=dev
# Build tags. Empty for a release; the bench rig uses dbmon_pprof.
ARG GOTAGS=

FROM --platform=$BUILDPLATFORM golang:1.27.3 AS build
ARG VERSION
ARG GOTAGS
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# -trimpath and -s -w drop paths and symbols; -buildvcs=false keeps the
# binary identical whether or not the build context carries .git.
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -buildvcs=false -tags "${GOTAGS}" -ldflags "-s -w -X main.version=${VERSION}" \
    -o /out/elastio-dbmon-agent ./cmd/elastio-dbmon-agent
# An empty directory to copy into the final stage with the right owner; the
# distroless image has no shell, so it cannot be created there.
RUN mkdir -p /out/var/lib/elastio-dbmon /out/var/lib/elastio-dbmon-ed

# distroless nonroot is uid:gid 65532:65532. The Fargate Terraform module, in
# elastio/elastio-stack under database-monitoring/terraform, pins the same
# numbers in its task definition.
FROM gcr.io/distroless/static-debian12:nonroot
ARG VERSION
LABEL org.opencontainers.image.title="elastio-dbmon-agent" \
      org.opencontainers.image.description="Elastio database monitoring agent: watches one PostgreSQL database through logical replication and reports judged windows to Elastio" \
      org.opencontainers.image.vendor="Elastio" \
      org.opencontainers.image.source="https://github.com/elastio/database-monitoring-agent" \
      org.opencontainers.image.version="${VERSION}"
COPY --from=build /out/elastio-dbmon-agent /usr/local/bin/elastio-dbmon-agent
COPY --from=build --chown=65532:65532 /out/var/lib/elastio-dbmon /var/lib/elastio-dbmon
# Content analysis scratch (ELASTIO_DBMON_ED_SCRATCH_DIR): a window's sample,
# written for the encryption detector sidecar and removed once it answers.
# Its own volume, never the ledger's, so it can be task-local storage.
COPY --from=build --chown=65532:65532 /out/var/lib/elastio-dbmon-ed /var/lib/elastio-dbmon-ed
USER nonroot:nonroot
VOLUME /var/lib/elastio-dbmon
VOLUME /var/lib/elastio-dbmon-ed
ENTRYPOINT ["/usr/local/bin/elastio-dbmon-agent"]
