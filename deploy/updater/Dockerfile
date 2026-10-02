# elastio-database-monitoring-updater: update-agent.py as a container, for the
# deployments that have no host to run it on -- ECS/Fargate, where the
# Terraform module runs it as a second service beside the agent.
#
# Daemonless. Fargate has no Docker daemon, so the image carries none: digests
# are resolved with crane, signatures checked with cosign, and the task
# definition rewritten with boto3. Each tool is pinned by version AND checksum
# and the build fails on a mismatch.
#
# Built from this directory (`docker buildx build deploy/updater`). The release
# workflow writes the channel's signing public key to keys/ first (cosign
# public-key against the same KMS key that signs the images), so the image
# built for a channel trusts that channel's signatures and no other; a local
# build without it starts and refuses every update until
# ELASTIO_DBMON_UPDATE_PUBLIC_KEY names a key file.
#
# Runs as uid:gid 65532:65532 and writes only under /tmp: HOME and TMPDIR both
# point there (the throwaway registry DOCKER_CONFIG, the private copy of a task
# definition, cosign's ~/.sigstore cache). A runtime that sets
# readonlyRootFilesystem must mount a writable /tmp.

ARG PYTHON_IMAGE=python:3.12-slim-bookworm

FROM ${PYTHON_IMAGE} AS tools
ARG TARGETARCH
ARG COSIGN_VERSION=2.4.1
ARG COSIGN_SHA256_AMD64=8b24b946dd5809c6bd93de08033bcf6bc0ed7d336b7785787c080f574b89249b
ARG COSIGN_SHA256_ARM64=3b2e2e3854d0356c45fe6607047526ccd04742d20bd44afb5be91fa2a6e7cb4a
ARG CRANE_VERSION=0.22.1
ARG CRANE_SHA256_AMD64=0ab7a1d6932a213aed964ce97666c3077fe691c8606413674a8b3e0b9ec4cda0
ARG CRANE_SHA256_ARM64=898c0cff975f898a33e8c4580bdafb0e7c02c7faa33374e946762f97c4ab7110
COPY fetch.py /fetch.py
RUN set -eu; \
    case "$TARGETARCH" in \
      amd64) cosign_sum=$COSIGN_SHA256_AMD64; crane_arch=x86_64; crane_sum=$CRANE_SHA256_AMD64 ;; \
      arm64) cosign_sum=$COSIGN_SHA256_ARM64; crane_arch=arm64;  crane_sum=$CRANE_SHA256_ARM64 ;; \
      *) echo "unsupported architecture $TARGETARCH" >&2; exit 1 ;; \
    esac; \
    mkdir -p /out; \
    python3 /fetch.py "https://github.com/sigstore/cosign/releases/download/v${COSIGN_VERSION}/cosign-linux-${TARGETARCH}" \
      "$cosign_sum" /out/cosign; \
    python3 /fetch.py "https://github.com/google/go-containerregistry/releases/download/v${CRANE_VERSION}/go-containerregistry_Linux_${crane_arch}.tar.gz" \
      "$crane_sum" /tmp/crane.tar.gz; \
    tar -xzf /tmp/crane.tar.gz -C /out crane; \
    chmod 0755 /out/cosign /out/crane
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: --target /out/python -r /requirements.txt

FROM ${PYTHON_IMAGE}
ARG VERSION=dev
LABEL org.opencontainers.image.title="elastio-database-monitoring-updater" \
      org.opencontainers.image.description="Elastio database monitoring agent updater: replaces the agent with the latest signed release when Elastio asks" \
      org.opencontainers.image.vendor="Elastio" \
      org.opencontainers.image.source="https://github.com/elastio/database-monitoring-agent" \
      org.opencontainers.image.version="${VERSION}"
COPY --from=tools /out/cosign /out/crane /usr/local/bin/
COPY --from=tools /out/python /opt/elastio-dbmon-updater/python
COPY update-agent.py /opt/elastio-dbmon-updater/update-agent.py
# The signing key(s) the release workflow wrote; an empty directory otherwise.
COPY keys/ /etc/elastio-dbmon/keys/
ENV PYTHONPATH=/opt/elastio-dbmon-updater/python \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    TMPDIR=/tmp \
    ELASTIO_DBMON_DEPLOYMENT=ecs
USER 65532:65532
ENTRYPOINT ["python3", "/opt/elastio-dbmon-updater/update-agent.py"]
