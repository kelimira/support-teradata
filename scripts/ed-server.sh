#!/usr/bin/env bash
# Run Elastio's encryption detector (ED) the way the data plane does: the
# gRPC server ED publishes, from its published image.
#
#   bash scripts/ed-server.sh start DIR [DIR ...]   # serve, reading DIR
#   bash scripts/ed-server.sh stop
#   bash scripts/ed-server.sh status
#
# ED reads each file from its OWN filesystem, by the path it is given, so every
# DIR is mounted read-only at the same path inside the container. quell-ask-ed
# then sends the paths quell-classify wrote, unchanged.
#
# ALWAYS CURRENT BY DEFAULT. omen-stack builds from elastio-ed-server:latest,
# so this pulls :latest on every start -- what the data plane runs is what
# Quell is tested against. Offline, it falls back to the copy already pulled.
# Pin a version for a recording or a bisect:
#
#   QUELL_ED_IMAGE=public.ecr.aws/elastio-development/elastio-ed-server:0.12
#
# Environment: QUELL_ED_IMAGE, QUELL_ED_PORT (50051), QUELL_ED_NAME (quell-ed),
# QUELL_ED_PULL (always | never).
set -uo pipefail

IMAGE="${QUELL_ED_IMAGE:-public.ecr.aws/elastio-development/elastio-ed-server:latest}"
PORT="${QUELL_ED_PORT:-50051}"
NAME="${QUELL_ED_NAME:-quell-ed}"
PULL="${QUELL_ED_PULL:-always}"

die() { echo "ed-server: $*" >&2; exit 1; }
command -v docker >/dev/null || die "docker not found"
docker info >/dev/null 2>&1 || die "docker is not running"

case "${1:-}" in
start)
  shift
  [ "$#" -ge 1 ] || die "usage: ed-server.sh start DIR [DIR ...]"
  mounts=()
  for d in "$@"; do
    [ -d "$d" ] || die "$d is not a directory"
    abs="$(cd "$d" && pwd)"
    mounts+=(-v "$abs:$abs:ro")
  done

  if [ "$PULL" = "always" ]; then
    # The image is published for amd64 only; on arm64 it runs emulated.
    docker pull -q --platform linux/amd64 "$IMAGE" >/dev/null 2>&1 ||
      { docker image inspect "$IMAGE" >/dev/null 2>&1 &&
          echo "ed-server: could not pull $IMAGE; using the copy already here" >&2 ||
          die "could not pull $IMAGE and there is no local copy"; }
  fi

  docker rm -f "$NAME" >/dev/null 2>&1
  docker run -d --name "$NAME" --platform linux/amd64 \
    -p "127.0.0.1:$PORT:80" "${mounts[@]}" \
    "$IMAGE" --host 0.0.0.0 --port 80 --metrics-port 8080 >/dev/null ||
    die "could not start $IMAGE"

  # Ready is the server's own statement, not an open port: Docker accepts the
  # connection before anything behind it is listening.
  for _ in $(seq 1 60); do
    if docker logs "$NAME" 2>&1 | grep -q 'Server started'; then
      digest=$(docker image inspect "$IMAGE" --format '{{index .RepoDigests 0}}' 2>/dev/null)
      echo "ed-server: $NAME on 127.0.0.1:$PORT (${digest:-$IMAGE})" >&2
      exit 0
    fi
    [ "$(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null)" = "true" ] || break
    sleep 1
  done
  docker logs "$NAME" 2>&1 | tail -20 | sed 's/^/    /' >&2
  die "$NAME did not become ready"
  ;;
stop)
  docker rm -f "$NAME" >/dev/null 2>&1
  ;;
status)
  docker inspect -f '{{.State.Status}} {{.Config.Image}}' "$NAME" 2>/dev/null || { echo "not running"; exit 1; }
  ;;
*)
  sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
  ;;
esac
