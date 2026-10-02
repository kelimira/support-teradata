#!/usr/bin/env bash
# Run Elastio's encryption detector (ED): its gRPC server, built from the
# elastio/ed commit this repository pins at third_party/ed.
#
#   bash scripts/ed-server.sh start DIR [DIR ...]   # serve, reading DIR
#   bash scripts/ed-server.sh stop
#   bash scripts/ed-server.sh status
#   bash scripts/ed-server.sh image                 # print the image it would run
#
# ED reads each file from its OWN filesystem, by the path it is given, so every
# DIR is mounted read-only at the same path inside the container.
#
# WHICH ED. The one pinned here, the way the data plane pins it
# (elastio/elastio docker/elastio-ed/ed.commit): a submodule at a commit, so
# what is tested is what ships, and Dependabot proposes each new ED commit as
# a pull request that CI tests against the detector it would build. The image
# is found, in order:
#
#   1. QUELL_ED_IMAGE, when set -- any image serving ED's gRPC contract.
#   2. elastio-database-monitoring-ed:<pin>, as release-agent.yml publishes it
#      for amd64 and arm64 on every push to master.
#   3. Built here from third_party/ed with ED's native Rust Dockerfile, when the
#      submodule is checked out (git submodule update --init third_party/ed;
#      elastio/ed is private).
#
# It runs on this machine's own architecture: ED builds for both.
#
# Environment: QUELL_ED_IMAGE, QUELL_ED_PORT (50051), QUELL_ED_NAME (quell-ed).
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${QUELL_ED_PORT:-50051}"
NAME="${QUELL_ED_NAME:-quell-ed}"
REPO="public.ecr.aws/elastio-development/elastio-database-monitoring-ed"

die() { echo "ed-server: $*" >&2; exit 1; }

# ECR Public throttles anonymous pulls ("toomanyrequests: Rate exceeded"), and
# CI starts several lanes that pull the same image at the same moment. One
# refusal is not an absent image: retry with backoff before concluding it.
pull() {
  local image=$1 attempt out
  for attempt in 1 2 3 4 5; do
    out="$(docker pull -q "$image" 2>&1 >/dev/null)" && return 0
    case "$out" in
      *toomanyrequests*|*"Rate exceeded"*|*"429"*|*timeout*|*"connection reset"*) ;;
      *) echo "$out" >&2; return 1 ;;
    esac
    echo "ed-server: pull of $image throttled (attempt $attempt); retrying in $((attempt * 10))s" >&2
    sleep $((attempt * 10))
  done
  echo "$out" >&2
  return 1
}

# The pinned commit, from the index: known whether or not the submodule is
# checked out.
pin() {
  git -C "$ROOT" ls-tree HEAD third_party/ed 2>/dev/null | awk '{print substr($3,1,12)}'
}

# resolve prints the image to run, pulling or building it if it must.
resolve() {
  if [ -n "${QUELL_ED_IMAGE:-}" ]; then
    docker image inspect "$QUELL_ED_IMAGE" >/dev/null 2>&1 ||
      docker pull -q "$QUELL_ED_IMAGE" >/dev/null 2>&1 ||
      die "could not pull $QUELL_ED_IMAGE"
    echo "$QUELL_ED_IMAGE"; return
  fi
  # Use the existing published native detector, pinned by digest. Its source
  # revision must match the gitlink; a moved source pin needs a matching image.
  if [ -f "$ROOT/third_party/ed.image" ]; then
    local image revision expected
    image="$(cat "$ROOT/third_party/ed.image")"
    [[ "$image" =~ @sha256:[a-f0-9]{64}$ ]] || die "ED image must be pinned by digest"
    docker image inspect "$image" >/dev/null 2>&1 ||
      pull "$image" || die "could not pull the published native ED"
    revision="$(docker image inspect -f '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$image")"
    expected="$(git -C "$ROOT" ls-tree HEAD third_party/ed | awk '{print $3}')"
    [ "$revision" = "$expected" ] || die "published ED revision $revision differs from source pin $expected"
    echo "$image"; return
  fi
  local p; p="$(pin)"
  [ -n "$p" ] || die "no ED commit is pinned at third_party/ed"
  local published="$REPO:native-$p" local_tag="elastio-database-monitoring-ed:$p"
  if docker image inspect "$published" >/dev/null 2>&1 ||
     pull "$published" 2>/dev/null; then
    echo "$published"; return
  fi
  if docker image inspect "$local_tag" >/dev/null 2>&1; then
    echo "$local_tag"; return
  fi
  [ -f "$ROOT/third_party/ed/rust/Dockerfile" ] ||
    die "ED $p is not published and third_party/ed is not checked out; run: git submodule update --init third_party/ed"
  local have; have="$(git -C "$ROOT/third_party/ed" rev-parse HEAD 2>/dev/null | cut -c1-12)"
  [ "$have" = "$p" ] || die "third_party/ed is at ${have:-nothing}, the pin is $p; run: git submodule update third_party/ed"
  echo "ed-server: building ED $p from third_party/ed (a few minutes, once)" >&2
  # ED's Dockerfile refuses to build without a version and a revision; its own
  # CI passes the image version and the commit. A local build is the pin.
  docker build -q -f "$ROOT/third_party/ed/rust/Dockerfile" \
    --build-arg RUSTED_VERSION="local-$p" \
    --build-arg RUSTED_REVISION="$(git -C "$ROOT/third_party/ed" rev-parse HEAD)" \
    -t "$local_tag" "$ROOT/third_party/ed" >/dev/null || die "could not build ED from third_party/ed"
  echo "$local_tag"
}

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
  IMAGE="$(resolve)" || exit 1

  docker rm -f "$NAME" >/dev/null 2>&1
  docker run -d --name "$NAME" --user "$(id -u):$(id -g)" \
    -p "127.0.0.1:$PORT:80" "${mounts[@]}" \
    "$IMAGE" --host 0.0.0.0 --port 80 --metrics-port 8080 >/dev/null ||
    die "could not start $IMAGE"

  health_flags=()
  [ "${QUELL_ED_HEALTH_RACE:-0}" != 1 ] || health_flags=(-race)

  # Ready is the server's own statement, not an open port: Docker accepts the
  # connection before anything behind it is listening.
  for _ in $(seq 1 60); do
    if (cd "$ROOT" && go run ${health_flags[@]+"${health_flags[@]}"} ./cmd/quell-ask-ed -health -ed "127.0.0.1:$PORT" -timeout 1s) >/dev/null 2>&1; then
      echo "ed-server: $NAME on 127.0.0.1:$PORT ($IMAGE, $(docker inspect -f '{{.Platform}}' "$NAME" 2>/dev/null) $(docker image inspect -f '{{.Architecture}}' "$IMAGE" 2>/dev/null))" >&2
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
image)
  resolve
  ;;
*)
  sed -n '2,29p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
  ;;
esac
