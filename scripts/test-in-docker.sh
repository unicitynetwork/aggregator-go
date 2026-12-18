#!/usr/bin/env bash
# Runs a command, by default `go test ./...`, in the test runner container
# (test/docker/Dockerfile), with nothing but Docker needed on the host.
#
#   scripts/test-in-docker.sh                           # go test ./...
#   scripts/test-in-docker.sh go test -race ./internal/round/
#   scripts/test-in-docker.sh scripts/test-rocksdb-gated.sh
#
# The checkout is mounted at its own path and the command runs in the current
# directory, as the calling user, so paths in the output match the host and
# nothing in the checkout ends up owned by root. The Go module and build caches
# persist under $TEST_DOCKER_CACHE (default ~/.cache/aggregator-go-test).
#
# Containers the tests start (MongoDB, Redis, bft-core) run on the host's
# Docker daemon, reached through its socket, which is mounted at the default
# path; TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE gives testcontainers the socket's
# host path, which the reaper (Ryuk) mounts. The runner uses the host's network
# and reaches their published ports on localhost, as tests run on the host do.
# From the default bridge network it would reach them through the bridge
# gateway instead, which a host firewall with a default-deny input policy (ufw)
# drops. Tests that listen on fixed ports therefore listen on the host.
#
# Environment variables are not passed through unless named in
# TEST_DOCKER_ENV, for example TEST_DOCKER_ENV="CONSOLIDATION_E2E_SHARDS".
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
image=${TEST_DOCKER_IMAGE:-aggregator-go-test:local}
socket=${TEST_DOCKER_SOCKET:-/var/run/docker.sock}
cache=${TEST_DOCKER_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/aggregator-go-test}

if [ ! -S "$socket" ]; then
  echo "test-in-docker: no Docker socket at $socket (set TEST_DOCKER_SOCKET)" >&2
  exit 1
fi
socket_gid=$(stat -L -c %g "$socket" 2>/dev/null || stat -L -f %g "$socket")

case "$PWD/" in
  "$repo"/*) workdir=$PWD ;;
  *) workdir=$repo ;;
esac

if [ "$#" -eq 0 ]; then
  set -- go test ./...
fi

echo "test-in-docker: building $image" >&2
docker build --quiet --tag "$image" "$repo/test/docker" >/dev/null

mkdir -p "$cache/mod" "$cache/build" "$cache/home"

args=(
  --rm --init
  --user "$(id -u):$(id -g)"
  --group-add "$socket_gid"
  --volume "$socket:/var/run/docker.sock"
  --env TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE="$socket"
  --volume "$repo:$repo"
  --volume "$cache:/cache"
  --network host
  --env TESTCONTAINERS_HOST_OVERRIDE=localhost
  --workdir "$workdir"
  --env HOME=/cache/home
  --env GOMODCACHE=/cache/mod
  --env GOCACHE=/cache/build
  # The checkout may be a worktree whose git directory is not mounted.
  --env GOFLAGS=-buildvcs=false
)
if [ -t 0 ]; then
  args+=(--interactive)
fi
if [ -t 1 ]; then
  args+=(--tty)
fi
for name in ${TEST_DOCKER_ENV:-}; do
  if [ -n "${!name+set}" ]; then
    args+=(--env "$name")
  fi
done

exec docker run "${args[@]}" "$image" "$@"
