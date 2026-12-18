#!/usr/bin/env bash
# Runs only the tests gated behind `//go:build rocksdb`, with the rocksdb tag.
# The default `go test ./...` already covers every other test, including the
# untagged tests in the same packages, so this run skips them. The selection
# is rediscovered on each run and follows tests as they are added.
#
# Used by the CI test-rocksdb job and by `make test-docker-rocksdb`. Arguments
# are passed to go test, for example -v or -race.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

files=$(grep -rl --include='*_test.go' -- '//go:build rocksdb' .)
if [ -z "$files" ]; then
  echo "::error::no //go:build rocksdb test files found"
  exit 1
fi
pkgs=$(printf '%s\n' "$files" | xargs -n1 dirname | sort -u)
names=$(printf '%s\n' "$files" | xargs grep -hoE '^func Test[A-Za-z0-9_]+' \
  | sed 's/^func //' | sort -u | paste -sd'|' -)
echo "Gated packages:"
printf '  %s\n' $pkgs
echo "Running $(printf '%s' "$names" | tr '|' '\n' | grep -c .) gated tests"
# shellcheck disable=SC2086 # pkgs is a whitespace-separated list of paths
go test -tags rocksdb "$@" -run "^(${names})$" $pkgs
