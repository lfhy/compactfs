#!/usr/bin/env bash
# Build a worker against a local, not-yet-published SDK without changing go.mod.
set -euo pipefail
if [[ $# != 2 ]]; then
  printf 'Usage: %s /path/to/fpga-gzip /path/to/output-worker\n' "$0" >&2
  exit 2
fi
compactfs_repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
compactfs_sdk=$(cd -- "$1" && pwd)
compactfs_out=$2
if [[ $compactfs_sdk == *$'\n'* ]]; then
  printf 'SDK path must not contain newlines\n' >&2
  exit 2
fi
compactfs_build=$(mktemp -d "${TMPDIR:-/tmp}/compactfs-worker-build.XXXXXXXX")
trap 'rm -rf -- "$compactfs_build"' EXIT
cp -- "$compactfs_repo/go.mod" "$compactfs_build/worker.mod"
cp -- "$compactfs_repo/go.sum" "$compactfs_build/worker.sum"
(
  cd -- "$compactfs_repo"
  GOWORK=off go mod edit -modfile="$compactfs_build/worker.mod" "-replace=github.com/lfhy/fpga-gzip=$compactfs_sdk"
  CGO_ENABLED=0 GOWORK=off go build -trimpath -tags=fpga_multialgo -mod=mod -modfile="$compactfs_build/worker.mod" -o "$compactfs_out" .
)
