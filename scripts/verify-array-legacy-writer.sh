#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
legacy_rev=94f72f7671cfc6cba5199770877f5dc461120419
work_parent=${CPFS_LEGACY_WORK_PARENT:-/data1}
work_root=${CPFS_LEGACY_WORK_ROOT:-$(mktemp -d "$work_parent/cpfs-array-legacy.XXXXXX")}
legacy_tree="$work_root/legacy"
helper_binary="$work_root/array_legacy_writer"

cleanup() {
  status=$?
  if [[ $status -eq 0 && ${CPFS_LEGACY_KEEP:-0} != "1" ]]; then
    git -C "$repo_root" worktree remove --force "$legacy_tree" >/dev/null 2>&1 || true
    rm -rf "$work_root"
  else
    echo "legacy work tree preserved at $work_root" >&2
  fi
  exit $status
}
trap cleanup EXIT

git -C "$repo_root" worktree add --detach "$legacy_tree" "$legacy_rev" >/dev/null

mkdir -p "$legacy_tree/fs/backend/testdata/array_legacy_writer"
cp "$repo_root/fs/backend/testdata/array_legacy_writer/main.go" \
  "$legacy_tree/fs/backend/testdata/array_legacy_writer/main.go"

(
  cd "$legacy_tree"
  GOWORK=off CGO_ENABLED=0 go build -trimpath \
    -ldflags "-X main.buildRevision=$legacy_rev" \
    -o "$helper_binary" ./fs/backend/testdata/array_legacy_writer
)

tree_rev=$(git -C "$legacy_tree" rev-parse HEAD)
actual_rev=$("$helper_binary" -version)
if [[ "$actual_rev" != "$legacy_rev" ]]; then
  echo "legacy helper revision $actual_rev does not match $legacy_rev" >&2
  exit 1
fi
if [[ "$tree_rev" != "$legacy_rev" ]]; then
  echo "legacy work tree HEAD $tree_rev does not match $legacy_rev" >&2
  exit 1
fi
helper_sha=$(sha256sum "$helper_binary" | awk '{print $1}')

(
  cd "$repo_root"
  CPFS_LEGACY_ARRAY_WRITER="$helper_binary" \
  CPFS_LEGACY_ARRAY_REV="$legacy_rev" \
  GOWORK=off CGO_ENABLED=0 \
    go test ./fs/backend \
      -run '^TestLegacyArrayWriterOverwritesNewCommitNegative$' \
      -count=1 -v
)

printf '{"legacy_revision":"%s","helper_sha256":"%s","work_root":"%s","result":"legacy-negative-control-passed"}\n' \
  "$legacy_rev" "$helper_sha" "$work_root"

