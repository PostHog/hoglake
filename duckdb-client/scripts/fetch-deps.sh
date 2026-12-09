#!/usr/bin/env bash
# Fetch the pinned duckdb + extension-ci-tools trees into duckdb-client/.
#
# duckdb-client/ lives inside the hoglake monorepo, so these cannot be
# git submodules yet (that would touch the repo root); they are plain
# gitignored clones at pinned SHAs. On extraction to a standalone
# community-extension repo they become ordinary submodules.
#
# Clones prefer a local ducklake-fork checkout (fast, offline) and fall
# back to GitHub.
set -euo pipefail

# DuckDB release v2.0.1. The Makefile stamps the extension with DUCKDB_TAG:
# keep the two in step.
DUCKDB_TAG=v2.0.1
DUCKDB_SHA=8d78114e90a53823803660bf821f6073ac87da8c
# extension-ci-tools branch v2.0-cyanoptera
CI_TOOLS_SHA=43dae9ec2b843bf9c6200ea4bbe5ad703cd01f77

HERE="$(cd "$(dirname "$0")/.." && pwd)"
LOCAL_FORK="${DUCKLAKE_FORK_DIR:-$HOME/src/ducklake-fork}"

fetch() { # name, sha, local_path, url
    local name=$1 sha=$2 local_path=$3 url=$4
    local dst="$HERE/$name"
    if [ ! -d "$dst/.git" ] && [ ! -f "$dst/.git" ]; then
        if [ -e "$local_path" ]; then
            git clone --no-checkout "$local_path" "$dst"
            git -C "$dst" remote set-url origin "$url"
        else
            git clone --no-checkout "$url" "$dst"
        fi
    fi
    if ! git -C "$dst" cat-file -e "$sha^{commit}" 2>/dev/null; then
        git -C "$dst" fetch origin "$sha"
    fi
    git -C "$dst" checkout --detach -q "$sha"
    echo "$name @ $(git -C "$dst" rev-parse HEAD)"
}

fetch duckdb "$DUCKDB_SHA" "$LOCAL_FORK/duckdb" \
    https://github.com/duckdb/duckdb.git
fetch extension-ci-tools "$CI_TOOLS_SHA" "$LOCAL_FORK/extension-ci-tools" \
    https://github.com/duckdb/extension-ci-tools.git
