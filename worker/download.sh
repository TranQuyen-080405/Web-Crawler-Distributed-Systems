#!/usr/bin/env bash
# Download only the worker package into $HOME/BTL/worker.
# Usage: curl -fsSL https://raw.githubusercontent.com/TranQuyen-080405/Distributed-Web-Crawler/main/worker/download.sh | bash
# Files the user edits on this machine are kept when the package is downloaded again.
set -euo pipefail

REPO_URL=${REPO_URL:-https://github.com/TranQuyen-080405/Distributed-Web-Crawler.git}
BRANCH=${BRANCH:-main}
PACKAGE=worker
DEST=${DEST:-$HOME/BTL/$PACKAGE}
KEEP=(config.env connect/join-command.txt logic/config.json)

if ! command -v git >/dev/null 2>&1; then
  sudo apt-get update
  sudo apt-get install -y git
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

git clone --quiet --depth 1 --branch "$BRANCH" --filter=blob:none --sparse "$REPO_URL" "$tmp/repo"
git -C "$tmp/repo" sparse-checkout set "$PACKAGE"

mkdir -p "$DEST" "$tmp/keep"
for rel in "${KEEP[@]}"; do
  if [[ -f $DEST/$rel ]]; then
    mkdir -p "$tmp/keep/$(dirname "$rel")"
    cp -p "$DEST/$rel" "$tmp/keep/$rel"
  fi
done

cp -a "$tmp/repo/$PACKAGE/." "$DEST/"

for rel in "${KEEP[@]}"; do
  if [[ -f $tmp/keep/$rel ]]; then
    cp -p "$tmp/keep/$rel" "$DEST/$rel"
    echo "kept existing $rel"
  fi
done

find "$DEST" -name '*.sh' -exec chmod +x {} +
echo "worker package ready at $DEST"
echo "Next: edit $DEST/config.env, then follow $DEST/README.md"
