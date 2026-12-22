#!/usr/bin/env bash
# Set the version of a release-plz release PR to the given version.
#
# release-plz picks the next version itself. Use this when that version is not
# the one to release, e.g. to release a minor version after commits marked as
# breaking. Run it from the repository root on the release PR branch:
#
#   tools/set-release-version.sh 1.5.0
#
# It changes the workspace version, the pinned versions of the workspace crates,
# Cargo.lock, and the newest heading of each crate's CHANGELOG.md.
set -euo pipefail

new_version="${1:-}"
semver_re='^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'
if [[ ! "$new_version" =~ $semver_re ]]; then
  echo "usage: $0 <version>, e.g. $0 1.5.0" >&2
  exit 1
fi

old_version="$(cargo metadata --no-deps --offline --format-version 1 |
  jq -r '.packages[] | select(.name == "lumina-node") | .version')"

if [[ "$old_version" == "$new_version" ]]; then
  echo "Version is already $new_version"
  exit 0
fi

echo "Changing version $old_version -> $new_version"

# Escape the dots of the version for use in sed patterns.
old_re="${old_version//./\\.}"

# The workspace version, and the `=x.y.z` pins of the workspace crates (the
# dependency lines with a `path`).
sed -i -E \
  -e "/^\[workspace\.package\]/,/^\[/ s/^version = \"$old_re\"$/version = \"$new_version\"/" \
  -e "/path = \"/ s/version = \"=$old_re\"/version = \"=$new_version\"/" \
  Cargo.toml

if left="$(grep -nE '^version = |path = "' Cargo.toml | grep "\"=\?$old_re\"")"; then
  echo "Cargo.toml still has $old_version:" >&2
  echo "$left" >&2
  exit 1
fi

# Update only the workspace crates in Cargo.lock.
cargo update --workspace

# The newest heading of each changelog, which release-plz just added, e.g.
# ## [2.0.0](https://github.com/.../compare/crate-v1.3.0...crate-v2.0.0) - 2026-12-17
git ls-files '*CHANGELOG.md' | while read -r changelog; do
  sed -i -E "0,/^## \[$old_re\]/ s/^## \[$old_re\](.*)-v$old_re\)/## [$new_version]\1-v$new_version)/" "$changelog"
done

if git ls-files -z '*CHANGELOG.md' | xargs -0 grep -l "^## \[$old_re\]"; then
  echo "The changelogs above still have a $old_version heading" >&2
  exit 1
fi
