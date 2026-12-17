#!/usr/bin/env bash
# Set the version in the title and summary of a release-plz release PR.
#
# Use it after tools/set-release-version.sh changed the files of the PR. It
# reads the PR as GitHub's REST API returns it, and writes the new title and
# body as JSON, ready for a `PATCH /repos/{owner}/{repo}/pulls/{number}`:
#
#   tools/set-release-pr-version.sh 1.5.0 < pr.json
#
# It changes the version in the title (`... release v2.0.0`) and in each
# summary line of release-plz (`* `crate`: 1.3.0 -> 2.0.0 ...`).
set -euo pipefail

new_version="${1:-}"
semver_re='^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'
if [[ ! "$new_version" =~ $semver_re ]]; then
  echo "usage: $0 <version> < pr.json, e.g. $0 1.5.0" >&2
  exit 1
fi

jq --arg new "$new_version" '
  def version: "[0-9]+\\.[0-9]+\\.[0-9]+(-[0-9A-Za-z.-]+)?";

  if (.title | test("release v" + version + "$")) | not then
    error("PR title has no release version: \(.title)")
  else . end
  | {
      title: (.title | sub("release v(?<v>" + version + ")$"; "release v\($new)")),
      body: (.body // "" | split("\n") | map(
        sub("^(?<line>\\* `[^`]+`: " + version + " -> )" + version; "\(.line)\($new)")
      ) | join("\n"))
    }
'
