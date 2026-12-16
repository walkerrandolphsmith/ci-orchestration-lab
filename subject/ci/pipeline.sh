#!/usr/bin/env bash
# The pipeline of the subject under orchestration. The GitHub Actions
# workflow and the local executor both run this script in a checkout of the
# commit under test, so a shard runs the same way in both places.
#
# Usage: subject/ci/pipeline.sh [<base-sha>]
#
# With a base, the run verifies the changes added between the base and HEAD
# (the "affected tests" of the shard). Without one, it verifies every change
# in the tree. The report goes to $LAB_REPORT (default dist/report.json).
set -euo pipefail

base=${1:-}
root=$(git rev-parse --show-toplevel)
export LAB_REPORT=${LAB_REPORT:-$root/dist/report.json}

if [ -n "$base" ]; then
  LAB_CHANGES=$(git -C "$root" diff --name-only --diff-filter=AM "$base" HEAD -- subject/changes/ |
    sed -n 's#^subject/changes/\(.*\)\.txt$#\1#p' | paste -sd, -)
  export LAB_CHANGES
  echo "pipeline: $(git -C "$root" rev-parse --short HEAD) against base $(git -C "$root" rev-parse --short "$base"): changes ${LAB_CHANGES:-none}"
else
  unset LAB_CHANGES
  echo "pipeline: $(git -C "$root" rev-parse --short HEAD) with no base: every change in the tree"
fi

cd "$root/subject"
go test -count=1 -v .
