#!/usr/bin/env bash
# Regenerate docs/evidence/sweep.{json,md}: nested shards, batch-only and one
# run per commit, each at three flake rates and ten seeds. Runs on one machine
# with no GitHub and takes over an hour. Keep the machine otherwise quiet: the
# flaky test waits a real 50ms, so a loaded machine can add failures.
#
# Extra arguments go to `experiment sweep`.
# The experiments clone HEAD, so commit your changes first.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
cd "$root"
if [ -n "$(git status --porcelain -- subject .github cmd internal go.mod)" ]; then
  echo "evidence-sweep: commit your changes first; the experiments clone HEAD" >&2
  exit 1
fi

mkdir -p bin
go build -o bin/experiment ./cmd/experiment
bin/experiment sweep -out docs/evidence "$@"
