#!/usr/bin/env bash
# Regenerate the local evidence under docs/evidence: the nested strategy and
# the serial baseline on the same stream of commits, a run with a really
# broken commit, and a comparison. Runs on one machine with no GitHub.
#
# The experiments clone HEAD, so commit your changes first.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
cd "$root"
if [ -n "$(git status --porcelain -- subject .github cmd internal go.mod)" ]; then
  echo "evidence-local: commit your changes first; the experiments clone HEAD" >&2
  exit 1
fi

out=docs/evidence
mkdir -p bin "$out"
go build -o bin/experiment ./cmd/experiment

# 32 commits, one every 0.5s. At LAB_TIME_SCALE=0.005 that is one commit
# every 100 modeled seconds, against a pipeline of 8.5 modeled minutes or
# more.
common=(-commits 32 -interval 500ms -flake-rate 0.06 -flake-seed lab -time-scale 0.005 -concurrency 4 -max-batch 16 -out "$out")
bin/experiment run -name local-nested -strategy nested "${common[@]}"
bin/experiment run -name local-serial -strategy serial "${common[@]}"

# Commit 10 is really broken and commit 15 fixes it.
bin/experiment run -name local-nested-broken -strategy nested -commits 24 -interval 500ms \
  -broken 10 -fix 15 -flake-rate 0.06 -flake-seed lab -time-scale 0.005 -concurrency 4 -max-batch 16 -out "$out"

bin/experiment compare -title "Local: nested shards against one run per commit" \
  -o "$out/local-comparison.md" "$out/local-nested.json" "$out/local-serial.json"
echo "evidence-local: wrote $out"
