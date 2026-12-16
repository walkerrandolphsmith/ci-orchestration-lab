#!/usr/bin/env bash
# Regenerate the GitHub evidence under docs/evidence: the nested strategy and
# the serial baseline, each on its own lab/ branch of the repository, with
# real push webhooks (gh webhook forward) and real GitHub Actions runs.
#
# Needs: gh logged in with the repo and workflow scopes, the gh-webhook
# extension (gh extension install cli/gh-webhook), and orchestrated.yml known
# to GitHub (see the README). Pushes only to lab/gh-nested and lab/gh-serial.
set -euo pipefail

repo=${LAB_GITHUB_REPO:-walkerrandolphsmith/ci-orchestration-lab}
root=$(git rev-parse --show-toplevel)
cd "$root"
if [ -n "$(git status --porcelain -- subject .github cmd internal go.mod)" ]; then
  echo "evidence-github: commit your changes first; the experiments clone HEAD" >&2
  exit 1
fi

cleanup_hooks() {
  # gh webhook forward deletes its hook when it exits. Make sure.
  local ids
  ids=$(gh api "repos/$repo/hooks" --jq '.[] | select(.config.url | test("webhook-forwarder")) | .id' || true)
  for id in $ids; do
    echo "evidence-github: deleting leftover webhook $id"
    gh api -X DELETE "repos/$repo/hooks/$id"
  done
}
trap cleanup_hooks EXIT

out=docs/evidence
mkdir -p bin "$out"
go build -o bin/experiment ./cmd/experiment

common=(-mode github -github-repo "$repo" -commits 16 -interval 10s -flake-rate 0.08 -flake-seed lab
  -time-scale 0.005 -concurrency 4 -max-batch 16 -timeout 60m -out "$out")
bin/experiment run -name gh-nested -strategy nested "${common[@]}"
bin/experiment run -name gh-serial -strategy serial "${common[@]}"

bin/experiment compare -title "GitHub Actions: nested shards against one run per commit" \
  -o "$out/gh-comparison.md" "$out/gh-nested.json" "$out/gh-serial.json"
echo "evidence-github: wrote $out"
