# CI orchestration lab

This lab splits CI orchestration from CI execution. Commits land on a busy
branch faster than one pipeline run can test each of them. So one service
decides which commits to test together, and a different service runs those
tests as GitHub Actions pipelines.

- The **receiver** takes GitHub `push` webhooks for the orchestrated branch.
  It queues the new commits and decides when to test and what to test. It
  never runs a pipeline.
- The **scheduler** takes run requests and runs them, with a concurrency
  limit. It dispatches GitHub Actions runs, or runs the pipeline locally in
  a scratch git worktree. It knows nothing about commits or strategies.

The strategy is naive on purpose. For the pending commits, the receiver
runs several nested shards at the same time: all pending commits, the first
half, the first quarter and the first commit. When the results are in, the
largest passing shard wins. When a larger shard fails, often because of a
flaky test, and a smaller shard passes, the result falls back to the
smaller shard. The commits in it are verified and the rest go back in the
queue.

The subject under orchestration is a small Go package with a real test
suite. Some tests stand in for slow work and one test is flaky in a
realistic way. Its time is scaled, so a modeled pipeline of 8.5 minutes
runs in about 3 seconds. The receiver and the scheduler are written in Go,
with only the standard library.

The main evidence is two real experiments on GitHub: real pushes, real
webhooks and real GitHub Actions runs (see
[Evidence: GitHub Actions](#evidence-github-actions)). The local evidence
comes from the same system on one laptop with the local executor (see
[Evidence: local runs](#evidence-local-runs)), and a
[seed sweep](#evidence-seed-sweep) repeats the local comparison over ten
seeds. All of it was produced by the scripts in `scripts/`, and the measured
numbers below come from the files they wrote under
[docs/evidence](docs/evidence).

- [The problem](#the-problem)
- [The naive strategy](#the-naive-strategy)
- [How the lab is built](#how-the-lab-is-built)
- [Evidence: GitHub Actions](#evidence-github-actions)
- [Evidence: local runs](#evidence-local-runs)
- [Evidence: seed sweep](#evidence-seed-sweep)
- [Run it yourself](#run-it-yourself)
- [Repository layout](#repository-layout)
- [Known limitations](#known-limitations)
- [Possible extensions](#possible-extensions)

## The problem

**One serial run per commit is a queue.** Many teams test every commit on
the main branch after it lands. When the pipeline takes 8.5 minutes, one
runner can verify about 7 commits an hour. A team that merges 30 commits an
hour builds a queue that only grows. Every commit then waits longer for its
result, and a broken commit is found later.

**A batch tests many commits with one run.** The pipeline at commit N tests
the code of every commit up to N. If it passes, all of those commits are
verified with one run. This is what merge queues and batch builds do.

**Bigger batches fail more often.** A batch runs the tests that its commits
touch. More commits means more tests and more chances to hit a flaky test.
If one test case flakes with chance p, a batch of n changes passes with
chance (1 - p) to the power n. With p = 0.06, a single commit passes 94% of
the time, a batch of 5 passes 73% of the time, and a batch of 13 passes 45%
of the time. One flake fails the whole batch, and none of its commits is
verified.

**Orchestration is a different job from execution.** Deciding what to test
needs the history of the branch: what is verified, what is pending, which
runs are in flight. Running a test needs a runner. When the two are
separate, the strategy can change without touching the pipeline, and the
same strategy can drive GitHub Actions or a laptop.

## The naive strategy

**Nested shards.** A shard is a prefix of the pending commits, oldest
first. Testing a shard means one pipeline run at its last commit, against
the last verified-green commit. For n pending commits the receiver plans
one round of up to four shards: n, n/2 and n/4 (rounded up), and 1. With 10
pending commits that is shards of 10, 5, 3 and 1 commit. The largest shard
is capped (16 commits by default). The scheduler runs the shards of a round
in parallel.

**The largest passing shard wins.** When every shard of the round has a
result, the receiver finds the largest shard that passed. Its last commit
becomes the new verified-green commit, and every commit in it is verified.
Shards are nested, so a passing shard stands on its own: it does not need
the larger shards to pass, and a failed smaller shard does not undo it.

**Fallback.** If a larger shard failed and a smaller shard passed, the
receiver falls back to the smaller shard. That is the point of running the
nested shards at the same time: a flake in the batch of 13 costs a round,
but the shard of 7 that passed in the same round still moves the
verified-green point by 7 commits.

**Requeue.** The commits after the passing shard stay pending. The next
round plans new nested shards from them, against the new verified-green
commit. Commits that arrive during a round join the next round.

**A real break.** If no shard passes, nothing is verified and the round is
recorded as failed. After 3 rounds in a row with no pass, the receiver
stalls: the first pending commit may be really broken. It waits for a new
commit, such as a fix, before it tries again. A shard that contains both
the broken commit and its fix passes, and the verified-green point moves
past the break.

**Every decision is recorded with its reason.** The receiver's state file
keeps the queue, every round, every shard result and a decision log:
`baseline`, `queued`, `plan`, `advance`, `fallback`, `requeue`, `stall`,
`resume` and `resubmit`. The evidence reports print this log.

**The first baseline is one run per commit.** The same receiver with
`-strategy serial` tests one commit at a time, in order, and retries a
failed run.

**The second baseline is batch-only.** With `-strategy batch` a round is one
shard of all pending commits (capped like the largest nested shard), with no
smaller shard to fall back to. It has the same stall rule. Comparing it with
nested shards shows what the extra shards buy and what they cost. The
experiments run the strategies on the same stream of commits.

## How the lab is built

```mermaid
flowchart LR
  PUSH["push to lab/trunk<br/>(GitHub, or the experiment<br/>driver in local mode)"]

  subgraph RECV["receiver: orchestration"]
    Q["queue of pending commits<br/>(state file)"] --> PLAN["plan a round:<br/>nested shards"]
    DEC["decide: largest passing shard,<br/>fallback, requeue, stall"] --> Q
  end

  subgraph SCHED["scheduler: execution"]
    LIM["queue and<br/>concurrency limit"] --> EXE{"executor"}
    EXE --> GHA["GitHub Actions<br/>workflow_dispatch<br/>orchestrated.yml"]
    EXE --> LOC["local<br/>scratch git worktree"]
  end

  PUSH -- "push webhook<br/>X-Hub-Signature-256" --> Q
  PLAN -- "run requests<br/>POST /runs" --> LIM
  GHA -- "poll the run,<br/>read its report artifact" --> EXE
  EXE -- "results<br/>POST /results" --> DEC
```

The receiver and the scheduler are two processes that talk over HTTP. The
whole contract between them is two JSON messages in
[internal/protocol](internal/protocol/protocol.go): a run request (run id,
commit, base commit, callback URL) and a run result (status, run URL, real
and modeled duration, failed tests).

### The receiver

`cmd/receiver`, with the logic in `internal/receiver` and the decisions in
`internal/strategy`.

| Method and path | Purpose |
|---|---|
| `POST /webhook` | GitHub webhooks. The `X-Hub-Signature-256` header must match the body, signed with `LAB_WEBHOOK_SECRET`. `ping` answers `pong`. `push` to the orchestrated branch queues its commits. Other events and branches are ignored. |
| `POST /results` | Run results from the scheduler. When every shard of the round has a result, the receiver decides the round. |
| `GET /state` | The whole state as JSON: commits, rounds, shards, decisions. |
| `GET /healthz` | Liveness. |

- **Durable queue.** The state lives in one JSON file. Every change is
  written to a temporary file and renamed over the old one, so a crash
  leaves the old state or the new state. When the receiver starts with a
  round in flight, it sends the unfinished run requests again. The
  scheduler ignores run ids it already has.
- **When to run.** One round at a time. A push starts a round if none is in
  flight, after a short wait (500ms by default) so pushes that arrive
  together land in the same round. A finished round starts the next one.
- **The starting point.** The first push sets the starting verified-green
  commit: its `before` commit, or the new branch's commit when the push
  creates the branch.
- **Never main.** The receiver refuses to orchestrate `main`. The
  experiments use branches under `lab/`, so `main` only changes through
  reviewed pull requests.

### The scheduler

`cmd/scheduler`, with the logic in `internal/scheduler`.

| Method and path | Purpose |
|---|---|
| `POST /runs` | Queue a run request. A known run id is not run again. |
| `GET /runs` | Every run with its request, status and result, plus the most runs that were in progress at once. |
| `GET /runs/{id}` | One run. |
| `GET /healthz` | Liveness. |

Workers take runs from the queue in order, never more than the concurrency
limit at once (4 in the experiments). When a run is done, the scheduler
posts the result to the callback URL and retries until it is taken.

Execution sits behind one interface:

```go
type Executor interface {
	Name() string
	Run(ctx context.Context, req protocol.RunRequest) protocol.RunResult
}
```

- **GitHub Actions** (`-executor github`). It dispatches
  `.github/workflows/orchestrated.yml` with `workflow_dispatch` on the
  orchestrated branch. The inputs are the commit, the base commit, the run
  id and the subject's knobs. The dispatch asks for the new run's id
  (`return_run_details`). If the answer has none, the executor finds the run
  by its title, which starts with the run id. It polls the run every 5
  seconds until it is complete, then downloads the `report-<run id>`
  artifact for the modeled duration and the failed tests. It calls the
  GitHub REST API with the token of the local `gh` login (or `GITHUB_TOKEN`).
- **Local** (`-executor local`). It creates a scratch git worktree of the
  repository at the commit, runs the same pipeline script, reads the report
  and removes the worktree. The whole system then runs on a laptop with no
  GitHub.

### The subject under orchestration

`subject/` is its own Go module: a small double-entry ledger with an
asynchronous settlement worker, and its tests.

| Tests | Real work | Modeled time |
|---|---|---|
| Pipeline setup (in `TestMain`) | none | 2 min |
| 6 unit tests and an example | transfers, overdrafts, replay, settlement | none |
| `TestArtificiallySlowMonthEndReconcile` | 5,000 transfers over 200 accounts | 3 min |
| `TestArtificiallySlowAuditReplay` | replays 3,000 entries | 2 min |
| `TestArtificiallySlowStatementExport` | renders 1,000 lines | 1 min |
| `TestChangeVerification/<change>`, one per change in the shard | posts a transfer and waits for the settlement worker | 30 s each |

So a run takes 8 modeled minutes plus 30 seconds for each change it
verifies: 8.5 minutes for one commit and 14.5 minutes for a shard of 13.

**Changes.** Every commit of an experiment adds one file to
`subject/changes/`. The pipeline script, `subject/ci/pipeline.sh`, lists the
change files added between the base commit and the commit under test, and
the suite runs one verification test for each. That is how a bigger shard
runs more tests, the way a real batch runs the tests its commits touch. A
change can be `broken`: its test fails until a later change marked `fix`
for it is in the tree.

**The flaky test.** Each change's test posts a transfer, starts the
settlement worker and waits for it with a 50ms deadline. Most of the time
the worker answers in a few milliseconds. With chance `LAB_FLAKE_RATE` it
is busy and answers after 150ms, and the test fails although the code is
fine. This is the shape of a real timing-dependent flaky test. The draw
depends only on `LAB_FLAKE_SEED`, the run id and the change id, so an
experiment can be replayed and a rerun of the same commit draws again.

| Knob | Default | Meaning |
|---|---|---|
| `LAB_TIME_SCALE` | 0.005 | Real seconds per modeled second. 0.005 runs 10 modeled minutes in 3 seconds. |
| `LAB_FLAKE_RATE` | 0 | Chance that one change's test flakes. |
| `LAB_FLAKE_SEED` | `lab` | Seed for the flake draws. |
| `LAB_CHANGES` | every change | The changes to verify. The pipeline script sets it. |
| `LAB_REPORT` | none | Where to write the JSON report: pass or fail, changes, failed tests, real and modeled seconds. |

Each run prints both durations, for example
`lab: run local-nested-r005-n13 verified 13 change(s): modeled 14m30s, real 4.8s`.

### The workflows

- `.github/workflows/orchestrated.yml` is the pipeline under
  orchestration. Only `workflow_dispatch` starts it. It checks out the
  requested commit with full history, runs `subject/ci/pipeline.sh` with the
  base commit, and uploads the report as `report-<run id>`. Its run name
  starts with the run id.
- `.github/workflows/ci.yml` is CI for the lab's own code: gofmt, build,
  vet, the tests with the race detector, the subject's tests with no flakes,
  and shellcheck. It runs on pull requests and on pushes to `main`.

## Evidence: GitHub Actions

Produced by `make evidence-github` (`scripts/evidence-github.sh`) on
2026-12-16, from base commit `6555007`. In this experiment every part is
real. The driver pushes commits to `lab/gh-nested` (or `lab/gh-serial`) in
this repository. GitHub sends the `push` webhooks through a temporary
repository webhook, which `gh webhook forward` creates and then deletes. The
scheduler dispatches `orchestrated.yml` on GitHub-hosted `ubuntu-24.04`
runners. Only the receiver and the scheduler run on the laptop. Each
experiment pushes 16 commits, one about every 11.5 seconds (a 10 second wait
plus the push). Both use a flake rate of 0.08 per change test, the same
seed, a time scale of 0.005 and a concurrency limit of 4.

A GitHub run took 22 to 36 seconds from start to end, 28 seconds on
average. Most of that time is the runner, the checkout and the Go setup,
which are not scaled. So a commit arrived about every 11.5 seconds, and one
run took about 28 seconds. This is
the same shape as the local runs: commits arrive faster than one run can
verify them.

| Measure | Nested shards | One run per commit |
|---|---|---|
| Time to verify all 16 commits (real) | 3.5min | 9.7min |
| Push to verified, mean (real) | 56.1s | 3.6min |
| Push to verified, max (real) | 85.2s | 6.8min |
| Pipeline runs | 15 (14 passed, 1 failed) | 17 (16 passed, 1 failed) |
| Rounds | 6 | 17 |
| Fallbacks to a smaller shard | 1 | 0 |
| Most runs at once | 3 | 1 |
| Runner time, all runs added up (real) | 6.8min | 8.2min |
| Runner time, all runs added up (modeled) | 2.2h | 2.4h |

The comparison is in
[docs/evidence/gh-comparison.md](docs/evidence/gh-comparison.md). The
reports [gh-nested.md](docs/evidence/gh-nested.md) and
[gh-serial.md](docs/evidence/gh-serial.md) link every shard to its GitHub
Actions run. The receiver and scheduler logs are in the `.log` files.

**The nested strategy kept up.** It needed 6 rounds and 15 runs:

| Round | Pending | Shards (commits: result) | Verified |
|---|---|---|---|
| 1 | 1 | 1: passed | 1 |
| 2 | 2 | 2: passed, 1: passed | 2 |
| 3 | 3 | [3: failed](https://github.com/walkerrandolphsmith/ci-orchestration-lab/actions/runs/49790936617), [2: passed](https://github.com/walkerrandolphsmith/ci-orchestration-lab/actions/runs/49790936626), 1: passed | 2, fallback |
| 4 | 4 | 4: passed, 2: passed, 1: passed | 4 |
| 5 | 4 | 4: passed, 2: passed, 1: passed | 4 |
| 6 | 3 | 3: passed, 2: passed, 1: passed | 3 |

In round 3 the shard of 3 failed on the flaky test
`TestChangeVerification/c0005`. The receiver fell back to the shard of 2,
which passed, and verified commits 4 and 5. Commit 6 went back to the queue,
and in round 4 a shard of 4 verified it together with commits 7 to 9. A
round took about 30 to 40 seconds, and in that time 3 or 4 new commits
arrived. So no round had more than 4 commits to verify, and the last commit
was verified 39 seconds after its push.

**The serial baseline fell behind.** Its runs took about as long as the
nested runs, but each run verified only one commit, so the queue grew with
every push. The last commit was verified 6.8 minutes after its push. One
run flaked
([round 14](https://github.com/walkerrandolphsmith/ci-orchestration-lab/actions/runs/49792725914),
on `TestChangeVerification/c0014`), and the retry passed.

On GitHub the nested strategy also used fewer runs (15 against 17) and less
runner time (6.8 against 8.2 real minutes). A run over 4 commits took about
as long as a run over 1 commit, because the fixed cost of a run is much
larger than the scaled test time. The local runs show the other side: there
a larger shard costs more, because the scaled tests are most of a run.

## Evidence: local runs

Produced by `make evidence-local` (`scripts/evidence-local.sh`) on an Apple
Silicon laptop with Go 1.27.4, from base commit `7efb008`. The driver clones the repository into a
scratch directory, starts the receiver and the scheduler with the local
executor, and makes 32 commits on `lab/local-nested` (or
`lab/local-serial`), one every 0.5 seconds. For each commit it sends the
receiver the signed `push` webhook that GitHub would send. Both runs use the
same flake rate (0.06 per change test), the same seed, a time scale of
0.005 and a concurrency limit of 4.

At that scale the commits arrived over 18.7 seconds, which models 62
minutes: one commit about every 2 modeled minutes, against a pipeline of 8.5
modeled minutes or more.

| Measure | Nested shards | One run per commit |
|---|---|---|
| Time to verify all 32 commits (real) | 26.1s | 111.0s |
| Time to verify all 32 commits (modeled replay) | 1.3h | 4.7h |
| Push to verified, mean (real) | 8.9s | 47.3s |
| Push to verified, max (real) | 13.4s | 92.4s |
| Pipeline runs | 21 (16 passed, 5 failed) | 33 (32 passed, 1 failed) |
| Rounds | 6 | 33 |
| Fallbacks to a smaller shard | 3 | 0 |
| Most runs at once | 4 | 1 |
| Runner time, all runs added up (modeled) | 3.5h | 4.7h |

The comparison is in
[docs/evidence/local-comparison.md](docs/evidence/local-comparison.md), each
run's rounds, shards, failed tests, commits and decision log are in
[local-nested.md](docs/evidence/local-nested.md) and
[local-serial.md](docs/evidence/local-serial.md), the receiver and
scheduler logs are in the `.log` files, and the log of every pipeline run is
in the `-runs.log` files.

"Modeled replay" replays the recorded rounds in modeled time: a round
starts when the round before it ends and its newest commit has been pushed,
and it lasts as long as its longest run's modeled duration. The real times
include about 0.4 seconds per run for the worktree and `go test` start,
which is not scaled.

**The serial baseline fell behind at once.** A run took 2.9 seconds and a
commit arrived every 0.6 seconds. By round 6 there were 21 commits waiting.
The last commit was verified 92.4 seconds after its push. One run flaked
(round 13, on `TestChangeVerification/c0013`), and the retry passed.

**The nested strategy kept up.** It needed 6 rounds and 21 runs for the 32
commits:

| Round | Pending | Shards (commits: result) | Verified |
|---|---|---|---|
| 1 | 1 | 1: passed | 1 |
| 2 | 5 | 5: passed, 3: failed, 2: passed, 1: passed | 5 |
| 3 | 6 | 6: failed, 3: passed, 2: passed, 1: passed | 3, fallback |
| 4 | 10 | 10: failed, 5: passed, 3: failed, 1: passed | 5, fallback |
| 5 | 13 | 13: failed, 7: passed, 4: passed, 1: passed | 7, fallback |
| 6 | 11 | 11: passed, 6: passed, 3: passed, 1: passed | 11 |

Each failed shard failed on one flaky change test, for example
`TestChangeVerification/c0022` in the shard of 13 in round 5. Without the
nested shards, rounds 3, 4 and 5 would have verified nothing. With them,
they verified 3, 5 and 7 commits. In round 2 the shard of 3 flaked but the
shard of 5 passed, so all 5 commits were verified and the failure did not
matter.

The nested strategy used fewer runs than the baseline (21 against 33) and
less runner time (3.5 against 4.7 modeled hours), but it ran up to 4 runs at
once. Its runs were longer, because a run over more commits verifies more
changes.

### A really broken commit

`scripts/evidence-local.sh` also runs 24 commits where commit 10 is really
broken and commit 15 fixes it
([local-nested-broken.md](docs/evidence/local-nested-broken.md)).

| Round | Pending | Shards (commits: result) | Verified |
|---|---|---|---|
| 1 | 1 | 1: passed | 1 |
| 2 | 5 | 5: failed (flake), 3: passed, 2: passed, 1: passed | 3, fallback |
| 3 | 9 | 9: failed (commit 10), 5: passed, 3: passed, 1: passed | 5, fallback |
| 4 | 11 | 11: passed, 6: failed (flake), 3: failed (commit 10), 1: failed (commit 10) | 11 |
| 5 | 4 | 4: passed, 2: passed, 1: passed | 4 |

In round 3 the shard of 9 reached the broken commit and failed for a real
reason. The fallback verified the 5 commits before it. In round 4 the broken
commit was first in the queue, so the shards of 1 and 3 failed on it. The
shard of 11 contained the fix as well, so it passed and verified all 11
commits, the broken one included. The naive strategy treats a commit as
verified when a later commit passes. It does not say that the broken commit
on its own was broken. See [Known limitations](#known-limitations).

## Evidence: seed sweep

Produced by `make evidence-sweep` (`scripts/evidence-sweep.sh`) on an Apple
Silicon laptop with Go 1.27.4, from base commit `60d145d`. It runs the local
experiment with the settings of the local runs above (32 commits, one every
0.5 seconds) for each of the three strategies, at flake rates of 0.03, 0.06
and 0.12 per change test, with ten seeds each: 90 runs, about 90 minutes.
The results of every run are in
[sweep.md](docs/evidence/sweep.md) and
[sweep.json](docs/evidence/sweep.json).

| Flake rate | Strategy | Runs that verified all 32 commits | Time to verify all 32, median (real) | Runner time, median (modeled) |
|---|---|---|---|---|
| 0.03 | Nested shards | 10 of 10 | 23.5s | 3.2h |
| 0.03 | Batch-only | 10 of 10 | 23.9s | 1.1h |
| 0.03 | One run per commit | 10 of 10 | 113.5s | 4.7h |
| 0.06 | Nested shards | 10 of 10 | 24.3s | 3.4h |
| 0.06 | Batch-only | 6 of 10 | 24.6s | 1.1h |
| 0.06 | One run per commit | 10 of 10 | 112.0s | 4.7h |
| 0.12 | Nested shards | 10 of 10 | 30.6s | 4.1h |
| 0.12 | Batch-only | 1 of 10 | 28.8s | 1.3h |
| 0.12 | One run per commit | 9 of 10 | 118.8s | 5.0h |

The medians cover only the runs that verified every commit. That flatters
batch-only at the higher rates, where its few finished runs are the lucky
ones: at 0.12 its figures come from a single run.

- **Nested shards finished every run,** and at the median took about a fifth
  to a quarter of the time of one run per commit.
- **Batch-only is as fast and much cheaper while flakes are rare.** At 0.03
  it used about a third of the runner time of nested shards.
- **Batch-only stalls as flakes grow.** It stalled in 4 of 10 runs at 0.06
  and 9 of 10 at 0.12. One flake fails the whole round, and after 3 such
  rounds in a row the receiver takes it for a real break and waits.
- **One run per commit stalled once,** at 0.12, when one commit flaked 3
  times in a row.

A stall is not permanent: the next push resumes the receiver. In these runs
the stream had ended, so nothing did. On a branch that keeps receiving
commits, a stall would be a delay instead.

The flake draws depend only on the seed, the run id and the change id. Which
commits share a round depends on timing, so a repeat of the sweep can plan
different rounds and these counts can move.

## Run it yourself

| Tool | Version used for the evidence |
|---|---|
| Go | 1.27.4 |
| git | 2.56 |
| gh (GitHub mode only) | logged in with the `repo` and `workflow` scopes |
| gh-webhook extension (GitHub mode only) | `gh extension install cli/gh-webhook` |
| shellcheck (`make lint` only) | any recent |

```sh
make test            # the lab's tests with the race detector
make lint            # gofmt, go vet, shellcheck
make evidence-local  # the local experiments, about 3 minutes, rewrites docs/evidence/local-*
make evidence-sweep  # the seed sweep, about 90 minutes, rewrites docs/evidence/sweep.*
make evidence-github # the GitHub experiments, about 15 minutes, rewrites docs/evidence/gh-*
```

The experiments clone `HEAD`, so commit your changes first.

One experiment by hand, locally:

```sh
go run ./cmd/experiment run -name try -strategy nested -commits 16 \
  -interval 500ms -flake-rate 0.06 -out /tmp/lab-evidence
```

A smaller sweep by hand, with lists separated by commas:

```sh
go run ./cmd/experiment sweep -strategies nested,batch -flake-rates 0.06 \
  -seeds s01,s02 -out /tmp/lab-sweep
```

`-broken N -fix M` makes commit N really broken and commit M its fix.
`-mode github` pushes the commits to `lab/<name>` on GitHub, forwards the
real webhooks with `gh webhook forward` and runs the pipeline on GitHub
Actions.

The services on their own, against a repository with a `lab/trunk` branch:

```sh
make build
export LAB_WEBHOOK_SECRET=$(openssl rand -hex 24)
bin/scheduler -executor local -repo . -concurrency 4 &
bin/receiver -branch lab/trunk -strategy nested &
gh webhook forward --repo=<owner>/<repo> --events=push \
  --url=http://127.0.0.1:8080/webhook --secret="$LAB_WEBHOOK_SECRET"
```

With `bin/scheduler -executor github -ref lab/trunk`, the scheduler
dispatches `orchestrated.yml` instead. Then `curl -s
127.0.0.1:8080/state` shows the queue, the rounds and the decisions, and
`curl -s 127.0.0.1:8081/runs` shows the runs.

GitHub accepts `workflow_dispatch` only for a workflow it knows. A workflow
file that is on the default branch is known. Until this lab's
`orchestrated.yml` was on `main`, it was made known once by a run that a
push started on a probe branch. After that, GitHub accepted dispatches of
the workflow on the `lab/` branches.

## Repository layout

```text
cmd/receiver/            the receiver: webhooks, queue, rounds, decisions
cmd/scheduler/           the scheduler: run queue, concurrency, executors
cmd/experiment/          the experiment driver and the evidence reports
internal/protocol/       run request and run result, the receiver-scheduler contract
internal/strategy/       nested shard sizes and the round verdict (fallback)
internal/receiver/       receiver HTTP handlers and state machine
internal/store/          the receiver's state file
internal/scheduler/      scheduler, local executor, GitHub Actions executor
internal/github/         small GitHub REST client
internal/webhook/        X-Hub-Signature-256 and the push payload
subject/                 the subject under orchestration (own Go module)
  ci/pipeline.sh         its pipeline, used by the workflow and the local executor
.github/workflows/       orchestrated.yml (the subject's pipeline), ci.yml (the lab's CI)
scripts/                 evidence-local.sh, evidence-sweep.sh, evidence-github.sh
docs/evidence/           reports, state, logs and run logs written by the scripts
```

## Known limitations

- **It is naive on purpose.** It is not a merge queue. It tests commits
  after they land, it does not stop a bad commit from landing, and it does
  not bisect beyond the nested shards.
- **A passing shard verifies every commit in it.** The pipeline tests the
  tree at the shard's last commit. A commit in the middle of a passing
  shard was never tested on its own. When a later commit fixes an earlier
  broken one, the broken one is marked verified with the shard (see
  [A really broken commit](#a-really-broken-commit)).
- **The round waits for its slowest shard.** The receiver decides when
  every shard has a result. When the largest shard passes early, the
  smaller ones still run to the end. Cancelling them would save runner
  time.
- **A real break costs rounds.** No shard can pass until a fix lands, so
  the receiver retries up to 3 rounds and then waits. It does not name the
  broken commit or revert it.
- **One round at a time.** Commits that arrive during a round wait for the
  next one, even when runners are free.
- **History is assumed linear.** A forced push is recorded but not handled.
  GitHub lists at most 2048 commits in one push webhook, and the receiver
  only queues the commits the webhook lists.
- **The scheduler keeps its queue in memory.** If it restarts, it loses
  runs in flight. The receiver only sends them again when the receiver
  restarts too.
- **The flakes and the slow tests are artificial.** The flaky test fails
  by a seeded draw, and the slow tests sleep. Real flakes are not
  independent, and real slow tests vary.
- **Time is scaled.** Only the modeled sleeps scale. Compiling the tests,
  starting a runner and the GitHub API do not, so on GitHub the real
  durations are mostly runner overhead.
- **Limited experiments.** The GitHub experiments and the local runs ran
  once per strategy with one seed. The [seed sweep](#evidence-seed-sweep)
  repeats the local comparison over ten seeds at three flake rates, but on
  one machine, with one stream length and push rate, no really broken commit
  and only independent flakes. Ten seeds show the direction, not a precise
  stall rate. It is not a benchmark.

## Possible extensions

Out of scope for this lab, listed as next steps:

- Decide a round as soon as its largest shard passes, and cancel the rest.
- Start a new round while one is in flight when runners are free.
- Bisect a failed shard to name the broken commit, and quarantine a test
  that flakes again and again.
- Pick the shard sizes from the measured flake rate instead of halving.
- Keep the scheduler's queue in a durable store, and track runs with
  `workflow_run` webhooks instead of polling.

## License

[Apache-2.0](LICENSE). Copyright 2026 Walker Smith.
