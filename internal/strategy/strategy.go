// Package strategy holds the naive decisions of the lab: which shards to
// run for the pending commits, and what the results of a round mean.
//
// A shard is a prefix of the pending commits, oldest first. Testing a shard
// means one pipeline run at its last commit, against the last verified-green
// commit. If it passes, every commit in the shard is verified.
package strategy

import (
	"fmt"
	"sort"
	"strings"
)

// Names of the strategies.
const (
	// Nested runs several nested prefixes of the pending commits at once:
	// the whole batch, the first half, the first quarter and the first
	// commit.
	Nested = "nested"
	// Serial runs one pipeline per commit, one at a time. It is the
	// first baseline.
	Serial = "serial"
	// Batch runs one shard of all pending commits, with no smaller shard to
	// fall back to. It is the baseline that shows what the nested shards add.
	Batch = "batch"
)

// Valid reports whether name is a known strategy.
func Valid(name string) bool { return name == Nested || name == Batch || name == Serial }

// Sizes returns the shard sizes to run for n pending commits, largest
// first, without duplicates. maxBatch caps the largest shard (0 means no
// cap).
func Sizes(name string, n, maxBatch int) []int {
	if n <= 0 {
		return nil
	}
	if name == Serial {
		return []int{1}
	}
	b := n
	if maxBatch > 0 && b > maxBatch {
		b = maxBatch
	}
	if name == Batch {
		return []int{b}
	}
	cand := []int{b, ceilDiv(b, 2), ceilDiv(b, 4), 1}
	var out []int
	for _, s := range cand {
		if len(out) == 0 || out[len(out)-1] != s {
			out = append(out, s)
		}
	}
	return out
}

func ceilDiv(a, b int) int { return (a + b - 1) / b }

// ShardResult is the outcome of one shard of a round.
type ShardResult struct {
	RunID  string
	Size   int
	Target string
	Passed bool
}

// Verdict is the decision taken from a round's results.
type Verdict struct {
	// Verified is how many pending commits are now verified: the size of
	// the largest passing shard, or 0.
	Verified int
	// Target is the last commit of that shard, the new verified-green point.
	Target string
	// RunID is the run that verified them.
	RunID string
	// Fallback is true when a larger shard failed and a smaller one passed.
	Fallback bool
	// FailedLarger lists the sizes of the failed shards larger than the one
	// that passed (all failed shards when none passed).
	FailedLarger []int
	// Reason says in one sentence why.
	Reason string
}

// Decide picks the largest passing shard. Shards are nested prefixes, so a
// passing shard verifies its commits whatever the other shards did.
func Decide(results []ShardResult) Verdict {
	rs := append([]ShardResult(nil), results...)
	sort.SliceStable(rs, func(i, j int) bool { return rs[i].Size > rs[j].Size })

	var failed []int
	for _, r := range rs {
		if r.Passed {
			v := Verdict{Verified: r.Size, Target: r.Target, RunID: r.RunID, FailedLarger: failed}
			switch {
			case len(failed) > 0:
				v.Fallback = true
				v.Reason = fmt.Sprintf("shard of %s failed, so fall back to the largest passing shard, %s (run %s)",
					plural(failed), commits(r.Size), r.RunID)
			case len(rs) > 1:
				v.Reason = fmt.Sprintf("the largest shard, %s, passed (run %s)", commits(r.Size), r.RunID)
			default:
				v.Reason = fmt.Sprintf("the only shard, %s, passed (run %s)", commits(r.Size), r.RunID)
			}
			return v
		}
		failed = append(failed, r.Size)
	}
	return Verdict{
		FailedLarger: failed,
		Reason:       fmt.Sprintf("every shard failed (%s), so no commit is verified and all are requeued", plural(failed)),
	}
}

func commits(n int) string {
	if n == 1 {
		return "1 commit"
	}
	return fmt.Sprintf("%d commits", n)
}

func plural(sizes []int) string {
	parts := make([]string, len(sizes))
	for i, s := range sizes {
		parts[i] = commits(s)
	}
	return strings.Join(parts, ", ")
}
