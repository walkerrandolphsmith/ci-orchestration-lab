package main

import (
	"strings"
	"testing"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/store"
)

func TestSummarizeAndModeledReplay(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	at := func(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }
	res := func(status string, modeled float64) *protocol.RunResult {
		return &protocol.RunResult{Status: status, RealSeconds: 3, ModeledSeconds: modeled}
	}
	r := Report{
		Config: Config{Name: "x", Mode: "local", Strategy: "nested", TimeScale: 0.01},
		Pushed: []Pushed{{Seq: 1, SHA: "a", PushedAt: at(0)}, {Seq: 2, SHA: "b", PushedAt: at(1)}, {Seq: 3, SHA: "c", PushedAt: at(2)}},
		State: store.State{
			Commits: []store.Commit{
				{SHA: "a", Status: store.CommitVerified, VerifiedAt: at(4)},
				{SHA: "b", Status: store.CommitVerified, VerifiedAt: at(8)},
				{SHA: "c", Status: store.CommitVerified, VerifiedAt: at(8)},
			},
			Rounds: []store.Round{
				{ID: 1, DecidedAt: at(4), Verified: 1, Shards: []store.Shard{{Size: 1, Target: "a", Status: "passed", Result: res("passed", 500)}}},
				{ID: 2, DecidedAt: at(8), Verified: 1, Fallback: true, Shards: []store.Shard{
					{Size: 2, Target: "c", Status: "failed", Result: res("failed", 600)},
					{Size: 1, Target: "b", Status: "passed", Result: res("passed", 550)},
				}},
			},
		},
	}
	s := summarize(r)
	if s.Verified != 3 || s.Runs != 3 || s.RunsPassed != 2 || s.RunsFailed != 1 || s.Fallbacks != 1 {
		t.Fatalf("summary = %+v", s)
	}
	if s.TimeToVerifySec != 8 || s.LatencyMaxSec != 7 || s.PushSpanSec != 2 {
		t.Fatalf("times = %+v", s)
	}
	// Round 1: commit a arrives at modeled 0 and runs 500s. Round 2 waits
	// for round 1 (500) and for commit c (modeled 200), then runs 600s.
	if s.ModeledTimeToVerifySec != 1100 {
		t.Fatalf("modeled replay = %v, want 1100", s.ModeledTimeToVerifySec)
	}
	if s.RunnerModeledSec != 1650 {
		t.Fatalf("runner modeled = %v", s.RunnerModeledSec)
	}
	r.Summary = s
	md := markdown(r)
	for _, want := range []string{"| Commits verified | 3 of 3 |", "Fallbacks to a smaller shard | 1", "## Decision log"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown lacks %q", want)
		}
	}
	cmp := comparison("t", []Report{r, r})
	if !strings.Contains(cmp, "modeled replay") {
		t.Errorf("comparison lacks the modeled row:\n%s", cmp)
	}
}
