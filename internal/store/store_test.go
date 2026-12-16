package store

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadMissingIsEmpty(t *testing.T) {
	s, err := Load(filepath.Join(t.TempDir(), "none.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Commits) != 0 || s.Green != "" {
		t.Fatalf("state = %+v, want empty", s)
	}
}

func TestSaveLoadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "state.json")
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	in := &State{
		Branch: "lab/trunk",
		Green:  "aaa",
		Commits: []Commit{
			{Seq: 1, SHA: "bbb", Status: CommitVerified, ReceivedAt: now, VerifiedAt: now, VerifiedBy: "r1"},
			{Seq: 2, SHA: "ccc", Status: CommitPending, ReceivedAt: now},
		},
		Rounds:    []Round{{ID: 1, Base: "aaa", PlannedAt: now, Shards: []Shard{{RunID: "r1", Size: 1, Target: "bbb", Status: "running"}}}},
		Decisions: []Decision{{At: now, Kind: KindPlan, Reason: "x"}},
	}
	if err := Save(path, in); err != nil {
		t.Fatal(err)
	}
	out, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if out.Green != "aaa" || len(out.Commits) != 2 || out.Commits[0].VerifiedBy != "r1" {
		t.Fatalf("loaded %+v", out)
	}
	if got := out.Pending(); len(got) != 1 || got[0].SHA != "ccc" {
		t.Fatalf("Pending = %+v", got)
	}
	if !out.Known("bbb") || out.Known("zzz") {
		t.Fatal("Known is wrong")
	}
	if out.Current() == nil || out.Current().ID != 1 {
		t.Fatal("round 1 should be current")
	}
	entries, _ := os.ReadDir(filepath.Dir(path))
	if len(entries) != 1 {
		t.Fatalf("temporary files left behind: %v", entries)
	}
}
