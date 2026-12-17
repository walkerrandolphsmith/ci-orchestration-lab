package main

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

// Intent: the sweep command compares strategies over many seeds, and counts a
// stalled run as stalled without letting it pull down the times. The runs are
// the readings of a real two-seed sweep at a flake rate of 0.12, where one
// serial run finished and one stalled.
func TestSweepSettings(t *testing.T) {
	b, err := os.ReadFile("testdata/sweep-runs.json")
	if err != nil {
		t.Fatal(err)
	}
	var runs []SweepRun
	if err := json.Unmarshal(b, &runs); err != nil {
		t.Fatal(err)
	}
	want := []setting{
		{Strategy: "nested", Rate: 0.12, Runs: 2, Completed: 2, Verified: 32,
			TimeSec: 31.000319, MinSec: 29.801791, MaxSec: 32.198847, PipelineRuns: 25, RunnerModSec: 15210},
		{Strategy: "batch", Rate: 0.12, Runs: 2, Stalled: 2, Verified: 1},
		{Strategy: "serial", Rate: 0.12, Runs: 2, Completed: 1, Stalled: 1, Verified: 26.5,
			TimeSec: 128.952405, MinSec: 128.952405, MaxSec: 128.952405, PipelineRuns: 38, RunnerModSec: 19380},
	}
	got := settings(runs)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("settings =\n%+v\nwant\n%+v", got, want)
	}
	md := sweepMarkdown(Sweep{Config: Config{Commits: 32}, Runs: runs})
	row := "| 0.12 | batch | 0 of 2 | 2 | 0 | 1 of 32 | none finished | - | - |"
	if !strings.Contains(md, row) {
		t.Errorf("markdown lacks %q:\n%s", row, md)
	}
}

// Intent: a sweep that would run something other than what was asked, or
// count one run twice, is refused before it starts.
func TestParseSweepRefuses(t *testing.T) {
	for _, args := range [][]string{
		{"-strategies", "nested,batched"},
		{"-flake-rates", "0.06,6%"},
		{"-flake-rates", "1.5"},
		{"-flake-rates", "NaN"},
		{"-flake-rates", "0.06,0.060"},
		{"-seeds", "s01,s01"},
		{"-seeds", ""},
		{"-seeds", "s01", "s02"},
	} {
		if _, err := parseSweep(args); err == nil {
			t.Errorf("parseSweep(%q) accepted", args)
		}
	}
	o, err := parseSweep(nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(o.strategies) * len(o.rates) * len(o.seeds); n != 90 {
		t.Errorf("the default sweep has %d runs, want 90", n)
	}
}
