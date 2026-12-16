package strategy

import (
	"reflect"
	"testing"
)

func TestSizes(t *testing.T) {
	cases := []struct {
		name     string
		n, max   int
		strategy string
		want     []int
	}{
		{"empty", 0, 16, Nested, nil},
		{"one", 1, 16, Nested, []int{1}},
		{"two", 2, 16, Nested, []int{2, 1}},
		{"three", 3, 16, Nested, []int{3, 2, 1}},
		{"eight", 8, 16, Nested, []int{8, 4, 2, 1}},
		{"ten", 10, 16, Nested, []int{10, 5, 3, 1}},
		{"capped", 40, 16, Nested, []int{16, 8, 4, 1}},
		{"no cap", 40, 0, Nested, []int{40, 20, 10, 1}},
		{"serial", 9, 16, Serial, []int{1}},
		// The batch-only baseline: one shard, never a smaller one.
		{"batch", 10, 16, Batch, []int{10}},
		{"batch capped", 40, 16, Batch, []int{16}},
		{"batch empty", 0, 16, Batch, nil},
	}
	for _, c := range cases {
		if got := Sizes(c.strategy, c.n, c.max); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: Sizes(%s, %d, %d) = %v, want %v", c.name, c.strategy, c.n, c.max, got, c.want)
		}
	}
}

func TestDecideLargestPasses(t *testing.T) {
	v := Decide([]ShardResult{
		{RunID: "r1-n1", Size: 1, Target: "a", Passed: true},
		{RunID: "r1-n8", Size: 8, Target: "h", Passed: true},
		{RunID: "r1-n4", Size: 4, Target: "d", Passed: false},
	})
	if v.Verified != 8 || v.Target != "h" || v.Fallback || v.RunID != "r1-n8" {
		t.Fatalf("verdict = %+v, want 8 verified at h without fallback", v)
	}
}

func TestDecideFallsBack(t *testing.T) {
	v := Decide([]ShardResult{
		{RunID: "r1-n8", Size: 8, Target: "h", Passed: false},
		{RunID: "r1-n4", Size: 4, Target: "d", Passed: false},
		{RunID: "r1-n2", Size: 2, Target: "b", Passed: true},
		{RunID: "r1-n1", Size: 1, Target: "a", Passed: true},
	})
	if v.Verified != 2 || v.Target != "b" || !v.Fallback {
		t.Fatalf("verdict = %+v, want fallback to 2 at b", v)
	}
	if !reflect.DeepEqual(v.FailedLarger, []int{8, 4}) {
		t.Fatalf("FailedLarger = %v, want [8 4]", v.FailedLarger)
	}
	if v.Reason == "" {
		t.Fatal("no reason")
	}
}

func TestDecideNothingPasses(t *testing.T) {
	v := Decide([]ShardResult{
		{Size: 4, Target: "d"},
		{Size: 1, Target: "a"},
	})
	if v.Verified != 0 || v.Fallback || v.Target != "" {
		t.Fatalf("verdict = %+v, want nothing verified", v)
	}
	if !reflect.DeepEqual(v.FailedLarger, []int{4, 1}) {
		t.Fatalf("FailedLarger = %v", v.FailedLarger)
	}
}
