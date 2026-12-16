package ledger

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// Change verification. Every commit in an experiment adds one file to
// changes/. A pipeline run verifies the changes between the last verified
// commit and the commit under test (LAB_CHANGES), one subtest per change, so
// a run over a bigger shard runs more tests and has more chances to flake,
// the way a real batch does.
//
// A change file holds key=value lines:
//
//	id=c0007
//	kind=ok        ok, broken or fix
//	fixes=c0005    only for kind=fix
//
// A broken change fails its test until a fix for it is in the tree.

const (
	modeledPerChange = 30 * time.Second
	// settleDeadline is how long the test waits for the settlement worker.
	// It is real time, not modeled time: this is the race.
	settleDeadline = 50 * time.Millisecond
)

type change struct {
	ID    string
	Kind  string
	Fixes string
}

func readChanges(dir string) (map[string]change, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.txt"))
	if err != nil {
		return nil, err
	}
	out := map[string]change{}
	for _, p := range paths {
		c, err := readChange(p)
		if err != nil {
			return nil, err
		}
		out[c.ID] = c
	}
	return out, nil
}

func readChange(path string) (change, error) {
	f, err := os.Open(path)
	if err != nil {
		return change{}, err
	}
	defer f.Close()
	c := change{Kind: "ok"}
	s := bufio.NewScanner(f)
	for s.Scan() {
		k, v, ok := strings.Cut(strings.TrimSpace(s.Text()), "=")
		if !ok {
			continue
		}
		switch k {
		case "id":
			c.ID = v
		case "kind":
			c.Kind = v
		case "fixes":
			c.Fixes = v
		}
	}
	if err := s.Err(); err != nil {
		return change{}, err
	}
	if c.ID == "" {
		c.ID = strings.TrimSuffix(filepath.Base(path), ".txt")
	}
	return c, nil
}

// selectedChangeIDs returns the change ids this run verifies, sorted.
func selectedChangeIDs() ([]string, error) {
	v, set := os.LookupEnv("LAB_CHANGES")
	if !set {
		all, err := readChanges("changes")
		if err != nil {
			return nil, err
		}
		ids := make([]string, 0, len(all))
		for id := range all {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		return ids, nil
	}
	var ids []string
	for _, id := range strings.Split(v, ",") {
		if id = strings.TrimSpace(id); id != "" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids, nil
}

// draw returns a number in [0, 1) that depends only on the seed, the run id
// and the change id, so an experiment can be replayed exactly.
func draw(changeID string) float64 {
	h := fnv.New64a()
	fmt.Fprintf(h, "%s|%s|%s", flakeSeed, runID, changeID)
	return rand.New(rand.NewPCG(h.Sum64(), 0x9e3779b97f4a7c15)).Float64()
}

func TestChangeVerification(t *testing.T) {
	track(t)
	all, err := readChanges("changes")
	if err != nil {
		t.Fatal(err)
	}
	fixed := map[string]bool{}
	for _, c := range all {
		if c.Kind == "fix" && c.Fixes != "" {
			fixed[c.Fixes] = true
		}
	}
	ids, err := selectedChangeIDs()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		t.Run(id, func(t *testing.T) {
			track(t)
			c, ok := all[id]
			if !ok {
				t.Fatalf("change %s is not in changes/ at this commit", id)
			}
			modeledSleep(modeledPerChange)
			if c.Kind == "broken" && !fixed[c.ID] {
				t.Fatalf("change %s breaks the settlement total and no fix for it is in the tree", c.ID)
			}
			verifySettlement(t, c)
		})
	}
}

// verifySettlement posts the change's transfers and waits for the settlement
// worker with a fixed deadline. Most of the time the worker answers in a few
// milliseconds. With probability LAB_FLAKE_RATE it is busy and answers after
// the deadline, and the test fails although nothing is wrong with the code.
// That is the shape of a real timing-dependent flaky test.
func verifySettlement(t *testing.T, c change) {
	t.Helper()
	l := New()
	if err := l.Open("ops", 10_000); err != nil {
		t.Fatal(err)
	}
	if err := l.Open("merchant", 0); err != nil {
		t.Fatal(err)
	}
	if err := l.Transfer("ops", "merchant", int64(len(c.ID))*10, c.ID); err != nil {
		t.Fatal(err)
	}
	u := draw(c.ID)
	busy := u < flakeRate
	l.Latency = func() time.Duration {
		if busy {
			return 3 * settleDeadline
		}
		return time.Duration(u * float64(settleDeadline) / 10)
	}
	select {
	case conf := <-l.SettleAsync():
		if conf.Entries != 1 {
			t.Fatalf("settlement confirmed %d entries, want 1", conf.Entries)
		}
	case <-time.After(settleDeadline):
		t.Fatalf("settlement for %s not confirmed within %v (flaky: the worker was busy)", c.ID, settleDeadline)
	}
}
