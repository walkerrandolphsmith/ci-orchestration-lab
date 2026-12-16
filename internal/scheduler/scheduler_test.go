package scheduler

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/github"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
)

type fakeExec struct {
	running, peak atomic.Int32
	hold          time.Duration
}

func (f *fakeExec) Name() string { return "fake" }

func (f *fakeExec) Run(ctx context.Context, req protocol.RunRequest) protocol.RunResult {
	n := f.running.Add(1)
	for {
		p := f.peak.Load()
		if n <= p || f.peak.CompareAndSwap(p, n) {
			break
		}
	}
	time.Sleep(f.hold)
	f.running.Add(-1)
	status := protocol.StatusPassed
	if strings.HasSuffix(req.RunID, "fail") {
		status = protocol.StatusFailed
	}
	return protocol.RunResult{Status: status, ModeledSeconds: 600}
}

type collector struct {
	mu      sync.Mutex
	results map[string]protocol.RunResult
	srv     *httptest.Server
}

func newCollector(t *testing.T) *collector {
	c := &collector{results: map[string]protocol.RunResult{}}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var res protocol.RunResult
		_ = json.NewDecoder(r.Body).Decode(&res)
		c.mu.Lock()
		c.results[res.RunID] = res
		c.mu.Unlock()
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func (c *collector) wait(t *testing.T, n int) map[string]protocol.RunResult {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		got := len(c.results)
		c.mu.Unlock()
		if got >= n {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.results) < n {
		t.Fatalf("got %d results, want %d", len(c.results), n)
	}
	out := map[string]protocol.RunResult{}
	for k, v := range c.results {
		out[k] = v
	}
	return out
}

func TestSchedulerRespectsConcurrencyAndReports(t *testing.T) {
	ex := &fakeExec{hold: 50 * time.Millisecond}
	s := New(ex, 2, log.New(io.Discard, "", 0))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Start(ctx)
	col := newCollector(t)
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("run-%d", i)
		if i == 3 {
			id = "run-3-fail"
		}
		if created, err := s.Submit(protocol.RunRequest{RunID: id, SHA: "abc", CallbackURL: col.srv.URL}); err != nil || !created {
			t.Fatalf("submit %s: %v %v", id, created, err)
		}
	}
	if created, _ := s.Submit(protocol.RunRequest{RunID: "run-0", SHA: "abc"}); created {
		t.Fatal("duplicate run id accepted")
	}
	if _, err := s.Submit(protocol.RunRequest{SHA: "abc"}); err == nil {
		t.Fatal("request without run id accepted")
	}
	res := col.wait(t, 6)
	if p := ex.peak.Load(); p != 2 {
		t.Fatalf("peak concurrency = %d, want 2", p)
	}
	if res["run-3-fail"].Status != protocol.StatusFailed || res["run-1"].Status != protocol.StatusPassed {
		t.Fatalf("results = %+v", res)
	}
	r := res["run-1"]
	if r.Executor != "fake" || r.SHA != "abc" || r.RealSeconds <= 0 || r.StartedAt.Before(r.QueuedAt) {
		t.Fatalf("run-1 result = %+v", r)
	}
	if snap := s.Snapshot(); len(snap.Runs) != 6 || snap.PeakRunning != 2 {
		t.Fatalf("snapshot = %+v", snap)
	}
}

func TestLocalExecutorRunsPipelineInWorktree(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	repo := t.TempDir()
	script := `#!/usr/bin/env bash
set -eu
test -f marker || { echo "not at the target commit"; exit 3; }
printf '{"passed": %s, "changes": ["c1"], "modeled_seconds": 480}\n' "$(cat marker)" > "$LAB_REPORT"
echo "base=$1 run=$LAB_RUN_ID scale=$LAB_TIME_SCALE"
[ "$(cat marker)" = true ]
`
	gitRun(t, repo, "init", "-q", "-b", "trunk")
	must(t, os.MkdirAll(filepath.Join(repo, "subject/ci"), 0o755))
	must(t, os.WriteFile(filepath.Join(repo, "subject/ci/pipeline.sh"), []byte(script), 0o755))
	gitRun(t, repo, "add", ".")
	gitRun(t, repo, "commit", "-q", "-m", "base")
	base := strings.TrimSpace(gitRun(t, repo, "rev-parse", "HEAD"))
	must(t, os.WriteFile(filepath.Join(repo, "marker"), []byte("true"), 0o644))
	gitRun(t, repo, "add", ".")
	gitRun(t, repo, "commit", "-q", "-m", "good")
	good := strings.TrimSpace(gitRun(t, repo, "rev-parse", "HEAD"))
	must(t, os.WriteFile(filepath.Join(repo, "marker"), []byte("false"), 0o644))
	gitRun(t, repo, "commit", "-q", "-am", "bad")
	bad := strings.TrimSpace(gitRun(t, repo, "rev-parse", "HEAD"))

	l := &Local{Repo: repo, Scratch: t.TempDir(), LogDir: t.TempDir(), Env: []string{"LAB_TIME_SCALE=0.01"}}
	res := l.Run(context.Background(), protocol.RunRequest{RunID: "r-good", SHA: good, BaseSHA: base})
	if res.Status != protocol.StatusPassed || res.ModeledSeconds != 480 || len(res.Changes) != 1 {
		logb, _ := os.ReadFile(res.URL)
		t.Fatalf("good run = %+v\n%s", res, logb)
	}
	logb, _ := os.ReadFile(res.URL)
	if !strings.Contains(string(logb), "base="+base+" run=r-good scale=0.01") {
		t.Fatalf("pipeline did not get its inputs:\n%s", logb)
	}
	if res := l.Run(context.Background(), protocol.RunRequest{RunID: "r-bad", SHA: bad, BaseSHA: base}); res.Status != protocol.StatusFailed {
		t.Fatalf("bad run = %+v", res)
	}
	stale := `{"passed": false, "changes": ["old"], "failed_tests": ["TestOld"], "modeled_seconds": 1}`
	must(t, os.WriteFile(filepath.Join(l.LogDir, "r-base.json"), []byte(stale), 0o644))
	if res := l.Run(context.Background(), protocol.RunRequest{RunID: "r-base", SHA: base}); res.Status != protocol.StatusError || len(res.FailedTests) != 0 {
		t.Fatalf("run without a report, over a stale report from an earlier run = %+v, want error", res)
	}
	if out := gitRun(t, repo, "worktree", "list"); strings.Count(out, "\n") != 1 {
		t.Fatalf("worktrees left behind:\n%s", out)
	}
}

func TestActionsExecutorDispatchesFindsAndReads(t *testing.T) {
	var zipBuf bytes.Buffer
	zw := zip.NewWriter(&zipBuf)
	f, _ := zw.Create("report.json")
	f.Write([]byte(`{"passed": false, "changes": ["c1","c2"], "failed_tests": ["TestChangeVerification/c2"], "modeled_seconds": 540}`))
	zw.Close()

	var polls atomic.Int32
	var dispatched map[string]any
	mux := http.NewServeMux()
	start := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	mux.HandleFunc("POST /repos/o/r/actions/workflows/orchestrated.yml/dispatches", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&dispatched)
		w.WriteHeader(http.StatusNoContent) // no run details: the executor must find the run
	})
	mux.HandleFunc("GET /repos/o/r/actions/workflows/orchestrated.yml/runs", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("event") != "workflow_dispatch" || r.URL.Query().Get("branch") != "lab/trunk" {
			t.Errorf("runs query = %s", r.URL.RawQuery)
		}
		fmt.Fprint(w, `{"workflow_runs":[{"id":1,"display_title":"x-r001-n08 at aaa"},{"id":7,"display_title":"x-r001-n02 at bbb"}]}`)
	})
	mux.HandleFunc("GET /repos/o/r/actions/runs/7", func(w http.ResponseWriter, r *http.Request) {
		run := github.WorkflowRun{ID: 7, HTMLURL: "https://github.com/o/r/actions/runs/7", Status: "in_progress", RunStartedAt: start, UpdatedAt: start.Add(40 * time.Second)}
		if polls.Add(1) >= 2 {
			run.Status, run.Conclusion = "completed", "failure"
		}
		json.NewEncoder(w).Encode(run)
	})
	var srvURL string
	mux.HandleFunc("GET /repos/o/r/actions/runs/7/artifacts", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"artifacts":[{"id":3,"name":"report-x-r001-n02","archive_download_url":"%s/zip/3"}]}`, srvURL)
	})
	mux.HandleFunc("GET /zip/3", func(w http.ResponseWriter, r *http.Request) { w.Write(zipBuf.Bytes()) })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	srvURL = srv.URL

	c := github.NewClient("tok")
	c.BaseURL = srv.URL
	a := &Actions{Client: c, Repo: "o/r", Workflow: "orchestrated.yml", Ref: "lab/trunk", Inputs: map[string]string{"flake_rate": "0.05"}, Poll: 10 * time.Millisecond}
	res := a.Run(context.Background(), protocol.RunRequest{RunID: "x-r001-n02", SHA: "bbb", BaseSHA: "aaa"})
	if res.Status != protocol.StatusFailed || res.URL != "https://github.com/o/r/actions/runs/7" {
		t.Fatalf("result = %+v", res)
	}
	if res.ModeledSeconds != 540 || res.RealSeconds != 40 || len(res.FailedTests) != 1 {
		t.Fatalf("result = %+v", res)
	}
	in := dispatched["inputs"].(map[string]any)
	if dispatched["ref"] != "lab/trunk" || in["sha"] != "bbb" || in["base_sha"] != "aaa" || in["run_id"] != "x-r001-n02" || in["flake_rate"] != "0.05" {
		t.Fatalf("dispatch body = %+v", dispatched)
	}
}

func gitRun(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=lab", "-c", "user.email=lab@example.invalid"}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return string(out)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
