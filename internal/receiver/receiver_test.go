package receiver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/store"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/strategy"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/webhook"
)

var secret = []byte("test-secret")

type fakeScheduler struct {
	mu   sync.Mutex
	reqs []protocol.RunRequest
	srv  *httptest.Server
}

func newFakeScheduler(t *testing.T) *fakeScheduler {
	f := &fakeScheduler{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req protocol.RunRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		f.mu.Lock()
		f.reqs = append(f.reqs, req)
		f.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeScheduler) ids() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, r := range f.reqs {
		out = append(out, r.RunID)
	}
	return out
}

func newServer(t *testing.T, storePath, schedURL, strat string) *Server {
	t.Helper()
	s, err := New(Config{
		Branch:       "lab/trunk",
		Strategy:     strat,
		MaxBatch:     16,
		Secret:       secret,
		StorePath:    storePath,
		SchedulerURL: schedURL,
		CallbackURL:  "http://receiver/results",
		RunPrefix:    "t",
		MaxAttempts:  2,
		Logger:       log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func pushBody(before string, shas ...string) []byte {
	p := webhook.Push{Ref: "refs/heads/lab/trunk", Before: before, After: shas[len(shas)-1]}
	for _, s := range shas {
		p.Commits = append(p.Commits, webhook.Commit{ID: s, Message: "commit " + s})
	}
	b, _ := json.Marshal(p)
	return b
}

func deliver(t *testing.T, h http.Handler, event string, body []byte, sig string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(body))
	req.Header.Set(webhook.EventHeader, event)
	req.Header.Set(webhook.SignatureHeader, sig)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func shas(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%040d", i+1)
	}
	return out
}

func TestWebhookRejectsBadSignature(t *testing.T) {
	s := newServer(t, filepath.Join(t.TempDir(), "s.json"), "http://unused", strategy.Nested)
	body := pushBody("base", shas(1)...)
	if rec := deliver(t, s.Handler(), "push", body, webhook.Sign([]byte("wrong"), body)); rec.Code != http.StatusUnauthorized {
		t.Fatalf("code = %d, want 401", rec.Code)
	}
	if rec := deliver(t, s.Handler(), "ping", []byte("{}"), webhook.Sign(secret, []byte("{}"))); rec.Code != http.StatusOK {
		t.Fatalf("ping code = %d, want 200", rec.Code)
	}
	if len(s.st.Commits) != 0 {
		t.Fatal("a refused delivery queued commits")
	}
}

func TestWebhookIgnoresOtherBranches(t *testing.T) {
	s := newServer(t, filepath.Join(t.TempDir(), "s.json"), "http://unused", strategy.Nested)
	p := webhook.Push{Ref: "refs/heads/main", Before: "a", After: "b", Commits: []webhook.Commit{{ID: "b"}}}
	body, _ := json.Marshal(p)
	deliver(t, s.Handler(), "push", body, webhook.Sign(secret, body))
	if len(s.st.Commits) != 0 || s.st.Green != "" {
		t.Fatalf("push to main changed state: %+v", s.st)
	}
}

func TestNestedRoundFallsBackAndRequeues(t *testing.T) {
	sched := newFakeScheduler(t)
	s := newServer(t, filepath.Join(t.TempDir(), "s.json"), sched.srv.URL, strategy.Nested)
	c := shas(8)
	body := pushBody("base", c...)
	if rec := deliver(t, s.Handler(), "push", body, webhook.Sign(secret, body)); rec.Code != http.StatusAccepted {
		t.Fatalf("code = %d: %s", rec.Code, rec.Body)
	}
	if s.st.Green != "base" || len(s.st.Pending()) != 8 {
		t.Fatalf("green %q pending %d", s.st.Green, len(s.st.Pending()))
	}

	reqs := s.plan()
	if len(reqs) != 4 {
		t.Fatalf("planned %d shards, want 4", len(reqs))
	}
	wantSizes := []int{8, 4, 2, 1}
	for i, r := range reqs {
		if r.Commits != wantSizes[i] || r.BaseSHA != "base" || r.SHA != c[wantSizes[i]-1] {
			t.Errorf("shard %d = %+v", i, r)
		}
	}
	if again := s.plan(); again != nil {
		t.Fatal("planned a second round while one is in flight")
	}

	// 8 and 4 flake, 2 and 1 pass: fall back to 2.
	status := map[int]string{8: protocol.StatusFailed, 4: protocol.StatusFailed, 2: protocol.StatusPassed, 1: protocol.StatusPassed}
	for _, r := range reqs {
		if err := s.result(protocol.RunResult{RunID: r.RunID, SHA: r.SHA, Status: status[r.Commits]}); err != nil {
			t.Fatal(err)
		}
	}
	if s.st.Green != c[1] {
		t.Fatalf("green = %s, want %s", s.st.Green, c[1])
	}
	if got := len(s.st.Pending()); got != 6 {
		t.Fatalf("pending = %d, want 6", got)
	}
	r1 := s.st.Rounds[0]
	if !r1.Fallback || r1.Verified != 2 {
		t.Fatalf("round 1 = %+v", r1)
	}
	if s.st.Commits[1].VerifiedBy != "t-r001-n02" {
		t.Fatalf("commit 2 verified by %q", s.st.Commits[1].VerifiedBy)
	}
	kinds := decisionKinds(s.st)
	want := []string{store.KindBaseline, store.KindQueued, store.KindPlan, store.KindFallback, store.KindRequeue}
	if fmt.Sprint(kinds) != fmt.Sprint(want) {
		t.Fatalf("decisions = %v, want %v", kinds, want)
	}

	// The next round starts from the new green point.
	reqs = s.plan()
	if len(reqs) != 4 || reqs[0].BaseSHA != c[1] || reqs[0].Commits != 6 || reqs[0].SHA != c[7] {
		t.Fatalf("round 2 = %+v", reqs)
	}
	if err := s.result(protocol.RunResult{RunID: "nope", Status: protocol.StatusPassed}); err == nil {
		t.Fatal("unknown run accepted")
	}
}

func TestSerialRunsOneCommitAtATime(t *testing.T) {
	s := newServer(t, filepath.Join(t.TempDir(), "s.json"), "http://unused", strategy.Serial)
	c := shas(3)
	s.push(webhook.Push{Ref: "refs/heads/lab/trunk", Before: "base", After: c[2], Commits: []webhook.Commit{{ID: c[0]}, {ID: c[1]}, {ID: c[2]}}})
	reqs := s.plan()
	if len(reqs) != 1 || reqs[0].SHA != c[0] || reqs[0].BaseSHA != "base" {
		t.Fatalf("serial round = %+v", reqs)
	}
	_ = s.result(protocol.RunResult{RunID: reqs[0].RunID, Status: protocol.StatusPassed})
	reqs = s.plan()
	if len(reqs) != 1 || reqs[0].SHA != c[1] || reqs[0].BaseSHA != c[0] {
		t.Fatalf("serial round 2 = %+v", reqs)
	}
}

func TestStallsAndResumes(t *testing.T) {
	s := newServer(t, filepath.Join(t.TempDir(), "s.json"), "http://unused", strategy.Nested)
	c := shas(2)
	s.push(webhook.Push{Ref: "refs/heads/lab/trunk", Before: "base", After: c[0], Commits: []webhook.Commit{{ID: c[0]}}})
	for i := 0; i < 2; i++ {
		reqs := s.plan()
		if len(reqs) != 1 {
			t.Fatalf("attempt %d planned %d", i, len(reqs))
		}
		_ = s.result(protocol.RunResult{RunID: reqs[0].RunID, Status: protocol.StatusFailed})
	}
	if !s.st.Stalled {
		t.Fatal("not stalled after 2 failed rounds")
	}
	if s.plan() != nil {
		t.Fatal("planned while stalled")
	}
	s.push(webhook.Push{Ref: "refs/heads/lab/trunk", Before: c[0], After: c[1], Commits: []webhook.Commit{{ID: c[1]}}})
	if s.st.Stalled {
		t.Fatal("still stalled after a new commit")
	}
	if reqs := s.plan(); len(reqs) != 2 {
		t.Fatalf("after resume planned %d shards, want 2", len(reqs))
	}
}

func TestRestartResubmitsRoundInFlight(t *testing.T) {
	sched := newFakeScheduler(t)
	path := filepath.Join(t.TempDir(), "s.json")
	s := newServer(t, path, sched.srv.URL, strategy.Nested)
	c := shas(4)
	s.push(webhook.Push{Ref: "refs/heads/lab/trunk", Before: "base", After: c[3], Commits: []webhook.Commit{{ID: c[0]}, {ID: c[1]}, {ID: c[2]}, {ID: c[3]}}})
	reqs := s.plan()
	_ = s.result(protocol.RunResult{RunID: reqs[0].RunID, Status: protocol.StatusFailed})

	// A new receiver on the same state file: the remaining shards are sent
	// again, the finished one is not.
	s2 := newServer(t, path, sched.srv.URL, strategy.Nested)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s2.Run(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for len(sched.ids()) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	got := map[string]bool{}
	for _, id := range sched.ids() {
		got[id] = true
	}
	if len(got) != 2 || got[reqs[0].RunID] {
		t.Fatalf("resubmitted %v, want the 2 unfinished shards of %v", sched.ids(), reqs)
	}
}

func decisionKinds(st *store.State) []string {
	var out []string
	for _, d := range st.Decisions {
		out = append(out, d.Kind)
	}
	return out
}
