// Package receiver is the orchestration half of the lab. It takes GitHub
// push webhooks for the orchestrated branch, queues the new commits, decides
// when to test and which shards to test, and sends run requests to the
// scheduler. It never runs anything itself. When results come back it moves
// the verified-green point and records why.
package receiver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/store"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/strategy"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/webhook"
)

const zeroSHA = "0000000000000000000000000000000000000000"

// Config configures a receiver.
type Config struct {
	// Branch is the orchestrated branch, without refs/heads/.
	Branch string
	// Strategy is strategy.Nested, strategy.Batch or strategy.Serial.
	Strategy string
	// MaxBatch caps the largest shard.
	MaxBatch int
	// Secret is the webhook secret.
	Secret []byte
	// StorePath is the state file.
	StorePath string
	// SchedulerURL is the scheduler's base URL.
	SchedulerURL string
	// CallbackURL is where the scheduler posts results (this server's
	// /results).
	CallbackURL string
	// RunPrefix starts every run id.
	RunPrefix string
	// Debounce is how long to wait after a push for more pushes before a
	// round is planned.
	Debounce time.Duration
	// MaxAttempts is how many rounds in a row may fail completely before
	// the receiver stalls and waits for a new commit.
	MaxAttempts int
	Logger      *log.Logger
	Client      *http.Client
	// Now returns the time. Tests replace it.
	Now func() time.Time
}

// Server is a receiver.
type Server struct {
	cfg  Config
	mu   sync.Mutex
	st   *store.State
	kick chan struct{}
}

// New loads the state and returns a receiver.
func New(cfg Config) (*Server, error) {
	if !strategy.Valid(cfg.Strategy) {
		return nil, fmt.Errorf("unknown strategy %q", cfg.Strategy)
	}
	if len(cfg.Secret) == 0 {
		return nil, errors.New("webhook secret is empty")
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 10 * time.Second}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.RunPrefix == "" {
		cfg.RunPrefix = "lab"
	}
	st, err := store.Load(cfg.StorePath)
	if err != nil {
		return nil, err
	}
	if st.Branch != "" && st.Branch != cfg.Branch {
		return nil, fmt.Errorf("state file is for branch %s, not %s", st.Branch, cfg.Branch)
	}
	if st.Strategy != "" && st.Strategy != cfg.Strategy {
		return nil, fmt.Errorf("state file is for strategy %s, not %s", st.Strategy, cfg.Strategy)
	}
	st.Branch, st.Strategy = cfg.Branch, cfg.Strategy
	return &Server{cfg: cfg, st: st, kick: make(chan struct{}, 1)}, nil
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", s.handleWebhook)
	mux.HandleFunc("POST /results", s.handleResult)
	mux.HandleFunc("GET /state", s.handleState)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	return mux
}

// Run plans rounds until ctx is done. At start it resends the run requests
// of a round that was in flight when the receiver stopped.
func (s *Server) Run(ctx context.Context) {
	s.resubmit(ctx)
	s.poke()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.kick:
		}
		// Debounce: give pushes that arrive close together a chance to
		// land in the same round.
		if s.cfg.Debounce > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(s.cfg.Debounce):
			}
		}
		reqs := s.plan()
		for _, r := range reqs {
			go s.submit(ctx, r)
		}
	}
}

func (s *Server) poke() {
	select {
	case s.kick <- struct{}{}:
	default:
	}
}

// State returns a copy of the state as JSON.
func (s *Server) State() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.MarshalIndent(s.st, "", "  ")
}

func (s *Server) save() {
	if err := store.Save(s.cfg.StorePath, s.st); err != nil {
		s.cfg.Logger.Printf("save state: %v", err)
	}
}

func (s *Server) decide(round int, kind, reason string, commits []string) {
	s.st.Decisions = append(s.st.Decisions, store.Decision{At: s.cfg.Now(), Round: round, Kind: kind, Reason: reason, Commits: commits})
	if round > 0 {
		s.cfg.Logger.Printf("round %d: %s: %s", round, kind, reason)
	} else {
		s.cfg.Logger.Printf("%s: %s", kind, reason)
	}
}

func (s *Server) handleWebhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 25<<20))
	if err != nil {
		http.Error(w, "read body", http.StatusBadRequest)
		return
	}
	if err := webhook.Verify(s.cfg.Secret, body, r.Header.Get(webhook.SignatureHeader)); err != nil {
		s.cfg.Logger.Printf("refused delivery %s: %v", r.Header.Get(webhook.DeliveryHeader), err)
		http.Error(w, "bad signature", http.StatusUnauthorized)
		return
	}
	switch ev := r.Header.Get(webhook.EventHeader); ev {
	case "ping":
		io.WriteString(w, "pong\n")
		return
	case "push":
	default:
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, "ignored event %q\n", ev)
		return
	}
	var p webhook.Push
	if err := json.Unmarshal(body, &p); err != nil {
		http.Error(w, "bad push payload", http.StatusBadRequest)
		return
	}
	queued := s.push(p)
	w.WriteHeader(http.StatusAccepted)
	fmt.Fprintf(w, "queued %d commit(s)\n", queued)
}

// push queues the commits of a push and returns how many were new.
func (s *Server) push(p webhook.Push) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.Ref != "refs/heads/"+s.cfg.Branch {
		return 0
	}
	if p.Deleted {
		s.decide(0, store.KindIgnored, "the branch was deleted; nothing to test", nil)
		s.save()
		return 0
	}
	if s.st.Green == "" {
		base := p.Before
		if base == "" || base == zeroSHA {
			// A new branch: its first commit is the starting point.
			base = p.After
		}
		s.st.Green = base
		s.decide(0, store.KindBaseline, fmt.Sprintf("first push seen: %s is the starting verified-green point", short(base)), []string{base})
		if base == p.After {
			s.save()
			return 0
		}
	}
	if p.Forced {
		s.decide(0, store.KindIgnored, "forced push: the lab does not handle rewritten history, so only the listed commits are queued", nil)
	}
	var added []string
	for _, c := range p.Commits {
		if c.ID == "" || s.st.Known(c.ID) || c.ID == s.st.Green {
			continue
		}
		s.st.Commits = append(s.st.Commits, store.Commit{
			Seq:        len(s.st.Commits) + 1,
			SHA:        c.ID,
			Message:    firstLine(c.Message),
			ReceivedAt: s.cfg.Now(),
			Status:     store.CommitPending,
		})
		added = append(added, c.ID)
	}
	if len(added) == 0 {
		return 0
	}
	s.decide(0, store.KindQueued, fmt.Sprintf("push to %s queued %d commit(s); %d pending", s.cfg.Branch, len(added), len(s.st.Pending())), added)
	if s.st.Stalled {
		s.st.Stalled = false
		s.st.Attempts = 0
		s.decide(0, store.KindResume, "a new commit arrived after a stall, so try again", nil)
	}
	s.save()
	s.poke()
	return len(added)
}

// plan starts a round if none is in flight and commits are pending. It
// returns the run requests to send.
func (s *Server) plan() []protocol.RunRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.st.Current() != nil || s.st.Stalled {
		return nil
	}
	pending := s.st.Pending()
	sizes := strategy.Sizes(s.cfg.Strategy, len(pending), s.cfg.MaxBatch)
	if len(sizes) == 0 {
		return nil
	}
	id := len(s.st.Rounds) + 1
	round := store.Round{ID: id, Base: s.st.Green, Pending: len(pending), PlannedAt: s.cfg.Now()}
	var reqs []protocol.RunRequest
	var desc []string
	for _, n := range sizes {
		commits := make([]string, n)
		for i := 0; i < n; i++ {
			commits[i] = pending[i].SHA
		}
		sh := store.Shard{
			RunID:   fmt.Sprintf("%s-r%03d-n%02d", s.cfg.RunPrefix, id, n),
			Size:    n,
			Target:  commits[n-1],
			Commits: commits,
			Status:  protocol.StatusQueued,
		}
		round.Shards = append(round.Shards, sh)
		reqs = append(reqs, protocol.RunRequest{RunID: sh.RunID, SHA: sh.Target, BaseSHA: round.Base, Commits: n, CallbackURL: s.cfg.CallbackURL})
		desc = append(desc, fmt.Sprintf("%d (%s..%s)", n, short(commits[0]), short(sh.Target)))
	}
	s.st.Rounds = append(s.st.Rounds, round)
	s.decide(id, store.KindPlan, fmt.Sprintf("%d pending on top of %s, %s strategy: run shards of %s commits", len(pending), short(round.Base), s.cfg.Strategy, strings.Join(desc, ", ")), nil)
	s.save()
	return reqs
}

func (s *Server) resubmit(ctx context.Context) {
	s.mu.Lock()
	cur := s.st.Current()
	var reqs []protocol.RunRequest
	if cur != nil {
		for _, sh := range cur.Shards {
			if !sh.Done() {
				reqs = append(reqs, protocol.RunRequest{RunID: sh.RunID, SHA: sh.Target, BaseSHA: cur.Base, Commits: sh.Size, CallbackURL: s.cfg.CallbackURL})
			}
		}
		if len(reqs) > 0 {
			s.decide(cur.ID, store.KindResubmit, fmt.Sprintf("receiver restarted with round %d in flight: resend %d run request(s); the scheduler ignores ids it already has", cur.ID, len(reqs)), nil)
			s.save()
		}
	}
	s.mu.Unlock()
	for _, r := range reqs {
		go s.submit(ctx, r)
	}
}

// submit sends a run request to the scheduler, retrying until it is taken.
func (s *Server) submit(ctx context.Context, req protocol.RunRequest) {
	body, _ := json.Marshal(req)
	delay := 500 * time.Millisecond
	for {
		err := s.post(ctx, s.cfg.SchedulerURL+"/runs", body)
		if err == nil {
			return
		}
		s.cfg.Logger.Printf("submit %s: %v (retry in %s)", req.RunID, err, delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		if delay < 10*time.Second {
			delay *= 2
		}
	}
}

func (s *Server) post(ctx context.Context, url string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.cfg.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	return nil
}

func (s *Server) handleResult(w http.ResponseWriter, r *http.Request) {
	var res protocol.RunResult
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&res); err != nil {
		http.Error(w, "bad result", http.StatusBadRequest)
		return
	}
	switch err := s.result(res); {
	case errors.Is(err, errUnknownRun):
		http.Error(w, err.Error(), http.StatusNotFound)
	case err != nil:
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		io.WriteString(w, "ok\n")
	}
}

var errUnknownRun = errors.New("unknown run id")

// result records a run result and decides the round once every shard of
// it is done.
func (s *Server) result(res protocol.RunResult) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ri := range s.st.Rounds {
		round := &s.st.Rounds[ri]
		for si := range round.Shards {
			sh := &round.Shards[si]
			if sh.RunID != res.RunID {
				continue
			}
			if round.Decided() || sh.Done() {
				return nil // a duplicate delivery
			}
			switch res.Status {
			case protocol.StatusPassed, protocol.StatusFailed, protocol.StatusError:
			default:
				return fmt.Errorf("result for %s has status %q, want passed, failed or error", res.RunID, res.Status)
			}
			r := res
			sh.Status = res.Status
			sh.Result = &r
			s.cfg.Logger.Printf("round %d: run %s (%d commits at %s) %s in %.1fs real, %s modeled %s",
				round.ID, sh.RunID, sh.Size, short(sh.Target), res.Status, res.RealSeconds,
				time.Duration(res.ModeledSeconds*float64(time.Second)).Round(time.Second), res.URL)
			s.maybeDecide(round)
			s.save()
			return nil
		}
	}
	return fmt.Errorf("%w %s", errUnknownRun, res.RunID)
}

func (s *Server) maybeDecide(round *store.Round) {
	results := make([]strategy.ShardResult, 0, len(round.Shards))
	for _, sh := range round.Shards {
		if !sh.Done() {
			return
		}
		results = append(results, strategy.ShardResult{RunID: sh.RunID, Size: sh.Size, Target: sh.Target, Passed: sh.Status == protocol.StatusPassed})
	}
	v := strategy.Decide(results)
	now := s.cfg.Now()
	round.DecidedAt = now
	round.Verified = v.Verified
	round.Fallback = v.Fallback
	round.Reason = v.Reason

	if v.Verified > 0 {
		var verified []string
		left := v.Verified
		for i := range s.st.Commits {
			c := &s.st.Commits[i]
			if left == 0 {
				break
			}
			if c.Status != store.CommitPending {
				continue
			}
			c.Status = store.CommitVerified
			c.VerifiedAt = now
			c.VerifiedBy = v.RunID
			c.Round = round.ID
			verified = append(verified, c.SHA)
			left--
		}
		s.st.Green = v.Target
		s.st.Attempts = 0
		kind := store.KindAdvance
		if v.Fallback {
			kind = store.KindFallback
		}
		s.decide(round.ID, kind, fmt.Sprintf("%s; verified-green moves to %s", v.Reason, short(v.Target)), verified)
		if rest := len(s.st.Pending()); rest > 0 {
			s.decide(round.ID, store.KindRequeue, fmt.Sprintf("%d commit(s) after %s stay pending for the next round", rest, short(v.Target)), nil)
		}
	} else {
		s.st.Attempts++
		s.decide(round.ID, store.KindRequeue, fmt.Sprintf("%s (%d round(s) in a row)", v.Reason, s.st.Attempts), nil)
		if s.st.Attempts >= s.cfg.MaxAttempts {
			s.st.Stalled = true
			s.decide(round.ID, store.KindStall, fmt.Sprintf("no shard passed in %d rounds in a row; the first pending commit may be really broken, so wait for a new commit before trying again", s.st.Attempts), nil)
		}
	}
	s.poke()
}

func (s *Server) handleState(w http.ResponseWriter, _ *http.Request) {
	b, err := s.State()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

func short(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}
