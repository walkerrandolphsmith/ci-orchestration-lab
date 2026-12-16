// Package scheduler is the execution half of the lab. It takes run
// requests, runs them through an Executor with a concurrency limit, tracks
// each run to completion and posts the result back to the requester. It
// knows nothing about commits, shards or strategies.
package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
)

// Executor runs one pipeline and returns its result. Run blocks until the
// run is complete. It fills in Status and whatever else it knows; the
// scheduler fills in RunID, SHA, Executor and the times it measured itself
// when the executor leaves them empty.
type Executor interface {
	Name() string
	Run(ctx context.Context, req protocol.RunRequest) protocol.RunResult
}

// Run is the scheduler's record of one run.
type Run struct {
	Request  protocol.RunRequest `json:"request"`
	Status   string              `json:"status"`
	QueuedAt time.Time           `json:"queued_at"`
	Result   *protocol.RunResult `json:"result,omitempty"`
	// Delivered is set once the result reached the callback URL.
	Delivered bool `json:"delivered"`
}

// Scheduler queues runs and executes them.
type Scheduler struct {
	exec        Executor
	concurrency int
	log         *log.Logger
	client      *http.Client

	mu    sync.Mutex
	runs  map[string]*Run
	order []string
	queue chan string
	// running counts runs in progress, for the concurrency report.
	running, peak int
}

// New returns a scheduler. Call Start to begin executing.
func New(exec Executor, concurrency int, logger *log.Logger) *Scheduler {
	if concurrency < 1 {
		concurrency = 1
	}
	if logger == nil {
		logger = log.Default()
	}
	return &Scheduler{
		exec:        exec,
		concurrency: concurrency,
		log:         logger,
		client:      &http.Client{Timeout: 10 * time.Second},
		runs:        map[string]*Run{},
		queue:       make(chan string, 4096),
	}
}

// Start launches the workers. They stop when ctx is done.
func (s *Scheduler) Start(ctx context.Context) {
	for i := 0; i < s.concurrency; i++ {
		go s.worker(ctx)
	}
}

// ErrInvalid means a run request is missing a field.
var ErrInvalid = errors.New("invalid run request")

// Submit queues a run. It returns false if a run with that id exists.
func (s *Scheduler) Submit(req protocol.RunRequest) (bool, error) {
	if req.RunID == "" || req.SHA == "" {
		return false, fmt.Errorf("%w: run_id and sha are required", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.runs[req.RunID]; ok {
		// The requester may have restarted. If the result is ready but was
		// never delivered, try again.
		if r.Result != nil && !r.Delivered {
			go s.deliver(context.Background(), req.RunID)
		}
		return false, nil
	}
	s.runs[req.RunID] = &Run{Request: req, Status: protocol.StatusQueued, QueuedAt: time.Now()}
	s.order = append(s.order, req.RunID)
	s.queue <- req.RunID
	s.log.Printf("queued %s: %d commit(s) at %s on %s", req.RunID, req.Commits, short(req.SHA), short(req.BaseSHA))
	return true, nil
}

func (s *Scheduler) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case id := <-s.queue:
			s.execute(ctx, id)
		}
	}
}

func (s *Scheduler) execute(ctx context.Context, id string) {
	s.mu.Lock()
	r := s.runs[id]
	req := r.Request
	r.Status = protocol.StatusRunning
	s.running++
	if s.running > s.peak {
		s.peak = s.running
	}
	queuedAt := r.QueuedAt
	running := s.running
	s.mu.Unlock()

	s.log.Printf("start %s on %s (%d running)", id, s.exec.Name(), running)
	started := time.Now()
	res := s.exec.Run(ctx, req)
	completed := time.Now()
	res.RunID, res.SHA = req.RunID, req.SHA
	res.Executor = s.exec.Name()
	res.QueuedAt = queuedAt
	if res.StartedAt.IsZero() {
		res.StartedAt = started
	}
	if res.CompletedAt.IsZero() {
		res.CompletedAt = completed
	}
	if res.RealSeconds == 0 {
		res.RealSeconds = res.CompletedAt.Sub(res.StartedAt).Seconds()
	}
	if res.Status == "" {
		res.Status = protocol.StatusError
	}

	s.mu.Lock()
	s.running--
	r.Status = res.Status
	r.Result = &res
	s.mu.Unlock()
	s.log.Printf("done %s: %s in %.1fs real, %.0fs modeled %s", id, res.Status, res.RealSeconds, res.ModeledSeconds, res.URL)
	s.deliver(ctx, id)
}

// deliver posts the result to the callback URL, retrying on errors. A 4xx
// answer is final: the requester does not want it.
func (s *Scheduler) deliver(ctx context.Context, id string) {
	s.mu.Lock()
	r := s.runs[id]
	url := r.Request.CallbackURL
	body, _ := json.Marshal(r.Result)
	s.mu.Unlock()
	if url == "" {
		return
	}
	delay := 500 * time.Millisecond
	for attempt := 1; attempt <= 30; attempt++ {
		code, err := s.post(ctx, url, body)
		if err == nil && code < 300 {
			s.mu.Lock()
			r.Delivered = true
			s.mu.Unlock()
			return
		}
		if err == nil && code >= 400 && code < 500 {
			s.log.Printf("deliver %s: callback refused it with %d", id, code)
			return
		}
		s.log.Printf("deliver %s: %v %d (retry in %s)", id, err, code, delay)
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

func (s *Scheduler) post(ctx context.Context, url string, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

// Snapshot is what GET /runs returns.
type Snapshot struct {
	Executor    string `json:"executor"`
	Concurrency int    `json:"concurrency"`
	Running     int    `json:"running"`
	// PeakRunning is the most runs that were in progress at once.
	PeakRunning int    `json:"peak_running"`
	Runs        []*Run `json:"runs"`
}

// Snapshot returns every run in submission order.
func (s *Scheduler) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := Snapshot{Executor: s.exec.Name(), Concurrency: s.concurrency, Running: s.running, PeakRunning: s.peak}
	for _, id := range s.order {
		r := *s.runs[id]
		snap.Runs = append(snap.Runs, &r)
	}
	return snap
}

// Handler returns the HTTP routes.
func (s *Scheduler) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /runs", func(w http.ResponseWriter, r *http.Request) {
		var req protocol.RunRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, "bad run request", http.StatusBadRequest)
			return
		}
		created, err := s.Submit(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		if created {
			io.WriteString(w, "queued\n")
		} else {
			io.WriteString(w, "already known\n")
		}
	})
	mux.HandleFunc("GET /runs", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, s.Snapshot())
	})
	mux.HandleFunc("GET /runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		run, ok := s.runs[r.PathValue("id")]
		var cp Run
		if ok {
			cp = *run
		}
		s.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, cp)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

func short(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}
