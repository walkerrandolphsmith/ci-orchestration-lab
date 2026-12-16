// Package store keeps the receiver's state in one JSON file. Every change
// is written to a temporary file and renamed over the old one, so a crash
// leaves either the old state or the new state, never half of one. That is
// durable enough for a lab: the receiver survives a restart with its queue,
// its rounds in flight and its decision log.
package store

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
)

// Commit statuses.
const (
	CommitPending  = "pending"
	CommitVerified = "verified"
)

// Decision kinds.
const (
	KindBaseline = "baseline"
	KindQueued   = "queued"
	KindIgnored  = "ignored"
	KindPlan     = "plan"
	KindAdvance  = "advance"
	KindFallback = "fallback"
	KindRequeue  = "requeue"
	KindStall    = "stall"
	KindResume   = "resume"
	KindResubmit = "resubmit"
)

// State is everything the receiver knows.
type State struct {
	Branch   string `json:"branch"`
	Strategy string `json:"strategy"`
	// Green is the last verified-green commit. Runs test against it.
	Green string `json:"green"`
	// Commits are all commits seen on the branch, oldest first.
	Commits   []Commit   `json:"commits"`
	Rounds    []Round    `json:"rounds"`
	Decisions []Decision `json:"decisions"`
	// Attempts counts rounds in a row in which no shard passed.
	Attempts int `json:"attempts"`
	// Stalled is set after too many rounds without a pass. The receiver
	// waits for a new commit before it tries again.
	Stalled bool `json:"stalled"`
}

// Commit is one commit on the orchestrated branch.
type Commit struct {
	Seq        int       `json:"seq"`
	SHA        string    `json:"sha"`
	Message    string    `json:"message"`
	ReceivedAt time.Time `json:"received_at"`
	Status     string    `json:"status"`
	VerifiedAt time.Time `json:"verified_at,omitzero"`
	VerifiedBy string    `json:"verified_by,omitempty"`
	Round      int       `json:"round,omitempty"`
}

// Round is one set of shards planned together.
type Round struct {
	ID        int       `json:"id"`
	Base      string    `json:"base"`
	Pending   int       `json:"pending"`
	PlannedAt time.Time `json:"planned_at"`
	DecidedAt time.Time `json:"decided_at,omitzero"`
	Shards    []Shard   `json:"shards"`
	Verified  int       `json:"verified"`
	Fallback  bool      `json:"fallback"`
	Reason    string    `json:"reason,omitempty"`
}

// Decided reports whether the round's results have been acted on.
func (r Round) Decided() bool { return !r.DecidedAt.IsZero() }

// Shard is one pipeline run of a round: a prefix of the pending commits.
type Shard struct {
	RunID   string              `json:"run_id"`
	Size    int                 `json:"size"`
	Target  string              `json:"target"`
	Commits []string            `json:"commits"`
	Status  string              `json:"status"`
	Result  *protocol.RunResult `json:"result,omitempty"`
}

// Done reports whether the shard has a final result.
func (s Shard) Done() bool {
	return s.Status == protocol.StatusPassed || s.Status == protocol.StatusFailed || s.Status == protocol.StatusError
}

// Decision records one thing the receiver decided, and why.
type Decision struct {
	At      time.Time `json:"at"`
	Round   int       `json:"round,omitempty"`
	Kind    string    `json:"kind"`
	Reason  string    `json:"reason"`
	Commits []string  `json:"commits,omitempty"`
}

// Load reads the state file. A missing file gives an empty state.
func Load(path string) (*State, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return &State{}, nil
	}
	if err != nil {
		return nil, err
	}
	var s State
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("read state %s: %w", path, err)
	}
	return &s, nil
}

// Save writes the state file atomically.
func Save(path string, s *State) error {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".state-*.json")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}

// Pending returns the pending commits, oldest first.
func (s *State) Pending() []Commit {
	var out []Commit
	for _, c := range s.Commits {
		if c.Status == CommitPending {
			out = append(out, c)
		}
	}
	return out
}

// Known reports whether a commit is already in the state.
func (s *State) Known(sha string) bool {
	for _, c := range s.Commits {
		if c.SHA == sha {
			return true
		}
	}
	return false
}

// Current returns the last round if it is still waiting for results.
func (s *State) Current() *Round {
	if n := len(s.Rounds); n > 0 && !s.Rounds[n-1].Decided() {
		return &s.Rounds[n-1]
	}
	return nil
}
