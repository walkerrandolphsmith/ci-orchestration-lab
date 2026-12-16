// Package protocol holds the messages the receiver and the scheduler send
// each other over HTTP. The receiver decides what to run and the scheduler
// runs it. These two types are the whole contract between them.
package protocol

import "time"

// RunRequest asks the scheduler to run the pipeline once.
type RunRequest struct {
	// RunID is unique per run. The scheduler ignores a request whose id it
	// already has, so the receiver can resend after a restart.
	RunID string `json:"run_id"`
	// SHA is the commit to test: the last commit of the shard.
	SHA string `json:"sha"`
	// BaseSHA is the last verified-green commit. The pipeline verifies the
	// changes between BaseSHA and SHA.
	BaseSHA string `json:"base_sha"`
	// Commits is how many commits the shard holds, for logs and reports.
	Commits int `json:"commits"`
	// CallbackURL is where the scheduler posts the RunResult.
	CallbackURL string `json:"callback_url"`
}

// Status values of a run.
const (
	StatusQueued  = "queued"
	StatusRunning = "running"
	StatusPassed  = "passed"
	StatusFailed  = "failed"
	// StatusError means the run could not be executed or tracked at all,
	// for example the dispatch was refused. It is not a test failure.
	StatusError = "error"
)

// RunResult reports one finished run.
type RunResult struct {
	RunID  string `json:"run_id"`
	SHA    string `json:"sha"`
	Status string `json:"status"`
	// URL links to the run: a GitHub Actions run page or a local log file.
	URL string `json:"url,omitempty"`
	// Executor names the executor that ran it: "local" or "github".
	Executor    string    `json:"executor"`
	QueuedAt    time.Time `json:"queued_at"`
	StartedAt   time.Time `json:"started_at"`
	CompletedAt time.Time `json:"completed_at"`
	// RealSeconds is how long the run took, from start to completion.
	RealSeconds float64 `json:"real_seconds"`
	// ModeledSeconds is the duration the subject's test suite models.
	ModeledSeconds float64  `json:"modeled_seconds"`
	Changes        []string `json:"changes,omitempty"`
	FailedTests    []string `json:"failed_tests,omitempty"`
	Error          string   `json:"error,omitempty"`
}

// Passed reports whether the run passed.
func (r RunResult) Passed() bool { return r.Status == StatusPassed }
